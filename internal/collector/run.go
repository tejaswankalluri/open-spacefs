package collector

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"sync"
	"time"

	"github.com/tejaswankalluri/open-spacefs/internal/checkpoint"
	"github.com/tejaswankalluri/open-spacefs/internal/metalog"
)

const (
	// sweepEvery is longer than apart, so that each daily sweep counts.
	sweepEvery = 24 * time.Hour
	// moreAfter is when to sweep again if a run has got something done with which only
	// the next sweep can go on, such as a checkpoint. There is one such sweep after a
	// normal one, as each may download a lot. Without it a pack takes two days longer.
	moreAfter = time.Hour
	// askEvery is how often to look whether the lease or the alarm is gone.
	askEvery = 6 * time.Hour
	// rounds is how often AtOnce sweeps: what one round gives up, the next one deletes.
	rounds = 3
	// retryFirst is how long to wait after an error. It doubles up to sweepEvery, as a
	// sweep of a large drive downloads a lot.
	retryFirst = time.Hour
	// tries is how often a sweep begins again if something came in between.
	tries = 3
)

// Log is what a Collector needs of the metalog.Log of the mount.
type Log interface {
	CatchUp(context.Context) error
	Position(context.Context) (metalog.Position, error)
	Commit(context.Context, metalog.Request) (metalog.Result, error)
	Settled(stream metalog.ID, n uint64)
}

// Options is what a Collector works with.
type Options struct {
	Store checkpoint.Store
	Log   Log
	// State is that of Log. Without it nothing is compacted.
	State metalog.State
	File  string // where it keeps what it knows
	// Generation names the local namespace. It has to be another one each time that is
	// built anew. All waits begin again then: the log may have lost its end, and what
	// was dead may have been in use since.
	Generation string
	Rules      Rules
	// Checkpoint makes a checkpoint now if there is anything new.
	Checkpoint func(context.Context) error
	// News is told what a person has to know. It is in Status too. May be nil.
	News   func(News)
	Logger *slog.Logger

	// Clock is that of this machine. Nil is time.Now, anything else is for tests. A wrong
	// one can only delay, as the time of the server decides.
	Clock   func() time.Time
	planned func(*Plan) // for tests
}

// Order says what Run may do.
type Order struct {
	// Act is the switch. Without it Run only looks. It writes nothing to the bucket
	// then, but for an alarm.
	Act bool
	// AtOnce waits for 48 hours only, as Rules.Wait and Rules.FullWait would say. All
	// else stays: a pack has to be unused in two sweeps on different days, and what
	// nobody names waits for 14 days. Only a person may order it: a computer that was
	// away for longer may be unable to upload changes of a part of a file.
	AtOnce bool
	// TakeLease takes the lease from another machine. Needs Act.
	TakeLease bool
}

// Report is what Run has done, also if it ends with an error.
type Report struct {
	Plan *Plan // the last one, nil if there was none

	Retired int // packs that begin to wait at the next sweep
	GivenUp int // packs whose wait is over
	Barred  int // packs that nobody has named and nobody can name any more
	Deleted int // packs
	// Segments of the log that a checkpoint has replaced.
	Segments int
	Freed    int64 // bytes of both

	Emptied int   // packs that compaction has made retiring
	Copied  int64 // bytes that it has copied out of them
	Moved   int   // files that have other places now
	// Waits are the bytes of the packs that the last sweep has emptied. Status counts them
	// as waiting only from the next sweep on.
	Waits int64

	more bool // the next sweep can go on with something at once
}

// NewsKind says what a News is about.
type NewsKind string

const (
	LogEndLost  NewsKind = "log end lost"
	AlarmRaised NewsKind = "alarm"
)

// News is something that a person has to be told.
type News struct {
	Time time.Time `json:"time"` // by the clock of this machine
	Kind NewsKind  `json:"kind"`
	Text string    `json:"text"`
}

// Lease is what this machine knows about the lease.
type Lease struct {
	Mine  bool      `json:"mine"`
	Until time.Time `json:"until,omitzero"` // by the server's clock
}

// Status is what a Collector knows without asking the store.
type Status struct {
	// Last is the last complete sweep, without what was deleted after it. Time is zero if
	// there was none.
	Last  Summary
	Lease Lease
	Alarm *Alarm // nil if there is none
	News  []News // that nobody has acknowledged
	Err   string // why the last sweep did not end, or empty
	Freed int64  // bytes that this machine has deleted
}

// Collector sweeps one drive. All methods may be called at any time.
type Collector struct {
	o       Options
	running chan struct{} // has room for one Run

	stream metalog.ID // of the transactions, for Run
	n      uint64
	trunc  *checkpoint.Truncator

	write sync.Mutex // held while the file is written
	mu    sync.Mutex // for f; what its pointers and maps lead to never changes
	f     file
}

// Open reads the file of a Collector. If it is damaged, all waits begin again. If it
// can't be read at this moment, that is an error, as a new one would replace it.
func Open(o Options) (*Collector, error) {
	if o.Log == nil || o.File == "" || o.Generation == "" || o.Checkpoint == nil {
		return nil, errors.New("collector: options are missing")
	}
	if _, err := o.Rules.withDefaults(); err != nil {
		return nil, err
	}
	if o.Clock == nil {
		o.Clock = time.Now
	}
	if o.Logger == nil {
		o.Logger = slog.New(slog.DiscardHandler)
	}
	c := &Collector{o: o, running: make(chan struct{}, 1), stream: metalog.NewID()}
	f, err := loadFile(o.File, o.Store.Space)
	if err != nil && !errors.Is(err, errDamaged) {
		return nil, err
	}
	if err != nil {
		o.Logger.Warn("collector: all waits begin again", "err", err)
	}
	if f == nil {
		f = &file{Format: fileFormat, Space: o.Store.Space, Owner: metalog.NewID()}
	}
	if f.Generation != o.Generation {
		f.Generation, f.Memory = o.Generation, f.Memory.rebuilt()
	}
	c.f = *f
	c.trunc = &checkpoint.Truncator{Store: o.Store, Delete: true, Clock: o.Clock}
	if x := f.Floor; x != nil {
		c.trunc.Saw(&metalog.StoredRoot{Root: metalog.Root{LogID: x.LogID, LogFloor: x.Seq}, Written: time.UnixMilli(x.Seen)})
	}
	return c, nil
}

// update changes what is known and saves it, or does neither.
func (c *Collector) update(change func(*file)) error {
	c.write.Lock()
	defer c.write.Unlock()
	f := c.known()
	change(&f)
	b, err := f.encode()
	if err != nil {
		return err
	}
	if err := replace(c.o.File, b); err != nil {
		return err
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.f = f
	return nil
}

func (c *Collector) known() file {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.f
}

// Status never waits for a Run.
func (c *Collector) Status() Status {
	f := c.known()
	return Status{Last: f.Last, Lease: f.Lease, Alarm: f.alarm(), News: slices.Clone(f.News), Err: f.Err, Freed: f.Freed}
}

// Acknowledge says that a person has read the news up to that Time.
func (c *Collector) Acknowledge(until time.Time) error {
	return c.update(func(f *file) {
		f.News = slices.DeleteFunc(slices.Clone(f.News), func(n News) bool { return !n.Time.After(until) })
	})
}

// Due reports whether it is time for a Run. That is about once a day, and once more an
// hour later if there is something to go on with.
func (c *Collector) Due() bool {
	next, now := time.UnixMilli(c.known().Next), c.o.Clock()
	return !now.Before(next) || next.Sub(now) > 2*sweepEvery // the clock was set back
}

// tell saves news. The text is for a person.
func (c *Collector) tell(kind NewsKind, text string, change func(*file)) error {
	n := News{c.o.Clock().UTC().Round(0), kind, text}
	c.o.Logger.Warn("collector: "+text, "kind", kind)
	err := c.update(func(f *file) {
		change(f)
		f.News = append(slices.Clone(f.News), n)
		f.News = f.News[max(0, len(f.News)-maxNews):]
	})
	if err == nil && c.o.News != nil {
		c.o.News(n)
	}
	return err
}

// Run sweeps once, or a few times with AtOnce. It may take minutes and only one runs at a time. The Report is never
// nil. Whatever ends it early, a later Run goes on where this one was.
func (c *Collector) Run(ctx context.Context, o Order) (*Report, error) {
	rep := &Report{}
	select {
	case c.running <- struct{}{}:
		defer func() { <-c.running }()
	case <-ctx.Done():
		return rep, ctx.Err()
	}
	if o.TakeLease && !o.Act {
		return rep, errors.New("collector: only who acts can take the lease")
	}
	err := c.round(ctx, o, rep)
	for n, up := 1, 0; err == nil && o.Act && o.AtOnce && n < rounds && rep.GivenUp+rep.Barred > up; n++ {
		up = rep.GivenUp + rep.Barred
		err = c.round(ctx, o, rep)
	}
	return rep, errors.Join(err, c.finish(ctx, rep, err))
}

// finish notes how a Run has ended and when to try again.
func (c *Collector) finish(ctx context.Context, rep *Report, err error) error {
	note := func(f *file) {
		wait := sweepEvery
		extra := err == nil && rep.more && !f.Extra
		if f.Extra = extra; extra {
			wait = moreAfter
		}
		switch f.Err = ""; {
		case err == nil:
			f.Fails = 0
		case ctx.Err() != nil:
			wait = retryFirst // it was only interrupted
		case isTurnedAway(err):
			f.Fails = 0
			if rep.Plan == nil { // that was one request, and not a whole sweep
				wait = askEvery
			}
		default:
			f.Err = err.Error()
			wait = min(retryFirst<<min(f.Fails, 10), sweepEvery)
			f.Fails++
		}
		f.Next = c.o.Clock().Add(wait).UnixMilli()
		if r := c.trunc.Oldest(); r != nil {
			f.Floor = &floor{r.LogID, r.LogFloor, r.Written.UnixMilli()}
		}
	}
	serr := c.update(note)
	if serr != nil { // a full disk must not lead to one sweep after the other
		c.mu.Lock()
		defer c.mu.Unlock()
		note(&c.f)
	}
	return serr
}

// isTurnedAway reports whether err says that this machine has nothing to do for now.
func isTurnedAway(err error) bool {
	var lease *LeaseError
	var alarm *AlarmError
	return errors.As(err, &lease) || errors.As(err, &alarm)
}

func (c *Collector) round(ctx context.Context, o Order, rep *Report) error {
	rules, err := c.o.Rules.withDefaults()
	if err != nil {
		return err
	}
	if o.AtOnce {
		rules.Wait, rules.FullWait = MinWait, MinWait
	}
	rep.Waits = 0
	// Who only looks can do so while there is an alarm.
	alarm := error(nil)
	if err := c.begin(ctx, o); err != nil {
		if e := (*AlarmError)(nil); o.Act || !errors.As(err, &e) {
			return err
		}
		alarm = err
	}
	plan, mem, err := c.sweep(ctx, rules)
	if err != nil {
		return err // Status has the alarm
	}
	rep.Plan = plan
	if c.o.planned != nil {
		c.o.planned(plan)
	}
	// Before anything is done: the waits are in here. What a person has to know goes
	// with it, whether or not ROOT can be changed after that.
	save := func(f *file) { f.Memory, f.Last = mem, plan.Summary() }
	if found := plan.found; found > 0 {
		err = c.tell(AlarmRaised, alarmText(found, plan.AlarmFiles), save)
	} else {
		err = c.update(save)
	}
	if len(plan.Alarm) > 0 && alarm == nil {
		// If that was not saved, ROOT has the alarm, and the next run tells it.
		return errors.Join(err, c.raise(ctx, plan.LogID, plan.Alarm, err == nil))
	}
	if err != nil || alarm != nil {
		return errors.Join(err, alarm)
	}
	if !o.Act {
		return nil
	}
	if _, err := c.hold(ctx, plan.LogID, o.TakeLease, false); err != nil {
		return err
	}
	return c.act(ctx, plan, rules, rep)
}

// sweep calls Sweep, and again if something came in between.
func (c *Collector) sweep(ctx context.Context, rules Rules) (*Plan, *Memory, error) {
	cfg := Config{Store: c.o.Store, Rules: rules, Local: c.position, clock: c.o.Clock}
	lost := 0
	for n := 1; ; n++ {
		old := c.known().Memory
		plan, mem, err := Sweep(ctx, cfg, old)
		switch {
		case err == nil || ctx.Err() != nil:
			return plan, mem, err
		case errors.Is(err, ErrHistory) && lost < 2:
			// If the listing was wrong, it is most likely right now.
			if lost++; lost == 2 {
				if err := c.lostEnd(old, err); err != nil {
					return nil, nil, err
				}
			}
			n = 0
		case n < tries && (errors.Is(err, metalog.ErrRootChanged) || errors.Is(err, ErrBehind)):
		default:
			return nil, nil, err
		}
	}
}

// position is that of the machine's own Log, after it has caught up.
func (c *Collector) position(ctx context.Context) (metalog.Position, error) {
	if err := c.o.Log.CatchUp(ctx); err != nil {
		return metalog.Position{}, err
	}
	return c.o.Log.Position(ctx)
}

// lostEnd is the way out of ErrHistory: the end of the log that an earlier sweep has
// seen is gone, or a pack is live again that was not. What the memory says is about a
// log that does not exist any more, so all waits begin again. The news are saved in
// the same step, so that this never happens without anybody being told.
func (c *Collector) lostEnd(old *Memory, why error) error {
	text := fmt.Sprintf("The last changes in the log of this space are gone. They were there on %s. "+
		"Files that were saved shortly before may be back in an older version, or missing. "+
		"No storage is freed for the next days, as all waiting times begin again. (%v)",
		time.UnixMilli(old.Time).UTC().Format("2006-01-02 15:04 MST"), why)
	return c.tell(LogEndLost, text, func(f *file) { f.Memory = f.Memory.restart() })
}
