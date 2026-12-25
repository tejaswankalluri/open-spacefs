package drive

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/tejaswankalluri/open-spacefs/internal/checkpoint"
	"github.com/tejaswankalluri/open-spacefs/internal/metalog"
	"github.com/tejaswankalluri/open-spacefs/internal/nsdb"
)

const (
	// advanceEvery is how often to look whether another machine has made a
	// checkpoint. The pages of the old one are deleted after 48 hours.
	advanceEvery = 6 * time.Hour
	checkEvery   = 24 * time.Hour
	// checkpointLimit is how long one may take.
	checkpointLimit = time.Hour
	firstRetry      = time.Minute
	lastRetry       = time.Hour
)

// checkpointed is a Namespace that comes from checkpoints.
type checkpointed struct{ *checkpoint.State }

func (c checkpointed) Local() Namespace { return c.DB }

// partial is what a Namespace implements if it loads by itself. Local is the same
// without that.
type partial interface {
	metalog.Loader
	Local() Namespace
}

type examiner interface {
	Examine(context.Context, error) (checkpoint.Action, error)
}

// checkpointer is a Namespace that can make checkpoints.
type checkpointer interface {
	examiner
	Status() checkpoint.Status
	Advance(context.Context) (bool, error)
	Checkpoint(context.Context, func(context.Context, []metalog.Op) error) (*checkpoint.Stats, error)
}

var (
	_ partial      = checkpointed{}
	_ checkpointer = checkpointed{}
	_ Reloader     = checkpointed{}
)

// openState opens the namespace with the checkpoint of the space. It needs the
// store.
func (d *Drive) openState(ctx context.Context, dir string) (Namespace, error) {
	s, err := checkpoint.Open(ctx, checkpoint.Config{
		Store: checkpoint.Store{Backend: d.cfg.Backend, Space: d.cfg.Space}, Dir: dir, Host: d.cfg.Host,
	})
	if err != nil {
		return nil, err
	}
	return checkpointed{s}, nil
}

// examine says what to do about an error that Classify wants a rebuild for. ROOT may
// have the reason, or the namespace may find that it is not that bad. If the answer
// is Rebuild it is condemned.
func (d *Drive) examine(ctx context.Context, e *engine, err error) (Action, error) {
	rctx, cancel := context.WithTimeout(ctx, d.cfg.StartWait)
	act, err := d.judge(rctx, err)
	cancel()
	x, ok := e.ns.(examiner)
	if act != Rebuild || !ok {
		return act, err
	}
	res, err := x.Examine(ctx, err)
	switch res {
	case checkpoint.Rebuild:
		return Rebuild, err
	case checkpoint.Stop:
		return Stop, err
	}
	return Reopen, err // could not find out
}

// upkeep is the state of maintain.
type upkeep struct {
	fails    int
	retry    time.Time // no checkpoint before
	advanced time.Time
	checked  time.Time
	mended   bool // the namespace was built again because of a checkpoint
	trunc    checkpoint.Truncator
}

// maintain makes checkpoints and looks after the database, never in the way of
// anything else.
func (d *Drive) maintain() {
	now := time.Now()
	// The first Check comes with the first checkpoint, and nsdb does one by itself
	// after a stop that was not clean.
	u := &upkeep{advanced: now, checked: now, trunc: checkpoint.Truncator{
		Store: checkpoint.Store{Backend: d.cfg.Backend, Space: d.cfg.Space},
		// It only plans. Package collector has the one that deletes.
	}}
	t := time.NewTicker(d.cfg.Upkeep)
	defer t.Stop()
	for {
		select {
		case <-t.C:
		case w := <-d.wanted:
			w.done <- d.demanded(w.e, u)
			continue
		case <-d.ctx.Done():
			return
		}
		if e := d.current(); e != nil {
			if e.caught.Load() {
				d.tend(e, u)
			}
			d.release(e)
		}
	}
}

// current returns the engine if there is one, and does not count as use.
func (d *Drive) current() *engine {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.eng != nil {
		d.eng.refs++
	}
	return d.eng
}

// over reports whether at is longer ago than x by the wall clock, which goes on
// while the machine sleeps.
func over(at time.Time, x time.Duration) bool {
	since := time.Now().Round(0).Sub(at.Round(0))
	return since >= x || since < -x
}

func (d *Drive) tend(e *engine, u *upkeep) {
	st, ok := e.ns.(checkpointer)
	if !ok {
		return
	}
	if over(u.advanced, advanceEvery) {
		u.advanced = time.Now()
		if _, err := st.Advance(e.ctx); notOurs(err) {
			d.setHalt(err)
			return
		} else if err != nil {
			d.cfg.Logger.Warn("drive: look for a newer checkpoint", "err", err)
		}
	}
	if db, ok := e.db.(*nsdb.DB); ok && over(u.checked, checkEvery) {
		u.checked = time.Now()
		err := db.Check(e.ctx)
		if e.ctx.Err() == nil {
			d.noteCheck(err)
		}
		if Classify(err) == Rebuild {
			d.repair(e, err)
			return
		}
	}
	d.mu.Lock()
	no := d.noCheckpoints != nil || d.halt != nil
	d.mu.Unlock()
	if no || time.Now().Before(u.retry) && !over(u.retry, lastRetry) {
		return
	}
	made, err := d.checkpoint(e, st, u)
	d.checkpointed(e, st, u, made, err)
}

// Checkpoint makes a checkpoint if there were changes since the last one. If that is
// younger than least, it makes none and returns how long it is until then.
func (d *Drive) Checkpoint(ctx context.Context, least time.Duration) (wait time.Duration, err error) {
	e, err := d.acquire(ctx)
	if err != nil {
		return 0, err
	}
	defer d.release(e)
	ctx, done := e.within(ctx)
	defer done()
	if err := d.follow(ctx, e); err != nil { // others may have deleted something
		return 0, err
	}
	st, ok := e.ns.(checkpointer)
	if !ok {
		return 0, errNoCheckpointer
	}
	s := st.Status()
	if s.Position <= s.Checkpoint {
		return 0, nil
	}
	// One from the future says that a clock is wrong.
	if age := time.Since(s.CheckpointAt); s.Checkpoint > 0 && age >= 0 && age < least {
		return least - age, nil
	}
	return 0, d.checkpointNow(ctx, e)
}

// wanted asks maintain for a checkpoint.
type wanted struct {
	e    *engine
	done chan error // has room for the answer
}

// checkpointNow makes a checkpoint, whatever the policy says, unless there is nothing new.
// Another machine may do it instead. The caller holds e. It waits for maintain, as nobody
// else makes checkpoints.
func (d *Drive) checkpointNow(ctx context.Context, e *engine) error {
	w := wanted{e, make(chan error, 1)}
	select {
	case d.wanted <- w:
	case <-ctx.Done():
		return ctx.Err()
	case <-e.ctx.Done():
		return e.ctx.Err()
	}
	select {
	case err := <-w.done:
		return err
	case <-ctx.Done():
		return ctx.Err()
	case <-e.ctx.Done():
		return e.ctx.Err()
	}
}

var errNoCheckpointer = errors.New("drive: this namespace makes no checkpoints")

// demanded is the part of maintain in checkpointNow.
func (d *Drive) demanded(e *engine, u *upkeep) error {
	cur := d.current() // who holds e may have let go of it since, so nothing of e before this
	if cur != nil {
		defer d.release(cur)
	}
	if cur != e || !e.caught.Load() {
		return ErrRepairing
	}
	st, ok := e.ns.(checkpointer)
	if !ok {
		return errNoCheckpointer
	}
	d.mu.Lock()
	no := d.halt // the greater trouble
	if no == nil {
		no = d.noCheckpoints
	}
	d.mu.Unlock()
	if no != nil {
		return no
	}
	ctx, cancel := context.WithTimeout(e.ctx, checkpointLimit)
	defer cancel()
	u.advanced = time.Now()
	_, err := st.Advance(ctx)
	if err == nil {
		err = d.makeCheckpoint(ctx, e, st, u)
	}
	d.checkpointed(e, st, u, err == nil, err)
	return err
}

// checkpointed notes what came of a checkpoint, and does something about it.
func (d *Drive) checkpointed(e *engine, st checkpointer, u *upkeep, made bool, err error) {
	switch {
	case e.ctx.Err() != nil:
	case err == nil:
		if made {
			u.fails, u.retry, u.checked = 0, time.Time{}, time.Now()
		}
	case isNewer(err): // ROOT, or the checkpoint it names
		d.setHalt(err)
	default:
		if checkpoint.Recovery(err) == checkpoint.Rebuild {
			act, jerr := d.judge(e.ctx, err)
			if act == Stop {
				d.setHalt(jerr)
				return
			}
			if act != Rebuild { // too early to tell
				err = jerr
			}
		}
		act, err := st.Examine(e.ctx, err)
		if act == checkpoint.Rebuild && !u.mended {
			u.mended = true
			d.repair(e, err)
			return
		}
		if act == checkpoint.Retry || act == checkpoint.Reload {
			u.retry = time.Now().Add(min(firstRetry<<min(u.fails, 10), lastRetry))
			u.fails++
			d.cfg.Logger.Warn("drive: no checkpoint", "err", err, "again", time.Until(u.retry).Round(time.Second))
			return
		}
		// Changes stay possible: they are safe in the log, which this machine does
		// not cut without a checkpoint. If the log is at fault for a mount as well, ask
		// finds out.
		d.mu.Lock()
		d.noCheckpoints = err
		d.mu.Unlock()
		d.cfg.Logger.Error("drive: no more checkpoints until the next mount", "err", err)
		if act == checkpoint.Rebuild { // Examine has condemned it
			d.repair(e, err)
		}
	}
}

// checkpoint makes one if it is due.
func (d *Drive) checkpoint(e *engine, st checkpointer, u *upkeep) (bool, error) {
	mine := func() bool {
		w := e.writer.Load()
		return w != nil && *w == st.Status().LastWriter
	}
	due, wait := d.cfg.Policy.Due(st.Status(), time.Now(), mine())
	if !due {
		return false, nil
	}
	if wait > 0 { // the machine that wrote last goes first
		select {
		case <-time.After(wait):
		case <-e.ctx.Done():
			return false, e.ctx.Err()
		}
	}
	ctx, cancel := context.WithTimeout(e.ctx, checkpointLimit)
	defer cancel()
	u.advanced = time.Now()
	if _, err := st.Advance(ctx); err != nil {
		return false, err
	}
	if due, _ := d.cfg.Policy.Due(st.Status(), time.Now(), true); !due {
		return true, nil // somebody else has made one
	}
	return true, d.makeCheckpoint(ctx, e, st, u)
}

// makeCheckpoint makes one if there is anything new. It counts as made if another machine
// was faster.
func (d *Drive) makeCheckpoint(ctx context.Context, e *engine, st checkpointer, u *upkeep) error {
	start := time.Now()
	stats, err := st.Checkpoint(ctx, e.commit)
	if errors.Is(err, nsdb.ErrDamaged) {
		d.noteCheck(err)
	}
	if errors.Is(err, checkpoint.ErrSuperseded) || errors.Is(err, checkpoint.ErrNothingNew) {
		return nil
	}
	if err != nil {
		return err
	}
	if !e.checked { // the first one of a State begins with a full check
		e.checked = true
		d.noteCheck(nil)
	}
	d.cfg.Logger.Info("drive: checkpoint", "segment", stats.Position.Seq, "bytes", stats.Bytes, "took", time.Since(start).Round(time.Millisecond))
	if _, plan, err := u.trunc.Plan(ctx); err != nil {
		d.cfg.Logger.Debug("drive: plan what to delete from the log", "err", err)
	} else {
		d.cfg.Logger.Debug("drive: could be deleted from the log", "below", plan.DeleteBelow, "floor", plan.RaiseTo)
	}
	return nil
}

func (d *Drive) noteCheck(err error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.checked = Checked{time.Now(), err}
}

// commit commits for a checkpoint. Each engine has a stream of its own for that: if
// it ends in between nothing is sent again, so nothing has to be remembered. Only
// maintain calls it.
func (e *engine) commit(ctx context.Context, ops []metalog.Op) error {
	if e.stream.IsZero() {
		e.stream = metalog.NewID()
	}
	e.next++
	_, err := e.log.Commit(ctx, metalog.Request{ID: metalog.TxnID{Stream: e.stream, N: e.next}, Ops: ops})
	e.log.Settled(e.stream, e.next+1)
	if err != nil {
		return fmt.Errorf("commit for a checkpoint: %w", err)
	}
	return nil
}
