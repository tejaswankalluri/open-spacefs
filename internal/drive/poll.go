package drive

import (
	"context"
	"errors"
	"time"

	"github.com/tejaswankalluri/open-spacefs/internal/ingest"
	"github.com/tejaswankalluri/open-spacefs/internal/metalog"
	"github.com/tejaswankalluri/open-spacefs/internal/nsdb"
	"github.com/tejaswankalluri/open-spacefs/internal/pack"
	"github.com/tejaswankalluri/open-spacefs/internal/readpath"
)

const (
	// useWindow is how long after a call the drive counts as used, longUse after
	// which time of that it is polled less often.
	useWindow = time.Minute
	longUse   = 3 * time.Hour
	// maxPollWait is the longest pause after errors.
	maxPollWait = 3 * time.Minute
	// attachWait is how long the namespace may take to get its checkpoint once the
	// store answers again, and maxAttach the longest pause between attempts.
	attachWait = 2 * time.Minute
	maxAttach  = 10 * time.Minute
)

// poll follows the rule in the package doc of metalog.
func (d *Drive) poll() {
	last, since := time.Now(), time.Now()
	fails := 0
	for {
		used := time.Since(time.Unix(0, d.lastUse.Load())) < useWindow
		every := d.cfg.Poll
		if !used {
			every, since = d.cfg.PollIdle, time.Now()
		} else if time.Since(since) > longUse {
			every = 5 * d.cfg.Poll / 2
		}
		every = max(every, min(every<<min(fails, 10), maxPollWait))
		// Timers stand still while the machine sleeps, so do not trust a long one.
		// Round removes the clock that does the same.
		wait := every - time.Now().Round(0).Sub(last.Round(0))
		woken := false
		if wait > 0 {
			t := time.NewTimer(min(wait, 5*time.Second))
			select {
			case <-t.C:
			case <-d.wake:
				woken = true
			case <-d.ctx.Done():
				t.Stop()
				return
			}
			t.Stop()
			if !woken {
				continue
			}
		}
		if woken && time.Since(last) < d.cfg.Poll/2 {
			continue
		}
		last = time.Now()
		if d.ask() == nil {
			fails = 0
		} else {
			fails++
		}
		if d.ctx.Err() != nil {
			return
		}
	}
}

// askLimit is for what ask wants from the store, without Config.Admit.
const askLimit = 90 * time.Second

// ask looks for new segments and whether the engine is all right.
func (d *Drive) ask() error {
	e := d.current()
	if e == nil {
		return nil
	}
	defer d.release(e)

	ctx, cancel := context.WithTimeout(e.ctx, askLimit)
	defer cancel()
	if e.bare != nil {
		return d.attach(ctx, e)
	}
	d.mu.Lock()
	why, stuck := d.halt, d.stuck
	d.mu.Unlock()
	if stuck {
		return why
	}
	if held(why) {
		// The log looks at ROOT only from time to time, so its word is not enough.
		if err := d.checkRoot(ctx); err != nil {
			if Classify(err) == Stop {
				d.setHalt(err)
			}
			return err
		}
	}
	err := d.connect(e.ctx, e, askLimit)
	if err == nil && held(why) {
		d.setHalt(nil)
		e.ing.Resume()
		return nil
	}
	if err == nil {
		if err = e.ing.Stats().Stopped; err != nil && Classify(err) != Reopen && Classify(err) != Rebuild {
			d.setHalt(err)
			e.ing.Resume() // the reason may have gone
			return err
		}
	}
	jctx, done := context.WithTimeout(e.ctx, askLimit) // Admit may have used up ctx
	defer done()
	act, err := d.judge(jctx, err)
	if _, ok := e.ns.(Reloader); ok && act == Reload {
		act = Reopen // which loads the checkpoint
	}
	switch act {
	case Answer:
		d.setHalt(nil)
	case Reopen, Rebuild:
		d.repair(e, err)
	case Stop, Reload:
		d.setHalt(err)
	default:
		d.cfg.Logger.Debug("drive: ask for changes", "err", err)
	}
	return err
}

// attach has the engine opened again with a whole namespace if the store answers.
func (d *Drive) attach(ctx context.Context, e *engine) error {
	d.mu.Lock()
	early := time.Now().Before(d.attachAt)
	d.mu.Unlock()
	if early {
		return e.bare
	}
	if err := d.checkRoot(ctx); err != nil {
		if Classify(err) == Stop {
			d.setHalt(err)
		}
		return err
	}
	d.mu.Lock()
	d.attached++
	d.attachAt = time.Now().Add(min(d.cfg.Poll<<min(d.attached, 20), maxAttach))
	d.mu.Unlock()
	d.repair(e, errAttach)
	return errAttach
}

// locator lets the read path find chunks that were moved.
type locator struct{ d *Drive }

// acquire also works while Close waits for the last uploads, which read chunks too.
func (l locator) acquire(ctx context.Context) (*engine, error) {
	l.d.mu.Lock()
	if e := l.d.last; e != nil {
		e.refs++
		l.d.mu.Unlock()
		return e, nil
	}
	l.d.mu.Unlock()
	return l.d.acquire(ctx)
}

func (l locator) Resolve(ctx context.Context, refs []pack.Ref) error {
	e, err := l.acquire(ctx)
	if err != nil {
		return err
	}
	defer l.d.release(e)
	return readpath.LogLocator(e.ns, nil).Resolve(ctx, refs)
}

func (l locator) CatchUp(ctx context.Context) error {
	e, err := l.acquire(ctx)
	if err != nil {
		return err
	}
	defer l.d.release(e)
	ctx, done := e.within(ctx)
	defer done()
	return l.d.follow(ctx, e)
}

// chunkReader reads committed chunks for ingest.
type chunkReader struct{ f *readpath.Fetcher }

func (r chunkReader) ReadChunk(ctx context.Context, c metalog.Chunk) ([]byte, error) {
	f, err := r.f.Open(metalog.NewContent(c))
	if err != nil {
		return nil, err
	}
	defer f.Close()
	b := make([]byte, c.Len)
	if n, err := f.ReadAt(ctx, b, 0); n < len(b) {
		return nil, err
	}
	return b, nil
}

// event is ingest.Config.OnEvent. It runs in the upload and holds no locks there.
func (d *Drive) event(ev ingest.Event) {
	if ev.Kind == ingest.Conflict || ev.Kind == ingest.Refused {
		d.touchIno(ev.Ino, ev.NewIno)
		d.touchPlace(metalog.Place{Parent: ev.Parent, Name: ev.Name}, ev.NewIno)
		d.changed(d.around(ev.Ino, ev.NewIno))
	}
	if ev.Kind == ingest.Conflict && ev.NewIno != 0 {
		d.mu.Lock()
		if m, ok := d.moved[ev.Ino]; ok && (m.ino == 0 || m.ino == ev.NewIno) {
			delete(d.moved, ev.Ino)
		}
		d.mu.Unlock()
	}
	if ev.Kind == ingest.Parked {
		d.mu.Lock()
		if len(d.parked) < maxParked {
			d.parked[parkedKey{ev.Ino, ev.Name, ev.Op}] = ev
		}
		d.mu.Unlock()
	}
	kick(d.keep)
	if d.cfg.OnEvent != nil {
		d.cfg.OnEvent(ev)
	}
}

// around returns these inodes and all places that touched changes had put them.
func (d *Drive) around(inos ...uint64) *changes {
	var c changes
	d.mu.Lock()
	defer d.mu.Unlock()
	for _, i := range inos {
		c.inode(i, true)
		if n := d.inos[i]; n != nil && n.place.Name != "" {
			c.place(n.place)
		}
	}
	for p, t := range d.places {
		for _, i := range t.inos {
			for _, j := range inos {
				if i == j {
					c.place(p)
				}
			}
		}
	}
	return &c
}

// keeper follows what became of changes.
func (d *Drive) keeper() {
	const least = 250 * time.Millisecond
	for {
		d.mu.Lock()
		busy := len(d.dirty) > 0 || len(d.places) > 0 || d.unsure
		d.mu.Unlock()
		if !busy {
			select {
			case <-d.keep:
			case <-d.ctx.Done():
				return
			}
		}
		start := time.Now()
		if e := d.current(); e != nil {
			ctx, cancel := context.WithTimeout(e.ctx, 30*time.Second)
			d.settle(ctx, e)
			cancel()
			d.release(e)
		}
		// So that looking through many changes takes little of the time.
		t := time.NewTimer(max(least, 20*time.Since(start)))
		select {
		case <-t.C:
		case <-d.ctx.Done():
			t.Stop()
			return
		}
	}
}

// settle looks which touched inodes and places are in the log now. It may ask the
// store for what the namespace lacks.
func (d *Drive) settle(ctx context.Context, e *engine) {
	if e.ing.Stats().Pending == 0 {
		d.mu.Lock()
		d.unsure, d.blur = false, false
		d.mu.Unlock()
	}
	type item struct{ ino, gen uint64 }
	var inos []item
	d.mu.Lock()
	for i, g := range d.dirty {
		inos = append(inos, item{i, g})
	}
	d.mu.Unlock()
	for _, i := range inos {
		done := false
		_ = e.load(ctx, func() (err error) { done, err = d.settled(ctx, e, i.ino); return err })
		if ctx.Err() != nil {
			return
		}
		if !done {
			continue
		}
		d.mu.Lock()
		if d.dirty[i.ino] == i.gen {
			delete(d.dirty, i.ino)
			delete(d.moved, i.ino)
		}
		d.mu.Unlock()
	}

	type spot struct {
		name string
		gen  uint64
	}
	dirs := map[uint64][]spot{}
	d.mu.Lock()
next:
	for p, t := range d.places {
		for _, i := range t.inos {
			if d.dirty[i] != 0 {
				continue next
			}
		}
		dirs[p.Parent] = append(dirs[p.Parent], spot{p.Name, t.gen})
	}
	d.mu.Unlock()
	for dir, spots := range dirs {
		over := e.ing.Overlay(dir)
		d.mu.Lock()
		for _, s := range spots {
			p := metalog.Place{Parent: dir, Name: s.name}
			if _, ok := over[s.name]; !ok && d.places[p] != nil && d.places[p].gen == s.gen {
				delete(d.places, p)
			}
		}
		d.mu.Unlock()
	}
}

// settled reports whether the namespace says the same about ino as ingest does. It
// takes over a new number.
func (d *Drive) settled(ctx context.Context, e *engine, ino uint64) (bool, error) {
	d.mu.Lock()
	n := d.inos[ino]
	var f *file
	if n != nil {
		f = n.file
	}
	d.mu.Unlock()
	if f != nil {
		if ok, err := d.letGo(ctx, e, f); !ok {
			return false, err
		}
	}
	s, err := e.ing.Stat(ctx, ino)
	switch {
	case isGone(err):
		_, err := e.db.Stat(ctx, ino)
		return isGone(err), err // else the removal is pending
	case err != nil || s.Pending:
		return false, err
	}
	to, err := d.canon(ctx, e, &s)
	if err != nil {
		return false, err
	}
	if n != nil && to != ino {
		d.renumber(n, to)
	}
	return true, nil
}

// canon returns the number in the log of something that ingest has nothing pending
// for. Ingest goes on using the number it gave out first. The error is that the
// namespace cannot tell, as it is not loaded.
func (d *Drive) canon(ctx context.Context, e *engine, s *ingest.Stat) (uint64, error) {
	for depth := 0; depth < 100; depth++ {
		if _, err := e.db.Stat(ctx, s.Ino); !isGone(err) {
			return s.Ino, err
		}
		x, err := e.db.Lookup(ctx, s.Parent, s.Name)
		if err == nil {
			o, err := e.ing.Stat(ctx, x.Ino)
			if err == nil && o.Ino == s.Ino {
				return x.Ino, nil
			}
			if isGone(err) {
				err = nil
			}
			return s.Ino, err
		}
		if !isGone(err) && !errors.Is(err, nsdb.ErrNotDir) {
			return s.Ino, err
		}
		// Is it the folder that has another number?
		p, err := e.ing.Stat(ctx, s.Parent)
		if isGone(err) {
			return s.Ino, nil
		} else if err != nil {
			return s.Ino, err
		}
		to, err := d.canon(ctx, e, &p)
		if err != nil || to == s.Parent {
			return s.Ino, err
		}
		s = &ingest.Stat{Ino: s.Ino, Parent: to, Name: s.Name}
	}
	return s.Ino, nil
}

// renumber moves n to another number in the log, and tells the caller.
func (d *Drive) renumber(n *node, to uint64) {
	d.mu.Lock()
	from := n.ino
	d.mu.Unlock()
	if from == to {
		return
	}
	c := d.around(from)
	d.mu.Lock()
	d.move(n, to)
	if n.typ == metalog.TypeDir {
		for p, t := range d.places {
			if p.Parent == from {
				delete(d.places, p)
				d.places[metalog.Place{Parent: to, Name: p.Name}] = t
			}
		}
		for _, x := range d.ids {
			if x.place.Parent == from {
				x.place.Parent = to
			}
		}
	}
	d.mu.Unlock()
	c.inode(to, true)
	d.changed(c)
}
