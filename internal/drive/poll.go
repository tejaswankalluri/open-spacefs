package drive

import (
	"context"
	"slices"
	"time"

	"github.com/tejaswankalluri/open-spacefs/internal/ingest"
	"github.com/tejaswankalluri/open-spacefs/internal/metalog"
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

func (l locator) Deleted(ctx context.Context, id pack.ID) (bool, error) {
	e, err := l.acquire(ctx)
	if err != nil {
		return false, err
	}
	defer l.d.release(e)
	return readpath.LogLocator(e.ns, nil).Deleted(ctx, id)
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
	kick(d.keep)
	if ev.Kind == ingest.Conflict && ev.Op == "create" && d.asked(ev) {
		// It is where it should be. Only it has another number, which for a file means that
		// the state folder was copied at some time, or its folder has one.
		d.cfg.Logger.Debug("drive: something new is under another number in the log", "ino", ev.Ino, "now", ev.NewIno, "folder", ev.Parent)
		return
	}
	if d.cfg.OnEvent != nil {
		d.cfg.OnEvent(ev)
	}
}

// asked reports whether the inode of ev was to be where it is now.
func (d *Drive) asked(ev ingest.Event) bool {
	at := metalog.Place{Parent: ev.Parent, Name: ev.Name}
	var from []uint64 // folders in which it was made under that name
	d.mu.Lock()
	for _, i := range []uint64{ev.Ino, ev.NewIno} {
		ps := slices.Clone(d.places.of[i])
		d.each(i, func(n *node) { ps = append(ps, n.place) })
		if slices.Contains(ps, at) {
			d.mu.Unlock()
			return true
		}
		for _, p := range ps {
			if p.Name == ev.Name && !slices.Contains(from, p.Parent) {
				from = append(from, p.Parent)
			}
		}
	}
	d.mu.Unlock()
	// The folder may have got another number, or have become one with that of another
	// machine, of which onNumber tells only after that.
	e := d.current()
	if e == nil {
		return false
	}
	defer d.release(e)
	for _, dir := range from {
		if s, err := e.ing.Stat(d.numbered(e.ctx, e), dir); err == nil && s.LogIno == ev.Parent {
			return true
		}
	}
	return false
}

// around returns these inodes and all places that touched changes had put them.
func (d *Drive) around(inos ...uint64) *changes {
	var c changes
	d.mu.Lock()
	defer d.mu.Unlock()
	for _, i := range inos {
		c.inode(i, true)
		d.each(i, func(n *node) {
			if n.place.Name != "" {
				c.place(n.place)
			}
		})
	}
	for _, i := range inos {
		for _, p := range d.places.of[i] {
			c.place(p)
		}
	}
	return &c
}

// keeper follows what became of changes.
func (d *Drive) keeper() {
	const least, most = 250 * time.Millisecond, 5 * time.Second
	for {
		d.mu.Lock()
		busy := len(d.dirty) > 0 || d.places.n > 0 || d.unsure || len(d.leftover) > 0
		d.mu.Unlock()
		if !busy {
			select {
			case <-d.keep:
			case <-d.ctx.Done():
				return
			}
		}
		start := time.Now()
		d.closeLeftover()
		if e := d.current(); e != nil {
			ctx, cancel := context.WithTimeout(e.ctx, 30*time.Second)
			d.settle(ctx, e)
			cancel()
			d.release(e)
		}
		// So that looking through many changes takes little of the time: 10,000 of them take
		// about 0.1 s. But a look can also be slow because the computer is busy, or because it
		// waits for the network. Meanwhile an open file that is uploaded does not show what
		// others save, and a write to it would become a conflict copy.
		t := time.NewTimer(min(max(least, 20*time.Since(start)), most))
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
		d.unsure = false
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
		_ = e.load(ctx, func(ctx context.Context) (err error) { done, err = d.settled(ctx, e, i.ino); return err })
		if ctx.Err() != nil {
			return
		}
		if !done {
			continue
		}
		if fn := d.settling.Swap(nil); fn != nil {
			(*fn)()
		}
		d.mu.Lock()
		if d.dirty[i.ino] == i.gen && d.busy[i.ino] == 0 {
			delete(d.dirty, i.ino)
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
	for p, t := range d.places.all() {
		for _, i := range t.inos {
			if d.dirty[i] != 0 {
				continue next
			}
		}
		gen, _ := t.at()
		dirs[p.Parent] = append(dirs[p.Parent], spot{p.Name, gen})
	}
	d.mu.Unlock()
	for dir, spots := range dirs {
		over := e.ing.Overlay(dir)
		d.mu.Lock()
		for _, s := range spots {
			p := metalog.Place{Parent: dir, Name: s.name}
			if _, ok := over[s.name]; ok {
				continue
			}
			if t := d.places.get(p); t != nil {
				if gen, busy := t.at(); gen == s.gen && !busy {
					d.places.remove(p)
				}
			}
		}
		d.mu.Unlock()
	}
}

// settled reports whether the namespace says the same about ino as ingest does. It
// takes over a new number.
func (d *Drive) settled(ctx context.Context, e *engine, ino uint64) (bool, error) {
	d.mu.Lock()
	var fs []*file
	d.each(ino, func(n *node) {
		if n.file != nil {
			fs = append(fs, n.file)
		}
	})
	d.mu.Unlock()
	for _, f := range fs {
		if ok, err := d.letGo(ctx, e, f); !ok {
			return false, err
		}
	}
	s, err := e.ing.Stat(ctx, ino)
	switch {
	case isGone(err):
		_, err := names{d, e.db}.Stat(ctx, ino)
		return isGone(err), err // else the removal is pending
	case err != nil || s.Pending:
		return false, err
	}
	return s.Ino == s.LogIno, nil // else onNumber comes soon
}

// renumber moves n to another number, and tells the caller.
func (d *Drive) renumber(n *node, to uint64) {
	d.mu.Lock()
	from := n.ino
	d.mu.Unlock()
	if from == to {
		return
	}
	c := d.around(from)
	d.mu.Lock()
	out := d.move(n, to)
	if n.typ == metalog.TypeDir {
		d.newParent(from, to)
	}
	d.mu.Unlock()
	d.tell(out)
	c.inode(to, true)
	d.changed(c)
}

// newParent moves what is known of the entries of a folder. d.mu is held.
func (d *Drive) newParent(from, to uint64) {
	d.places.moved(from, to)
	if t, ok := d.times[from]; ok { // the old number may be a folder of somebody else
		d.times[to] = max(t, d.times[to])
		delete(d.times, from)
	}
	var in []*node
	for n := range d.under[from] {
		in = append(in, n)
	}
	for _, n := range in {
		d.put(n, metalog.Place{Parent: to, Name: n.place.Name})
	}
}
