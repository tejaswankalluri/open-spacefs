package drive

import (
	"context"
	"sync"

	"github.com/tejaswankalluri/open-spacefs/internal/metalog"
	"github.com/tejaswankalluri/open-spacefs/internal/nsdb"
	"github.com/tejaswankalluri/open-spacefs/internal/pack"
	"github.com/tejaswankalluri/open-spacefs/internal/store"
)

// Namespace is the local copy of the committed namespace, such as an *nsdb.DB. If
// it holds only a part, it implements metalog.Loader too. Its own methods may load
// what they need; only a View answers with ErrNotLoaded.
type Namespace interface {
	metalog.State
	Lookup(ctx context.Context, dir uint64, name string) (nsdb.Entry, error)
	Stat(ctx context.Context, ino uint64) (nsdb.Entry, error)
	Inode(ctx context.Context, ino uint64) (*metalog.Inode, error)
	ReadDir(ctx context.Context, dir uint64, after string, limit int) ([]nsdb.Entry, error)
	FindChunks(ctx context.Context, hashes []pack.Hash) (map[pack.Hash]pack.Ref, error)
	AddChunks(ctx context.Context, refs []pack.Ref) error
	Position(ctx context.Context) (metalog.Position, error)
	Condemn(reason error) error
	Close() error
}

// Reloader is what a Namespace implements if it can load a checkpoint in the place
// of all it holds, for metalog.ErrNeedCheckpoint.
type Reloader interface {
	Reload(ctx context.Context) error
}

// watched is the State the log gets. It tells the Drive about each segment.
type watched struct {
	Namespace
	d *Drive
	e *engine
}

func (w *watched) Apply(ctx context.Context, s *metalog.Segment) error {
	w.d.versions(s)
	err := w.Namespace.Apply(ctx, s)
	if err == nil {
		if w.d.applied(s) {
			w.e.writer.Store(&s.Writer)
		}
	}
	return err
}

type watchedLoader struct {
	*watched
	metalog.Loader
}

func (d *Drive) watch(ns Namespace, e *engine) metalog.State {
	w := &watched{Namespace: ns, d: d, e: e}
	if l, ok := ns.(metalog.Loader); ok {
		return &watchedLoader{w, l}
	}
	return w
}

// applied notes what a segment changed that did not come from here. The outcome of
// our own changes is what we show already; if not, there is an event. It reports
// whether the segment is ours.
func (d *Drive) applied(s *metalog.Segment) (mine bool) {
	var c changes
	for _, t := range s.Txns {
		d.mu.Lock()
		own := d.streams[t.ID.Stream]
		d.mu.Unlock()
		if own {
			mine = true
			continue
		}
		for _, r := range t.Records {
			switch r := r.(type) {
			case *metalog.CreateRecord:
				c.place(metalog.Place{Parent: r.Inode.Parent, Name: r.Inode.Name})
			case *metalog.WriteRecord:
				c.inode(r.Ino, true)
				c.inode(r.At.Parent, true) // a cached listing has attributes
			case *metalog.AttrRecord:
				c.inode(r.Ino, false)
				c.inode(r.At.Parent, true)
			case *metalog.RenameRecord:
				c.place(r.At)
				c.place(metalog.Place{Parent: r.Parent, Name: r.Name})
				c.inode(r.Ino, false)
				if r.Replaced != 0 {
					c.inode(r.Replaced, true)
				}
			case *metalog.RemoveRecord:
				c.place(r.At)
				c.inode(r.Ino, true)
			case *metalog.RelocateRecord:
				c.moved = append(c.moved, r.Ino)
			}
		}
	}
	d.changed(&c)
	return mine
}

// versions tells open files which versions of ours and of others are about to come into
// the namespace. It must be known before anybody can read them.
func (d *Drive) versions(s *metalog.Segment) {
	d.mu.Lock()
	if d.landing != nil {
		defer d.landing()
	}
	defer d.mu.Unlock()
	if s.Seq <= d.followed {
		return
	}
	d.skippedLocked(s.Seq - 1)
	d.followed = s.Seq
	for _, t := range s.Txns {
		own := d.streams[t.ID.Stream]
		for _, r := range t.Records {
			var ino uint64
			var v version
			switch r := r.(type) {
			case *metalog.CreateRecord:
				ino, v = r.Inode.Ino, version{r.Inode.Ver, r.Inode.Content}
			case *metalog.WriteRecord:
				ino, v = r.Ino, version{r.Ver, r.Content}
			default:
				continue
			}
			f := d.fileOf(ino)
			if c, ok := r.(*metalog.CreateRecord); ok && own && c.Inode.Origin != 0 { // a conflict copy
				d.moved[c.Inode.Origin] = landing{v, ino}
				if f == nil {
					if f = d.fileOf(c.Inode.Origin); f != nil {
						d.copies[ino] = f
					}
				}
			} else if own {
				for i, m := range d.moved {
					if m.ino == ino {
						d.moved[i] = landing{v, ino}
					}
				}
			}
			if f == nil {
			} else if own {
				f.own.Store(&landing{v, ino})
			} else {
				f.theirs.Add(1)
			}
		}
	}
}

// fileOf returns the open file that has this number, or will have it once the
// outcome of its last change is known. d.mu is held.
func (d *Drive) fileOf(ino uint64) *file {
	if n := d.inos[ino]; n != nil && n.file != nil {
		return n.file
	}
	return d.copies[ino]
}

// skipped notes that the namespace is at segment seq, not by Apply but because of a
// checkpoint. What was between is not known.
func (d *Drive) skipped(seq uint64) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.skippedLocked(seq)
}

func (d *Drive) skippedLocked(seq uint64) {
	if seq <= d.followed {
		return
	}
	d.followed = seq
	d.jumps++
	for i := range d.dirty {
		d.moved[i] = landing{}
	}
	d.blur = d.blur || d.unsure
	for _, n := range d.ids {
		if n.file != nil {
			n.file.own.Store(nil) // there may be a newer one
			n.file.theirs.Add(1)
		}
	}
}

// changes are inodes and places by their numbers in the log.
type changes struct {
	places []metalog.Place
	inos   []inoChange
	moved  []uint64 // the same content is elsewhere
}

type inoChange struct {
	ino  uint64
	data bool // also the content, or for a folder the list of names
}

func (c *changes) place(p metalog.Place)       { c.places = append(c.places, p) }
func (c *changes) inode(ino uint64, data bool) { c.inos = append(c.inos, inoChange{ino, data}) }

// ownLog is the log that ingest gets. While there is none, because the network was
// down at the start, Submit waits.
type ownLog struct {
	d     *Drive
	mu    sync.Mutex
	log   submitter
	ready chan struct{}
	end   chan struct{}         // closed by close
	owed  map[metalog.ID]uint64 // for Settled, until there is a log
}

type submitter interface {
	Submit(metalog.Request) *metalog.Ticket
	Settled(stream metalog.ID, n uint64)
	CatchUp(ctx context.Context) error
	NewIno() uint64
}

func newOwnLog(d *Drive) *ownLog {
	return &ownLog{d: d, ready: make(chan struct{}), end: make(chan struct{}), owed: map[metalog.ID]uint64{}}
}

// set gives it the log. Only the first one counts.
func (o *ownLog) set(l submitter) {
	o.mu.Lock()
	defer o.mu.Unlock()
	if o.log != nil {
		return
	}
	for s, n := range o.owed {
		l.Settled(s, n)
	}
	o.log = l
	close(o.ready)
}

// close lets everybody go who waits in Submit. What they have gets no outcome.
func (o *ownLog) close() { close(o.end) }

func (o *ownLog) Submit(r metalog.Request) *metalog.Ticket {
	if !o.wait(o.ready) || !o.wait(o.d.flowing()) {
		return closedLog().Submit(r)
	}
	o.d.mu.Lock()
	o.d.streams[r.ID.Stream] = true
	o.d.mu.Unlock()
	return o.log.Submit(r)
}

// NewIno gives a number for something new. Without a log nobody can say whether it is
// free. If it is not, the log refuses the creation, and ingest takes another one.
func (o *ownLog) NewIno() uint64 {
	o.mu.Lock()
	defer o.mu.Unlock()
	if o.log == nil {
		return metalog.NewIno()
	}
	return o.log.NewIno()
}

func (o *ownLog) Settled(stream metalog.ID, n uint64) {
	o.mu.Lock()
	defer o.mu.Unlock()
	if o.log == nil {
		o.owed[stream] = max(n, o.owed[stream])
		return
	}
	o.log.Settled(stream, n)
}

// CatchUp waits until there is a log, as only the right one can say what is known.
func (o *ownLog) CatchUp(ctx context.Context) error {
	select {
	case <-o.ready:
		return o.log.CatchUp(ctx)
	case <-o.end:
		return metalog.ErrClosed
	case <-ctx.Done():
		return ctx.Err()
	}
}

// wait waits for c, and returns false if the ownLog was closed before.
func (o *ownLog) wait(c <-chan struct{}) bool {
	select {
	case <-c:
		return true
	default:
	}
	select {
	case <-c:
		return true
	case <-o.end:
		return false
	}
}

// flowing returns a channel that is closed once the store may be written to.
func (d *Drive) flowing() <-chan struct{} {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.flow
}

// closedLog returns a log that answers every Submit with metalog.ErrClosed, which
// is no outcome. Only a real one can make tickets. It is all in memory, so an error
// is a mistake in this program.
var closedLog = sync.OnceValue(func() *metalog.Log {
	ctx, b := context.Background(), store.NewMemory()
	if _, err := metalog.CreateRoot(ctx, b, "none"); err != nil {
		panic(err)
	}
	l, err := metalog.Open(ctx, metalog.Config{Backend: b, Space: "none", State: metalog.NewMemState()})
	if err == nil {
		err = l.Close(ctx)
	}
	if err != nil {
		panic(err)
	}
	return l
})
