package drive

import (
	"context"
	"slices"
	"sync/atomic"
	"time"

	"github.com/tejaswankalluri/open-spacefs/internal/metalog"
)

// RootID is the ID of the top folder.
const RootID = metalog.RootIno

// node is an inode that the caller knows, because it holds a reference or a Handle.
// All fields are guarded by Drive.mu, except those that never change.
type node struct {
	id  uint64
	typ metalog.FileType // never changes
	// ino is the number in the log. If the inode is not there yet it is the one
	// ingest gave out, which can still change, see Drive.settle.
	ino uint64
	// refs is how often the ID was given out.
	refs uint64
	// place is where it was seen last, by numbers in the log. The caller may have
	// that name cached.
	place metalog.Place
	file  *file // while there are handles
	// gone: the number no longer leads here, as the file was removed here.
	gone bool
	// retired: the ID was given up, see move. Every call with it fails.
	retired bool
	// heir is the node of the same file that is left then, see heir.
	heir *node
	// twin: there is another node for the same folder.
	twin bool
	// seq grows when somebody else changes the content or the names in it.
	seq uint64
	// told is the size that the caller was told last. It may not have taken that, or
	// not yet: olds are others that it was told since the last write.
	told  int64
	olds  []int64
	lists []*Listing // of this folder, that run now
}

// maxOlds bounds node.olds. The caller does not ignore as many answers in a row.
const maxOlds = 64

// tell notes that the caller is told a size. d.mu is held.
func (n *node) tell(size int64) {
	if size == n.told {
		return
	}
	if n.told >= 0 && !slices.Contains(n.olds, n.told) {
		if len(n.olds) == maxOlds {
			n.olds = slices.Delete(n.olds, 0, 1)
		}
		n.olds = append(n.olds, n.told)
	}
	n.told = size
}

// maybeEnd reports whether the caller may believe that the file ends at off. If nobody
// else changes the file, there is only one such place. d.mu is held.
func (n *node) maybeEnd(off int64) bool { return off == n.told || slices.Contains(n.olds, off) }

// wrote notes that the caller has written up to end. From then on it believes the
// file to be that long at least. If the write was an append, the next part of it is at
// end, whatever the caller is told meanwhile. d.mu is held.
func (n *node) wrote(end int64, appended bool) {
	was := n.olds
	n.told, n.olds = max(n.told, end), nil
	for _, o := range was {
		if o = max(o, end); o != n.told && !slices.Contains(n.olds, o) {
			n.olds = append(n.olds, o)
		}
	}
	if appended && !n.maybeEnd(end) {
		n.olds = append(n.olds, end)
	}
}

// know returns the node of an inode and makes one if needed. d.mu is held.
func (d *Drive) know(ino uint64, typ metalog.FileType, at metalog.Place) *node {
	n := d.inos[ino]
	if n != nil && n.typ != typ { // cannot be: a number is used once
		n.twin = true
		d.twins[ino] = append(d.twins[ino], n)
		n = nil
	}
	if n == nil {
		n = &node{id: ino, ino: ino, typ: typ, told: -1}
		for d.ids[n.id] != nil {
			n.id = metalog.NewIno()
		}
		d.ids[n.id], d.inos[ino] = n, n
	}
	d.put(n, at)
	return n
}

// drop forgets n if nobody knows it any more. d.mu is held.
func (d *Drive) drop(n *node) {
	if n.refs > 0 || n.file != nil || n.id == RootID {
		return
	}
	if d.ids[n.id] == n {
		delete(d.ids, n.id)
	}
	d.unlink(n)
	d.put(n, metalog.Place{})
}

// put notes where n is. d.mu is held.
func (d *Drive) put(n *node, at metalog.Place) {
	if was := n.place.Parent; was != at.Parent {
		if in := d.under[was]; in != nil {
			if delete(in, n); len(in) == 0 {
				delete(d.under, was)
			}
		}
		if at.Parent != 0 {
			if d.under[at.Parent] == nil {
				d.under[at.Parent] = map[*node]bool{}
			}
			d.under[at.Parent][n] = true
		}
	}
	n.place = at
}

// each calls fn for all nodes of an inode. That is one, or none, unless something got the
// number of something else that was known already. d.mu is held.
func (d *Drive) each(ino uint64, fn func(*node)) {
	if n := d.inos[ino]; n != nil {
		fn(n)
	}
	for _, n := range d.twins[ino] {
		fn(n)
	}
}

// unlink takes n away from its number. d.mu is held.
func (d *Drive) unlink(n *node) {
	t := slices.DeleteFunc(d.twins[n.ino], func(o *node) bool { return o == n })
	if d.inos[n.ino] == n {
		if delete(d.inos, n.ino); len(t) > 0 {
			d.inos[n.ino], t = t[0], t[1:]
		}
	}
	if len(t) > 0 {
		d.twins[n.ino] = t
	} else {
		delete(d.twins, n.ino)
	}
}

// Forget takes back count references to an ID.
func (d *Drive) Forget(id, count uint64) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if n := d.ids[id]; n != nil {
		n.refs -= min(count, n.refs)
		d.drop(n)
	}
}

func (d *Drive) node(id uint64) (*node, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if n := d.ids[id]; n != nil && !n.retired {
		return n, nil
	}
	return nil, ErrStale
}

// ino returns the number of n in the log.
func (d *Drive) ino(n *node) uint64 {
	d.mu.Lock()
	defer d.mu.Unlock()
	return n.ino
}

// number is ino for a call that is going to use it.
func (d *Drive) number(ctx context.Context, n *node) uint64 {
	ino := d.ino(n)
	d.hasRead(ctx, n)
	return ino
}

func (d *Drive) hasRead(ctx context.Context, n *node) {
	if fn := d.numberRead.Load(); fn != nil {
		(*fn)(ctx, n)
	}
}

// folder returns the number in the log of the folder id.
func (d *Drive) folder(ctx context.Context, id uint64) (uint64, error) {
	d.mu.Lock()
	n := d.ids[id]
	gone := n == nil || n.gone
	d.mu.Unlock()
	if gone {
		return 0, ErrStale
	}
	return d.number(ctx, n), nil
}

// touchIno notes that a change of these inodes begins.
func (d *Drive) touchIno(inos ...uint64) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.gen++
	for _, i := range inos {
		d.dirty[i] = d.gen
	}
}

// touchPlace notes that a change of a place begins, which involves these inodes.
func (d *Drive) touchPlace(p metalog.Place, inos ...uint64) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.mark(p, inos...)
}

// mark is touchPlace with d.mu held.
func (d *Drive) mark(p metalog.Place, inos ...uint64) *touch {
	d.gen++
	t := d.places.add(p, inos...)
	t.gen = d.gen
	d.each(p.Parent, func(n *node) {
		for _, l := range n.lists {
			l.note(p.Name)
		}
	})
	return t
}

// begin notes that a change begins, like touchIno and touchPlace. It may have to wait,
// for example because the write log is full. Until end is called nothing takes the marks
// away, though nothing may be pending yet. What was looked up before end does not count
// for that either.
func (d *Drive) begin(inos []uint64, places ...metalog.Place) (end func()) {
	d.touchIno(inos...)
	d.mu.Lock()
	defer d.mu.Unlock()
	var nodes []*node
	for _, i := range inos {
		d.busy[i]++
		if n := d.inos[i]; n != nil {
			nodes = append(nodes, n)
		}
	}
	var ts []*touch
	for _, p := range places {
		t := d.mark(p, inos...)
		t.busy++ // in one go, or the mark could be gone
		ts = append(ts, t)
	}
	return func() {
		d.mu.Lock()
		defer d.mu.Unlock()
		d.gen++
		for _, i := range inos {
			if d.busy[i]--; d.busy[i] == 0 {
				delete(d.busy, i)
			}
			d.dirty[i] = d.gen
		}
		for _, n := range nodes { // it may have another number by now
			d.dirty[n.ino] = d.gen
		}
		for _, t := range ts { // it may be under another number of the folder
			t.busy--
			t.gen = d.gen
		}
	}
}

func (d *Drive) isDirty(ino uint64) bool {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.dirty[ino] != 0 || d.unsure
}

func (d *Drive) isDirtyPlace(p metalog.Place) bool {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.places.get(p) != nil || d.unsure
}

// move notes that n has another number in the log. d.mu is held. The caller has to tell
// what it returns, without the lock.
//
// Somebody may have looked up the new number just now, and has another ID for it. A folder
// can have two. A file can not: what programs have seen, and what is open in ingest,
// would be known in two places, and a write through one be based on something from before a
// write through the other. So the ID that was looked up is retired. What was written
// through it is in ingest under this number, and stays.
func (d *Drive) move(n *node, to uint64) (out []Change) {
	if n.ino == to || n.retired { // a call with it may be under way still
		return nil
	}
	d.unlink(n)
	n.ino = to
	if n.file != nil && n.file.goes == to {
		d.goOn(n.file, 0)
	}
	o := d.inos[to]
	if o != nil && o.typ == metalog.TypeDir && n.typ == metalog.TypeDir {
		o.twin, n.twin = true, true
		d.twins[to] = append(d.twins[to], n)
		return nil
	}
	if o != nil {
		out = append(out, Change{ID: o.id, Data: true})
		if o.place.Name != "" {
			d.each(o.place.Parent, func(p *node) { out = append(out, Change{ID: p.id, Name: o.place.Name}) })
		}
		d.unlink(o)
		d.put(o, metalog.Place{})
		o.retired, o.gone, o.heir = true, true, n
		d.retired++
		if o.file != nil {
			o.file.retired.Store(true)
			d.leftover = append(d.leftover, o.file)
			kick(d.keep)
		}
		d.version.Add(1)
	}
	d.inos[to] = n
	return out
}

// heir returns the file that a call goes on with whose ID n was retired while it waited
// for an outcome, see waitLanded. The change is for the same content, and nothing of it
// was done. So the program does not have to hear of what happened meanwhile. Any later call
// gets ErrStale, as the caller may have cached something of the retired ID. It returns nil
// if this is not such a call. The caller has to unhold it as a writer.
func (d *Drive) heir(ctx context.Context, n *node) *file {
	if !hasWaited(ctx) {
		return nil
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	if !n.retired {
		return nil
	}
	for n.retired {
		n = n.heir
	}
	if d.ids[n.id] != n { // nobody knows it any more
		n = d.know(n.ino, n.typ, n.place)
	}
	return d.holdLocked(n, true)
}

// waitedKey is for whether a call has waited for an outcome.
type waitedKey struct{}

func hasWaited(ctx context.Context) bool {
	w, _ := ctx.Value(waitedKey{}).(*atomic.Bool)
	return w != nil && w.Load()
}

// shared returns ErrStale if the file of n, a conflict copy, has changes that were not made
// through n, or another open file goes on with it, which could make some at any time.
func (d *Drive) shared(ctx context.Context, e *engine, n *node) error {
	d.mu.Lock()
	ino := n.ino
	others := len(d.copies[ino]) > 0
	d.mu.Unlock()
	if others {
		return ErrStale
	}
	st, err := e.ing.Stat(ctx, ino)
	if err != nil {
		return stale(err)
	}
	if unsent(&st) {
		return ErrStale
	}
	return nil
}

func withWaited(ctx context.Context) context.Context {
	if ctx.Value(waitedKey{}) != nil {
		return ctx
	}
	return context.WithValue(ctx, waitedKey{}, new(atomic.Bool))
}

// come is called before an ID is given out for each of these. If it is a conflict copy that
// an open file goes on with, that is brought there first, so that its ID is the one.
func (d *Drive) come(is ...info) {
	var fs []*file
	d.mu.Lock()
	for i := range is {
		for _, f := range d.copies[is[i].ino] {
			if !f.n.gone {
				f.refs++
				fs = append(fs, f)
			}
		}
	}
	d.mu.Unlock()
	for _, f := range fs {
		// If it is busy, its programs have not read it, and it moves later: see move.
		if f.mu.TryRLock() {
			if f.ing != nil {
				st := f.ing.Stat()
				d.sameNumber(f, &st)
			}
			f.mu.RUnlock()
		}
		d.ownCopy(f.n, f)
		d.unhold(f, false)
	}
}

// closeLeftover closes what the handles of retired IDs have open in ingest, which waits
// with the upload for that.
func (d *Drive) closeLeftover() {
	d.mu.Lock()
	fs := d.leftover
	d.leftover = nil
	d.mu.Unlock()
	for _, f := range fs {
		if !f.mu.TryLock() {
			d.mu.Lock()
			d.leftover = append(d.leftover, f)
			d.mu.Unlock()
			continue
		}
		if f.ing != nil {
			_ = f.ing.Close()
			f.ing, f.have = nil, false
		}
		f.mu.Unlock()
	}
}

// Change is something the caller may have cached and has to forget.
type Change struct {
	ID uint64
	// Name is set if it is about this entry of the folder ID, whether it is there or
	// not. Otherwise it is about the attributes of ID, and if Data is set also about
	// its content, or for a folder the list of its entries.
	Name string
	Data bool
	// All is set alone, after a repair: nothing cached can be trusted.
	All bool
}

// changed makes c known to all open files and the caller. The namespace has it
// already.
func (d *Drive) changed(c *changes) {
	if len(c.places)+len(c.inos)+len(c.moved) == 0 {
		return
	}
	var out []Change
	now := time.Now().UnixNano()
	d.mu.Lock()
	for _, ino := range c.moved {
		d.each(ino, func(n *node) {
			if n.file != nil {
				n.file.stale.Store(true)
			}
		})
	}
	for _, p := range c.places {
		d.times[p.Parent] = now
		d.each(p.Parent, func(n *node) {
			n.seq++
			out = append(out, Change{ID: n.id, Name: p.Name}, Change{ID: n.id, Data: true})
		})
	}
	for _, i := range c.inos {
		d.each(i.ino, func(n *node) {
			if i.data {
				n.seq++
				if n.file != nil {
					n.file.stale.Store(true)
				}
			}
			out = append(out, Change{ID: n.id, Data: i.data})
		})
	}
	d.version.Add(1)
	d.mu.Unlock()
	d.tell(out)
}

func (d *Drive) tell(c []Change) {
	if len(c) > 0 && d.cfg.OnChange != nil {
		d.cfg.OnChange(c)
	}
}

// Version grows before each call of Config.OnChange.
func (d *Drive) Version() uint64 { return d.version.Load() }

// Seq grows whenever somebody else changes the content of a file, or the names in
// a folder. If it is the same as when a cached copy was begun, that is still right.
func (d *Drive) Seq(id uint64) uint64 {
	d.mu.Lock()
	defer d.mu.Unlock()
	if n := d.ids[id]; n != nil {
		return n.seq
	}
	return 0
}

// Known returns a Change for everything the caller may have cached, for when it
// cannot be said what has changed.
func (d *Drive) Known() []Change {
	d.mu.Lock()
	defer d.mu.Unlock()
	out := make([]Change, 0, 2*len(d.ids))
	for _, n := range d.ids {
		if p := d.inos[n.place.Parent]; p != nil && n.place.Name != "" {
			out = append(out, Change{ID: p.id, Name: n.place.Name})
		}
		out = append(out, Change{ID: n.id, Data: true})
	}
	return out
}
