package drive

import (
	"context"
	"slices"

	"github.com/tejaswankalluri/open-spacefs/internal/ingest"
	"github.com/tejaswankalluri/open-spacefs/internal/metalog"
	"github.com/tejaswankalluri/open-spacefs/internal/nsdb"
)

// Between looking up the number of a node and using it, the number can change, and the
// old one can belong to another file from then on. No lock can prevent that, as ingest
// calls onNumber with locks of its own. So each call notes two counters before it looks
// up anything (engine.load), and they are compared when the number has been used:
//
//   - by ingest, that of ingest, in the same moment in which it does something. It
//     refuses calls without one.
//   - by names, Drive.moves, after the namespace has answered. It refuses them too.
//   - where a number goes into the tables of this package, also Drive.moves, under d.mu.
//
// If they differ nothing was done, the error is ingest.ErrNumbers, and engine.load calls
// again. onNumber raises Drive.moves together with the move, and ingest raises its
// counter after that. So whoever has read both and then the number has the new one, or is
// found out.

// maxMoves is how often a call is made again because of that.
const maxMoves = 20

type movesKey struct{}

// numbered returns ctx for a call that is going to look up numbers.
func (d *Drive) numbered(ctx context.Context, e *engine) context.Context {
	if e.ing != nil { // it is being opened otherwise
		ctx = ingest.WithNumbers(ctx, e.ing.Numbers())
	}
	return context.WithValue(ctx, movesKey{}, d.moves.Load())
}

// still returns an error if a number may have changed since numbered.
func (d *Drive) still(ctx context.Context) error {
	switch n, ok := ctx.Value(movesKey{}).(uint64); {
	case !ok:
		return ingest.ErrNoNumbers
	case n != d.moves.Load():
		return ingest.ErrNumbers
	}
	return nil
}

// names reads the namespace by number. Nothing else may.
type names struct {
	d  *Drive
	ns Namespace
}

func (e *engine) names() names { return names{e.own.d, e.ns} }

func (n names) Lookup(ctx context.Context, dir uint64, name string) (nsdb.Entry, error) {
	x, err := n.ns.Lookup(ctx, dir, name)
	return checked(n.d, ctx, x, err)
}

func (n names) Stat(ctx context.Context, ino uint64) (nsdb.Entry, error) {
	x, err := n.ns.Stat(ctx, ino)
	return checked(n.d, ctx, x, err)
}

func (n names) Inode(ctx context.Context, ino uint64) (*metalog.Inode, error) {
	x, err := n.ns.Inode(ctx, ino)
	return checked(n.d, ctx, x, err)
}

func (n names) ReadDir(ctx context.Context, dir uint64, after string, limit int) ([]nsdb.Entry, error) {
	x, err := n.ns.ReadDir(ctx, dir, after, limit)
	return checked(n.d, ctx, x, err)
}

func checked[T any](d *Drive, ctx context.Context, x T, err error) (T, error) {
	if moved := d.still(ctx); moved != nil {
		var none T
		return none, moved // also if there is another error, as it is about the wrong inode
	}
	return x, err
}

// now returns the number that something has by now that was made here as ino. d.mu is
// held.
func (d *Drive) now(ino uint64) uint64 {
	for range len(d.renamed) {
		to, ok := d.renamed[ino]
		if !ok {
			break
		}
		ino = to
	}
	return ino
}

// onNumber is told by ingest that something that was made here has another number in the
// log. It may be told the same again, when the old number is somebody else's.
func (d *Drive) onNumber(from, to uint64) {
	d.mu.Lock()
	again := d.renamed[from] == to
	d.renamed[from] = to
	d.mu.Unlock()
	if again {
		return
	}
	d.touchIno(to)
	c := d.around(from)
	d.mu.Lock()
	var ns []*node
	d.each(from, func(n *node) { ns = append(ns, n) })
	var out []Change
	for _, n := range ns {
		out = append(out, d.move(n, to)...)
	}
	d.newParent(from, to)
	for _, f := range slices.Clone(d.copies[from]) { // or it would be sent to the old number
		d.goOn(f, to)
		if own := f.own.Load(); own != nil && own.ino == from {
			f.own.Store(&landing{own.version, to})
			f.news.Add(1)
		}
	}
	d.moves.Add(1)
	d.mu.Unlock()
	d.tell(out)
	c.inode(to, true)
	d.changed(c)
}

// ownCopy moves n to the number of the conflict copy, if what programs see in the open
// file has become one. Then what they do with the file is about the copy.
func (d *Drive) ownCopy(n *node, f *file) {
	s, own := f.seen.Load(), f.own.Load()
	if s != nil && s.local && own != nil && own.ino != 0 && own.ino != d.ino(n) {
		d.touchIno(own.ino)
		d.renumber(n, own.ino)
	}
}
