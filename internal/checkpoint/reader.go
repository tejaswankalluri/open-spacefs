package checkpoint

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/tejaswankalluri/open-spacefs/internal/metalog"
	"github.com/tejaswankalluri/open-spacefs/internal/pack"
)

// hotBytes is how much Open reads in front of the top page. A writer puts the map
// pages there, so for up to about two million files one read is enough for all.
var hotBytes int64 = 1 << 20

// Reader reads one checkpoint. It is safe for concurrent use. All it returns was
// checked against the hashes that lead from ROOT to it.
type Reader struct {
	c        *client
	at       metalog.Checkpoint
	top      *topPage
	packSize int64 // of the pack the top page is in
	tables   [lastTable + 1]*table
}

// open reads the top page and all map pages.
func (c *client) open(ctx context.Context, logID metalog.ID, at metalog.Checkpoint) (*Reader, error) {
	r := &Reader{c: c, at: at}
	ref := at.Root
	from := max(ref.Off-hotBytes, pack.HeaderSize)
	hot, size, err := c.read(ctx, pack.Key(c.space, ref.Pack), from, ref.Off+ref.StoredLen-from)
	if err != nil {
		return nil, err
	}
	r.packSize = size
	page := hot[ref.Off-from:]
	if ref.Check(page) != nil {
		if page, err = c.reread(ctx, ref); err != nil {
			return nil, err
		}
	}
	if r.top, err = decodeTop(page); err != nil {
		return nil, err
	}
	if want := (metalog.Position{LogID: logID, Seq: at.Seq, Nonce: at.Nonce}); r.top.pos != want {
		return nil, corrupt("checkpoint of %+v, ROOT says %+v", r.top.pos, want)
	}
	// What else is in hot goes into the cache, where fetch finds it.
	warm := func(ref pack.Ref) {
		if off := ref.Off - from; ref.Pack == at.Root.Pack && off >= 0 && off+ref.StoredLen <= int64(len(hot)) {
			if p := hot[off : off+ref.StoredLen]; ref.Check(p) == nil {
				c.keep(ref.Hash, slices.Clone(p))
			}
		}
	}
	var refs []pack.Ref
	for id := tEntries; id <= lastTable; id++ {
		for _, maps := range r.top.tables[id].runs {
			for _, m := range maps {
				warm(m.ref)
				refs = append(refs, m.ref)
			}
		}
	}
	pages, err := c.fetch(ctx, refs)
	if err != nil {
		return nil, err
	}
	live := map[pack.ID]int64{}
	for id := tEntries; id <= lastTable; id++ {
		x := &r.top.tables[id]
		t := &table{id: id, rows: x.rows, sum: x.sum}
		for run, maps := range x.runs {
			for _, m := range maps {
				leaves, err := decodeMap(pages[0], id, run)
				if err != nil {
					return nil, err
				}
				pages = pages[1:]
				live[m.ref.Pack] += m.ref.StoredLen
				if len(leaves) != m.leaves || leaves[0].first != m.first || countRows(leaves) != m.rows {
					return nil, corrupt("map of table %d has %d leaves with %d rows from %x", id, len(leaves), countRows(leaves), leaves[0].first)
				}
				if n := len(t.runs[run]); n > 0 && t.runs[run][n-1].first >= m.first {
					return nil, corrupt("maps of table %d overlap", id)
				}
				t.runs[run] = append(t.runs[run], leaves...)
			}
		}
		if n := countRows(t.runs[runBase]); len(t.runs[runChanges]) == 0 && n != t.rows {
			return nil, corrupt("table %d has %d rows, not %d", id, n, t.rows)
		}
		for _, run := range t.runs {
			for _, l := range run {
				live[l.ref.Pack] += l.ref.StoredLen
				warm(l.ref)
			}
		}
		r.tables[id] = t
	}
	// The collector of old packs relies on this list.
	delete(live, at.Root.Pack)
	if len(live) != len(r.top.packs) {
		return nil, corrupt("pages in %d packs, the list has %d", len(live), len(r.top.packs))
	}
	for _, p := range r.top.packs {
		if live[p.ID] != p.Live {
			return nil, corrupt("pack %s has %d bytes in use, the list says %d", p.ID, live[p.ID], p.Live)
		}
	}
	return r, nil
}

// OpenReader opens the checkpoint that root names. cache is how many bytes of
// pages it keeps, 0 means DefaultCache.
func OpenReader(ctx context.Context, cfg Store, root *metalog.StoredRoot, cache int64) (*Reader, error) {
	if root.Checkpoint == nil {
		return nil, ErrNone
	}
	return newClient(cfg.Backend, cfg.Space, cache).open(ctx, root.LogID, *root.Checkpoint)
}

// Position returns the segment the checkpoint is of.
func (r *Reader) Position() metalog.Position { return r.top.pos }

// Created is when it was made, by the clock of its writer.
func (r *Reader) Created() time.Time { return time.UnixMilli(r.top.created) }

// Files is how many inodes the checkpoint has.
func (r *Reader) Files() uint64 { return r.tables[tEntries].rows }

// loadGlobals reads the tables that are always complete.
func (r *Reader) loadGlobals(ctx context.Context) (*globals, error) {
	var all []*leaf
	for _, id := range globalTables {
		all = append(append(all, r.tables[id].runs[runBase]...), r.tables[id].runs[runChanges]...)
	}
	if bytesOf(all) <= r.c.most/2 { // all at once, so that it takes one round trip
		if _, err := r.c.load(ctx, all); err != nil {
			return nil, err
		}
	}
	g := newGlobals()
	for _, id := range globalTables {
		var n uint64
		var s sum
		if err := r.c.each(ctx, r.tables[id], "", "", window, func(rows []row) error {
			for _, x := range rows {
				if err := g.add(id, x); err != nil {
					return err
				}
				n++
				s.add(hashRow(id, x))
			}
			return nil
		}); err != nil {
			return nil, err
		}
		if n != r.tables[id].rows || s != r.tables[id].sum {
			return nil, corrupt("the digest of table %d does not fit", id)
		}
	}
	return g, nil
}

// inodesOf turns entries into inodes. contents has the rows of tContents for the
// long ones.
func inodesOf(es []*entry, contents map[string][]byte) ([]*metalog.Inode, error) {
	out := make([]*metalog.Inode, len(es))
	for i, e := range es {
		enc, err := e.long(contents)
		if err != nil {
			return nil, err
		}
		if out[i], err = e.inode(enc); err != nil {
			return nil, err
		}
	}
	return out, nil
}

// long puts a long content together.
func (e *entry) long(contents map[string][]byte) ([]byte, error) {
	if e.extLen == 0 {
		return nil, nil
	}
	enc := make([]byte, 0, e.extLen)
	for i := range e.parts() {
		p := contents[partKey(e.Parent, e.Ino, i)]
		if p == nil {
			return nil, corrupt("part %d of the content of inode %d is missing", i, e.Ino)
		}
		enc = append(enc, p...)
	}
	return enc, nil
}

func (e *entry) partKeys() (keys []string) {
	for i := range e.parts() {
		keys = append(keys, partKey(e.Parent, e.Ino, i))
	}
	return keys
}

func decodeEntries(rows []row) ([]*entry, error) {
	es := make([]*entry, len(rows))
	for i, x := range rows {
		var err error
		if es[i], err = decodeEntry(x); err != nil {
			return nil, err
		}
	}
	return es, nil
}

// folder calls fn with the entries of a folder, in parts. A folder that does not
// exist is empty. What can be read ahead is, so a folder that fits a few reads
// takes one round trip.
func (r *Reader) folder(ctx context.Context, dir uint64, fn func([]*metalog.Inode) error) error {
	lo, hi := inodeKeys(dir)
	type result struct {
		rows []row
		err  error
	}
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	long := make(chan result, 1)
	go func() {
		rows, err := r.c.scan(ctx, r.tables[tContents], lo, hi)
		long <- result{rows, err}
	}()
	var contents map[string][]byte
	return r.c.each(ctx, r.tables[tEntries], lo, hi, window/2, func(rows []row) error {
		es, err := decodeEntries(rows)
		if err != nil {
			return err
		}
		if contents == nil {
			x := <-long
			if x.err != nil {
				return x.err
			}
			contents = make(map[string][]byte, len(x.rows))
			for _, p := range x.rows {
				contents[p.key] = p.val
			}
		}
		for len(es) > 0 { // a transaction for each part, so not too large
			n := min(len(es), 5000)
			inodes, err := inodesOf(es[:n], contents)
			if err != nil {
				return err
			}
			if err := fn(inodes); err != nil {
				return err
			}
			es = es[n:]
		}
		return nil
	})
}

// places finds out where inodes are. Those that do not exist are not in the
// result.
func (r *Reader) places(ctx context.Context, inos []uint64) (map[uint64]metalog.Place, error) {
	keys := make([]string, len(inos))
	for i, ino := range inos {
		keys[i] = inoKey(ino)
	}
	rows, err := r.c.lookup(ctx, r.tables[tInos], keys)
	if err != nil {
		return nil, err
	}
	out := make(map[uint64]metalog.Place, len(rows))
	for k, v := range rows {
		ino, p, err := decodePlace(row{k, v})
		if err != nil {
			return nil, err
		}
		out[ino] = p
	}
	return out, nil
}

// inodes returns the inodes that are at these places. That one is not there is an
// error.
func (r *Reader) inodes(ctx context.Context, at map[uint64]metalog.Place) ([]*metalog.Inode, error) {
	var keys, parts []string
	for _, p := range at {
		keys = append(keys, entryKey(p))
	}
	rows, err := r.c.lookup(ctx, r.tables[tEntries], keys)
	if err != nil {
		return nil, err
	}
	var es []*entry
	for ino, p := range at {
		k := entryKey(p)
		if rows[k] == nil {
			return nil, corrupt("inode %d is not at %d/%q", ino, p.Parent, p.Name)
		}
		e, err := decodeEntry(row{k, rows[k]})
		if err != nil {
			return nil, err
		}
		if e.Ino != ino {
			return nil, corrupt("inode %d is at %d/%q, not %d", e.Ino, p.Parent, p.Name, ino)
		}
		es, parts = append(es, e), append(parts, e.partKeys()...)
	}
	contents, err := r.c.lookup(ctx, r.tables[tContents], parts)
	if err != nil {
		return nil, err
	}
	return inodesOf(es, contents)
}

// Verify reads the whole checkpoint and checks all that is stored twice: the
// digests, that both indexes agree, that every inode can be reached from the top
// folder, and that no content lacks a part or belongs to nobody. It takes about
// 0.2 GB of traffic for a million files.
func (r *Reader) Verify(ctx context.Context) error {
	_, err := r.Walk(ctx, nil)
	return err
}

// Walk does the same and calls fn for each inode, with its content, in no useful
// order. That the checkpoint is whole is known only at the end: after an error,
// also one of fn, nothing that fn was told counts.
func (r *Reader) Walk(ctx context.Context, fn func(*metalog.Inode) error) (*Lists, error) {
	g, err := r.loadGlobals(ctx)
	if err != nil {
		return nil, err
	}
	if err := r.verify(ctx, g, fn); err != nil {
		return nil, err
	}
	return r.lists(g), nil
}

func (r *Reader) verify(ctx context.Context, g *globals, fn func(*metalog.Inode) error) error {
	parents := map[uint64]uint64{} // of folders
	uses := map[uint64]bool{}      // numbers of parents
	var n, parts, inline uint64
	var s, places sum
	// Both tables are sorted by the folder, so a part of one needs a part of the
	// other. Contents are few or the files are large, so ask for what is needed.
	err := r.c.each(ctx, r.tables[tEntries], "", "", window, func(rows []row) error {
		es, err := decodeEntries(rows)
		if err != nil {
			return err
		}
		var keys []string
		for i, e := range es {
			n++
			s.add(hashRow(tEntries, rows[i]))
			places.add(hashRow(tInos, placeRow(e)))
			if e.Type == metalog.TypeDir {
				parents[e.Ino] = e.Parent
			}
			uses[e.Parent] = true
			if e.Origin != 0 && g.copies[copyKey{e.Origin, e.Ver}] != e.Ino {
				return corrupt("inode %d is not in the list of copies", e.Ino)
			}
			if e.Origin != 0 {
				delete(g.copies, copyKey{e.Origin, e.Ver})
			}
			keys = append(keys, e.partKeys()...)
		}
		parts += uint64(len(keys))
		for len(es) > 0 { // long contents can be large
			k, want := 0, 0
			for k < len(es) && want < 64 {
				want += es[k].parts()
				k++
			}
			contents, err := r.c.lookup(ctx, r.tables[tContents], keys[:want])
			if err != nil {
				return err
			}
			inodes, err := inodesOf(es[:k], contents)
			if err != nil {
				return err
			}
			for _, x := range inodes {
				if got := uint64(inlineBytes(&x.Content)); got != g.inline[x.Ino] {
					return corrupt("inode %d has %d bytes of payload, the list says %d", x.Ino, got, g.inline[x.Ino])
				} else if got > 0 {
					inline++
				}
				if fn != nil {
					if err := fn(x); err != nil {
						return err
					}
				}
			}
			es, keys = es[k:], keys[want:]
		}
		return nil
	})
	if err != nil {
		return err
	}
	if t := r.tables[tEntries]; n != t.rows || s != t.sum {
		return corrupt("the digest of the entries does not fit")
	}
	if len(g.copies) > 0 || inline != uint64(len(g.inline)) || parts != r.tables[tContents].rows {
		return corrupt("%d copies, %d payloads or %d contents belong to no inode", len(g.copies), uint64(len(g.inline))-inline, r.tables[tContents].rows-parts)
	}
	n, s = 0, sum{}
	if err := r.c.each(ctx, r.tables[tInos], "", "", window, func(rows []row) error {
		for _, x := range rows {
			n++
			s.add(hashRow(tInos, x))
		}
		return nil
	}); err != nil {
		return err
	}
	if t := r.tables[tInos]; n != t.rows || s != t.sum || s != places {
		return corrupt("the index of inodes does not fit the entries")
	}
	return checkTree(parents, uses)
}

// checkTree checks that every folder something is in exists and is below the top
// one.
func checkTree(parents map[uint64]uint64, uses map[uint64]bool) error {
	good := map[uint64]bool{0: true, metalog.RootIno: true}
	if _, ok := parents[metalog.RootIno]; !ok {
		return corrupt("no top folder")
	}
	for dir := range uses {
		var path []uint64
		for at := dir; !good[at]; {
			up, ok := parents[at]
			if !ok {
				return corrupt("folder %d does not exist, but has entries", at)
			}
			if len(path) > len(parents) {
				return corrupt("folder %d is inside itself", at)
			}
			path = append(path, at)
			at = up
		}
		for _, x := range path {
			good[x] = true
		}
	}
	return nil
}

func placeRow(e *entry) row {
	return row{inoKey(e.Ino), []byte(inoKey(e.Parent) + e.Name)}
}

// String describes the checkpoint for logs.
func (r *Reader) String() string {
	var b strings.Builder
	fmt.Fprintf(&b, "checkpoint of segment %d: %d inodes", r.top.pos.Seq, r.Files())
	for id := tEntries; id <= lastTable; id++ {
		if t := r.tables[id]; t.rows > 0 {
			fmt.Fprintf(&b, ", table %d %d+%d leaves", id, len(t.runs[runBase]), len(t.runs[runChanges]))
		}
	}
	return b.String()
}
