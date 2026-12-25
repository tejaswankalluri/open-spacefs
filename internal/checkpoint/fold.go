package checkpoint

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"

	"golang.org/x/sync/errgroup"

	"github.com/tejaswankalluri/open-spacefs/internal/metalog"
	"github.com/tejaswankalluri/open-spacefs/internal/pack"
)

// fold applies segments to a checkpoint. It is a metalog.Tx whose base are the
// pages, read when they are needed, and it holds the changes in memory until
// flush brings them into new pages.
//
// ApplySegment leaves out the checks for which something is not loaded. A
// checkpoint has to be right, so a segment counts only once it went through
// without anything missing: misses are collected, everything of that attempt is
// undone, the pages are loaded and the segment is applied again.
type fold struct {
	c      *client
	tables [lastTable + 1]*table
	pos    metalog.Position
	g      *globals

	nodes  map[uint64]*node
	names  map[metalog.Place]uint64 // changed names; 0 is a free one
	counts map[uint64]int64         // change in the number of entries
	fresh  map[uint64]bool          // folders that have no entries in the pages

	// leaves are the decoded pages that were needed so far.
	leaves map[*leaf][]row
	// hints say where the pages have an inode. A wrong one costs a look at the
	// index.
	hints map[uint64]metalog.Place
	// made are numbers whose first appearance in the segments at hand is that they
	// are created. They are taken for new. unproved are those that were created, until
	// prove has looked at the index.
	made     map[uint64]bool
	unproved []newInode

	// Of one attempt:
	missing map[*leaf]bool
	undo    []func()
	owned   map[any]bool // streams and packs whose list was copied already

	// expect has a hash for each inode that changed since the base, to compare
	// with another state. It is zero for one that is gone. It may be nil.
	expect  map[uint64]sum
	started map[tableID]map[string][]byte // rows of the global tables at the start
}

// node is an inode that was looked at. It is replaced and never changed.
type node struct {
	old *entry // as the pages have it, nil if they do not
	raw []byte // the row of old
	now *entry // nil if it is gone
	// enc is the encoded content of now. It is nil if it is long and was not
	// needed.
	enc []byte
}

func newFold(ctx context.Context, c *client, base *Reader, logID metalog.ID) (*fold, error) {
	f := &fold{c: c, g: newGlobals(), expect: map[uint64]sum{}, started: map[tableID]map[string][]byte{}}
	f.clear()
	if base == nil {
		for id := tEntries; id <= lastTable; id++ {
			f.tables[id] = &table{id: id}
		}
		if err := metalog.InitState(f, logID); err != nil {
			return nil, err
		}
		f.undo = nil
	} else {
		for id := tEntries; id <= lastTable; id++ {
			t := *base.tables[id]
			for r := range t.runs {
				t.runs[r] = slices.Clone(t.runs[r])
			}
			f.tables[id] = &t
		}
		f.pos = base.top.pos
		var err error
		if f.g, err = base.loadGlobals(ctx); err != nil {
			return nil, err
		}
	}
	for _, id := range globalTables {
		f.started[id] = rowMap(f.g.rows(id))
	}
	return f, nil
}

func rowMap(rows []row) map[string][]byte {
	m := make(map[string][]byte, len(rows))
	for _, r := range rows {
		m[r.key] = r.val
	}
	return m
}

// clear forgets everything that the pages have.
func (f *fold) clear() {
	f.nodes, f.names, f.counts, f.fresh = map[uint64]*node{}, map[metalog.Place]uint64{}, map[uint64]int64{}, map[uint64]bool{}
	f.leaves, f.hints, f.made = map[*leaf][]row{}, map[uint64]metalog.Place{}, map[uint64]bool{}
	f.missing, f.owned = map[*leaf]bool{}, map[any]bool{}
	f.unproved = nil
}

// put sets m[k] in a way that can be undone.
func put[K comparable, V any](f *fold, m map[K]V, k K, v V) {
	old, had := m[k]
	f.undo = append(f.undo, func() {
		if had {
			m[k] = old
		} else {
			delete(m, k)
		}
	})
	m[k] = v
}

func remove[K comparable, V any](f *fold, m map[K]V, k K) {
	if old, had := m[k]; had {
		f.undo = append(f.undo, func() { m[k] = old })
		delete(m, k)
	}
}

// batch applies segments that follow each other.
func (f *fold) batch(ctx context.Context, segs []*metalog.Segment) error {
	clear(f.made)
	named := map[uint64]bool{}
	for _, s := range segs {
		for i := range s.Txns {
			for _, r := range s.Txns[i].Records {
				f.hint(r)
				f.note(r, named)
			}
		}
	}
	// First look at everything the records name, so that the pages for all of them
	// come at once. What is found out does not matter here, as later segments may
	// name what earlier ones make.
	for lookAhead {
		for _, s := range segs {
			for i := range s.Txns {
				for _, r := range s.Txns[i].Records {
					f.look(r)
				}
			}
		}
		if len(f.missing) == 0 {
			break
		}
		if err := f.loadMissing(ctx); err != nil {
			return err
		}
	}
	for _, s := range segs {
		for {
			f.undo = f.undo[:0]
			clear(f.owned)
			err := metalog.ApplySegment(f, s)
			if len(f.missing) == 0 && err == nil {
				break
			}
			for _, u := range slices.Backward(f.undo) {
				u()
			}
			f.undo = f.undo[:0]
			if len(f.missing) == 0 {
				return f.explain(s, err)
			}
			// The error may come from what was missing.
			if err := f.loadMissing(ctx); err != nil {
				return err
			}
		}
	}
	f.undo = nil
	return ctx.Err()
}

func (f *fold) loadMissing(ctx context.Context) error {
	leaves := slices.Collect(maps.Keys(f.missing))
	clear(f.missing)
	pages, err := f.c.load(ctx, leaves)
	if err != nil {
		return err
	}
	for i, l := range leaves {
		if f.leaves[l], err = f.decode(l, pages[i]); err != nil {
			return err
		}
	}
	return nil
}

func (f *fold) decode(l *leaf, page []byte) ([]row, error) {
	for _, id := range []tableID{tEntries, tInos, tContents} {
		for r, run := range f.tables[id].runs {
			if i := find(run, l.first); i >= 0 && run[i] == l {
				return f.tables[id].decode(r, l, page)
			}
		}
	}
	return nil, fmt.Errorf("checkpoint: leaf of no table")
}

// hint takes from a record what helps to find inodes.
func (f *fold) hint(r metalog.Record) {
	at := func(ino uint64, p metalog.Place) {
		if _, ok := f.hints[ino]; !ok && f.nodes[ino] == nil {
			f.hints[ino] = p
		}
	}
	switch r := r.(type) {
	case *metalog.WriteRecord:
		at(r.Ino, r.At)
	case *metalog.AttrRecord:
		at(r.Ino, r.At)
	case *metalog.RenameRecord:
		at(r.Ino, r.At)
		if r.Replaced != 0 {
			at(r.Replaced, metalog.Place{Parent: r.Parent, Name: r.Name})
		}
	case *metalog.RemoveRecord:
		at(r.Ino, r.At)
	case *metalog.RelocateRecord:
		at(r.Ino, r.At)
	}
}

// note finds out which numbers the segments at hand create. Those that a record
// before that names in another way are not among them: if one is removed and then
// used again, as is allowed, or named too early, only the pages can tell. named has
// all that were named so far.
func (f *fold) note(r metalog.Record, named map[uint64]bool) {
	name := func(inos ...uint64) {
		for _, ino := range inos {
			named[ino] = true
		}
	}
	switch r := r.(type) {
	case *metalog.CreateRecord:
		name(r.Inode.Parent)
		if ino := r.Inode.Ino; !named[ino] && f.nodes[ino] == nil {
			f.made[ino] = true
		}
		name(r.Inode.Ino)
	case *metalog.WriteRecord:
		name(r.Ino)
	case *metalog.AttrRecord:
		name(r.Ino)
	case *metalog.RenameRecord:
		name(r.Ino, r.Replaced, r.Parent)
	case *metalog.RemoveRecord:
		name(r.Ino)
	case *metalog.RelocateRecord:
		name(r.Ino)
	case *metalog.AliasRecord:
		name(r.Ino, r.To)
	}
}

// prove looks up the numbers that were taken for new. If the pages have one, the
// log uses it for two inodes, and a full state has long refused that. Numbers are
// random, so each may cost a page. Therefore this is done once for all that are
// going to be flushed together.
func (f *fold) prove(ctx context.Context) error {
	keys := make([]string, len(f.unproved))
	for i, n := range f.unproved {
		keys[i] = inoKey(n.ino)
	}
	slices.Sort(keys)
	found, err := f.c.first(ctx, f.tables[tInos], keys)
	if err != nil {
		return err
	}
	if found.key == "" {
		f.unproved = nil
		return nil
	}
	ino, at, err := decodePlace(found)
	if err != nil {
		return err
	}
	i := slices.IndexFunc(f.unproved, func(n newInode) bool { return n.ino == ino })
	return badLog(usedTwice(metalog.ErrDiverged, ino, at, f.unproved[i].at))
}

// newInode is a number that was taken for new, and where it was created.
type newInode struct {
	ino uint64
	at  metalog.Place
}

// usedTwice names both places, for the user: one of the two will need a new number.
func usedTwice(err error, ino uint64, first, second metalog.Place) error {
	return fmt.Errorf("%w: inode %d exists as %q in folder %d and is created again as %q in folder %d",
		err, ino, first.Name, first.Parent, second.Name, second.Parent)
}

// explain adds to err, with which s was refused, where both inodes of a number are.
func (f *fold) explain(s *metalog.Segment, err error) error {
	if !errors.Is(err, metalog.ErrDiverged) {
		return err
	}
	defer clear(f.missing)
	at, gone := map[uint64]metalog.Place{}, map[uint64]bool{} // by this segment
	for i := range s.Txns {
		for _, r := range s.Txns[i].Records {
			switch r := r.(type) {
			case *metalog.RemoveRecord:
				delete(at, r.Ino)
				gone[r.Ino] = true
			case *metalog.RenameRecord:
				delete(at, r.Replaced)
				gone[r.Replaced] = true
			case *metalog.CreateRecord:
				ino, second := r.Inode.Ino, metalog.Place{Parent: r.Inode.Parent, Name: r.Inode.Name}
				first, twice := at[ino]
				if !twice && !gone[ino] {
					if n, _ := f.Inode(ino); n != nil {
						first, twice = metalog.Place{Parent: n.Parent, Name: n.Name}, true
					}
				}
				if twice {
					return usedTwice(err, ino, first, second)
				}
				at[ino] = second
			}
		}
	}
	return err
}

// lookAhead can be switched off by tests, so that all is found out by missing it.
var lookAhead = true

// look asks for what ApplySegment is going to ask for.
func (f *fold) look(r metalog.Record) {
	inode := func(ino uint64) *metalog.Inode {
		if f.made[ino] {
			return nil
		}
		n, _ := f.Inode(ino)
		return n
	}
	name := func(dir uint64, name string) {
		inode(dir)
		if !f.made[dir] {
			_, _ = f.Child(dir, name)
		}
	}
	leaves := func(n *metalog.Inode) { // it has to be empty
		if n != nil && n.Type == metalog.TypeDir {
			_, _ = f.ChildCount(n.Ino)
		}
	}
	switch r := r.(type) {
	case *metalog.CreateRecord:
		name(r.Inode.Parent, r.Inode.Name)
	case *metalog.WriteRecord:
		inode(r.Ino)
	case *metalog.AttrRecord:
		inode(r.Ino)
	case *metalog.RenameRecord:
		name(r.Parent, r.Name)
		if r.Replaced != 0 {
			leaves(inode(r.Replaced))
		}
		if n := inode(r.Ino); n != nil && n.Type == metalog.TypeDir { // it must not go into itself
			up := inode(r.Parent)
			for i := 0; up != nil && up.Parent != 0 && i < 1000; i++ {
				up = inode(up.Parent)
			}
		}
	case *metalog.RemoveRecord:
		leaves(inode(r.Ino))
	case *metalog.RelocateRecord:
		inode(r.Ino)
		if !f.made[r.Ino] {
			_, _ = f.Content(r.Ino)
		}
	case *metalog.AliasRecord:
		inode(r.Ino)
		inode(r.To)
	}
}

// stored returns the row that the pages have for a key, nil if there is none. ok
// is false if a page is missing.
func (f *fold) stored(id tableID, key string) (val []byte, ok bool) {
	ok = true
	t := f.tables[id]
	for r := runChanges; r >= runBase; r-- {
		i := find(t.runs[r], key)
		if i < 0 {
			continue
		}
		rows, have := f.leaves[t.runs[r][i]]
		if !have {
			f.missing[t.runs[r][i]] = true
			ok = false
			continue
		}
		if v, found := search(rows, key); found && ok {
			if len(v) == 0 {
				return nil, true
			}
			return v, true
		}
	}
	return nil, ok
}

// errAsk is returned after the pages in question were noted in missing.
func errAsk(ino uint64) error { return &metalog.NotLoadedError{Ino: ino} }

// node returns an inode, nil if there never was one.
func (f *fold) node(ino uint64) (*node, error) {
	if n := f.nodes[ino]; n != nil {
		return n, nil
	}
	at, hinted := f.hints[ino]
	for {
		if !hinted {
			v, ok := f.stored(tInos, inoKey(ino))
			if !ok {
				return nil, errAsk(ino)
			}
			if v == nil {
				return nil, nil
			}
			var err error
			if _, at, err = decodePlace(row{inoKey(ino), v}); err != nil {
				return nil, err
			}
		}
		v, ok := f.stored(tEntries, entryKey(at))
		if !ok {
			return nil, errAsk(ino)
		}
		if v != nil {
			e, err := decodeEntry(row{entryKey(at), v})
			if err != nil {
				return nil, err
			}
			if e.Ino == ino {
				n := &node{old: e, raw: v, now: e, enc: e.enc}
				f.nodes[ino] = n // it says what the pages say, so there is nothing to undo
				return n, nil
			}
		}
		if !hinted {
			return nil, corrupt("inode %d is not at %d/%q", ino, at.Parent, at.Name)
		}
		hinted = false
	}
}

func (f *fold) Position() (metalog.Position, error) { return f.pos, nil }

func (f *fold) SetPosition(p metalog.Position) error {
	old := f.pos
	f.undo = append(f.undo, func() { f.pos = old })
	f.pos = p
	return nil
}

func (f *fold) Inode(ino uint64) (*metalog.Inode, error) {
	if f.made[ino] && f.nodes[ino] == nil {
		return nil, nil // see prove
	}
	n, err := f.node(ino)
	if err != nil || n == nil || n.now == nil {
		return nil, err
	}
	return &n.now.Inode, nil
}

func (f *fold) Content(ino uint64) (*metalog.Content, error) {
	n, err := f.node(ino)
	if err != nil || n == nil || n.now == nil || n.now.Type != metalog.TypeFile {
		return nil, err
	}
	if n, err = f.withContent(ino, n); err != nil {
		return nil, err
	}
	c, err := metalog.DecodeContent(n.enc)
	if err != nil {
		return nil, valueErr(err)
	}
	return &c, nil
}

// withContent makes sure that n.enc is there.
func (f *fold) withContent(ino uint64, n *node) (*node, error) {
	if n.enc != nil || n.now == nil || n.now.Type != metalog.TypeFile {
		return n, nil
	}
	parts := map[string][]byte{}
	all := true
	for _, k := range n.old.partKeys() {
		v, ok := f.stored(tContents, k)
		parts[k] = v
		all = all && ok
	}
	if !all {
		return nil, errAsk(ino)
	}
	enc, err := n.old.long(parts)
	if err != nil {
		return nil, err
	}
	if pack.Sum(enc) != n.old.extSum {
		return nil, corrupt("content of inode %d", ino)
	}
	c := *n
	c.enc = enc
	f.nodes[ino] = &c // nothing to undo here, either
	return &c, nil
}

func (f *fold) Child(parent uint64, name string) (uint64, error) {
	p := metalog.Place{Parent: parent, Name: name}
	if ino, ok := f.names[p]; ok {
		return ino, nil
	}
	if f.fresh[parent] {
		return 0, nil
	}
	v, ok := f.stored(tEntries, entryKey(p))
	if !ok {
		return 0, &metalog.NotLoadedError{Ino: parent, Entries: true, Name: name}
	}
	if v == nil {
		return 0, nil
	}
	e, err := decodeEntry(row{entryKey(p), v})
	if err != nil {
		return 0, err
	}
	return e.Ino, nil
}

func (f *fold) ChildCount(ino uint64) (int64, error) {
	n := f.counts[ino]
	if f.fresh[ino] {
		return n, nil
	}
	lo, hi := inodeKeys(ino)
	var runs [2][]row
	all := true
	for r, run := range f.tables[tEntries].runs {
		for _, l := range overlap(run, lo, hi) {
			rows, ok := f.leaves[l]
			if !ok {
				f.missing[l] = true
				all = false
			}
			runs[r] = append(runs[r], cut(rows, lo, hi)...)
		}
	}
	if !all {
		return 0, &metalog.NotLoadedError{Ino: ino, Entries: true}
	}
	return n + int64(len(overlay(runs[runBase], runs[runChanges], false))), nil
}

func (f *fold) PutInode(n *metalog.Inode) error {
	old := f.nodes[n.Ino]
	if old == nil { // so Inode has answered from made
		had := len(f.unproved)
		f.undo = append(f.undo, func() { f.unproved = f.unproved[:had] })
		f.unproved = append(f.unproved, newInode{n.Ino, metalog.Place{Parent: n.Parent, Name: n.Name}})
	}
	e := &entry{Inode: *n}
	e.Content = metalog.Content{Size: n.Content.Size}
	x := &node{now: e}
	if old != nil {
		x.old, x.raw = old.old, old.raw
	}
	same := old != nil && old.now != nil && old.now.Type == n.Type && old.now.Ver == n.Ver
	switch {
	case n.Type != metalog.TypeFile:
	case same:
		e.Content, e.enc, e.extLen, e.extSum, x.enc = old.now.Content, old.now.enc, old.now.extLen, old.now.extSum, old.enc
	default:
		if err := f.setContent(x, &n.Content); err != nil {
			return err
		}
	}
	if old == nil || old.now == nil || old.now.place() != e.place() {
		if old != nil && old.now != nil {
			f.unlink(old.now)
		} else if n.Type == metalog.TypeDir {
			// The number may have been that of a folder, which was empty in the end.
			put(f, f.fresh, n.Ino, true)
			put(f, f.counts, n.Ino, 0)
		}
		put(f, f.names, e.place(), n.Ino)
		put(f, f.counts, n.Parent, f.counts[n.Parent]+1)
	}
	if old != nil && old.now != nil && old.now.Origin != 0 && !(same && old.now.Origin == n.Origin) {
		remove(f, f.g.copies, copyKey{old.now.Origin, old.now.Ver})
	}
	if n.Origin != 0 {
		put(f, f.g.copies, copyKey{n.Origin, n.Ver}, n.Ino)
	}
	put(f, f.nodes, n.Ino, x)
	return nil
}

func (f *fold) setContent(x *node, c *metalog.Content) error {
	enc, err := metalog.AppendContent(nil, c)
	if err != nil {
		return err
	}
	x.enc = enc
	x.now.setContent(c.Size, enc)
	if n := inlineBytes(c); n > 0 {
		put(f, f.g.inline, x.now.Ino, uint64(n))
	} else {
		remove(f, f.g.inline, x.now.Ino)
	}
	return nil
}

func (f *fold) unlink(e *entry) {
	put(f, f.names, e.place(), 0)
	put(f, f.counts, e.Parent, f.counts[e.Parent]-1)
}

func (f *fold) DeleteInode(ino uint64) error {
	n, err := f.node(ino)
	if err != nil || n == nil || n.now == nil {
		return err
	}
	f.unlink(n.now)
	if n.now.Origin != 0 {
		remove(f, f.g.copies, copyKey{n.now.Origin, n.now.Ver})
	}
	remove(f, f.g.inline, ino)
	put(f, f.nodes, ino, &node{old: n.old, raw: n.raw})
	return nil
}

func (f *fold) MoveContent(ino uint64, c metalog.Content) error {
	n, err := f.node(ino)
	if err != nil {
		return err
	}
	if n == nil || n.now == nil {
		return fmt.Errorf("checkpoint: content of inode %d, which does not exist", ino)
	}
	e := *n.now
	x := &node{old: n.old, raw: n.raw, now: &e}
	if err := f.setContent(x, &c); err != nil {
		return err
	}
	put(f, f.nodes, ino, x)
	return nil
}

// Patch is only called for an inode that Inode did not find for lack of a page.
// The attempt is going to be repeated.
func (f *fold) Patch(ino uint64, c *metalog.Change) error {
	return nil
}

func (f *fold) CopyOf(origin, ver uint64) (uint64, error) {
	return f.g.copies[copyKey{origin, ver}], nil
}
func (f *fold) Alias(ino uint64) (uint64, error) { return f.g.aliases[ino], nil }

func (f *fold) PutAlias(ino, to uint64) error {
	put(f, f.g.aliases, ino, to)
	return nil
}

func (f *fold) DeleteAlias(ino uint64) error {
	remove(f, f.g.aliases, ino)
	return nil
}

func (f *fold) Pack(id pack.ID) (*metalog.PackInfo, error) {
	if p, ok := f.g.packs[id]; ok {
		return &p, nil
	}
	return nil, nil
}

func (f *fold) PutPack(p *metalog.PackInfo) error {
	put(f, f.g.packs, p.ID, *p)
	return nil
}

func (f *fold) Remap(from pack.ID, h pack.Hash) (*pack.Ref, error) {
	if to, ok := f.g.remaps[from][h]; ok {
		return &to, nil
	}
	return nil, nil
}

func (f *fold) PutRemap(from pack.ID, to pack.Ref) error {
	if !f.owned[from] {
		m := maps.Clone(f.g.remaps[from])
		if m == nil {
			m = map[pack.Hash]pack.Ref{}
		}
		put(f, f.g.remaps, from, m)
		f.owned[from] = true
	}
	f.g.remaps[from][to.Hash] = to
	return nil
}

func (f *fold) DeletePack(id pack.ID) error {
	remove(f, f.g.packs, id)
	remove(f, f.g.remaps, id)
	delete(f.owned, id)
	return nil
}

func (f *fold) Floor(stream metalog.ID) (uint64, error) { return f.g.floors[stream], nil }

func (f *fold) TxnSeq(id metalog.TxnID) (uint64, error) {
	if id.N < f.g.floors[id.Stream] {
		return 0, nil
	}
	return txnSeq(f.g.txns[id.Stream], id.N), nil
}

func (f *fold) HasTxn(stream metalog.ID, from uint64) (bool, error) {
	runs := f.g.txns[stream]
	return len(runs) > 0 && runs[len(runs)-1].last >= max(from, f.g.floors[stream]), nil
}

// runs returns the transactions of a stream, to be changed in place.
func (f *fold) runs(stream metalog.ID) []txnRun {
	if !f.owned[stream] {
		put(f, f.g.txns, stream, slices.Clone(f.g.txns[stream]))
		f.owned[stream] = true
	}
	return f.g.txns[stream]
}

func (f *fold) PutTxn(id metalog.TxnID, seq uint64) error {
	runs := f.runs(id.Stream)
	i, _ := slices.BinarySearchFunc(runs, id.N, func(r txnRun, n uint64) int { return cmp.Compare(r.last, n) })
	if i > 0 && runs[i-1].last == id.N-1 && runs[i-1].seq == seq && id.N-runs[i-1].first < metalog.MaxTxns {
		runs[i-1].last = id.N
		return nil
	}
	f.g.txns[id.Stream] = slices.Insert(runs, i, txnRun{id.N, id.N, seq})
	return nil
}

func (f *fold) SetFloor(stream metalog.ID, n uint64) error {
	runs := f.runs(stream)
	i := 0
	for i < len(runs) && runs[i].last < n {
		i++
	}
	runs = runs[i:]
	if len(runs) > 0 {
		runs[0].first = max(runs[0].first, n)
	}
	f.g.txns[stream] = runs
	put(f, f.g.floors, stream, n)
	return nil
}

func (f *fold) DeleteStream(stream metalog.ID) error {
	remove(f, f.g.floors, stream)
	remove(f, f.g.txns, stream)
	delete(f.owned, stream)
	return nil
}

// changeSet has new values for keys, nil to remove them.
type changeSet map[string][]byte

func (s changeSet) sorted() []row {
	rows := make([]row, 0, len(s))
	for k, v := range s {
		rows = append(rows, row{k, v})
	}
	slices.SortFunc(rows, func(a, b row) int { return cmp.Compare(a.key, b.key) })
	return rows
}

// flush brings the inodes that changed into the pages. The fold can go on after
// that.
func (f *fold) flush(ctx context.Context) error {
	if err := f.prove(ctx); err != nil {
		return err
	}
	// A long content is stored beside the others of its folder, so if the file moves
	// it has to be read.
	for {
		for ino, n := range f.nodes {
			if n.enc == nil && n.now != nil && n.now.extLen > 0 && n.now.Parent != n.old.Parent {
				if _, err := f.withContent(ino, n); err != nil && !errors.Is(err, metalog.ErrNotLoaded) {
					return err
				}
			}
		}
		if len(f.missing) == 0 {
			break
		}
		if err := f.loadMissing(ctx); err != nil {
			return err
		}
	}
	entries, inos, contents := changeSet{}, changeSet{}, changeSet{}
	te, ti, tc := f.tables[tEntries], f.tables[tInos], f.tables[tContents]
	// All removals come first, because another inode may have taken the place.
	for _, n := range f.nodes {
		if n.old == nil || n.now == n.old {
			continue
		}
		entries[entryKey(n.old.place())] = nil
		te.rows--
		te.sum.sub(hashRow(tEntries, row{entryKey(n.old.place()), n.raw}))
		inos[inoKey(n.old.Ino)] = nil
		ti.rows--
		ti.sum.sub(hashRow(tInos, placeRow(n.old)))
		if n.now == nil || n.now.Parent != n.old.Parent || n.now.extSum != n.old.extSum {
			for _, k := range n.old.partKeys() {
				contents[k] = nil
				tc.rows--
			}
		}
	}
	for ino, n := range f.nodes {
		if n.now == nil {
			if f.expect != nil {
				f.expect[ino] = sum{}
			}
			continue
		}
		if n.now == n.old {
			continue
		}
		r := row{entryKey(n.now.place()), n.now.encode()}
		if len(entries[r.key]) > 0 {
			return fmt.Errorf("%w: two inodes at %d/%q", ErrMismatch, n.now.Parent, n.now.Name)
		}
		entries[r.key] = r.val
		te.rows++
		h := hashRow(tEntries, r)
		te.sum.add(h)
		if f.expect != nil {
			f.expect[ino] = h
		}
		p := placeRow(n.now)
		if n.old != nil && n.old.place() == n.now.place() {
			delete(inos, p.key)
		} else {
			inos[p.key] = p.val
		}
		ti.rows++
		ti.sum.add(hashRow(tInos, p))
		if n.now.extLen > 0 && (n.old == nil || n.now.Parent != n.old.Parent || n.now.extSum != n.old.extSum) {
			for i, k := range n.now.partKeys() {
				contents[k] = n.enc[i*partSize : min((i+1)*partSize, len(n.enc))]
				tc.rows++
			}
		}
	}
	g, gctx := errgroup.WithContext(ctx)
	g.Go(func() error { return f.c.apply(gctx, te, entries.sorted()) })
	g.Go(func() error { return f.c.apply(gctx, ti, inos.sorted()) })
	g.Go(func() error { return f.c.apply(gctx, tc, contents.sorted()) })
	if err := g.Wait(); err != nil {
		return err
	}
	f.clear()
	return nil
}

// flushGlobals brings the other tables into the pages. This is the last step.
func (f *fold) flushGlobals(ctx context.Context) error {
	for _, id := range globalTables {
		t := f.tables[id]
		changes := f.changed(id)
		for _, r := range changes {
			if old, ok := f.started[id][r.key]; ok {
				t.rows--
				t.sum.sub(hashRow(id, row{r.key, old}))
			}
			if len(r.val) > 0 {
				t.rows++
				t.sum.add(hashRow(id, r))
			}
		}
		if err := f.c.apply(ctx, t, changes); err != nil {
			return err
		}
	}
	return nil
}

// changed returns how a global table differs from the start.
func (f *fold) changed(id tableID) []row {
	now := f.g.rows(id)
	left := maps.Clone(f.started[id])
	var out []row
	for _, r := range now {
		if old, ok := left[r.key]; !ok || string(old) != string(r.val) {
			out = append(out, r)
		}
		delete(left, r.key)
	}
	for k := range left {
		out = append(out, row{k, nil})
	}
	slices.SortFunc(out, func(a, b row) int { return cmp.Compare(a.key, b.key) })
	return out
}
