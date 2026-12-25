package metalog

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"maps"
	"math/rand/v2"
	"slices"
	"testing"
	"time"

	"github.com/tejaswankalluri/open-spacefs/internal/pack"
)

var partialRounds = flag.Int("partial", 25, "random worlds for the tests of partly loaded states")

// partial is a State that has loaded only some folders of a checkpoint. It keeps
// what it knows in l and is what T6-11 has to build in SQLite.
type partial struct {
	t       *testing.T
	l       *layer    // the known inodes, and all that is not in a folder
	base    *MemState // the checkpoint; it can be replaced by a newer one
	loaded  map[uint64]bool
	gone    map[uint64]bool   // inodes that are known not to exist any more
	patches map[uint64]*Patch // of unknown inodes, since the first checkpoint
	loads   int
	inodes  int // that were asked for by number
	unloads int
}

// newPartial starts from a checkpoint with only the folders pick chooses.
func newPartial(t *testing.T, checkpoint *MemState, pick func() bool) *partial {
	all := checkpoint.Clone().l
	l := &layer{pos: all.pos, copies: all.copies, alias: all.alias, packs: all.packs, remaps: all.remaps, floors: all.floors, txns: all.txns}
	p := &partial{t: t, l: l, base: checkpoint.Clone(), loaded: map[uint64]bool{}, gone: map[uint64]bool{}, patches: map[uint64]*Patch{}}
	check(t, l.PutInode(all.inodes[RootIno]))
	for ino, n := range all.inodes {
		if n.Type == TypeDir && pick() {
			p.loadDir(ino)
		}
	}
	return p
}

func (p *partial) clone() *partial {
	c := *p
	c.l = (&MemState{l: p.l}).Clone().l
	c.loaded, c.gone, c.patches = maps.Clone(p.loaded), maps.Clone(p.gone), maps.Clone(p.patches)
	return &c
}

func (p *partial) known(ino uint64) bool { return p.l.inodes[ino] != nil || p.gone[ino] }

// loadInode brings one inode of the checkpoint up to date.
func (p *partial) loadInode(ino uint64) {
	if p.known(ino) {
		return
	}
	n, patch := p.base.l.full(ino), p.patches[ino]
	if n == nil {
		if patch != nil {
			p.t.Errorf("inode %d has changes but is not in the checkpoint", ino)
		}
		p.gone[ino] = true // neither in the checkpoint nor made since
		return
	}
	if patch != nil {
		pos, _ := p.base.l.Position()
		if at := patch.PlaceAt(pos.Seq); at != n.place() {
			p.t.Errorf("inode %d is at %+v in checkpoint %d, looked for at %+v", ino, n.place(), pos.Seq, at)
		}
		p.unlink(ino, patch.At)
		check(p.t, patch.Apply(n))
		delete(p.patches, ino)
	}
	check(p.t, p.l.PutInode(n))
}

// loadDir makes all entries of a directory known.
func (p *partial) loadDir(dir uint64) {
	if p.loaded[dir] {
		return
	}
	for ino, n := range p.base.l.inodes {
		if n.Parent == dir && ino != RootIno {
			p.loadInode(ino)
		}
	}
	for ino, patch := range maps.Clone(p.patches) { // moved in from elsewhere
		if patch.At.Parent == dir {
			p.loadInode(ino)
		}
	}
	p.loaded[dir] = true
}

// link and unlink keep the entry of an unknown inode, as far as that is known.
func (p *partial) link(ino uint64, at Place) {
	set(&p.l.names, childKey{at.Parent, at.Name}, ino)
	p.l.count(at.Parent, 1)
}

func (p *partial) unlink(ino uint64, at Place) {
	if k := (childKey{at.Parent, at.Name}); p.l.names[k] == ino {
		delete(p.l.names, k)
		p.l.count(at.Parent, -1)
	}
}

func (p *partial) Load(_ context.Context, need []*NotLoadedError) error {
	p.loads++
	for _, n := range need {
		if n.Entries {
			p.loadDir(n.Ino)
		} else {
			p.inodes++
			p.loadInode(n.Ino)
		}
	}
	return nil
}

// partialTx is the View and Tx of a partial state.
type partialTx struct {
	*layer
	p *partial
}

func (x partialTx) Inode(ino uint64) (*Inode, error) {
	if !x.p.known(ino) {
		return nil, &NotLoadedError{Ino: ino}
	}
	return x.layer.Inode(ino)
}

func (x partialTx) Content(ino uint64) (*Content, error) {
	if !x.p.known(ino) {
		return nil, &NotLoadedError{Ino: ino}
	}
	return x.layer.Content(ino)
}

func (x partialTx) Child(dir uint64, name string) (uint64, error) {
	if ino, _ := x.layer.Child(dir, name); ino != 0 || x.p.loaded[dir] {
		return ino, nil
	}
	return 0, &NotLoadedError{Ino: dir, Entries: true, Name: name}
}

func (x partialTx) ChildCount(dir uint64) (int64, error) {
	if !x.p.loaded[dir] {
		return 0, &NotLoadedError{Ino: dir, Entries: true}
	}
	return x.layer.ChildCount(dir)
}

func (x partialTx) PutInode(n *Inode) error {
	if x.p.gone[n.Ino] || !x.p.known(n.Ino) {
		if x.p.patches[n.Ino] != nil {
			return fmt.Errorf("put of inode %d, which is not loaded", n.Ino)
		}
		delete(x.p.gone, n.Ino)
		if n.Type == TypeDir {
			x.p.loaded[n.Ino] = true
		}
	}
	return x.layer.PutInode(n)
}

func (x partialTx) DeleteInode(ino uint64) error {
	x.p.gone[ino] = true
	return x.layer.DeleteInode(ino)
}

func (x partialTx) Patch(ino uint64, c *Change) error {
	if x.p.known(ino) {
		return fmt.Errorf("patch of inode %d, which is loaded", ino)
	}
	if c.Seq != x.p.l.pos.Seq+1 {
		return fmt.Errorf("change of segment %d after %d", c.Seq, x.p.l.pos.Seq)
	}
	next := Patch{}
	if old := x.p.patches[ino]; old != nil {
		next = *old
	}
	if err := next.Add(c); err != nil {
		return err
	}
	x.p.unlink(ino, c.At)
	// The index of conflict copies is complete, so it knows this one.
	for k, copied := range x.layer.copies {
		if copied == ino && (c.Removed || c.Content != nil) {
			delete(x.layer.copies, k)
			if !c.Removed {
				x.layer.copies[copyKey{k.origin, c.Ver}] = ino
			}
			break
		}
	}
	if c.Removed {
		delete(x.p.patches, ino)
		x.p.gone[ino] = true
		return nil
	}
	x.p.link(ino, next.At)
	x.p.patches[ino] = &next
	return nil
}

func (p *partial) View(_ context.Context, fn func(View) error) error { return fn(partialTx{p.l, p}) }

func (p *partial) Init(context.Context, ID) error {
	return errors.New("a partial state starts from a checkpoint")
}

func (p *partial) Apply(_ context.Context, s *Segment) error {
	next := p.clone()
	// The layer of a partial state is whole: dropped entries must not stay as nil.
	if err := ApplySegment(partialTx{next.l, next}, s); err != nil {
		return err
	}
	next.tidy()
	*p = *next
	return nil
}

// unload forgets the entries of a folder that are as in the checkpoint.
func (p *partial) unload(dir uint64) {
	delete(p.loaded, dir)
	for ino, n := range maps.Clone(p.l.inodes) {
		old := p.base.l.inodes[ino]
		if n.Parent != dir || ino == RootIno || old == nil {
			continue
		}
		var now, then Digest
		check(p.t, errors.Join(now.Inode(n, p.l.contents[ino]), then.Inode(old, p.base.l.contents[ino])))
		if now == then {
			delete(p.l.inodes, ino)
			delete(p.l.contents, ino)
			p.unlink(ino, n.place())
			p.unloads++
		}
	}
}

// tidy removes the entries that hide something, as there is nothing below.
func (p *partial) tidy() {
	l := p.l
	maps.DeleteFunc(l.inodes, func(_ uint64, n *Inode) bool { return n == nil })
	maps.DeleteFunc(l.contents, func(_ uint64, c *Content) bool { return c == nil })
	maps.DeleteFunc(l.names, func(_ childKey, n uint64) bool { return n == 0 })
	maps.DeleteFunc(l.copies, func(_ copyKey, n uint64) bool { return n == 0 })
	maps.DeleteFunc(l.alias, func(_, n uint64) bool { return n == 0 })
	maps.DeleteFunc(l.packs, func(_ pack.ID, x *PackInfo) bool { return x == nil })
	maps.DeleteFunc(l.floors, func(_ ID, n uint64) bool { return n == 0 })
	l.unmapped = nil
}

// compare checks everything the state claims to know against the whole truth.
func (p *partial) compare(truth *MemState) {
	p.t.Helper()
	x := partialTx{p.l, p}
	for ino := range truth.l.inodes {
		if n, err := x.Inode(ino); err == nil {
			var got, want Digest
			if n == nil {
				p.t.Fatalf("inode %d is said to be gone", ino)
			}
			check(p.t, errors.Join(got.Inode(n, p.l.contents[ino]), want.Inode(truth.l.inodes[ino], truth.l.contents[ino])))
			if got != want {
				p.t.Fatalf("inode %d is %+v, want %+v", ino, p.l.full(ino), truth.l.full(ino))
			}
		}
		if p.loaded[ino] {
			got, _ := x.ChildCount(ino)
			if want, _ := truth.l.ChildCount(ino); got != want {
				p.t.Fatalf("directory %d has %d entries, want %d", ino, got, want)
			}
		}
	}
	for ino := range p.l.inodes {
		if truth.l.inodes[ino] == nil {
			p.t.Fatalf("inode %d does not exist", ino)
		}
	}
	for k, want := range truth.l.names {
		if got, err := x.Child(k.parent, k.name); err == nil && got != want {
			p.t.Fatalf("entry %+v is %d, want %d", k, got, want)
		}
	}
	for k, got := range p.l.names {
		if truth.l.names[k] != got {
			p.t.Fatalf("entry %+v is %d, want %d", k, got, truth.l.names[k])
		}
	}
	if !maps.Equal(p.l.copies, truth.l.copies) {
		p.t.Fatalf("copies are %v, want %v", p.l.copies, truth.l.copies)
	}
}

func (p *partial) loadAll(truth *MemState) {
	for ino, n := range truth.l.inodes {
		if n.Type == TypeDir {
			p.loadDir(ino)
		}
	}
	// What moved into a folder after that was loaded is known by name only.
	for ino := range maps.Clone(p.patches) {
		p.loadInode(ino)
	}
	p.compare(truth)
	if len(p.patches) != 0 {
		p.t.Errorf("%d patches were never used", len(p.patches))
	}
	if p.l.digest() != truth.Digest() {
		p.t.Error("fully loaded, the state is another one")
	}
	checkTree(p.t, &MemState{l: p.l})
}

// randomOps makes a transaction of a user who sees st.
func randomOps(r *rand.Rand, st *MemState) []Op {
	var all, dirs, files []*Inode
	for _, ino := range slices.Sorted(maps.Keys(st.l.inodes)) {
		n := st.l.inodes[ino]
		switch n.Type {
		case TypeDir:
			dirs = append(dirs, n)
		case TypeFile:
			files = append(files, n)
		}
		if ino != RootIno {
			all = append(all, n)
		}
	}
	dir := func() uint64 { return dirs[r.IntN(len(dirs))].Ino }
	name := func() string { return fmt.Sprintf("n%d", r.IntN(5)) }
	body := func() string { return fmt.Sprint(r.Uint32()) }
	k := r.IntN(14)
	switch {
	case k < 3 || len(all) == 0:
		return []Op{newFile(dir(), name(), body())}
	case k < 6:
		d := newDir(dir(), name())
		return []Op{d, newFile(d.Inode.Ino, name(), body())}
	case k < 9 && len(files) > 0:
		return []Op{edit(files[r.IntN(len(files))], body())}
	}
	n := all[r.IntN(len(all))]
	mv := &Rename{Ino: n.Ino, Seen: n.Ver, SeenInLog: r.IntN(4) > 0, Parent: dir(), Name: name(), ParentName: "moved"}
	switch {
	case k < 11:
		if old := st.l.inodes[st.l.names[childKey{mv.Parent, mv.Name}]]; old != nil && old.Ino != n.Ino {
			mv.Replace, mv.ReplaceSeen = old.Ino, old.Ver
		}
		return []Op{mv}
	case k < 12:
		return []Op{&SetAttr{Ino: n.Ino, Seen: n.Ver, SeenInLog: true, Mode: ptr(uint32(r.IntN(MaxMode)))}}
	case k < 13 && n.Type == TypeFile:
		c := *st.l.contents[n.Ino]
		return []Op{&Relocate{Ino: n.Ino, Ver: n.Ver, Content: c}}
	}
	return []Op{&Remove{Ino: n.Ino, Seen: n.Ver}}
}

// TestPartialReplay: replicas with random folders loaded apply every segment
// without loading anything, know nothing wrong at any time, and are equal to the
// others once everything is loaded, also from a newer checkpoint.
func TestPartialReplay(t *testing.T) {
	patched, moved, unloaded := 0, 0, 0
	for seed := range uint64(*partialRounds) {
		r := rand.New(rand.NewPCG(seed, 21))
		b := newSpace(t)
		a, c := newMachine(t, b, "A"), newMachine(t, b, "C")
		at := []*MemState{a.st.Clone()} // by segment
		for range 120 {
			m := []*machine{a, c}[r.IntN(2)] // the other one falls behind
			if r.IntN(4) == 0 {
				m.sync()
			}
			_, err := m.try(randomOps(r, m.st)...)
			if rej := (*RejectError)(nil); err != nil && !errors.As(err, &rej) {
				t.Fatal(err)
			}
		}
		full := newMachine(t, b, "F")
		segs := readLog(t, b)
		for _, s := range segs {
			check(t, full.st.Apply(t.Context(), s))
			at = append(at, full.st.Clone())
		}
		for range 3 {
			from := r.IntN(len(at))
			percent := r.IntN(80)
			p := newPartial(t, at[from], func() bool { return r.IntN(100) < percent })
			for i := from; i < len(segs); i++ {
				loads := p.loads
				if err := p.Apply(t.Context(), segs[i]); err != nil {
					t.Fatalf("seed %d: segment %d: %v", seed, i+1, err)
				}
				check(t, p.Apply(t.Context(), segs[i])) // a no-op
				if p.loads != loads {
					t.Fatal("a reader had to load something")
				}
				for _, x := range p.patches {
					patched++
					moved += len(x.Moves)
				}
				p.compare(at[i+1])
				if r.IntN(15) == 0 { // a newer checkpoint, but not newer than the state
					old, _ := p.base.l.Position()
					p.base = at[int(old.Seq)+r.IntN(i+2-int(old.Seq))].Clone()
				}
				if r.IntN(8) == 0 {
					for _, ino := range slices.Sorted(maps.Keys(p.loaded)) {
						if r.IntN(2) == 0 {
							p.unload(ino)
						}
					}
					p.compare(at[i+1])
				}
				if r.IntN(15) == 0 {
					for ino, n := range at[i+1].l.inodes {
						if n.Type == TypeDir && r.IntN(4) == 0 {
							p.loadDir(ino)
						}
					}
					p.compare(at[i+1])
				}
			}
			unloaded += p.unloads
			p.loadAll(at[len(segs)])
		}
		if t.Failed() {
			t.Fatalf("seed %d", seed)
		}
	}
	if patched == 0 || moved == 0 || unloaded == 0 {
		t.Errorf("%d patches, %d moves, %d unloaded: nothing was tested", patched, moved, unloaded)
	}
}

// TestPartialWriter: a writer with a partly loaded state decides exactly as one
// that has everything, and loads only what it needs.
func TestPartialWriter(t *testing.T) {
	loads, refused, taken, diverted, unloaded := 0, 0, 0, 0, 0
	for seed := range uint64(*partialRounds) {
		r := rand.New(rand.NewPCG(seed, 22))
		b := newSpace(t)
		full := newMachine(t, b, "F")
		for range 60 {
			_, _ = full.try(randomOps(r, full.st)...)
		}
		st := newPartial(t, full.st, func() bool { return r.IntN(4) == 0 })
		l := must[*Log](t)(open(t.Context(), Config{Backend: b, Space: testSpace, Host: "P", State: st}, func(l *Log) { l.retry = fastRetry }))
		stream := NewID()
		seen := full.st.Clone()
		used := slices.Sorted(maps.Keys(seen.l.inodes))[1:]
		for i := range 60 {
			if r.IntN(3) == 0 {
				_, _ = full.try(randomOps(r, full.st)...)
			}
			if r.IntN(5) == 0 {
				full.sync()
				seen = full.st.Clone()
			}
			full.sync()
			check(t, l.CatchUp(t.Context()))
			ops := randomOps(r, seen) // seen is old
			if c, ok := ops[0].(*Create); ok && len(ops) == 1 {
				if r.IntN(3) == 0 && len(used) > 0 { // it may be gone, or somewhere else
					c.Inode.Ino = used[r.IntN(len(used))]
				}
				used = append(used, c.Inode.Ino)
			}
			want, wantErr := newResolver("P", time.Now(), full.st.l).run(ops)
			got, err := l.Commit(t.Context(), Request{ID: TxnID{stream, uint64(i + 1)}, Ops: ops})
			var a, b *RejectError
			if errors.As(wantErr, &a) != errors.As(err, &b) || err != nil && b == nil || a != nil && a.Error() != b.Error() {
				t.Fatalf("seed %d: %T: got %v, want %v", seed, ops[0], err, wantErr)
			}
			if err != nil {
				if refused++; errors.Is(err, ErrInodeExists) {
					taken++
				}
				continue
			}
			for i, e := range got.Effects {
				if w := want[i]; e.Diverted != w.Diverted || e.Unseen != w.Unseen || e.Name != w.Name || !e.Diverted && e != w {
					t.Fatalf("seed %d: %T: got %+v, want %+v", seed, ops[i], e, w)
				}
				if e.Diverted {
					diverted++
				}
			}
			full.sync()
			st.compare(full.st)
		}
		check(t, l.Close(t.Context()))
		loads += st.loads
		for ino, n := range full.st.l.inodes {
			if n.Type == TypeDir && !st.loaded[ino] {
				unloaded++
			}
		}
		st.loadAll(full.st)
		if t.Failed() {
			t.Fatalf("seed %d", seed)
		}
	}
	if loads == 0 || refused == 0 || taken == 0 || diverted == 0 || unloaded == 0 {
		t.Errorf("%d loads, %d refusals, %d numbers taken, %d diverted, %d folders never loaded: something was not tested", loads, refused, taken, diverted, unloaded)
	}
}

// TestPartialNeedsLoader: without a way to load, a writer fails and commits
// nothing.
func TestPartialNeedsLoader(t *testing.T) {
	b := newSpace(t)
	m := newMachine(t, b, "A")
	d := newDir(RootIno, "d")
	m.do(d)
	type noLoad struct{ State }
	st := noLoad{newPartial(t, m.st, func() bool { return false })}
	l := must[*Log](t)(open(t.Context(), Config{Backend: b, Space: testSpace, State: st}, func(l *Log) { l.retry = fastRetry }))
	defer l.Close(t.Context())
	_, err := l.Commit(t.Context(), Request{ID: TxnID{NewID(), 1}, Ops: []Op{newFile(d.Inode.Ino, "f", "x")}})
	wantErr(t, err, ErrNotLoaded)
	// Nor does it help if Load gets nothing.
	idle := idleLoader{noLoad{newPartial(t, m.st, func() bool { return false })}}
	l2 := must[*Log](t)(open(t.Context(), Config{Backend: b, Space: testSpace, State: idle}, func(l *Log) { l.retry = fastRetry }))
	defer l2.Close(t.Context())
	_, err = l2.Commit(t.Context(), Request{ID: TxnID{NewID(), 1}, Ops: []Op{newFile(d.Inode.Ino, "f", "x")}})
	wantErr(t, err, ErrNotLoaded)
	if n := len(readLog(t, b)); n != 1 {
		t.Errorf("%d segments", n)
	}
}

type idleLoader struct{ State }

func (idleLoader) Load(context.Context, []*NotLoadedError) error { return nil }

// evictor is a State that keeps only what the last Load asked for.
type evictor struct {
	*partial
	fresh func() *partial
}

func (e *evictor) Load(ctx context.Context, need []*NotLoadedError) error {
	loads := e.loads
	*e.partial = *e.fresh()
	e.loads = loads
	return e.partial.Load(ctx, need[:1])
}

// TestPartialEvictor: a State that breaks the rule for Load gets an error, not an
// endless loop.
func TestPartialEvictor(t *testing.T) {
	b := newSpace(t)
	m := newMachine(t, b, "A")
	from, to := newDir(RootIno, "from"), newDir(RootIno, "to")
	f := newFile(from.Inode.Ino, "f", "x")
	m.do(from, to, f)
	fresh := func() *partial { return newPartial(t, m.st, func() bool { return false }) }
	st := &evictor{fresh(), fresh}
	l := must[*Log](t)(open(t.Context(), Config{Backend: b, Space: testSpace, State: st}, func(l *Log) { l.retry = fastRetry }))
	defer l.Close(t.Context())
	_, err := l.Commit(t.Context(), Request{ID: TxnID{NewID(), 1}, Ops: []Op{
		&Rename{Ino: f.Inode.Ino, Seen: f.Inode.Ver, Parent: to.Inode.Ino, Name: "g"}}})
	wantErr(t, err, ErrNotLoaded)
	if st.loads > 10 {
		t.Errorf("%d loads", st.loads)
	}
}

// endless is a State that always lacks something else to know the name f.
type endless struct {
	State
	loads uint64
}

type endlessView struct {
	View
	n uint64
}

func (e *endless) View(ctx context.Context, fn func(View) error) error {
	return e.State.View(ctx, func(v View) error { return fn(endlessView{v, e.loads}) })
}
func (e *endless) Load(context.Context, []*NotLoadedError) error { e.loads++; return nil }
func (v endlessView) Child(dir uint64, name string) (uint64, error) {
	if name != "f" {
		return v.View.Child(dir, name)
	}
	return 0, &NotLoadedError{Ino: 100 + v.n, Entries: true}
}

func TestLoadsAreLimited(t *testing.T) {
	st := &endless{State: NewMemState()}
	l := must[*Log](t)(open(t.Context(), Config{Backend: newSpace(t), Space: testSpace, State: st}, func(l *Log) { l.retry = fastRetry }))
	defer l.Close(t.Context())
	check(t, l.enter(t.Context()))
	l.Submit(Request{ID: TxnID{NewID(), 1}, Ops: []Op{newFile(RootIno, "fine", "x")}})
	k := l.Submit(Request{ID: TxnID{NewID(), 1}, Ops: []Op{newFile(RootIno, "f", "x")}})
	l.leave()
	_, err := k.Wait(t.Context())
	wantErr(t, err, ErrNotLoaded)
	if st.loads != maxLoads {
		t.Errorf("%d loads", st.loads)
	}
}

// TestLoadsOfLongQueue: getting on with the queue starts the count again.
func TestLoadsOfLongQueue(t *testing.T) {
	st := &stepwise{State: NewMemState(), known: map[string]int{}}
	l := must[*Log](t)(open(t.Context(), Config{Backend: newSpace(t), Space: testSpace, State: st}, func(l *Log) { l.retry = fastRetry }))
	defer l.Close(t.Context())
	check(t, l.enter(t.Context()))
	a := l.Submit(Request{ID: TxnID{NewID(), 1}, Ops: []Op{newFile(RootIno, "a", "x")}})
	b := l.Submit(Request{ID: TxnID{NewID(), 1}, Ops: []Op{newFile(RootIno, "b", "x")}})
	l.leave()
	must[Result](t)(a.Wait(t.Context()))
	must[Result](t)(b.Wait(t.Context()))
	if st.loads <= maxLoads {
		t.Errorf("only %d loads: nothing was tested", st.loads)
	}
}

// stepwise is a State that needs many loads, one after the other, to know a name.
type stepwise struct {
	State
	known map[string]int
	loads int
}

type stepwiseView struct {
	View
	s *stepwise
}

const steps = maxLoads * 2 / 3

func (s *stepwise) View(ctx context.Context, fn func(View) error) error {
	return s.State.View(ctx, func(v View) error { return fn(stepwiseView{v, s}) })
}

func (s *stepwise) Load(_ context.Context, need []*NotLoadedError) error {
	s.loads++
	s.known[need[0].Name[:1]]++
	return nil
}

func (v stepwiseView) Child(dir uint64, name string) (uint64, error) {
	for _, first := range []string{"a", name} { // b needs what a needs, and then more
		if n := v.s.known[first]; n < steps {
			return 0, &NotLoadedError{Ino: dir, Entries: true, Name: fmt.Sprint(first, n)}
		}
	}
	return v.View.Child(dir, name)
}

// byFolder is a State that loads the whole folder of an inode.
type byFolder struct{ *partial }

func (p byFolder) Load(ctx context.Context, need []*NotLoadedError) error {
	check(p.t, p.partial.Load(ctx, need))
	for _, n := range need {
		if in := p.l.inodes[n.Ino]; !n.Entries && in != nil {
			p.loadDir(in.Parent)
		}
	}
	return nil
}

// TestPartialManyRemoves: someone deletes a lot offline and starts again. That
// must not take one load for each file.
func TestPartialManyRemoves(t *testing.T) {
	const folders, each = 300, 4
	var ops []Op
	var files []*Create
	for i := range folders {
		d := newDir(RootIno, fmt.Sprint("d", i))
		ops = append(ops, d)
		for j := range each {
			f := newFile(d.Inode.Ino, fmt.Sprint("f", j), "x")
			ops, files = append(ops, f), append(files, f)
		}
	}
	for name, tc := range map[string]struct {
		state func(*partial) State
		loads int
	}{
		"inodes":  {func(p *partial) State { return p }, folders*each/maxMissing + 1},
		"folders": {func(p *partial) State { return byFolder{p} }, folders*each/maxMissing + 1},
	} {
		b := newSpace(t)
		first := newMachine(t, b, "A")
		first.do(ops...)
		p := newPartial(t, first.st, func() bool { return false })
		l := must[*Log](t)(open(t.Context(), Config{Backend: b, Space: testSpace, State: tc.state(p)}, func(l *Log) { l.retry = fastRetry }))
		check(t, l.enter(t.Context()))
		stream := NewID()
		var tickets []*Ticket
		for i, f := range files {
			tickets = append(tickets, l.Submit(Request{ID: TxnID{stream, uint64(i + 1)}, Ops: []Op{&Remove{Ino: f.Inode.Ino, Seen: f.Inode.Ver}}, Resubmit: true}))
		}
		l.leave()
		for _, k := range tickets {
			must[Result](t)(k.Wait(t.Context()))
		}
		if p.loads > tc.loads {
			t.Errorf("%s: %d loads for %d files, want %d", name, p.loads, len(files), tc.loads)
		}
		check(t, l.Close(t.Context()))
		first.sync()
		if n := len(first.st.l.inodes); n != folders+1 {
			t.Errorf("%s: %d inodes are left", name, n)
		}
		p.loadAll(first.st)
	}
}

// vagueTx is a Tx whose ChildCount returns something along with the error.
type vagueTx struct{ partialTx }

func (vagueTx) ChildCount(dir uint64) (int64, error) {
	return 3, &NotLoadedError{Ino: dir, Entries: true}
}

// TestCountWithError: a count that comes with an error means nothing.
func TestCountWithError(t *testing.T) {
	m := newMachine(t, newSpace(t), "A")
	d := newDir(RootIno, "d")
	m.do(d)
	p := newPartial(t, m.st, func() bool { return false })
	p.loadInode(d.Inode.Ino)
	rec := &RemoveRecord{Ino: d.Inode.Ino, At: Place{RootIno, "d"}}
	wantErr(t, applier{tx: vagueTx{partialTx{p.l, p}}, seq: 2}.record(rec), ErrNotLoaded)
	check(t, applier{tx: vagueTx{partialTx{p.l, p}}, seq: 2, lenient: true}.record(rec))
}

// TestPartialNumbers: a writer makes sure that nobody has the inode numbers of a
// Create, as a complete state would stop at a second inode of the same number. It
// need not have been submitted before: the state folder may be a copy.
func TestPartialNumbers(t *testing.T) {
	for _, again := range []bool{false, true} {
		t.Run(fmt.Sprint("resubmitted ", again), func(t *testing.T) { testPartialNumbers(t, again) })
	}
}

func testPartialNumbers(t *testing.T, again bool) {
	b := newSpace(t)
	m := newMachine(t, b, "A")
	d1, d2 := newDir(RootIno, "d1"), newDir(RootIno, "d2")
	f, d := newFile(d1.Inode.Ino, "f", "x"), newDir(d1.Inode.Ino, "sub")
	m.do(d1, d2, f, d)
	m.do(&Rename{Ino: f.Inode.Ino, Seen: f.Inode.Ver, Parent: d2.Inode.Ino, Name: "g"})
	m.do(&Rename{Ino: d.Inode.Ino, Parent: d2.Inode.Ino, Name: "sub2"})
	m.do(newDir(d1.Inode.Ino, "sub")) // a second attempt at d would merge with it: an alias
	st := newPartial(t, m.st, func() bool { return false })
	l := must[*Log](t)(open(t.Context(), Config{Backend: b, Space: testSpace, State: st}, func(l *Log) { l.retry = fastRetry }))
	defer l.Close(t.Context())
	st.loadDir(RootIno)
	st.loadDir(d1.Inode.Ino) // so nothing but the number is missing
	for _, op := range []Op{f, d} {
		_, err := l.Commit(t.Context(), Request{ID: TxnID{NewID(), 1}, Ops: []Op{op}, Resubmit: again})
		wantErr(t, err, ErrInodeExists)
	}
	m.sync() // does not stop

	// After a restart there may be many. They are looked up together, and one that is
	// taken holds up no other.
	st.loads = 0
	check(t, l.enter(t.Context()))
	stream := NewID()
	var tickets []*Ticket
	for i := range 200 {
		op := newFile(d1.Inode.Ino, fmt.Sprint(i), "x")
		if i == 100 {
			op.Inode.Ino = f.Inode.Ino
		}
		tickets = append(tickets, l.Submit(Request{ID: TxnID{stream, uint64(i + 1)}, Ops: []Op{op}, Resubmit: again}))
	}
	l.leave()
	for i, k := range tickets {
		if _, err := k.Wait(t.Context()); i == 100 {
			wantErr(t, err, ErrInodeExists)
		} else {
			check(t, err)
		}
	}
	if st.loads > 3 {
		t.Errorf("%d loads for 200 new files", st.loads)
	}
	m.sync()
	st.loadAll(m.st)
}

// TestPartialDeadFolder: the folder that takes the place of a deleted one has a
// new number each time the Log decides, and no checkpoint knows it.
func TestPartialDeadFolder(t *testing.T) {
	b := newSpace(t)
	m := newMachine(t, b, "A")
	d := newDir(RootIno, "d")
	m.do(d)
	m.do(&Remove{Ino: d.Inode.Ino})
	st := newPartial(t, m.st, func() bool { return false })
	l := must[*Log](t)(open(t.Context(), Config{Backend: b, Space: testSpace, State: st}, func(l *Log) { l.retry = fastRetry }))
	defer l.Close(t.Context())
	op := newFile(d.Inode.Ino, "f", "x")
	op.ParentName = "d"
	res := must[Result](t)(l.Commit(t.Context(), Request{ID: TxnID{NewID(), 1}, Ops: []Op{op}}))
	if !res.Effects[0].Diverted || st.loads > 3 {
		t.Errorf("%+v after %d loads", res, st.loads)
	}
	m.sync()
	st.loadAll(m.st)
}

// TestWriterIsStrict: a record is never published on the strength of something
// that is not loaded, even if the resolver forgot to look.
func TestWriterIsStrict(t *testing.T) {
	m := newMachine(t, newSpace(t), "A")
	d, sub, f := newDir(RootIno, "d"), newDir(RootIno, "sub"), newFile(RootIno, "f", "x")
	in := newDir(d.Inode.Ino, "in")
	m.do(d, sub, f, in)
	at := func(n Inode) Place { return Place{n.Parent, n.Name} }
	for name, tc := range map[string]struct {
		rec  Record
		load []uint64 // inodes that are loaded
	}{
		"write":           {rec: &WriteRecord{Ino: f.Inode.Ino, At: at(f.Inode), Base: f.Inode.Ver, Ver: 1}},
		"attributes":      {rec: &AttrRecord{Ino: f.Inode.Ino, At: at(f.Inode), Mode: ptr(uint32(1))}},
		"relocate":        {rec: &RelocateRecord{Ino: f.Inode.Ino, At: at(f.Inode), Ver: f.Inode.Ver, Content: f.Inode.Content}},
		"remove":          {rec: &RemoveRecord{Ino: f.Inode.Ino, At: at(f.Inode)}},
		"remove folder":   {&RemoveRecord{Ino: d.Inode.Ino, At: at(d.Inode)}, []uint64{d.Inode.Ino}},
		"alias":           {rec: &AliasRecord{Ino: 77, To: d.Inode.Ino}},
		"create, parent":  {rec: newFileRecord(d.Inode.Ino, "f")},
		"create, name":    {newFileRecord(d.Inode.Ino, "f"), []uint64{d.Inode.Ino}},
		"rename":          {rec: &RenameRecord{Ino: f.Inode.Ino, At: at(f.Inode), Parent: 1, Name: "y"}},
		"rename, replace": {&RenameRecord{Ino: sub.Inode.Ino, At: at(sub.Inode), Parent: 1, Name: "d", Replaced: d.Inode.Ino}, []uint64{sub.Inode.Ino}},
	} {
		st := newPartial(t, m.st, func() bool { return false })
		for _, ino := range tc.load {
			st.loadInode(ino)
		}
		tx := &layer{base: partialTx{st.l, st}}
		if err := (applier{tx: tx, seq: 9}).record(tc.rec); !errors.Is(err, ErrNotLoaded) {
			t.Errorf("%s: %v", name, err)
		}
	}
}

func newFileRecord(parent uint64, name string) *CreateRecord {
	return &CreateRecord{newFile(parent, name, "").Inode}
}

// TestPartialBatch: what a batch lacks is loaded at once, not one by one.
func TestPartialBatch(t *testing.T) {
	b := newSpace(t)
	m := newMachine(t, b, "A")
	var dirs []uint64
	for i := range 50 {
		d := newDir(RootIno, fmt.Sprint(i))
		m.do(d)
		dirs = append(dirs, d.Inode.Ino)
	}
	same := newFile(dirs[0], "same", "x")
	m.do(same)
	st := newPartial(t, m.st, func() bool { return false })
	st.loadDir(RootIno)
	l := must[*Log](t)(open(t.Context(), Config{Backend: b, Space: testSpace, State: st}, func(l *Log) { l.retry = fastRetry }))
	defer l.Close(t.Context())
	check(t, l.enter(t.Context()))
	stream := NewID()
	var last *Ticket
	for i := range 2 * maxMissing { // all lack the same, which counts once
		l.Submit(Request{ID: TxnID{NewID(), 1}, Ops: []Op{&SetAttr{Ino: same.Inode.Ino, Seen: same.Inode.Ver, Mode: ptr(uint32(i % 512))}}})
	}
	for i, d := range dirs {
		in := newDir(d, "in") // and something that depends on the one before
		in.Inode.Ino = l.NewIno()
		last = l.Submit(Request{ID: TxnID{stream, uint64(2*i + 1)}, Ops: []Op{in}})
		last = l.Submit(Request{ID: TxnID{stream, uint64(2*i + 2)}, Ops: []Op{withIno(l.NewIno(), in.Inode.Ino, "f")}})
	}
	made := newDir(dirs[0], "short") // its emptiness needs no look at the checkpoint
	made.Inode.Ino = l.NewIno()
	l.Submit(Request{ID: TxnID{stream, 1000}, Ops: []Op{made}})
	last = l.Submit(Request{ID: TxnID{stream, 1001}, Ops: []Op{&Remove{Ino: made.Inode.Ino}}})
	l.leave()
	must[Result](t)(last.Wait(t.Context()))
	if st.loads != 1 {
		t.Errorf("%d loads for one batch", st.loads)
	}
	m.sync()
	st.loadAll(m.st)
}

func TestPatchAdd(t *testing.T) {
	a, b, c := Place{1, "a"}, Place{2, "b"}, Place{3, "c"}
	var p Patch
	check(t, p.Add(&Change{Seq: 4, At: a, Mode: ptr(uint32(1))}))
	check(t, p.Add(&Change{Seq: 5, At: a, To: &b}))
	check(t, p.Add(&Change{Seq: 5, At: b, Mtime: ptr(int64(7))}))
	check(t, p.Add(&Change{Seq: 9, At: b, To: &c}))
	for seq, want := range map[uint64]Place{3: a, 4: a, 5: b, 8: b, 9: c, 20: c} {
		if got := p.PlaceAt(seq); got != want {
			t.Errorf("at %d: %+v", seq, got)
		}
	}
	again := p
	check(t, again.Add(&Change{Seq: 10, At: c, Mode: ptr(uint32(2)), Mtime: ptr(int64(8))}))
	if *again.Mode != 2 || *again.Mtime != 8 || *p.Mode != 1 {
		t.Errorf("the second change of attributes is lost: %+v", again)
	}
	written := Patch{}
	check(t, written.Add(&Change{Seq: 4, At: a, Ver: 9, Content: &Content{}}))
	for _, typ := range []FileType{TypeDir, TypeSymlink} {
		wantErr(t, written.Apply(&Inode{Ino: 9, Parent: 1, Name: "a", Type: typ}), ErrDiverged)
	}
	one, two := p, p // a State that rolls back goes on from the same Patch twice
	check(t, one.Add(&Change{Seq: 10, At: c, To: &a}))
	three := one
	check(t, three.Add(&Change{Seq: 11, At: a, To: &c}))
	check(t, one.Add(&Change{Seq: 11, At: a, To: &b}))
	check(t, two.Add(&Change{Seq: 10, At: c, To: &b}))
	if one.Moves[3].To != b || three.Moves[3].To != c || two.PlaceAt(10) != b || len(p.Moves) != 2 {
		t.Errorf("patches share their moves: %+v, %+v", one, three)
	}
	wantErr(t, p.Add(&Change{Seq: 10, At: b}), ErrDiverged)
	wantErr(t, p.Add(&Change{Seq: 8, At: c}), ErrDiverged)
	wantErr(t, p.Apply(&Inode{Ino: RootIno, Type: TypeDir}), ErrDiverged)
	n := Inode{Ino: 9, Parent: 1, Name: "a", Type: TypeFile, Ver: 3}
	check(t, p.Apply(&n))
	if n.place() != c || n.Mode != 1 || n.Mtime != 7 || n.Ver != 3 {
		t.Errorf("%+v", n)
	}
	check(t, p.Add(&Change{Seq: 10, At: c, Removed: true}))
	wantErr(t, p.Add(&Change{Seq: 11, At: c}), ErrDiverged)
	wantErr(t, p.Apply(&n), ErrDiverged)
}
