package metalog

import (
	"testing"

	"github.com/tejaswankalluri/open-spacefs/internal/pack"
)

// TestForgetting runs the life of a compacted pack to its end, and drops what
// else would stay in the state forever.
func TestForgetting(t *testing.T) {
	b := newSpace(t)
	m, late := newMachine(t, b, "A"), newMachine(t, b, "B")
	p1, p2, orphan := pack.NewID(), pack.NewID(), pack.NewID()
	add := func(id pack.ID) Op { return &AddPack{Pack: id, Size: 1000, Kind: pack.KindData} }
	reject := func(want error, ops ...Op) {
		t.Helper()
		_, err := m.try(ops...)
		wantErr(t, err, want)
	}
	old, moved := testRef(p1, "one", 10), testRef(p2, "one", 10)
	f := newFile(RootIno, "f", "")
	inline := InlineChunk([]byte("tail"))
	f.Inode.Content = NewContent(PackedChunk(old), inline)
	m.do(add(p1), f)

	relocate := func(chunks ...Chunk) *Relocate {
		return &Relocate{Ino: f.Inode.Ino, Ver: f.Inode.Ver, Content: NewContent(chunks...)}
	}
	reject(ErrPackNotLive, relocate(PackedChunk(moved), inline))
	m.do(add(p2), &SetPackState{p1, PackRetiring}, &RemapChunk{p1, moved})
	reject(ErrInvalid, relocate(inline, PackedChunk(moved)))
	reject(ErrInvalid, relocate(PackedChunk(moved)))
	reject(ErrInvalid, relocate(PackedChunk(testRef(p2, "two", 10)), inline))
	stale := relocate(PackedChunk(moved), inline)
	stale.Ver = NewVersion()
	reject(ErrChanged, stale)
	stale.Ino = 77
	reject(ErrNotFound, stale)
	reject(ErrPackState, &ForgetPack{p1})

	m.do(relocate(PackedChunk(moved), inline))
	n := m.inode(f.Inode.Ino)
	if ref, _ := n.Content.Chunks[0].Ref(); ref != moved || n.Ver != f.Inode.Ver || len(n.Content.Chunks) != 2 {
		t.Fatalf("after relocation: %+v", n)
	}
	// A small file that travelled inline is folded into a pack the same way.
	folded := testRef(p2, "tail", 4)
	m.do(relocate(PackedChunk(moved), PackedChunk(folded)))
	// The version is the old one, so edits based on it are no conflict.
	if r := m.do(edit(m.inode(f.Inode.Ino), "edited")); r.Effects[0].Diverted {
		t.Error("relocation made a conflict")
	}

	reject(ErrPackState, &ForgetPack{p1}) // still retiring
	m.do(&SetPackState{p1, PackDeleted})
	m.do(&ForgetPack{p1})
	check(t, m.st.View(t.Context(), func(v View) error {
		p, err := v.Pack(p1)
		check(t, err)
		r, err := v.Remap(p1, old.Hash)
		if p != nil || r != nil {
			t.Errorf("left: %+v, %+v", p, r)
		}
		return err
	}))
	reject(ErrPackState, &ForgetPack{p1})
	g := newFile(RootIno, "g", "")
	g.Inode.Content = NewContent(PackedChunk(old))
	reject(ErrPackNotLive, g)
	// Forgetting and all that depends on it works inside one transaction too.
	p3 := pack.NewID()
	m.do(add(p3), &SetPackState{p3, PackRetiring}, &RemapChunk{p3, moved}, &SetPackState{p3, PackDeleted}, &ForgetPack{p3},
		add(p3), &SetPackState{p3, PackRetiring})
	check(t, m.st.View(t.Context(), func(v View) error {
		r, err := v.Remap(p3, moved.Hash)
		if r != nil {
			t.Errorf("a remap came back: %+v", r)
		}
		return err
	}))

	// A pack that nobody announced is barred, and that is never forgotten.
	m.do(add(orphan), &SetPackState{orphan, PackRetiring}, &SetPackState{orphan, PackDeleted}, &SetPackState{orphan, PackBarred})
	reject(ErrPackState, &ForgetPack{orphan})
	reject(ErrPackExists, add(orphan))

	// Aliases.
	d1, d2 := newDir(RootIno, "d"), newDir(RootIno, "d")
	m.do(d1)
	m.do(d2, newFile(d2.Inode.Ino, "in", "x"))
	if len(m.st.l.alias) != 1 {
		t.Fatalf("aliases %v", m.st.l.alias)
	}
	reject(ErrNotFound, &DropAlias{d1.Inode.Ino})
	m.do(&DropAlias{d2.Inode.Ino})
	reject(ErrNotFound, &DropAlias{d2.Inode.Ino})
	m.do(newFile(d2.Inode.Ino, "later", "x")) // not lost, just elsewhere
	wantTree(t, m.st, "f=edited", "d/", "d/in=x", "parent (conflict A DATE)/", "parent (conflict A DATE)/later=x")

	// Streams.
	dead := m.stream
	m.fresh()
	reject(ErrNotFound, &DropStream{m.stream})
	reject(ErrNotFound, &DropStream{dead})
	m.l.Settled(dead, 3)
	m.do(newFile(RootIno, "h", "x"))
	reject(ErrStreamInUse, &DropStream{dead})
	m.l.Settled(dead, 1000)
	m.do(newFile(RootIno, "i", "x"))
	m.do(&DropStream{dead})
	reject(ErrNotFound, &DropStream{dead})
	if _, ok := m.st.l.floors[dead]; ok || len(m.st.l.txns[dead]) > 0 {
		t.Error("the stream is still remembered")
	}
	// Settled and dropped in one transaction.
	m.l.Settled(m.stream, m.n+1)
	dead = m.stream
	m.fresh()
	m.do(&DropStream{dead})

	late.sync()
	if d := m.st.Digest(); replay(t, b).Digest() != d || late.st.Digest() != d {
		t.Fatal("replay differs")
	}
}

// TestLayerHides: a layer must hide what was removed from its base, also in a
// second layer, before anything is merged.
func TestLayerHides(t *testing.T) {
	base := &layer{}
	check(t, InitState(base, NewID()))
	p, s := pack.NewID(), NewID()
	to := testRef(pack.NewID(), "one", 10)
	_ = base.PutPack(&PackInfo{ID: p, State: PackDeleted})
	_ = base.PutRemap(p, to)
	_ = base.PutAlias(5, RootIno)
	_ = base.PutTxn(TxnID{s, 7}, 1)
	_ = base.SetFloor(s, 5)
	top := &layer{base: &layer{base: base}}
	open := func(l *layer, from uint64) bool { return must[bool](t)(l.HasTxn(s, from)) }
	if !open(top, 0) || !open(top, 7) || open(top, 8) {
		t.Error("HasTxn is wrong over a base")
	}
	_ = top.SetFloor(s, 8)
	if open(top, 0) {
		t.Error("HasTxn ignores the floor of the layer")
	}
	_ = top.DeletePack(p)
	_ = top.DeleteAlias(5)
	_ = top.DeleteStream(s)
	mid := top.base.(*layer)
	top.mergeInto(mid)
	for name, l := range map[string]*layer{"top": top, "middle": mid} {
		if x, _ := l.Pack(p); x != nil {
			t.Errorf("%s: pack is back", name)
		}
		if x, _ := l.Remap(p, to.Hash); x != nil {
			t.Errorf("%s: remap is back", name)
		}
		if x, _ := l.Alias(5); x != 0 {
			t.Errorf("%s: alias is back", name)
		}
		if x, _ := l.Floor(s); x != 0 {
			t.Errorf("%s: floor is back", name)
		}
	}
	mid.mergeInto(base)
	if n := len(base.packs) + len(base.remaps) + len(base.alias) + len(base.floors) + len(base.txns) + len(base.unmapped); n != 0 {
		t.Errorf("%d entries are left: %+v", n, base)
	}
}
