package nsdb

import (
	"errors"
	"flag"
	"fmt"
	"math/rand/v2"
	"reflect"
	"testing"

	"github.com/tejaswankalluri/open-spacefs/internal/metalog"
	"github.com/tejaswankalluri/open-spacefs/internal/pack"
)

var (
	rounds = flag.Int("rounds", size(2, 1), "random histories for TestConformance")
	steps  = flag.Int("steps", size(100, 40), "steps in each of them")
)

// TestConformance lets two machines, one on each kind of state, make a history,
// and then compares the states after each of its segments.
func TestConformance(t *testing.T) {
	for i := range *rounds {
		seed := rand.Uint64()
		t.Run(fmt.Sprint(i), func(t *testing.T) {
			t.Logf("seed %d", seed)
			live := openDB(t, t.TempDir())
			mem := metalog.NewMemState()
			w := newWorld(t, seed, mem, live)
			w.run(*steps)
			if digest(t, live) != mem.Digest() {
				t.Error("the machines ended in different states")
			}
			check(t, live.Check(ctx))
			compareReplay(t, w)
			t.Logf("%d refused, %d diverted, %d repeated, %d packs", w.rejected, w.diverted, w.duplicates, len(w.packs))
		})
	}
}

func compareReplay(t *testing.T, w *world) {
	mem, d := metalog.NewMemState(), openDB(t, t.TempDir())
	logID, segs := w.history()
	check(t, mem.Init(ctx, logID))
	check(t, d.Init(ctx, logID))
	places := map[pack.Ref]bool{}
	for _, ref := range w.refs {
		places[ref] = true
	}
	before := mem.Digest()
	for i, s := range segs {
		for name, bad := range badSegments(w.r, s, segs[:i]) {
			merr, derr := mem.Apply(ctx, bad), d.Apply(ctx, bad)
			if merr == nil || derr == nil || merr.Error() != derr.Error() {
				t.Fatalf("segment %d, %s: errors %v and %v", s.Seq, name, merr, derr)
			}
			if i%8 == 0 && digest(t, d) != before {
				t.Fatalf("segment %d, %s: a refused segment changed the state", s.Seq, name)
			}
		}
		check(t, mem.Apply(ctx, s))
		check(t, d.Apply(ctx, s))
		check(t, d.Apply(ctx, s)) // no effect
		if before = mem.Digest(); before != digest(t, d) {
			t.Fatalf("different states after segment %d: %+v", s.Seq, s.Txns)
		}
		if i%10 == 0 {
			compareViews(t, w, mem, d)
			compareIndex(t, w, mem, d, places)
		}
	}
	compareViews(t, w, mem, d)
	compareIndex(t, w, mem, d, places)
	check(t, d.Reindex(ctx))
	compareIndex(t, w, mem, d, places)
	check(t, d.Check(ctx))
}

// badSegments returns variants of s that no state may accept. The ones with a
// bad transaction have good ones before it.
func badSegments(r *rand.Rand, s *metalog.Segment, before []*metalog.Segment) map[string]*metalog.Segment {
	with := func(recs ...metalog.Record) *metalog.Segment {
		c := *s
		c.Txns = append(append([]metalog.Txn(nil), s.Txns...), metalog.Txn{ID: metalog.TxnID{Stream: metalog.NewID(), N: 1}, Records: recs})
		return &c
	}
	gap, fork := *s, *s
	gap.Seq++
	fork.Prev = metalog.NewID()
	mode := uint32(1)
	out := map[string]*metalog.Segment{
		"gap": &gap, "fork": &fork,
		"missing inode": with(&metalog.AttrRecord{Ino: metalog.RootIno, Mode: &mode}, &metalog.AttrRecord{Ino: 12345, Mode: &mode}),
		"name is taken": with(
			&metalog.CreateRecord{Inode: metalog.Inode{Ino: 77, Parent: 1, Name: "new", Type: metalog.TypeDir}},
			&metalog.CreateRecord{Inode: metalog.Inode{Ino: 78, Parent: 1, Name: "new", Type: metalog.TypeDir}}),
		"not empty": with(
			&metalog.CreateRecord{Inode: metalog.Inode{Ino: 77, Parent: 1, Name: "new", Type: metalog.TypeDir}},
			&metalog.CreateRecord{Inode: metalog.Inode{Ino: 78, Parent: 77, Name: "in", Type: metalog.TypeDir}},
			&metalog.RemoveRecord{Ino: 77}),
		"unknown pack": with(&metalog.CreateRecord{Inode: metalog.Inode{Ino: 77, Parent: 1, Name: "new", Type: metalog.TypeFile, Ver: 1,
			Content: metalog.NewContent(metalog.PackedChunk(pack.Ref{Pack: pack.NewID(), Off: 16, Len: 1, StoredLen: 1}))}}),
	}
	twice := with()
	next := twice.Txns[len(twice.Txns)-1].ID
	next.N++
	twice.Txns = append(twice.Txns, metalog.Txn{ID: next}, metalog.Txn{ID: next})
	out["transaction twice"] = twice
	if len(before) > 0 {
		old := before[r.IntN(len(before))]
		if len(old.Txns) > 0 {
			c := *s
			c.Txns = append(append([]metalog.Txn(nil), s.Txns...), metalog.Txn{ID: old.Txns[0].ID})
			out["transaction again"] = &c
		}
		c := *before[len(before)-1]
		c.Nonce = metalog.NewID()
		out["other history"] = &c
	}
	return out
}

// compareViews asks both states about everything in the history.
func compareViews(t *testing.T, w *world, mem *metalog.MemState, d *DB) {
	t.Helper()
	check(t, mem.View(ctx, func(m metalog.View) error {
		return d.View(ctx, func(v metalog.View) error {
			same := func(what string, a, b any, aerr, berr error) {
				t.Helper()
				if aerr != nil || berr != nil || !reflect.DeepEqual(a, b) {
					t.Fatalf("%s: %+v, %v and %+v, %v", what, a, aerr, b, berr)
				}
			}
			for _, ino := range append(w.inos, 99) {
				a, aerr := m.Inode(ino)
				b, berr := v.Inode(ino)
				if a != nil && b != nil { // nil and empty lists are the same
					x, y := *a, *b
					x.Content, y.Content = metalog.Content{}, metalog.Content{}
					same("attributes", x, y, aerr, berr)
					cx, err1 := metalog.AppendContent(nil, &a.Content)
					cy, err2 := metalog.AppendContent(nil, &b.Content)
					same("content", cx, cy, err1, err2)
				} else {
					same("inode", a == nil, b == nil, aerr, berr)
				}
				ca, aerr := m.ChildCount(ino)
				cb, berr := v.ChildCount(ino)
				same("count", ca, cb, aerr, berr)
				la, aerr := m.Alias(ino)
				lb, berr := v.Alias(ino)
				same("alias", la, lb, aerr, berr)
				for _, name := range append(testNames, "") {
					na, aerr := m.Child(ino, name)
					nb, berr := v.Child(ino, name)
					same("child "+name, na, nb, aerr, berr)
				}
				if a != nil {
					oa, aerr := m.CopyOf(a.Origin, a.Ver)
					ob, berr := v.CopyOf(a.Origin, a.Ver)
					same("copy", oa, ob, aerr, berr)
				}
			}
			for _, ref := range append(w.refs, pack.Ref{Pack: pack.NewID()}) {
				pa, aerr := m.Pack(ref.Pack)
				pb, berr := v.Pack(ref.Pack)
				same("pack", pa, pb, aerr, berr)
				ra, aerr := m.Remap(ref.Pack, ref.Hash)
				rb, berr := v.Remap(ref.Pack, ref.Hash)
				same("remap", ra, rb, aerr, berr)
			}
			for _, a := range w.actors {
				fa, aerr := m.Floor(a.stream)
				fb, berr := v.Floor(a.stream)
				same("floor", fa, fb, aerr, berr)
				for _, req := range a.sent {
					sa, aerr := m.TxnSeq(req.ID)
					sb, berr := v.TxnSeq(req.ID)
					same("transaction", sa, sb, aerr, berr)
				}
			}
			return nil
		})
	}))
}

// compareIndex checks that the dedup index only knows true places in live packs,
// and that it knows each chunk of a file whose pack is live.
func compareIndex(t *testing.T, w *world, mem *metalog.MemState, d *DB, places map[pack.Ref]bool) {
	t.Helper()
	var hashes []pack.Hash
	for _, ref := range w.refs {
		hashes = append(hashes, ref.Hash)
	}
	found := must[map[pack.Hash]pack.Ref](t)(d.FindChunks(ctx, hashes))
	check(t, mem.View(ctx, func(m metalog.View) error {
		for h, ref := range found {
			p, err := m.Pack(ref.Pack)
			if err != nil {
				return err
			}
			if ref.Hash != h || !places[ref] || p == nil || p.State != metalog.PackLive {
				t.Fatalf("chunk %s: found %+v in %+v", h, ref, p)
			}
		}
		for _, ino := range w.inos {
			n, err := m.Inode(ino)
			if err != nil || n == nil {
				continue
			}
			for _, ch := range n.Content.Chunks {
				ref, ok := ch.Ref()
				if !ok {
					continue
				}
				p, err := m.Pack(ref.Pack)
				if err != nil {
					return err
				}
				if _, ok := found[ref.Hash]; p.State == metalog.PackLive && !ok {
					// Possible if a later place of it was in a pack that is gone.
					later := 0
					for _, other := range w.refs {
						if other.Hash == ref.Hash {
							later++
						}
					}
					if later < 2 {
						t.Fatalf("chunk %s of inode %d is not in the index", ref.Hash, ino)
					}
				}
			}
		}
		return nil
	}))
}

func TestStateErrors(t *testing.T) {
	d := openDB(t, t.TempDir())
	seg := &metalog.Segment{Header: metalog.Header{Seq: 1, Nonce: metalog.NewID()}}
	wantErr(t, d.Apply(ctx, seg), metalog.ErrForked)
	logID := metalog.NewID()
	wantErr(t, d.Init(ctx, metalog.ID{}), metalog.ErrForked)
	check(t, d.Init(ctx, logID))
	wantErr(t, d.Init(ctx, logID), metalog.ErrForked)
	boom := errors.New("boom")
	wantErr(t, d.View(ctx, func(metalog.View) error { return boom }), boom)
	func() {
		defer func() { _ = recover() }()
		_ = d.View(ctx, func(metalog.View) error { panic(1) })
	}()
	func() {
		defer func() { _ = recover() }()
		_ = d.update(ctx, func(*tx) error { panic(1) })
	}()
	seg.Prev = logID
	check(t, d.Apply(ctx, seg))
	if p := must[metalog.Position](t)(d.Position(ctx)); p != (metalog.Position{LogID: logID, Seq: 1, Nonce: seg.Nonce}) {
		t.Errorf("position %+v", p)
	}
	check(t, d.Close())
	check(t, d.Close())
	wantErr(t, d.Apply(ctx, seg), ErrClosed)
	_, err := d.Lookup(ctx, 1, "x")
	wantErr(t, err, ErrClosed)
}
