package nsdb

import (
	"encoding/binary"
	"errors"
	"flag"
	"fmt"
	"math/rand/v2"
	"reflect"
	"slices"
	"strings"
	"testing"

	"github.com/tejaswankalluri/open-spacefs/internal/metalog"
	"github.com/tejaswankalluri/open-spacefs/internal/pack"
)

var (
	rounds = flag.Int("rounds", size(2, 1), "random histories for TestConformance")
	seedOf = flag.Uint64("seed", 0, "to repeat a run of TestHostile, or the choices of TestPartialWriter or TestLostWAL")
	steps  = flag.Int("steps", size(60, 40), "steps in each of them")
)

func newSeed() uint64 {
	if *seedOf != 0 {
		return *seedOf
	}
	return rand.Uint64()
}

// TestConformance lets two machines, one on each kind of state, make a history,
// and then compares the states after each of its segments.
func TestConformance(t *testing.T) {
	t.Parallel()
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
			t.Logf("%d refused, %d diverted, %d repeated, %d relocated, %d packs", w.rejected, w.diverted, w.duplicates, w.relocated, len(w.packs))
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
			merr, derr := mem.Apply(ctx, bad), try(d, bad)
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
		"missing inode": with(&metalog.AttrRecord{Ino: metalog.RootIno, Mode: &mode}, &metalog.AttrRecord{Ino: 12345, At: metalog.Place{Parent: 1, Name: "x"}, Mode: &mode}),
		"name is taken": with(
			&metalog.CreateRecord{Inode: metalog.Inode{Ino: 77, Parent: 1, Name: "new", Type: metalog.TypeDir}},
			&metalog.CreateRecord{Inode: metalog.Inode{Ino: 78, Parent: 1, Name: "new", Type: metalog.TypeDir}}),
		"not empty": with(
			&metalog.CreateRecord{Inode: metalog.Inode{Ino: 77, Parent: 1, Name: "new", Type: metalog.TypeDir}},
			&metalog.CreateRecord{Inode: metalog.Inode{Ino: 78, Parent: 77, Name: "in", Type: metalog.TypeDir}},
			&metalog.RemoveRecord{Ino: 77, At: metalog.Place{Parent: 1, Name: "new"}}),
		"unknown pack": with(&metalog.CreateRecord{Inode: metalog.Inode{Ino: 77, Parent: 1, Name: "new", Type: metalog.TypeFile, Ver: 1,
			Content: metalog.NewContent(metalog.PackedChunk(pack.Ref{Pack: pack.NewID(), Off: 16, Len: 1, StoredLen: 1}))}}),
	}
	copies := with(
		&metalog.CreateRecord{Inode: metalog.Inode{Ino: 77, Parent: 1, Name: "new", Type: metalog.TypeFile, Ver: 5, Origin: 99}},
		&metalog.CreateRecord{Inode: metalog.Inode{Ino: 78, Parent: 1, Name: "new2", Type: metalog.TypeFile, Ver: 6, Origin: 99}})
	last := &copies.Txns[len(copies.Txns)-1]
	written := *copies
	written.Txns = append(append([]metalog.Txn(nil), copies.Txns[:len(copies.Txns)-1]...), metalog.Txn{ID: last.ID, Records: append(slices.Clone(last.Records),
		&metalog.WriteRecord{Ino: 78, At: metalog.Place{Parent: 1, Name: "new2"}, Base: 6, Ver: 5})})
	out["copy written to the version of another"] = &written
	out["copy twice"] = with(
		&metalog.CreateRecord{Inode: metalog.Inode{Ino: 77, Parent: 1, Name: "new", Type: metalog.TypeFile, Ver: 5, Origin: 99}},
		&metalog.CreateRecord{Inode: metalog.Inode{Ino: 78, Parent: 1, Name: "new2", Type: metalog.TypeFile, Ver: 5, Origin: 99}})
	twice := with()
	next := twice.Txns[len(twice.Txns)-1].ID
	next.N++
	twice.Txns = append(twice.Txns, metalog.Txn{ID: next}, metalog.Txn{ID: next})
	out["transaction twice"] = twice
	if len(before) > 0 {
		old := before[r.IntN(len(before))]
		if len(old.Txns) > 0 && !dropped(old.Txns[0].ID.Stream, append(slices.Clone(before), s)) {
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

// dropped reports whether the stream was forgotten, so that its transactions count
// as new.
func dropped(stream metalog.ID, segs []*metalog.Segment) bool {
	for _, s := range segs {
		for _, x := range s.Txns {
			for _, r := range x.Records {
				if d, ok := r.(*metalog.DropStreamRecord); ok && d.Stream == stream {
					return true
				}
			}
		}
	}
	return false
}

func contentBytes(t *testing.T, c *metalog.Content) []byte {
	if c == nil {
		return nil
	}
	return must[[]byte](t)(metalog.AppendContent([]byte{1}, c))
}

// compareViews asks both states about everything in the history. d may be partly
// loaded; the result is how often it did not know an answer.
func compareViews(t *testing.T, w *world, mem *metalog.MemState, d *DB) (missing int) {
	t.Helper()
	unknown := func(err error) bool {
		if errors.Is(err, metalog.ErrNotLoaded) {
			missing++
			return true
		}
		return false
	}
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
				if !unknown(berr) {
					same("inode", a, b, aerr, berr)
				}
				xa, aerr := m.Content(ino)
				xb, berr := v.Content(ino)
				if !unknown(berr) {
					same("content", contentBytes(t, xa), contentBytes(t, xb), aerr, berr)
				}
				ca, aerr := m.ChildCount(ino)
				cb, berr := v.ChildCount(ino)
				if !unknown(berr) {
					same("count", ca, cb, aerr, berr)
				}
				la, aerr := m.Alias(ino)
				lb, berr := v.Alias(ino)
				same("alias", la, lb, aerr, berr)
				for _, name := range append(testNames, "") {
					na, aerr := m.Child(ino, name)
					nb, berr := v.Child(ino, name)
					if !unknown(berr) {
						same("child "+name, na, nb, aerr, berr)
					}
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
				for _, from := range []uint64{0, fa, a.n, a.n + 1} {
					ha, aerr := m.HasTxn(a.stream, from)
					hb, berr := v.HasTxn(a.stream, from)
					same("has transactions", ha, hb, aerr, berr)
				}
				for _, req := range a.sent {
					sa, aerr := m.TxnSeq(req.ID)
					sb, berr := v.TxnSeq(req.ID)
					same("transaction", sa, sb, aerr, berr)
				}
			}
			return nil
		})
	}))
	return missing
}

// compareIndexTrue checks that the dedup index only knows true places in live
// packs.
func compareIndexTrue(t *testing.T, w *world, mem *metalog.MemState, d *DB, places map[pack.Ref]bool) map[pack.Hash]pack.Ref {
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
		return nil
	}))
	return found
}

// compareIndex also checks that it knows each chunk of a file whose pack is live.
func compareIndex(t *testing.T, w *world, mem *metalog.MemState, d *DB, places map[pack.Ref]bool) {
	t.Helper()
	found := compareIndexTrue(t, w, mem, d, places)
	check(t, mem.View(ctx, func(m metalog.View) error {
		for _, ino := range w.inos {
			c, err := m.Content(ino)
			if err != nil || c == nil {
				continue
			}
			for _, ch := range c.Chunks {
				ref, ok := ch.Ref()
				if !ok {
					continue
				}
				p, err := m.Pack(ref.Pack)
				if err != nil {
					return err
				}
				if _, ok := found[ref.Hash]; p != nil && p.State == metalog.PackLive && !ok {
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

// TestHostile applies random records with few different numbers, so that most of
// them are wrong in some way. All states must agree on which, and none may take a
// bad segment for a bad disk. A partly loaded one may accept more.
func TestHostile(t *testing.T) {
	t.Parallel()
	good, refused := 0, map[string]int{}
	for range size(2, 1) {
		seed := newSeed()
		t.Logf("-run TestHostile -seed %d", seed)
		r := rand.New(rand.NewPCG(seed, 1))
		newID := func() (id metalog.ID) {
			binary.LittleEndian.PutUint64(id[:], r.Uint64())
			binary.LittleEndian.PutUint64(id[8:], r.Uint64())
			return id
		}
		mem, full := metalog.NewMemState(), openDB(t, t.TempDir())
		logID := newID()
		check(t, mem.Init(ctx, logID))
		check(t, full.Init(ctx, logID))
		var p *partly
		diverged := false
		m := newMaker(must[metalog.Position](t)(full.Position(ctx)))
		packs := []pack.ID{pack.ID(newID()), pack.ID(newID()), pack.ID(newID())}
		streams := []metalog.ID{newID(), newID()}
		num := func() uint64 { return uint64(1 + r.IntN(9)) }
		ver := func() uint64 { return uint64(1 + r.IntN(4)) }
		otherVer := func(not uint64) uint64 { return 1 + (not+uint64(r.IntN(3)))%4 } // it is not even written otherwise
		for i := range size(1500, 300) {
			places := map[uint64]metalog.Place{}
			var inodes []uint64
			check(t, mem.View(ctx, func(v metalog.View) error {
				for ino := uint64(1); ino < 10; ino++ {
					if n, err := v.Inode(ino); n != nil && err == nil {
						places[ino] = metalog.Place{Parent: n.Parent, Name: n.Name}
						inodes = append(inodes, ino)
					}
				}
				return nil
			}))
			at := func(ino uint64) metalog.Place {
				if r.IntN(8) == 0 {
					return metalog.Place{Parent: num(), Name: fmt.Sprint(r.IntN(3))}
				}
				return places[ino]
			}
			content := func() metalog.Content {
				if r.IntN(2) == 0 {
					return metalog.Content{}
				}
				return metalog.NewContent(metalog.PackedChunk(testRef(packs[r.IntN(3)], fmt.Sprint(r.IntN(2)), 0)))
			}
			var recs []metalog.Record
			for range 1 + r.IntN(3) {
				ino, name := num(), fmt.Sprint(r.IntN(3))
				if r.IntN(3) > 0 {
					ino = inodes[r.IntN(len(inodes))]
				}
				replaced := uint64(r.IntN(2)) * num()
				if replaced == ino || replaced == metalog.RootIno {
					replaced = 0 // refused before it gets here
				}
				id := packs[r.IntN(3)]
				base := ver()
				recs = append(recs, []metalog.Record{
					&metalog.CreateRecord{Inode: metalog.Inode{Ino: num(), Parent: num(), Name: name, Type: metalog.TypeFile, Ver: ver(), Origin: uint64(r.IntN(3)), Content: content()}},
					&metalog.CreateRecord{Inode: metalog.Inode{Ino: num(), Parent: num(), Name: name, Type: metalog.TypeDir}},
					&metalog.CreateRecord{Inode: metalog.Inode{Ino: num(), Parent: num(), Name: name, Type: metalog.TypeSymlink, Target: "x"}},
					&metalog.WriteRecord{Ino: ino, At: at(ino), Base: base, Ver: otherVer(base), Content: content()},
					&metalog.AttrRecord{Ino: ino, At: at(ino), Mtime: new(int64)},
					&metalog.RenameRecord{Ino: ino, At: at(ino), Parent: num(), Name: name, Replaced: replaced},
					&metalog.RemoveRecord{Ino: ino, At: at(ino)},
					&metalog.RelocateRecord{Ino: ino, At: at(ino), Ver: ver(), Content: content()},
					&metalog.AliasRecord{Ino: num(), To: num()},
					&metalog.DropAliasRecord{Ino: num()},
					addPack(id, pack.KindData),
					setState(id, metalog.PackState(2+r.IntN(3))),
					&metalog.RemapRecord{From: id, To: testRef(packs[r.IntN(3)], "0", 9)},
					&metalog.ForgetPackRecord{Pack: id},
					&metalog.DropStreamRecord{Stream: streams[r.IntN(2)]},
				}[r.IntN(15)])
			}
			s := m.wrap([][]metalog.Record{recs})
			s.Floors, s.Nonce = nil, newID()
			m.pos.Nonce = s.Nonce
			s.Txns[0].ID = metalog.TxnID{Stream: streams[r.IntN(2)], N: uint64(i)}
			if r.IntN(10) == 0 {
				s.Txns[0].ID.N = uint64(r.IntN(i + 1))
			}
			// Not with a dropped stream: once that is gone, a layer of metalog sees
			// again what the new floor had hidden in the state below it.
			if r.IntN(5) == 0 && !slices.ContainsFunc(recs, func(r metalog.Record) bool { _, ok := r.(*metalog.DropStreamRecord); return ok }) {
				s.Floors = []metalog.Floor{{Stream: streams[r.IntN(2)], N: uint64(r.IntN(i + 1))}}
			}
			merr, ferr := mem.Apply(ctx, s), try(full, s)
			if fmt.Sprint(merr) != fmt.Sprint(ferr) {
				t.Fatalf("%+v: errors %v and %v", recs, merr, ferr)
			}
			if p != nil {
				perr := try(p.DB, s)
				if errors.Is(perr, ErrDamaged) || merr == nil && perr != nil {
					t.Fatalf("%+v: partly loaded: %v, full: %v", recs, perr, merr)
				}
				if diverged = merr != nil && perr == nil; diverged {
					// The one exception: a folder was removed that was not empty, which
					// shows if something in it is known, or if it was the last one to
					// load. A rebuild is the right answer then.
					if err := p.Check(ctx); err != nil && !strings.Contains(err.Error(), "does not exist") {
						for _, r := range recs {
							t.Logf("%T %+v", r, r)
						}
						t.Fatalf("a bad segment (%v) looks like damage: %v", merr, err)
					}
				}
			}
			if merr != nil {
				m.pos.Seq, m.pos.Nonce = s.Seq-1, s.Prev
				refused[reflect.TypeOf(recs[len(recs)-1]).String()]++
			} else {
				good++
			}
			if i%20 == 0 {
				if digest(t, full) != mem.Digest() {
					t.Fatal("different states")
				}
				check(t, full.Check(ctx))
				if p != nil && !diverged {
					check(t, p.Check(ctx))
					p.loadAll()
					if digest(t, p.DB) != mem.Digest() {
						t.Fatal("different states once loaded")
					}
				}
			}
			if p == nil && i%20 == 0 || diverged || i%20 == 0 { // start again
				if p == nil || p.broken != nil {
					p = &partly{DB: openDB(t, t.TempDir())}
				}
				p = newPartly(t, p.DB, dump(t, full), func(uint64) bool { return r.IntN(3) == 0 })
				diverged = false
			}
		}
		t.Logf("state %.8x", mem.Digest()) // the same for the same seed
	}
	if good < size(50, 5) || len(refused) < 13 {
		t.Errorf("%d good ones, refused %v", good, refused)
	}
	t.Logf("%d good ones, refused %v", good, refused)
}

// TestTxnRuns: transactions are stored in runs, and each still has its segment.
func TestTxnRuns(t *testing.T) {
	d, m := newMadeDB(t, t.TempDir())
	mem := metalog.NewMemState()
	check(t, mem.Init(ctx, m.pos.LogID))
	a, b := metalog.NewID(), metalog.NewID()
	apply := func(floors []metalog.Floor, ids ...metalog.TxnID) error {
		t.Helper()
		s := m.wrap(nil)
		s.Floors = floors
		for _, id := range ids {
			s.Txns = append(s.Txns, metalog.Txn{ID: id})
		}
		err := mem.Apply(ctx, s)
		if derr := try(d, s); fmt.Sprint(err) != fmt.Sprint(derr) {
			t.Fatalf("errors %v and %v", err, derr)
		}
		if err != nil {
			m.pos.Seq, m.pos.Nonce = s.Seq-1, s.Prev
		}
		return err
	}
	ids := func(s metalog.ID, from, to uint64) (out []metalog.TxnID) {
		for n := from; ; n++ {
			if out = append(out, metalog.TxnID{Stream: s, N: n}); n == to {
				return out
			}
		}
	}
	const half, top = uint64(1) << 63, ^uint64(0)
	check(t, apply(nil, ids(a, 1, 1000)...))
	check(t, apply(nil, append(ids(b, 10, 20), ids(a, 1001, 1010)...)...))
	check(t, apply(nil, append(ids(b, 22, 30), ids(b, 5, 7)...)...)) // gaps, and out of order
	check(t, apply(nil, append(ids(b, half-3, half+3), ids(b, top-1, top)...)...))
	if n := rowsIn(t, d, "txns"); n != 7 {
		t.Errorf("%d rows", n)
	}
	wantErr(t, apply(nil, ids(b, 21, 22)...), metalog.ErrDiverged)
	wantErr(t, apply(nil, ids(a, 500, 500)...), metalog.ErrDiverged)
	wantErr(t, apply(nil, ids(b, top, top)...), metalog.ErrDiverged)
	compare := func() {
		t.Helper()
		if digest(t, d) != mem.Digest() {
			t.Error("different states")
		}
		check(t, d.Check(ctx))
		check(t, mem.View(ctx, func(x metalog.View) error {
			return d.View(ctx, func(y metalog.View) error {
				for _, n := range []uint64{0, 1, 4, 5, 6, 7, 8, 9, 10, 15, 20, 21, 22, 30, 31, 499, 500, 501, 1000, 1001, 1010, 1011, half - 4, half - 3, half - 1, half, half + 3, half + 4, top - 2, top - 1, top} {
					for _, s := range []metalog.ID{a, b, metalog.NewID()} {
						sx, sy := must[uint64](t)(x.TxnSeq(metalog.TxnID{Stream: s, N: n})), must[uint64](t)(y.TxnSeq(metalog.TxnID{Stream: s, N: n}))
						hx, hy := must[bool](t)(x.HasTxn(s, n)), must[bool](t)(y.HasTxn(s, n))
						if sx != sy || hx != hy {
							t.Errorf("%d: in segment %d, want %d; has %v, want %v", n, sy, sx, hy, hx)
						}
					}
				}
				return nil
			})
		}))
	}
	compare()
	check(t, apply([]metalog.Floor{{Stream: a, N: 500}, {Stream: b, N: 25}}, ids(a, 1011, 1011)...)) // in the middle of runs
	compare()
	check(t, apply([]metalog.Floor{{Stream: a, N: 5000}, {Stream: b, N: half + 1}}))
	compare()
	check(t, d.update(ctx, func(x *tx) error { return x.DeleteStream(b) })) // also with transactions left
	if n := rowsIn(t, d, "txns"); n != 0 {
		t.Errorf("%d rows are left", n)
	}
	check(t, d.Check(ctx))
}
