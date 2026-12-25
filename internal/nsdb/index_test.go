package nsdb

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"reflect"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/tejaswankalluri/open-spacefs/internal/metalog"
	"github.com/tejaswankalluri/open-spacefs/internal/pack"
)

func testRef(p pack.ID, seed string, off int64) pack.Ref {
	return pack.Ref{Hash: pack.Sum([]byte(seed)), Pack: p, Off: pack.HeaderSize + off, StoredLen: 10, Len: 10}
}

func addPack(id pack.ID, kind pack.Kind) metalog.Record {
	return &metalog.PackAddRecord{Pack: id, Size: 1 << 20, Kind: kind}
}

func setState(id pack.ID, s metalog.PackState) metalog.Record {
	return &metalog.PackStateRecord{Pack: id, State: s}
}

func find(t testing.TB, d *DB, h pack.Hash) *pack.Ref {
	t.Helper()
	if ref, ok := must[map[pack.Hash]pack.Ref](t)(d.FindChunks(ctx, []pack.Hash{h, h}))[h]; ok {
		return &ref
	}
	return nil
}

func wantRef(t testing.TB, d *DB, h pack.Hash, want *pack.Ref) {
	t.Helper()
	got := find(t, d, h)
	if (got == nil) != (want == nil) || got != nil && *got != *want {
		t.Errorf("found %+v, want %+v", got, want)
	}
}

func rowsIn(t testing.TB, d *DB, table string) int64 {
	t.Helper()
	var n int64
	check(t, d.read(ctx, func(v *view) error {
		n = query(t, v.conn, "SELECT count(*) FROM "+table)[0][0].(int64)
		return nil
	}))
	return n
}

// TestIndexLife follows chunks through the life of their packs.
func TestIndexLife(t *testing.T) {
	d, m := newMadeDB(t, t.TempDir())
	apply := func(recs ...metalog.Record) { t.Helper(); check(t, d.Apply(ctx, m.segment([][]metalog.Record{recs}))) }
	p, q, r := pack.NewID(), pack.NewID(), pack.NewID()
	a, b := testRef(p, "a", 0), testRef(p, "b", 10)
	apply(addPack(p, pack.KindData))
	wantRef(t, d, a.Hash, nil)
	apply(mkfile(2, 1, "f", metalog.PackedChunk(a), metalog.PackedChunk(b)))
	wantRef(t, d, a.Hash, &a)
	apply(&metalog.RemoveRecord{Ino: 2}) // the chunk is still in the pack
	wantRef(t, d, a.Hash, &a)
	apply(mkfile(3, 1, "f", metalog.PackedChunk(a), metalog.PackedChunk(b)))

	apply(setState(p, metalog.PackRetiring))
	wantRef(t, d, a.Hash, nil)
	wantRef(t, d, b.Hash, nil)
	a2 := testRef(q, "a", 500)
	apply(addPack(q, pack.KindData), &metalog.RemapRecord{From: p, To: a2})
	wantRef(t, d, a.Hash, &a2)
	wantRef(t, d, b.Hash, nil)
	apply(setState(p, metalog.PackDeleted))
	wantRef(t, d, a.Hash, &a2)
	wantRef(t, d, b.Hash, nil)

	// Uploaded again, by someone who did not find it.
	b2 := testRef(r, "b", 77)
	apply(addPack(r, pack.KindData), mkfile(4, 1, "g", metalog.PackedChunk(b2)))
	wantRef(t, d, b.Hash, &b2)

	// Reindex meets the old content, which still names the dead pack.
	check(t, d.Reindex(ctx))
	wantRef(t, d, a.Hash, &a2)
	wantRef(t, d, b.Hash, &b2)
	apply(setState(r, metalog.PackRetiring))
	if n := rowsIn(t, d, "chunks"); n != 2 {
		t.Errorf("%d rows", n)
	}
	check(t, d.Reindex(ctx))
	if n := rowsIn(t, d, "chunks"); n != 1 {
		t.Errorf("%d rows after the pack died", n)
	}
	wantRef(t, d, b.Hash, nil)
	check(t, d.Check(ctx))
}

func TestIndexMeta(t *testing.T) {
	d, m := newMadeDB(t, t.TempDir())
	meta, data := pack.NewID(), pack.NewID()
	page, chunk := testRef(meta, "page", 0), testRef(data, "chunk", 0)
	long := metalog.NewPagedContent([]metalog.Chunk{metalog.PackedChunk(chunk)}, []metalog.Page{{Ref: page, Len: chunk.Len}})
	check(t, d.Apply(ctx, m.segment([][]metalog.Record{{
		addPack(meta, pack.KindMeta), addPack(data, pack.KindData),
		&metalog.CreateRecord{Inode: metalog.Inode{Ino: 2, Parent: 1, Name: "long", Type: metalog.TypeFile, Ver: 1, Content: long}},
	}})))
	wantRef(t, d, page.Hash, nil)
	wantRef(t, d, chunk.Hash, nil)
	check(t, d.AddChunks(ctx, []pack.Ref{page, chunk, testRef(pack.NewID(), "elsewhere", 0)}))
	wantRef(t, d, page.Hash, nil) // file content must not refer to a meta pack
	wantRef(t, d, chunk.Hash, &chunk)
	wantRef(t, d, pack.Sum([]byte("elsewhere")), nil)
	if err := d.AddChunks(ctx, []pack.Ref{{Pack: data}}); err == nil {
		t.Error("a bad ref was accepted")
	}
}

// TestIndexTampered changes rows so that they are well formed but wrong.
func TestIndexTampered(t *testing.T) {
	p, q := pack.NewID(), pack.NewID()
	a, b := testRef(p, "a", 0), testRef(q, "b", 10)
	near := a.Hash // equal in the 63 bits of the key
	near[7] ^= 1
	far := a.Hash
	far[31] ^= 1
	setup := func(t *testing.T) *DB {
		d, m := newMadeDB(t, t.TempDir())
		check(t, d.Apply(ctx, m.segment([][]metalog.Record{{
			addPack(p, pack.KindData), addPack(q, pack.KindData), mkfile(2, 1, "f", metalog.PackedChunk(a), metalog.PackedChunk(b)),
		}})))
		return d
	}
	d := setup(t)
	wantRef(t, d, near, nil)
	wantRef(t, d, far, nil)
	for name, sql := range map[string]string{
		"packs swapped":   `UPDATE packs SET id = CASE n WHEN 1 THEN x'` + q.String() + `' ELSE x'` + p.String() + `' END`,
		"pack state":      `UPDATE packs SET v = CAST(x'0201' || substr(v, 3) AS BLOB)`,
		"row of another":  fmt.Sprintf(`UPDATE chunks SET v = (SELECT v FROM chunks WHERE h = %d) WHERE h = %d`, chunkKey(b.Hash), chunkKey(a.Hash)),
		"offset":          fmt.Sprintf(`UPDATE chunks SET v = CAST(substr(v, 1, 28) || x'33' || substr(v, 30) AS BLOB) WHERE h = %d`, chunkKey(a.Hash)),
		"pack is missing": `DELETE FROM packs`,
	} {
		t.Run(name, func(t *testing.T) {
			d := setup(t)
			if name == "packs swapped" { // the column is unique
				raw(t, d, `UPDATE packs SET id = CAST(x'00' || n AS BLOB)`)
			}
			raw(t, d, sql)
			refs, err := d.FindChunks(ctx, []pack.Hash{a.Hash})
			if ref, ok := refs[a.Hash]; ok || err != nil && !errors.Is(err, ErrDamaged) || err == nil && name != "row of another" && name != "pack is missing" {
				t.Errorf("found %+v, %v", ref, err)
			}
		})
	}
}

// TestIndexNotValid stores rows that are intact and still no places to read from.
func TestIndexNotValid(t *testing.T) {
	d, m := newMadeDB(t, t.TempDir())
	p, q := pack.NewID(), pack.NewID()
	check(t, d.Apply(ctx, m.segment([][]metalog.Record{{addPack(p, pack.KindData), addPack(q, pack.KindData)}})))
	good := testRef(p, "a", 0)
	noLen, outside := good, good
	noLen.StoredLen, noLen.Len = 0, 9
	outside.Off = 1 << 20
	for name, row := range map[string]func(n, other uint64) []byte{
		"good":            func(n, _ uint64) []byte { return encodeChunk(n, good) },
		"no length":       func(n, _ uint64) []byte { return encodeChunk(n, noLen) },
		"outside":         func(n, _ uint64) []byte { return encodeChunk(n, outside) },
		"number of other": func(_, other uint64) []byte { return encodeChunk(other, good) },
	} {
		err := d.read(ctx, func(v *view) error {
			a, b := must[*packRow](t)(v.packRow(p)), must[*packRow](t)(v.packRow(q))
			c := must[*chunkRow](t)(decodeChunk(chunkKey(good.Hash), row(a.n, b.n)))
			ref, err := liveRef(c, must[*packRow](t)(v.packByN(c.n)))
			if err == nil && *ref != good {
				t.Errorf("%s: %+v", name, ref)
			}
			if (err == nil) != (name == "good") {
				t.Errorf("%s: %v", name, err)
			}
			return nil
		})
		check(t, err)
	}
	outside.Off, outside.StoredLen = 1<<20-9, 10
	for _, ref := range []pack.Ref{outside, testRef(p, "b", 1<<21)} {
		if err := d.AddChunks(ctx, []pack.Ref{good, ref}); err == nil {
			t.Errorf("%+v was accepted", ref)
		}
		wantRef(t, d, ref.Hash, nil)
	}
	// In a segment it is not up to this package.
	check(t, d.Apply(ctx, m.segment([][]metalog.Record{{mkfile(2, 1, "f", metalog.PackedChunk(outside))}})))
	wantRef(t, d, outside.Hash, nil)
}

// TestMoveContent gives files new places under the same version.
func TestMoveContent(t *testing.T) {
	d, m := newMadeDB(t, t.TempDir())
	p, q := pack.NewID(), pack.NewID()
	apply := func(recs ...metalog.Record) { t.Helper(); check(t, d.Apply(ctx, m.segment([][]metalog.Record{recs}))) }
	list := func(p pack.ID, from, n int) (out []metalog.Chunk) {
		for i := range n {
			out = append(out, metalog.PackedChunk(testRef(p, fmt.Sprint(from+i), int64(10*(from+i)))))
		}
		return out
	}
	apply(addPack(p, pack.KindData), addPack(q, pack.KindData), mkfile(2, 1, "short", list(p, 0, 1)...), mkfile(3, 1, "long", list(p, 1, 100)...),
		mkfile(4, 1, "inline", metalog.InlineChunk([]byte("abcdefghij"))))
	long := append(list(q, 1, 50), list(p, 51, 50)...) // only the first half
	abc := testRef(q, "abc", 5000)
	abc.Hash = pack.Sum([]byte("abcdefghij"))
	apply(
		&metalog.RelocateRecord{Ino: 2, Ver: 1, Content: metalog.NewContent(list(q, 0, 1)...)},
		&metalog.RelocateRecord{Ino: 3, Ver: 1, Content: metalog.NewContent(long...)},
		&metalog.RelocateRecord{Ino: 4, Ver: 1, Content: metalog.NewContent(metalog.PackedChunk(abc))})
	for ino, want := range map[uint64][]metalog.Chunk{2: list(q, 0, 1), 3: long, 4: {metalog.PackedChunk(abc)}} {
		n := must[*metalog.Inode](t)(d.Inode(ctx, ino))
		if !reflect.DeepEqual(n.Content.Chunks, want) || n.Ver != 1 {
			t.Errorf("inode %d has %+v", ino, n)
		}
	}
	apply(setState(p, metalog.PackRetiring))
	for i := range 51 { // the index has the new places
		want := testRef(q, fmt.Sprint(i), int64(10*i))
		wantRef(t, d, want.Hash, &want)
	}
	wantRef(t, d, abc.Hash, &abc)
	check(t, d.Check(ctx))
	// The change is one of the folder.
	check(t, d.read(ctx, func(v *view) error {
		if _, changed, err := v.dir(1); changed != 2 || err != nil {
			t.Errorf("changed %d, %v", changed, err)
		}
		return nil
	}))
}

// TestReindexRemaps: a file may name a pack whose chunks were moved.
func TestReindexRemaps(t *testing.T) {
	d, m := newMadeDB(t, t.TempDir())
	p, q, r := pack.NewID(), pack.NewID(), pack.NewID()
	apply := func(recs ...metalog.Record) { t.Helper(); check(t, d.Apply(ctx, m.segment([][]metalog.Record{recs}))) }
	a := testRef(p, "a", 0)
	b, c := a, a
	b.Pack, b.Off = q, 100
	c.Pack, c.Off = r, 200
	apply(addPack(p, pack.KindData), addPack(q, pack.KindData), addPack(r, pack.KindData), mkfile(2, 1, "f", metalog.PackedChunk(a)))
	apply(setState(p, metalog.PackRetiring), &metalog.RemapRecord{From: p, To: b}, setState(p, metalog.PackDeleted))
	apply(setState(q, metalog.PackRetiring), &metalog.RemapRecord{From: q, To: c})
	raw(t, d, `DELETE FROM chunks`)
	check(t, d.Reindex(ctx))
	wantRef(t, d, a.Hash, &c)
	// Without the first pack, the way is lost.
	apply(&metalog.ForgetPackRecord{Pack: p})
	if n := rowsIn(t, d, "remaps"); n != 1 {
		t.Errorf("%d remaps", n)
	}
	check(t, d.Check(ctx))
}

// TestReindexResumes interrupts a Reindex at every step and loses entries first.
func TestReindexResumes(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	d, m := newMadeDB(t, dir)
	for range 5 {
		check(t, d.Apply(ctx, m.segmentOf(1000, 300)))
	}
	raw(t, d, `DELETE FROM chunks WHERE h % 3 = 0`)
	if must[bool](t)(d.Reindexing(ctx)) {
		t.Error("a new database says it is being indexed")
	}
	runs := 0
	for ; ; runs++ {
		// Cancelled while a batch runs, or between two of them.
		c, cancel := context.WithCancel(ctx)
		var n atomic.Int64
		err := d.Reindex(countdown{c, cancel, &n, int64(2500 + 500*runs)})
		cancel()
		if err == nil {
			break
		}
		wantErr(t, err, context.Canceled)
		if len(must[map[pack.Hash]pack.Ref](t)(d.FindChunks(ctx, m.hashes))) < 3000 {
			t.Error("the index was not usable meanwhile")
		}
		if runs == 1 {
			if !must[bool](t)(d.Reindexing(ctx)) {
				t.Error("an unfinished Reindex is not reported")
			}
			check(t, d.Close())
			d = openDB(t, dir)
			if !must[bool](t)(d.Reindexing(ctx)) {
				t.Error("an unfinished Reindex was forgotten")
			}
		}
	}
	if runs < 2 {
		t.Errorf("interrupted only %d times", runs)
	}
	if must[bool](t)(d.Reindexing(ctx)) {
		t.Error("still not finished")
	}
	if n := len(must[map[pack.Hash]pack.Ref](t)(d.FindChunks(ctx, m.hashes))); n != len(m.hashes) {
		t.Errorf("%d of %d chunks", n, len(m.hashes))
	}
	check(t, d.Check(ctx))
}

// countdown is a context that ends after a number of looks at it.
type countdown struct {
	context.Context
	cancel context.CancelFunc
	n      *atomic.Int64
	max    int64
}

func (c countdown) Err() error {
	if c.n.Add(1) > c.max {
		c.cancel()
	}
	return c.Context.Err()
}

// TestIndexConcurrent asks for chunks while their packs retire, move and die,
// and while the index is rebuilt.
func TestIndexConcurrent(t *testing.T) {
	t.Parallel()
	d, m := newMadeDB(t, t.TempDir())
	packs, per := size(60, 16), 20
	var dead sync.Map // of packs whose retirement was applied
	var mu sync.Mutex
	var hashes []pack.Hash
	places := map[pack.Ref]bool{}
	var stop atomic.Bool
	var hits atomic.Int64
	var wg sync.WaitGroup
	for g := range 4 {
		wg.Go(func() {
			r := rand.New(rand.NewPCG(1, uint64(g)))
			for !stop.Load() {
				mu.Lock()
				var ask []pack.Hash
				for range min(50, len(hashes)) {
					ask = append(ask, hashes[r.IntN(len(hashes))])
				}
				mu.Unlock()
				gone := map[pack.ID]bool{}
				dead.Range(func(k, _ any) bool { gone[k.(pack.ID)] = true; return true })
				found, err := d.FindChunks(ctx, ask)
				if err != nil {
					t.Error(err)
					return
				}
				mu.Lock()
				for h, ref := range found {
					if gone[ref.Pack] || ref.Hash != h || !places[ref] {
						t.Errorf("found %+v", ref)
					}
					hits.Add(1)
				}
				mu.Unlock()
			}
		})
	}
	wg.Go(func() {
		for !stop.Load() {
			if err := d.Reindex(ctx); err != nil {
				t.Error(err)
			}
		}
	})
	apply := func(recs ...metalog.Record) { t.Helper(); check(t, d.Apply(ctx, m.segment([][]metalog.Record{recs}))) }
	ino := uint64(1)
	add := func(refs []pack.Ref) {
		mu.Lock()
		defer mu.Unlock()
		for _, ref := range refs {
			places[ref] = true
			hashes = append(hashes, ref.Hash)
		}
	}
	var old [][]pack.Ref
	for i := range packs {
		id := pack.NewID()
		var refs []pack.Ref
		recs := []metalog.Record{addPack(id, pack.KindData)}
		for k := range per {
			ref := testRef(id, fmt.Sprint(i, k), int64(k*10))
			refs = append(refs, ref)
			ino++
			recs = append(recs, mkfile(ino, 1, fmt.Sprint(ino), metalog.PackedChunk(ref)))
		}
		add(refs)
		apply(recs...)
		old = append(old, refs)
		if i%2 == 0 {
			continue
		}
		// Empty one pack: retire it, move half of its chunks, delete it.
		victim := old[0]
		old = old[1:]
		from := victim[0].Pack
		apply(setState(from, metalog.PackRetiring))
		dead.Store(from, true)
		to := pack.NewID()
		recs = []metalog.Record{addPack(to, pack.KindData)}
		var moved []pack.Ref
		for _, ref := range victim[:per/2] {
			ref.Pack, ref.Off = to, ref.Off+1
			moved = append(moved, ref)
			recs = append(recs, &metalog.RemapRecord{From: from, To: ref})
		}
		add(moved)
		apply(recs...)
		apply(setState(from, metalog.PackDeleted))
		for _, ref := range moved {
			wantRef(t, d, ref.Hash, &ref)
		}
	}
	stop.Store(true)
	wg.Wait()
	if hits.Load() == 0 {
		t.Error("nothing was ever found")
	}
	check(t, d.Check(ctx))
}

// TestForgottenPack removes a pack that index entries still refer to, as metalog
// will do some day.
func TestForgottenPack(t *testing.T) {
	d, m := newMadeDB(t, t.TempDir())
	p, q := pack.NewID(), pack.NewID()
	a, b := testRef(p, "a", 0), testRef(q, "b", 0)
	check(t, d.Apply(ctx, m.segment([][]metalog.Record{{addPack(p, pack.KindData), mkfile(2, 1, "f", metalog.PackedChunk(a))}})))
	check(t, d.Apply(ctx, m.segment([][]metalog.Record{{&metalog.RemoveRecord{Ino: 2}}})))
	raw(t, d, `DELETE FROM packs`)
	wantRef(t, d, a.Hash, nil)
	// The new pack must not get the number of the old one.
	check(t, d.Apply(ctx, m.segment([][]metalog.Record{{addPack(q, pack.KindData), mkfile(3, 1, "g", metalog.PackedChunk(b))}})))
	wantRef(t, d, a.Hash, nil)
	wantRef(t, d, b.Hash, &b)
	check(t, d.Check(ctx))
	check(t, d.Reindex(ctx))
	if n := rowsIn(t, d, "chunks"); n != 1 {
		t.Errorf("%d rows", n)
	}
}
