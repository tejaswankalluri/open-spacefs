package nsdb

import (
	"bytes"
	"context"
	"crypto/sha256"
	"database/sql/driver"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"maps"
	"math/rand/v2"
	"slices"
	"strings"
	"testing"

	"github.com/tejaswankalluri/open-spacefs/internal/metalog"
	"github.com/tejaswankalluri/open-spacefs/internal/pack"
	"github.com/tejaswankalluri/open-spacefs/internal/store"
)

const testSpace = "sp"

var ctx = context.Background()

// size picks how much a test does.
func size(normal, race int) int {
	if raceOn {
		return race
	}
	return normal
}

func must[T any](t testing.TB) func(T, error) T {
	return func(v T, err error) T {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
		return v
	}
}

func check(t testing.TB, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func wantErr(t testing.TB, err, want error) {
	t.Helper()
	if !errors.Is(err, want) {
		t.Fatalf("got error %v, want %v", err, want)
	}
}

func openDB(t testing.TB, dir string) *DB {
	t.Helper()
	d := must[*DB](t)(Open(dir))
	t.Cleanup(func() { d.Close() })
	return d
}

// digest computes what metalog.MemState.Digest returns for the same state. That
// one prints its private maps, so the types here have the same shape.
func digest(t testing.TB, d *DB) [sha256.Size]byte {
	t.Helper()
	type childKey struct {
		parent uint64
		name   string
	}
	type copyKey struct{ origin, ver uint64 }
	type remapKey struct {
		from pack.ID
		hash pack.Hash
	}
	h := sha256.New()
	check(t, d.read(ctx, func(v *view) error {
		pos, err := v.Position()
		if err != nil {
			return err
		}
		fmt.Fprintf(h, "%+v\n", pos)
		names, counts := map[childKey]uint64{}, map[uint64]int64{}
		inos := map[uint64]*row{}
		if err := v.each(sWalk, 4, func(c []driver.Value) error {
			r, err := scanRow(c)
			inos[r.Ino] = r
			return err
		}, int64(-1), []byte{0}); err != nil {
			return err
		}
		for _, ino := range slices.Sorted(maps.Keys(inos)) {
			p, err := v.inode(inos[ino])
			if err != nil {
				return err
			}
			n := *p
			content, err := metalog.AppendContent(nil, &n.Content)
			if err != nil {
				return err
			}
			n.Content = metalog.Content{}
			fmt.Fprintf(h, "%+v %x\n", n, content)
			if n.Ino != metalog.RootIno {
				names[childKey{n.Parent, n.Name}] = n.Ino
				counts[n.Parent]++
			}
		}
		copies, alias := map[copyKey]uint64{}, map[uint64]uint64{}
		packs, remaps := map[pack.ID]metalog.PackInfo{}, map[remapKey]pack.Ref{}
		floors, txns := map[metalog.ID]uint64{}, map[metalog.ID]map[uint64]uint64{}
		for sql, fn := range map[string]func(c []driver.Value) error{
			`SELECT origin, ver FROM copies`: func(c []driver.Value) error {
				k := copyKey{uint64(c[0].(int64)), uint64(c[1].(int64))}
				copies[k], err = v.CopyOf(k.origin, k.ver)
				return err
			},
			`SELECT ino FROM aliases`: func(c []driver.Value) error {
				ino := uint64(c[0].(int64))
				alias[ino], err = v.Alias(ino)
				return err
			},
			`SELECT id FROM packs`: func(c []driver.Value) error {
				p, err := v.Pack(pack.ID(c[0].([]byte)))
				packs[p.ID] = *p
				return err
			},
			`SELECT pack, hash FROM remaps`: func(c []driver.Value) error {
				k := remapKey{pack.ID(c[0].([]byte)), pack.Hash(c[1].([]byte))}
				ref, err := v.Remap(k.from, k.hash)
				remaps[k] = *ref
				return err
			},
			`SELECT id FROM streams`: func(c []driver.Value) error {
				id := metalog.ID(c[0].([]byte))
				if f, err := v.Floor(id); err != nil || f == 0 {
					return err
				} else {
					floors[id] = f
				}
				return nil
			},
			// Straight from the table, to see what the floor should have removed.
			`SELECT id, t.n, seq FROM txns t JOIN streams s ON s.n = t.stream`: func(c []driver.Value) error {
				id := metalog.ID(c[0].([]byte))
				if txns[id] == nil {
					txns[id] = map[uint64]uint64{}
				}
				txns[id][uint64(c[1].(int64))] = uint64(c[2].(int64))
				return nil
			},
		} {
			for _, r := range query(t, v.conn, sql) {
				if err := fn(r); err != nil {
					return err
				}
			}
		}
		fmt.Fprintln(h, names, counts, copies, alias, packs, remaps, floors)
		for _, id := range slices.SortedFunc(maps.Keys(txns), func(a, b metalog.ID) int { return bytes.Compare(a[:], b[:]) }) {
			_ = binary.Write(h, binary.LittleEndian, id)
			fmt.Fprintln(h, txns[id])
		}
		return nil
	}))
	return [sha256.Size]byte(h.Sum(nil))
}

// query returns all rows of any SQL.
func query(t testing.TB, c *conn, sql string) [][]driver.Value {
	t.Helper()
	rows := must[driver.Rows](t)(c.dc.(driver.QueryerContext).QueryContext(ctx, sql, nil))
	defer rows.Close()
	var out [][]driver.Value
	for {
		r := make([]driver.Value, len(rows.Columns()))
		if rows.Next(r) != nil {
			return out
		}
		out = append(out, r)
	}
}

// raw runs SQL on the database, behind the back of the package.
func raw(t testing.TB, d *DB, sql string) {
	t.Helper()
	check(t, d.update(ctx, func(x *tx) error { return x.run(sql) }))
}

// actor is one machine that works on a space.
type actor struct {
	w      *world
	name   string
	st     metalog.State
	l      *metalog.Log
	stream metalog.ID
	n      uint64
	sent   []metalog.Request
}

// world makes random histories. Everything the actors do is meant to be
// possible; whether it is refused depends on what the others did.
type world struct {
	t      testing.TB
	r      *rand.Rand
	b      *store.Memory
	actors []*actor
	inos   []uint64 // all that ever existed
	packs  []*worldPack
	refs   []pack.Ref // all chunks ever stored in data packs

	rejected, diverted, duplicates int
}

type worldPack struct {
	id    pack.ID
	refs  []pack.Ref
	state metalog.PackState
}

func newWorld(t testing.TB, seed uint64, states ...metalog.State) *world {
	t.Helper()
	w := &world{t: t, r: rand.New(rand.NewPCG(seed, 8)), b: store.NewMemory(), inos: []uint64{metalog.RootIno}}
	must[*metalog.StoredRoot](t)(metalog.CreateRoot(ctx, w.b, testSpace))
	for i, st := range states {
		a := &actor{w: w, name: fmt.Sprintf("m%d", i), st: st, stream: metalog.NewID()}
		if i%2 == 1 { // numbers may use all 64 bits
			a.n = 1<<63 - 20
		}
		a.l = must[*metalog.Log](t)(metalog.Open(ctx, metalog.Config{Backend: w.b, Space: testSpace, Host: a.name, State: st}))
		t.Cleanup(func() {
			done, cancel := context.WithCancel(ctx)
			cancel()
			_ = a.l.Close(done)
		})
		w.actors = append(w.actors, a)
	}
	return w
}

func (a *actor) inode(ino uint64) *metalog.Inode {
	var n *metalog.Inode
	check(a.w.t, a.st.View(ctx, func(v metalog.View) (err error) {
		n, err = v.Inode(ino)
		return err
	}))
	return n
}

// pick returns an inode this actor sees, or nil.
func (a *actor) pick(types ...metalog.FileType) *metalog.Inode {
	for range 20 {
		if n := a.inode(a.w.inos[a.w.r.IntN(len(a.w.inos))]); n != nil && slices.Contains(types, n.Type) {
			return n
		}
	}
	return nil
}

func (a *actor) commit(ops ...metalog.Op) (metalog.Result, error) {
	a.n++
	req := metalog.Request{ID: metalog.TxnID{Stream: a.stream, N: a.n}, Ops: ops}
	a.sent = append(a.sent, req)
	res, err := a.l.Commit(ctx, req)
	var rej *metalog.RejectError
	if err != nil && !errors.As(err, &rej) || errors.Is(err, metalog.ErrDiverged) && !errors.Is(err, metalog.ErrPackNotLive) || errors.Is(err, metalog.ErrInvalid) {
		a.w.t.Fatalf("%s: %v", a.name, err)
	}
	if err != nil {
		a.w.rejected++
	}
	for _, e := range res.Effects {
		if e.Ino != 0 && !slices.Contains(a.w.inos, e.Ino) {
			a.w.inos = append(a.w.inos, e.Ino)
		}
		if e.Diverted {
			a.w.diverted++
		}
	}
	return res, err
}

var testNames = []string{"a", "b", "B", "ä", "a\xff\xfe", "%", "a b", strings.Repeat("n", metalog.MaxName), "1"}

// addPack uploads nothing, but announces a pack with n chunks.
func (a *actor) addPack(n int, more ...metalog.Op) []pack.Ref {
	w := a.w
	p := &worldPack{id: pack.NewID(), state: metalog.PackLive}
	off := int64(pack.HeaderSize)
	for i := range n {
		h, l := pack.Sum(fmt.Append(nil, w.r.Uint64())), int64(1+w.r.IntN(5000))
		if len(w.refs) > 0 && i%4 == 1 { // the same chunk again, as after a race
			old := w.refs[w.r.IntN(len(w.refs))]
			h, l = old.Hash, old.Len
		}
		p.refs = append(p.refs, pack.Ref{Hash: h, Pack: p.id, Off: off, StoredLen: l, Len: l})
		off += l
	}
	if _, err := a.commit(append([]metalog.Op{&metalog.AddPack{Pack: p.id, Size: off + 100, Kind: pack.KindData}}, more...)...); err != nil {
		w.t.Fatal(err)
	}
	w.packs, w.refs = append(w.packs, p), append(w.refs, p.refs...)
	return p.refs
}

func (a *actor) content() metalog.Content {
	r := a.w.r
	var chunks []metalog.Chunk
	n := []int{0, 1, 1, 2, 3, 4, 5, 40, 300}[r.IntN(9)]
	var fresh []pack.Ref
	for range n {
		switch k := r.IntN(10); {
		case k < 2:
			data := make([]byte, 1+r.IntN(400))
			for i := range data {
				data[i] = byte(r.Uint32())
			}
			chunks = append(chunks, metalog.InlineChunk(data))
		case k < 3:
			chunks = append(chunks, metalog.LegacyChunk(pack.Sum(fmt.Append(nil, r.Uint64())), int64(1+r.IntN(1e6))))
		case k < 6 && len(a.w.packs) > 0: // may be in a pack that is not live
			p := a.w.packs[len(a.w.packs)-1-r.IntN(min(4, len(a.w.packs)))]
			chunks = append(chunks, metalog.PackedChunk(p.refs[r.IntN(len(p.refs))]))
		default:
			if len(fresh) == 0 {
				fresh = a.addPack(1 + r.IntN(20))
			}
			chunks = append(chunks, metalog.PackedChunk(fresh[0]))
			fresh = fresh[1:]
		}
	}
	return metalog.NewContent(chunks...)
}

// step does one random thing.
func (a *actor) step() {
	r := a.w.r
	if r.IntN(4) == 0 {
		check(a.w.t, a.l.CatchUp(ctx))
	}
	dir := a.pick(metalog.TypeDir)
	if dir == nil {
		dir = a.inode(metalog.RootIno)
	}
	file, any := a.pick(metalog.TypeFile), a.pick(metalog.TypeFile, metalog.TypeDir, metalog.TypeSymlink)
	name := testNames[r.IntN(len(testNames))]
	n := metalog.Inode{Ino: metalog.NewIno(), Parent: dir.Ino, Name: name, Mode: uint32(r.IntN(metalog.MaxMode)), Mtime: int64(r.Uint64())}
	switch k := r.IntN(24); {
	case k < 4 || file == nil || any == nil:
		n.Type, n.Ver, n.Content = metalog.TypeFile, metalog.NewVersion(), a.content()
		_, _ = a.commit(&metalog.Create{Inode: n, ParentName: "p"})
	case k < 7:
		n.Type = metalog.TypeDir
		_, _ = a.commit(&metalog.Create{Inode: n, ParentName: "p"})
	case k < 8:
		n.Type, n.Target = metalog.TypeSymlink, strings.Repeat("t/", 1+r.IntN(2000))
		_, _ = a.commit(&metalog.Create{Inode: n, ParentName: "p"})
	case k < 12:
		c := a.content()
		if r.IntN(3) == 0 { // a change in the middle of what is there
			c = metalog.NewContent(append(slices.Clone(file.Content.Chunks), c.Chunks...)...)
		}
		w := &metalog.Write{
			Ino: file.Ino, Base: file.Ver, Ver: metalog.NewVersion(), Mtime: n.Mtime, Content: c,
			Parent: file.Parent, Name: file.Name, ParentName: "p", Mode: file.Mode,
		}
		_, _ = a.commit(w)
		if r.IntN(2) == 0 { // go on with what may be a conflict copy by now
			_, _ = a.commit(&metalog.Write{
				Ino: file.Ino, Base: w.Ver, Ver: metalog.NewVersion(), Content: a.content(),
				Parent: file.Parent, Name: file.Name, ParentName: "p", Mode: file.Mode,
			})
		}
	case k < 14:
		mode, mtime := n.Mode, n.Mtime
		_, _ = a.commit(&metalog.SetAttr{Ino: any.Ino, Seen: any.Ver, Mode: &mode, Mtime: &mtime})
	case k < 17 && any.Ino != metalog.RootIno:
		op := &metalog.Rename{Ino: any.Ino, Seen: any.Ver, Parent: dir.Ino, Name: name, ParentName: "p"}
		check(a.w.t, a.st.View(ctx, func(v metalog.View) error {
			old, err := v.Child(dir.Ino, name)
			if err != nil || old == 0 || old == any.Ino {
				return err
			}
			o, err := v.Inode(old)
			if err == nil {
				op.Replace, op.ReplaceSeen = old, o.Ver
			}
			return err
		}))
		_, _ = a.commit(op)
	case k < 19 && any.Ino != metalog.RootIno:
		_, _ = a.commit(&metalog.Remove{Ino: any.Ino, Seen: any.Ver})
	case k < 20 && len(a.sent) > 0: // repeat something old
		req := a.sent[len(a.sent)-1-r.IntN(min(5, len(a.sent)))]
		req.Resubmit = true
		if res, err := a.l.Commit(ctx, req); err == nil && res.Duplicate {
			a.w.duplicates++
		}
	case k < 21:
		a.l.Settled(a.stream, a.n-min(a.n, uint64(r.IntN(3))))
	default:
		a.w.collect(a)
	}
}

// collect moves one pack on its way out, as the garbage collector will.
func (w *world) collect(a *actor) {
	var p *worldPack
	for _, x := range w.packs {
		if x.state != metalog.PackDeleted && w.r.IntN(3) == 0 {
			p = x
			break
		}
	}
	if p == nil {
		return
	}
	if p.state == metalog.PackLive {
		if _, err := a.commit(&metalog.SetPackState{Pack: p.id, State: metalog.PackRetiring}); err != nil {
			w.t.Fatal(err)
		}
		p.state = metalog.PackRetiring
		return
	}
	// Move some of its chunks, then delete it.
	to := &worldPack{id: pack.NewID(), state: metalog.PackLive}
	ops := []metalog.Op{&metalog.AddPack{Pack: to.id, Size: 1 << 20, Kind: pack.KindData}}
	seen := map[pack.Hash]bool{}
	for _, ref := range p.refs {
		if w.r.IntN(3) > 0 && !seen[ref.Hash] {
			seen[ref.Hash] = true
			ref.Pack, ref.Off = to.id, ref.Off+7
			to.refs = append(to.refs, ref)
			ops = append(ops, &metalog.RemapChunk{From: p.id, To: ref})
		}
	}
	if len(to.refs) > 0 {
		if _, err := a.commit(ops...); err != nil {
			w.t.Fatal(err)
		}
		w.packs, w.refs = append(w.packs, to), append(w.refs, to.refs...)
	}
	if w.r.IntN(2) == 0 {
		if _, err := a.commit(&metalog.SetPackState{Pack: p.id, State: metalog.PackDeleted}); err != nil {
			w.t.Fatal(err)
		}
		p.state = metalog.PackDeleted
	}
}

func (w *world) run(steps int) {
	for range steps {
		w.actors[w.r.IntN(len(w.actors))].step()
	}
	for _, a := range w.actors {
		check(w.t, a.l.CatchUp(ctx))
	}
}

// history returns the id of the log and all its segments.
func (w *world) history() (metalog.ID, []*metalog.Segment) {
	w.t.Helper()
	root := must[*metalog.StoredRoot](w.t)(metalog.LoadRoot(ctx, w.b, testSpace))
	var segs []*metalog.Segment
	for i, o := range must[[]store.ObjectInfo](w.t)(w.b.List(ctx, metalog.LogPrefix(testSpace))) {
		segs = append(segs, readSegment(w.t, w.b, uint64(i+1)))
		if o.Key != metalog.SegmentKey(testSpace, uint64(i+1)) {
			w.t.Fatalf("segment %d is %s", i+1, o.Key)
		}
	}
	return root.LogID, segs
}

func readSegment(t testing.TB, b store.Backend, seq uint64) *metalog.Segment {
	t.Helper()
	r := must[io.ReadCloser](t)(b.Get(ctx, metalog.SegmentKey(testSpace, seq), 0, -1))
	defer r.Close()
	return must[*metalog.Segment](t)(metalog.DecodeSegment(must[[]byte](t)(io.ReadAll(r)), seq))
}
