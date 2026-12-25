package nsdb

import (
	"cmp"
	"context"
	"crypto/sha256"
	"database/sql/driver"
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

// inOrder returns the keys of m, always in the same order.
func inOrder[K comparable, V any](m map[K]V) []K {
	text := make(map[K]string, len(m))
	for k := range m {
		text[k] = fmt.Sprint(k)
	}
	return slices.SortedFunc(maps.Keys(m), func(a, b K) int { return cmp.Compare(text[a], text[b]) })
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

// contents is all that a full state holds.
type contents struct {
	pos     metalog.Position
	inodes  map[uint64]*metalog.Inode // with their content
	copies  map[[2]uint64]uint64      // by origin and version
	aliases map[uint64]uint64
	packs   []*metalog.PackInfo
	remaps  []remapped
	floors  map[metalog.ID]uint64
	txns    map[metalog.TxnID]uint64
}

type remapped struct {
	from pack.ID
	to   pack.Ref
}

// dump reads everything. The keys come straight from the tables, so it also has
// what should not be there any more.
func dump(t testing.TB, d *DB) *contents {
	t.Helper()
	x := &contents{
		inodes: map[uint64]*metalog.Inode{}, copies: map[[2]uint64]uint64{}, aliases: map[uint64]uint64{},
		floors: map[metalog.ID]uint64{}, txns: map[metalog.TxnID]uint64{},
	}
	check(t, d.read(ctx, func(v *view) error {
		x.pos = must[metalog.Position](t)(v.Position())
		num := func(c driver.Value) uint64 { return uint64(c.(int64)) }
		for _, r := range query(t, v.conn, `SELECT ino FROM entries`) {
			n := *must[*metalog.Inode](t)(v.Inode(num(r[0])))
			if n.Type == metalog.TypeFile {
				size := n.Content.Size
				if n.Content = *must[*metalog.Content](t)(v.Content(n.Ino)); n.Content.Size != size {
					t.Fatalf("inode %d has size %d, its content %d", n.Ino, size, n.Content.Size)
				}
			}
			x.inodes[n.Ino] = &n
		}
		for _, r := range query(t, v.conn, `SELECT origin, ver FROM copies`) {
			k := [2]uint64{num(r[0]), num(r[1])}
			x.copies[k] = must[uint64](t)(v.CopyOf(k[0], k[1]))
		}
		for _, r := range query(t, v.conn, `SELECT ino FROM aliases`) {
			x.aliases[num(r[0])] = must[uint64](t)(v.Alias(num(r[0])))
		}
		for _, r := range query(t, v.conn, `SELECT id FROM packs`) {
			x.packs = append(x.packs, must[*metalog.PackInfo](t)(v.Pack(pack.ID(r[0].([]byte)))))
		}
		for _, r := range query(t, v.conn, `SELECT pack, hash FROM remaps`) {
			from := pack.ID(r[0].([]byte))
			x.remaps = append(x.remaps, remapped{from, *must[*pack.Ref](t)(v.Remap(from, pack.Hash(r[1].([]byte))))})
		}
		for _, r := range query(t, v.conn, `SELECT id FROM streams`) {
			id := metalog.ID(r[0].([]byte))
			x.floors[id] = must[uint64](t)(v.Floor(id))
		}
		for _, r := range query(t, v.conn, `SELECT s.id, t.last, t.first, t.seq, t.sum FROM txns t JOIN streams s ON s.n = t.stream`) {
			id := metalog.ID(r[0].([]byte))
			run := must[*run](t)(decodeRun(id, r[1:]))
			if run.last < x.floors[id] {
				t.Fatalf("transactions up to %d are still there below %d", run.last, x.floors[id])
			}
			for n := max(run.first, x.floors[id]); ; n++ {
				x.txns[metalog.TxnID{Stream: id, N: n}] = run.seq
				if n == run.last {
					break
				}
			}
		}
		return nil
	}))
	return x
}

func (x *contents) digest(t testing.TB) [sha256.Size]byte {
	t.Helper()
	var s metalog.Digest
	s.Position(x.pos)
	for _, n := range x.inodes {
		var c *metalog.Content
		if n.Type == metalog.TypeFile {
			c = &n.Content
		}
		check(t, s.Inode(n, c))
	}
	for ino, to := range x.aliases {
		s.Alias(ino, to)
	}
	for _, p := range x.packs {
		s.Pack(p)
	}
	for _, r := range x.remaps {
		s.Remap(r.from, r.to)
	}
	for id, n := range x.floors {
		s.Floor(id, n)
	}
	for id, seq := range x.txns {
		s.Txn(id, seq)
	}
	return s.Sum()
}

// digest is what metalog.MemState.Digest returns for the same state.
func digest(t testing.TB, d *DB) [sha256.Size]byte {
	t.Helper()
	return dump(t, d).digest(t)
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

// try is Apply without its consequences: the error is that of metalog.
func try(d *DB, s *metalog.Segment) error {
	return d.update(ctx, func(t *tx) error { return t.apply(s) })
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

	old []metalog.ID // streams that ended

	rejected, diverted, duplicates, relocated int
}

type worldPack struct {
	id    pack.ID
	refs  []pack.Ref
	state metalog.PackState

	forgotten bool
}

func newWorld(t testing.TB, seed uint64, states ...metalog.State) *world {
	t.Helper()
	w := &world{t: t, r: rand.New(rand.NewPCG(seed, 8)), b: store.NewMemory(), inos: []uint64{metalog.RootIno}}
	must[*metalog.StoredRoot](t)(metalog.CreateRoot(ctx, w.b, testSpace))
	for _, st := range states {
		w.join(st)
	}
	return w
}

func (w *world) join(st metalog.State) {
	w.t.Helper()
	i := len(w.actors)
	a := &actor{w: w, name: fmt.Sprintf("m%d", i), st: st, stream: metalog.NewID()}
	if i%2 == 1 { // numbers may use all 64 bits
		a.n = 1<<63 - 20
	}
	a.l = must[*metalog.Log](w.t)(metalog.Open(ctx, metalog.Config{Backend: w.b, Space: testSpace, Host: a.name, State: st}))
	w.t.Cleanup(func() {
		done, cancel := context.WithCancel(ctx)
		cancel()
		_ = a.l.Close(done)
	})
	w.actors = append(w.actors, a)
}

// view is a View that loads what is missing.
func (a *actor) view(fn func(v metalog.View) error) {
	a.w.t.Helper()
	for {
		err := a.st.View(ctx, fn)
		var need *metalog.NotLoadedError
		if !errors.As(err, &need) {
			check(a.w.t, err)
			return
		}
		check(a.w.t, a.st.(metalog.Loader).Load(ctx, []*metalog.NotLoadedError{need}))
	}
}

func (a *actor) inode(ino uint64) (n *metalog.Inode) {
	a.view(func(v metalog.View) (err error) {
		n, err = v.Inode(ino)
		return err
	})
	return n
}

func (a *actor) contentOf(ino uint64) (c metalog.Content) {
	a.view(func(v metalog.View) error {
		p, err := v.Content(ino)
		if p != nil { // it may be gone by now
			c = *p
		}
		return err
	})
	return c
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
	if err != nil && !errors.As(err, &rej) || errors.Is(err, metalog.ErrDiverged) && !errors.Is(err, metalog.ErrPackNotLive) && !errors.Is(err, metalog.ErrStreamInUse) || errors.Is(err, metalog.ErrInvalid) {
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
	switch k := r.IntN(26); {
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
			c = metalog.NewContent(append(slices.Clone(a.contentOf(file.Ino).Chunks), c.Chunks...)...)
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
		_, _ = a.commit(&metalog.SetAttr{Ino: any.Ino, Seen: any.Ver, SeenInLog: r.IntN(4) > 0, Mode: &mode, Mtime: &mtime})
	case k < 17 && any.Ino != metalog.RootIno:
		op := &metalog.Rename{Ino: any.Ino, Seen: any.Ver, SeenInLog: r.IntN(4) > 0, Parent: dir.Ino, Name: name, ParentName: "p"}
		a.view(func(v metalog.View) error {
			old, err := v.Child(dir.Ino, name)
			if err != nil || old == 0 || old == any.Ino {
				return err
			}
			o, err := v.Inode(old)
			if err == nil {
				op.Replace, op.ReplaceSeen = old, o.Ver
			}
			return err
		})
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
	case k < 22:
		a.forget()
	default:
		a.w.collect(a)
	}
}

// forget removes something that only serves the past.
func (a *actor) forget() {
	w := a.w
	var ops []metalog.Op
	for _, ino := range w.inos {
		var to uint64
		a.view(func(v metalog.View) (err error) { to, err = v.Alias(ino); return err })
		if to != 0 && w.r.IntN(3) == 0 {
			ops = append(ops, &metalog.DropAlias{Ino: ino})
			break
		}
	}
	if len(w.old) > 0 && w.r.IntN(2) == 0 {
		// It has to be settled by the one who used it, and may be gone already.
		ops = append(ops, &metalog.DropStream{Stream: w.old[w.r.IntN(len(w.old))]})
	}
	if a.n > 0 && w.r.IntN(4) == 0 { // as after a restart
		a.l.Settled(a.stream, a.n)
		w.old = append(w.old, a.stream)
		a.stream, a.n = metalog.NewID(), 0
	}
	for _, op := range ops {
		_, _ = a.commit(op)
	}
	if w.r.IntN(3) == 0 { // a pack that nobody announced
		id := pack.NewID()
		ops := []metalog.Op{&metalog.AddPack{Pack: id, Size: 99, Kind: pack.KindMeta}}
		for s := metalog.PackRetiring; s <= metalog.PackBarred; s++ {
			ops = append(ops, &metalog.SetPackState{Pack: id, State: s})
		}
		must[metalog.Result](w.t)(a.commit(ops...))
	}
}

// collect moves one pack on its way out, as the garbage collector will.
func (w *world) collect(a *actor) {
	var p *worldPack
	for _, x := range w.packs {
		if !x.forgotten && w.r.IntN(3) == 0 {
			p = x
			break
		}
	}
	if p == nil {
		return
	}
	switch p.state {
	case metalog.PackLive:
		must[metalog.Result](w.t)(a.commit(&metalog.SetPackState{Pack: p.id, State: metalog.PackRetiring}))
		p.state = metalog.PackRetiring
		return
	case metalog.PackDeleted: // some files still name it, which a collector would prevent
		must[metalog.Result](w.t)(a.commit(&metalog.ForgetPack{Pack: p.id}))
		p.forgotten = true
		return
	}
	// Move some of its chunks, then delete it.
	to := &worldPack{id: pack.NewID(), state: metalog.PackLive}
	ops := []metalog.Op{&metalog.AddPack{Pack: to.id, Size: 1 << 20, Kind: pack.KindData}}
	moved := map[pack.Hash]pack.Ref{}
	for _, ref := range p.refs {
		if _, ok := moved[ref.Hash]; !ok && w.r.IntN(3) > 0 {
			ref.Pack, ref.Off = to.id, ref.Off+7
			moved[ref.Hash] = ref
			to.refs = append(to.refs, ref)
			ops = append(ops, &metalog.RemapChunk{From: p.id, To: ref})
		}
	}
	if len(to.refs) > 0 {
		must[metalog.Result](w.t)(a.commit(ops...))
		w.packs, w.refs = append(w.packs, to), append(w.refs, to.refs...)
		w.relocate(a, moved)
	}
	if w.r.IntN(2) == 0 {
		must[metalog.Result](w.t)(a.commit(&metalog.SetPackState{Pack: p.id, State: metalog.PackDeleted}))
		p.state = metalog.PackDeleted
	}
}

// relocate writes the new places into the files that can name live packs only.
func (w *world) relocate(a *actor, moved map[pack.Hash]pack.Ref) {
	for _, ino := range w.inos {
		n := a.inode(ino)
		if n == nil || n.Type != metalog.TypeFile {
			continue
		}
		c, use := a.contentOf(ino), false
		c.Chunks = slices.Clone(c.Chunks)
		for i, ch := range c.Chunks {
			if ref, ok := moved[ch.Hash]; ok && ch.Kind == metalog.ChunkPacked {
				c.Chunks[i], use = metalog.PackedChunk(ref), true
			}
		}
		if !use {
			continue
		}
		if _, err := a.commit(&metalog.Relocate{Ino: ino, Ver: n.Ver, Content: c}); err == nil {
			w.relocated++
		}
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
