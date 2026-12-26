package ingest

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"maps"
	"math/rand/v2"
	"slices"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/tejaswankalluri/open-spacefs/internal/metalog"
	"github.com/tejaswankalluri/open-spacefs/internal/pack"
	"github.com/tejaswankalluri/open-spacefs/internal/wal"
)

var (
	modelRuns = flag.Int("model.runs", 30/slow, "random histories per model test")
	modelNsdb = flag.Bool("model.nsdb", false, "all model tests use the real nsdb, instead of every fifth history")
	// For long runs. Else only some of the steps are checked, and only with small logs.
	modelCheck = flag.Bool("model.check", false, "compare what a restart would find with the state of the process after every step")
	modelSeed  = flag.Uint64("model.seed", 1, "the first of them")
)

// mnode is an inode of the model.
type mnode struct {
	typ    metalog.FileType
	mode   uint32
	data   []byte // never changed in place
	target string
	kids   map[string]*mnode
}

func (n *mnode) clone() *mnode {
	c := *n
	if n.kids != nil {
		c.kids = map[string]*mnode{}
		for name, k := range n.kids {
			c.kids[name] = k.clone()
		}
	}
	return &c
}

func (n *mnode) tree(path string, out tree) tree {
	for name, k := range n.kids {
		out[path+name] = describe(k.typ, k.mode, k.data, k.target)
		k.tree(path+name+"/", out)
	}
	return out
}

func (n *mnode) dirs(path string) (out []string) {
	out = append(out, path)
	for name, k := range n.kids {
		if k.typ == metalog.TypeDir {
			out = append(out, k.dirs(path+name+"/")...)
		}
	}
	slices.Sort(out)
	return out
}

// at finds the directory of a path that ends in a slash.
func (n *mnode) at(path string) *mnode {
	for path != "" {
		i := 0
		for path[i] != '/' {
			i++
		}
		n, path = n.kids[path[:i]], path[i+1:]
	}
	return n
}

// model drives one machine and knows what must be there.
type model struct {
	t    *testing.T
	r    *rand.Rand
	m    *machine
	root *mnode
	// past has the namespace after each operation since the last Sync, the
	// state then included. A power loss may go back to any of them.
	past  []*mnode
	files []*mfile
	log   journal
	many  bool // several chunks per file
	ctx   context.Context
	// more is the path of what gets another mode in the next step.
	more func() (dir, name string)
}

type mfile struct {
	f *File
	n *mnode
}

func (x *model) fail(format string, args ...any) {
	x.t.Helper()
	x.log.print(x.t)
	x.t.Logf("events: %+v", x.m.takeEvents())
	x.t.Fatalf(format, args...)
}

// call repeats fn while numbers change on the way. fn passes x.ctx.
func (x *model) call(fn func() error) error {
	return x.m.call(func(ctx context.Context) error { x.ctx = ctx; return fn() })
}

func (x *model) ino(path string) uint64 {
	ino := uint64(root)
	for path != "" {
		i := slices.Index([]byte(path), '/')
		s, err := x.m.in.Lookup(x.ctx, ino, path[:i])
		if errors.Is(err, ErrNumbers) {
			return 0 // the call that gets it says so too
		} else if err != nil {
			x.fail("lookup %s: %v", path, err)
		}
		ino, path = s.Ino, path[i+1:]
	}
	return ino
}

func (x *model) bytes() []byte {
	n := x.r.IntN(200)
	switch x.r.IntN(12) {
	case 0:
		n = 0
	case 1, 2:
		n = x.r.IntN(100 << 10)
	case 3, 4:
		if x.many {
			n = x.r.IntN(1 << 20) // one record: a write of several can be cut short
		}
	}
	return noise(x.r.Uint64N(200), n)
}

// step does one random operation. It returns false if the process died in it.
func (x *model) step() bool {
	r, in := x.r, x.m.in
	names := []string{"a", "b", "c", "d"}
	name, name2 := names[r.IntN(4)], names[r.IntN(4)]
	dirs := x.root.dirs("")
	p, p2 := dirs[r.IntN(len(dirs))], dirs[r.IntN(len(dirs))]
	k := r.IntN(100)
	if x.more != nil {
		p2, name2 := x.more()
		x.more = nil
		if slices.Contains(dirs, p2) {
			k, p, name = 77, p2, name2
		}
	}
	d, d2 := x.root.at(p), x.root.at(p2)
	var err, want error
	next := func() {} // what a success does to the model
	what := ""
	switch {
	case k < 15:
		what = fmt.Sprintf("create %s%s", p, name)
		if d.kids[name] != nil {
			want = ErrExist
		}
		var f *File
		err = x.call(func() error { f, err = in.Create(x.ctx, x.ino(p), name, 0o644, 1); return err })
		next = func() {
			n := &mnode{typ: metalog.TypeFile, mode: 0o644}
			d.kids[name] = n
			if f != nil {
				x.files = append(x.files, &mfile{f, n})
			}
		}
	case k < 20:
		what = fmt.Sprintf("mkdir %s%s", p, name)
		if d.kids[name] != nil {
			want = ErrExist
		}
		err = x.call(func() error { _, err := in.Mkdir(x.ctx, x.ino(p), name, 0o755, 1); return err })
		next = func() { d.kids[name] = &mnode{typ: metalog.TypeDir, mode: 0o755, kids: map[string]*mnode{}} }
	case k < 22:
		what = fmt.Sprintf("symlink %s%s", p, name)
		if d.kids[name] != nil {
			want = ErrExist
		}
		err = x.call(func() error { _, err := in.Symlink(x.ctx, x.ino(p), name, "to", 1); return err })
		next = func() { d.kids[name] = &mnode{typ: metalog.TypeSymlink, mode: 0o777, target: "to"} }
	case k < 32:
		n := d.kids[name]
		if n == nil || n.typ != metalog.TypeFile || len(x.files) > 5 {
			return true
		}
		what = fmt.Sprintf("open %s%s", p, name)
		var f *File
		e := x.call(func() error {
			s, err := in.Lookup(x.ctx, x.ino(p), name)
			if err == nil {
				f, err = in.Open(x.ctx, s.Ino)
			}
			return err
		})
		if e != nil {
			x.fail("%s: %v", what, e)
		}
		x.files = append(x.files, &mfile{f, n})
	case k < 60:
		if len(x.files) == 0 {
			return true
		}
		f := x.files[r.IntN(len(x.files))]
		if !x.reachable(x.root, f.n) {
			want = ErrRemoved
		}
		b := x.bytes()
		off := int64(0)
		switch size := int64(len(f.n.data)); r.IntN(4) {
		case 0:
			off = size
		case 1:
			off = r.Int64N(size + 1)
		case 2:
			off = size + r.Int64N(1000)
		}
		if x.many && r.IntN(40) == 0 {
			off += r.Int64N(6 << 20)
		}
		if len(b) == 0 {
			return true
		}
		what = fmt.Sprintf("write %d at %d of %d", len(b), off, len(f.n.data))
		_, err = f.f.WriteAt(bg, b, off, 2)
		next = func() {
			data := make([]byte, max(int64(len(f.n.data)), off+int64(len(b))))
			copy(data, f.n.data)
			copy(data[off:], b)
			f.n.data = data
		}
	case k < 65:
		if len(x.files) == 0 {
			return true
		}
		f := x.files[r.IntN(len(x.files))]
		if !x.reachable(x.root, f.n) {
			want = ErrRemoved
		}
		size := r.Int64N(int64(len(f.n.data))*3/2 + 100)
		what = fmt.Sprintf("truncate %d to %d", len(f.n.data), size)
		err = f.f.Truncate(bg, size, 3)
		next = func() {
			data := make([]byte, size)
			copy(data, f.n.data)
			f.n.data = data
		}
	case k < 75:
		if len(x.files) == 0 {
			return true
		}
		i := r.IntN(len(x.files))
		what = "close"
		f := x.files[i]
		if x.reachable(x.root, f.n) && string(x.m.readFile(f.f)) != string(f.n.data) {
			x.fail("open file reads wrong bytes")
		}
		check(x.t, f.f.Close())
		x.files = slices.Delete(x.files, i, i+1)
	case k < 78:
		n := d.kids[name]
		if n == nil {
			return true
		}
		mode := uint32(r.IntN(0o777))
		what = fmt.Sprintf("chmod %s%s %o", p, name, mode)
		err = x.call(func() error {
			s, err := in.Lookup(x.ctx, x.ino(p), name)
			if err == nil {
				err = in.SetAttr(x.ctx, s.Ino, &mode, nil)
			} else if !errors.Is(err, ErrNumbers) {
				x.fail("%s: %v", what, err)
			}
			return err
		})
		next = func() { n.mode = mode }
		if r.IntN(2) == 0 { // once more, while a commit has this one or the content before it
			x.more = func() (string, string) { return p, name }
			time.Sleep(time.Duration(r.IntN(300)) * time.Millisecond)
		}
	case k < 88:
		n, old := d.kids[name], d2.kids[name2]
		what = fmt.Sprintf("rename %s%s to %s%s", p, name, p2, name2)
		switch {
		case n == nil:
			want = ErrNotExist
		case n == old:
		case n.typ == metalog.TypeDir && x.reachable(n, d2):
			want = ErrInvalid
		case old == nil:
		case n.typ == metalog.TypeDir && old.typ != metalog.TypeDir:
			want = ErrNotDir
		case n.typ != metalog.TypeDir && old.typ == metalog.TypeDir:
			want = ErrIsDir
		case len(old.kids) > 0:
			want = ErrNotEmpty
		}
		err = x.call(func() error { return in.Rename(x.ctx, x.ino(p), name, x.ino(p2), name2) })
		next = func() {
			if n != old {
				delete(d.kids, name)
				d2.kids[name2] = n
			}
		}
	case k < 94:
		n := d.kids[name]
		what = fmt.Sprintf("remove %s%s", p, name)
		if n == nil {
			want = ErrNotExist
		} else if len(n.kids) > 0 {
			want = ErrNotEmpty
		}
		err = x.call(func() error { return in.Remove(x.ctx, x.ino(p), name, n != nil && n.typ == metalog.TypeDir) })
		next = func() { delete(d.kids, name) }
	case k < 97:
		what = "sync"
		if err = in.Sync(bg); err == nil {
			x.past = []*mnode{x.root.clone()}
		}
	default:
		what = "wait"
		time.Sleep(time.Duration(r.IntN(3000)) * time.Millisecond)
	}
	x.log.add("%s: %v", what, err)
	if x.m.gate.isDead() {
		if err == nil || errors.Is(err, errKilled) {
			if err == nil || want == nil { // it has or may have happened
				next()
			}
			x.past = append(x.past, x.root.clone())
		}
		return false
	}
	if !errors.Is(err, want) || want == nil && err != nil {
		x.fail("%s: %v, want %v", what, err, want)
	}
	if err == nil {
		next()
		if what != "sync" {
			x.past = append(x.past, x.root.clone())
		}
	}
	return true
}

func (x *model) reachable(from, n *mnode) bool {
	if from == n {
		return true
	}
	for _, k := range from.kids {
		if x.reachable(k, n) {
			return true
		}
	}
	return false
}

// reboot ends the process and starts another, which may die as well.
func (x *model) reboot(killAt func() int) {
	power := x.r.IntN(2) == 0
	x.m.crash()
	x.log.add("dead at %q, call %d, after %v, power loss %v", x.m.gate.at, x.m.gate.n, x.m.gate.after, power)
	x.files = nil
	for {
		if power {
			x.m.mem.losePower(x.r)
			if x.r.IntN(2) == 0 {
				x.m.st = x.m.b.newState(x.t) // or it is restored from the log
			}
		}
		g := &gate{killAt: killAt(), after: x.r.IntN(2) == 0}
		err := x.m.start(g)
		if err == nil {
			break
		}
		if !g.isDead() { // before crash, which kills it
			x.fail("start: %v", err)
		}
		x.m.crash()
	}
	got := ours(x.m.seen())
	lo := max(0, len(x.past)-2) // the operation it died in may be missing
	if power {
		lo = 0
	}
	for i := len(x.past) - 1; i >= lo; i-- {
		if diff(got, x.past[i].tree("", tree{})) == "" {
			x.root = x.past[i].clone()
			if power {
				x.past = x.past[i : i+1]
			} else {
				x.past = append(x.past[:i+1:i+1], x.root.clone())
			}
			return
		}
	}
	x.fail("after a restart, compared with the newest of %d:\n%s", len(x.past)-lo, diff(got, x.root.tree("", tree{})))
}

// retire takes packs out of use, as garbage collection on another machine does.
func retire(t testing.TB, r *rand.Rand, b *netStore) {
	st := newState()
	l, err := metalog.Open(bg, metalog.Config{Backend: b.Backend, Space: space, Host: "gc", State: st})
	check(t, err)
	defer l.Close(bg)
	check(t, l.CatchUp(bg))
	var ops []metalog.Op
	check(t, st.View(bg, func(v metalog.View) error {
		seen := map[pack.ID]bool{}
		for _, refs := range st.chunks {
			for _, ref := range refs {
				if p, _ := v.Pack(ref.Pack); p != nil && p.State == metalog.PackLive && !seen[p.ID] && r.IntN(2) == 0 {
					seen[p.ID] = true
					ops = append(ops, &metalog.SetPackState{Pack: p.ID, State: metalog.PackRetiring})
				}
			}
		}
		return nil
	}))
	if len(ops) > 0 {
		_, err = l.Commit(bg, metalog.Request{ID: metalog.TxnID{Stream: metalog.NewID(), N: 1}, Ops: ops})
		check(t, err)
	}
}

// barPacks lets another machine retire every third pack before the commit that uses it.
// That is refused, and by then the user has often gone on.
func barPacks(t testing.TB, r *rand.Rand, b *netStore) {
	o := newOther(t, b)
	t.Cleanup(func() { o.log.Close(bg) })
	turn := make(chan struct{}, 1) // not a mutex, or the fake time stands still
	seen := map[string]bool{}
	b.onPut = func(key string) {
		if !strings.Contains(key, "/packs/") {
			return
		}
		turn <- struct{}{}
		defer func() { <-turn }()
		if seen[key] || b.down.Load() {
			return
		}
		seen[key] = true
		if id, err := pack.ParseID(key[len(key)-32:]); err == nil && r.IntN(3) == 0 {
			o.do(&metalog.AddPack{Pack: id, Size: 100, Kind: pack.KindData}, &metalog.SetPackState{Pack: id, State: metalog.PackRetiring})
		}
	}
}

// takeNumbers lets another machine use some of the numbers of new files and folders just
// before their creations are sent, and puts delays between the transactions of a commit.
// What it creates has names like "theirs 7" in the top directory. Nothing else may ever
// be there under that name, or in it.
//
// The returned function checks that all of it is as it was made.
func takeNumbers(t testing.TB, r *rand.Rand, b *netStore, m *machine, log func(string)) (intact func() error) {
	o := newOther(t, b)
	t.Cleanup(func() { o.log.Close(bg) })
	n := 0
	made := map[uint64]metalog.Inode{}
	take := func(ours *metalog.Inode) {
		ino := ours.Ino
		n++
		i := metalog.Inode{Ino: ino, Parent: root, Name: fmt.Sprint("theirs ", n), Type: []metalog.FileType{metalog.TypeFile, metalog.TypeDir, metalog.TypeSymlink}[r.IntN(3)], Mode: 0o700}
		if ours.Type == metalog.TypeFile && i.Type == metalog.TypeSymlink {
			i.Type = metalog.TypeFile // as in a copy of the write log, see "Inode numbers" in doc.go
		}
		switch i.Type {
		case metalog.TypeFile:
			i.Ver = metalog.NewVersion()
		case metalog.TypeSymlink:
			i.Target = "theirs"
		}
		o.n++
		_, err := o.log.Commit(bg, metalog.Request{ID: metalog.TxnID{Stream: o.id, N: o.n}, Ops: []metalog.Op{&metalog.Create{Inode: i}}})
		if errors.Is(err, metalog.ErrInodeExists) { // ours was first
			err = nil
		} else if err == nil {
			made[ino] = i
			log(fmt.Sprintf("  %d is taken by a new one of type %d, %q", ino, i.Type, i.Name))
		}
		check(t, err)
	}
	m.onSubmit = func(q *metalog.Request) {
		if r.IntN(3) == 0 {
			time.Sleep(time.Duration(r.IntN(200)) * time.Millisecond)
		}
		for _, op := range q.Ops {
			if c, ok := op.(*metalog.Create); ok && r.IntN(6) == 0 && !b.down.Load() && !m.wasRenamed(c.Inode.Ino) {
				take(&c.Inode)
			}
		}
	}
	return func() error {
		check(t, o.log.CatchUp(bg))
		return o.st.View(bg, func(v metalog.View) error {
			for ino, want := range made {
				i, err := v.Inode(ino)
				if err != nil {
					return err
				}
				if i == nil || i.Parent != want.Parent || i.Name != want.Name || i.Type != want.Type || i.Mode != want.Mode || i.Mtime != want.Mtime || i.Ver != want.Ver || i.Target != want.Target || i.Content.Size != 0 {
					return fmt.Errorf("theirs was %+v, is %+v", want, i)
				}
				if c, err := v.ChildCount(ino); err != nil || i.Type == metalog.TypeDir && c != 0 {
					return fmt.Errorf("%d entries in %q, %v", c, i.Name, err)
				}
			}
			return nil
		})
	}
}

// wasRenamed reports whether the new file ino has got another name since. What comes after
// that, such as a new file under the first name, does not wait for the creation. If that is
// refused, two things are not as they should be (T6-D31), and the model does not know them:
//   - After a restart the new file under the first name is not shown until the other one
//     has landed.
//   - If the file was a save over an older one, and was saved again, the first save gets
//     the name and the second one a conflict name, see TestReplacedNumberTaken.
func (m *machine) wasRenamed(ino uint64) bool {
	m.in.mu.Lock()
	defer m.in.mu.Unlock()
	n := m.in.nodes[ino]
	return n != nil && slices.ContainsFunc(n.steps, func(s *step) bool { return s.node == n && (s.kind == stepRename || len(s.was) > 0) })
}

// ours leaves out what takeNumbers has made.
func ours(all tree) tree {
	maps.DeleteFunc(all, func(name, _ string) bool {
		n := 0
		_, err := fmt.Sscanf(name, "theirs %d", &n)
		return err == nil && name == fmt.Sprint("theirs ", n)
	})
	return all
}

func eachSeed(t *testing.T, runs int, fn func(t *testing.T, seed uint64)) {
	from := *modelSeed
	for i := range uint64(runs) {
		if t.Failed() {
			return
		}
		t.Run(fmt.Sprint(from+i), func(t *testing.T) { synctest.Test(t, func(t *testing.T) { fn(t, from+i) }) })
	}
}

// TestModel is one machine that dies again and again. In the end the log must
// have exactly what its user did, and nothing may have been reported.
func TestModel(t *testing.T) {
	t.Parallel()
	eachSeed(t, *modelRuns, func(t *testing.T, seed uint64) {
		r := rand.New(rand.NewPCG(seed, 2))
		b := newStore(t)
		b.nsdb = *modelNsdb || seed%5 == 1
		b.latency = time.Duration(r.IntN(300)) * time.Millisecond
		b.failPut, b.lostBefore, b.lostAfter, b.late, b.conflict = r.IntN(10), r.IntN(10), r.IntN(10), r.IntN(10), r.IntN(10)
		inline := int64(1 + r.IntN(2000))
		m := newMachine(t, b, func(c *Config) {
			c.InlineBytes = inline
			c.MaxAge = 3 * time.Second
			c.FullWait = 10 * time.Minute
		})
		defer m.stop()
		x := &model{t: t, r: r, m: m, root: &mnode{typ: metalog.TypeDir, kids: map[string]*mnode{}}, many: seed%4 == 0}
		onlyOneTxn(t, m.mem, func(s string) { x.log.add("%s", s) })
		x.past = []*mnode{x.root.clone()}
		killAt := func() int { return 1 + r.IntN(1+r.IntN(200)) }
		intact := func() error { return nil }
		if seed%2 == 1 {
			barPacks(t, rand.New(rand.NewPCG(seed, 9)), b)
		} else if seed%4 == 2 {
			intact = takeNumbers(t, rand.New(rand.NewPCG(seed, 9)), b, m, func(s string) { x.log.add("%s", s) })
		}
		m.gate.mu.Lock()
		m.gate.killAt, m.gate.after = 10+r.IntN(100), r.IntN(2) == 0
		m.gate.mu.Unlock()
		for range 150 {
			if r.IntN(30) == 0 {
				retire(t, r, b)
			}
			if !x.step() || m.gate.isDead() {
				x.reboot(killAt)
			}
		}
		x.reboot(func() int { return 0 })
		m.flush()
		b.late_.Wait()
		if s := diff(ours(m.seen()), x.root.tree("", tree{})); s != "" {
			x.fail("the machine sees\n%s", s)
		}
		if s := diff(ours(logTree(t, b)), x.root.tree("", tree{})); s != "" {
			x.fail("in the log\n%s", s)
		}
		if err := intact(); err != nil {
			x.fail("%v", err)
		}
		for _, e := range m.takeEvents() {
			if seed%2 == 1 && e.Kind == Delayed && errors.Is(e.Err, ErrPacksLost) {
				continue // barPacks has hit the same file several times, and it has landed since
			}
			if seed%4 != 2 || e.Kind != Conflict || e.Op != "create" || e.Ino == e.NewIno {
				x.fail("events: %+v", e)
			}
		}
		time.Sleep(5 * time.Second)
		if st := m.in.Stats(); st.Pending > 0 || len(m.mem.Live()) > 2+len(m.in.oldStreams()) {
			x.fail("left over: %+v, %d records", st, len(m.mem.Live()))
		}
		m.stop()
	})
}

// onlyOneTxn checks all intents that are ever stored: no inode number may be in
// the Create of two transactions. An intent that a power loss took away does not
// count, as nothing is sent before it is on disk.
func onlyOneTxn(t testing.TB, w *memWAL, log func(string)) {
	type txn struct {
		id  metalog.TxnID
		seq uint64
	}
	held := map[uint64]txn{}
	w.mu.Lock()
	defer w.mu.Unlock()
	w.onAppend = func(h wal.Header, seq uint64, b []byte) {
		if h.Type != recIntent {
			return
		}
		i, err := decodeIntent(b)
		check(t, err)
		for _, op := range i.ops {
			log(describeOp(i.id, op))
			if c, ok := op.(*metalog.Create); ok {
				if old, ok := held[c.Inode.Ino]; ok && old.id != i.id {
					t.Errorf("inode %d is created by %s and %s", c.Inode.Ino, old.id, i.id)
				}
				held[c.Inode.Ino] = txn{i.id, seq}
			}
		}
	}
	w.onLoss = func(keep uint64) {
		for ino, x := range held {
			if x.seq > keep {
				delete(held, ino)
			}
		}
	}
}

func describeOp(id metalog.TxnID, op metalog.Op) string {
	s := fmt.Sprintf("    txn %.4s/%d %T ", id.Stream, id.N, op)
	switch o := op.(type) {
	case *metalog.Create:
		return s + fmt.Sprintf("%d v%d as %d/%s, %d bytes", o.Inode.Ino, o.Inode.Ver, o.Inode.Parent, o.Inode.Name, o.Inode.Content.Size)
	case *metalog.Write:
		return s + fmt.Sprintf("%d v%d to v%d, %d bytes", o.Ino, o.Base, o.Ver, o.Content.Size)
	}
	return s + fmt.Sprintf("%+v", op)
}
