package drive

import (
	"context"
	"errors"
	"fmt"
	"io"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/tejaswankalluri/open-spacefs/internal/checkpoint"
	"github.com/tejaswankalluri/open-spacefs/internal/chunkcache"
	"github.com/tejaswankalluri/open-spacefs/internal/ingest"
	"github.com/tejaswankalluri/open-spacefs/internal/metalog"
	"github.com/tejaswankalluri/open-spacefs/internal/pack"
	"github.com/tejaswankalluri/open-spacefs/internal/store"
	"github.com/tejaswankalluri/open-spacefs/internal/wal"
)

// These tests put a machine that knows nothing of deletion next to one that deletes.
// They were written against v0.1.0 (c55522e), and hold for each build after it.

// cleaner does to the log and the bucket what a Collector does, without its waits.
type cleaner struct {
	t      testing.TB
	b      store.Backend
	log    *metalog.Log
	st     *metalog.MemState
	stream metalog.ID
	n      uint64
}

func newCleaner(t testing.TB, b store.Backend) *cleaner {
	st := metalog.NewMemState()
	l, err := metalog.Open(bg, metalog.Config{Backend: b, Space: "s", State: st})
	ok(t, err)
	t.Cleanup(func() { _ = l.Close(bg) })
	return &cleaner{t: t, b: b, log: l, st: st, stream: metalog.NewID()}
}

func (c *cleaner) commit(ops ...metalog.Op) error {
	c.n++
	_, err := c.log.Commit(bg, metalog.Request{ID: metalog.TxnID{Stream: c.stream, N: c.n}, Ops: ops})
	return err
}

// packs returns those in state st.
func (c *cleaner) packs(st metalog.PackState) (ids []pack.ID) {
	c.t.Helper()
	ok(c.t, c.log.CatchUp(bg))
	objs, err := c.b.ListAfter(bg, pack.KeyPrefix("s"), "", 1000)
	ok(c.t, err)
	ok(c.t, c.st.View(bg, func(v metalog.View) error {
		for _, o := range objs {
			id, err := pack.ParseID(strings.TrimPrefix(o.Key, pack.KeyPrefix("s")))
			if err != nil {
				return err
			}
			if p, err := v.Pack(id); err != nil {
				return err
			} else if p != nil && p.State == st {
				ids = append(ids, id)
			}
		}
		return nil
	}))
	return ids
}

func (c *cleaner) set(st metalog.PackState, ids ...pack.ID) {
	c.t.Helper()
	for _, id := range ids {
		ok(c.t, c.commit(&metalog.SetPackState{Pack: id, State: st}))
	}
}

func (c *cleaner) checkpoint() {
	c.t.Helper()
	_, _, err := checkpoint.Write(bg, checkpoint.Store{Backend: c.b, Space: "s"}, checkpoint.WriteOptions{})
	if err != nil && !errors.Is(err, checkpoint.ErrNothingNew) {
		c.t.Fatal(err)
	}
}

// delete goes the whole way with packs that no file uses any more.
func (c *cleaner) delete(ids ...pack.ID) {
	c.t.Helper()
	c.set(metalog.PackRetiring, ids...)
	c.set(metalog.PackDeleted, ids...)
	c.checkpoint()
	for _, id := range ids {
		ok(c.t, c.b.Delete(bg, pack.Key("s", id)))
	}
}

// noCache makes a machine that keeps next to nothing of what it has read.
func noCache(c Config) Config {
	c.Cache = chunkcache.Options{DiskBytes: 1, RAMBytes: 1}
	return c
}

// TestReuseOfDying: a file is removed, and a file with the same content is saved while
// its pack is on its way out, or gone. It is uploaded again.
func TestReuseOfDying(t *testing.T) {
	t.Parallel()
	for _, st := range []metalog.PackState{metalog.PackRetiring, metalog.PackDeleted, metalog.PackBarred} {
		for _, seen := range []bool{true, false} { // whether the machine has heard of it
			t.Run(fmt.Sprint("state=", st, ",seen=", seen), func(t *testing.T) {
				b := newStore()
				m := boot(t, testConfig(b, t.TempDir()))
				m.others = true
				c := newCleaner(t, b)
				data := noise(3 << 20)
				ok(t, m.put("a", data))
				m.flush()
				ids := c.packs(metalog.PackLive)
				ok(t, m.remove("a", false))
				m.flush()
				for s := metalog.PackRetiring; s <= st; s++ {
					c.set(s, ids...)
				}
				if st > metalog.PackRetiring {
					c.checkpoint()
					for _, id := range ids {
						ok(t, b.Delete(bg, pack.Key("s", id)))
					}
				}
				if seen {
					ok(t, m.ask())
				}
				ok(t, m.put("b", data))
				ok(t, m.put("other", "other"))
				m.flush()
				eq(t, "events", len(m.events), 0)
				o := boot(t, noCache(testConfig(b, t.TempDir())))
				eq(t, "content", o.mustGet("b") == data, true)
				eq(t, "other", o.mustGet("other"), "other")
				for _, id := range ids {
					for _, live := range c.packs(metalog.PackLive) {
						eq(t, "the old pack is live", live == id, false)
					}
				}
			})
		}
	}
}

// barring bars the first n packs right after they were uploaded, before the log has them.
type barring struct {
	store.Backend
	c *cleaner
	n atomic.Int32
}

func (b *barring) Put(ctx context.Context, k string, r io.Reader, n int64) error {
	if err := b.Backend.Put(ctx, k, r, n); err != nil {
		return err
	}
	id, err := pack.ParseID(strings.TrimPrefix(k, pack.KeyPrefix("s")))
	if err != nil || b.n.Add(-1) < 0 {
		return nil
	}
	ops := []metalog.Op{&metalog.AddPack{Pack: id, Size: n, Kind: pack.KindData}}
	for s := metalog.PackRetiring; s <= metalog.PackBarred; s++ {
		ops = append(ops, &metalog.SetPackState{Pack: id, State: s})
	}
	if err := b.c.commit(ops...); err != nil {
		return err
	}
	return b.Backend.Delete(ctx, k)
}

// TestBarredDuringUpload: packs of an upload are barred before the log has them, as if
// it had taken weeks.
func TestBarredDuringUpload(t *testing.T) {
	t.Parallel()
	b := &barring{Backend: newStore()}
	_, err := metalog.CreateRoot(bg, b, "s")
	ok(t, err)
	b.c = newCleaner(t, b.Backend)
	b.n.Store(2)
	m := boot(t, testConfig(b, t.TempDir()))
	m.others = true
	data := noise(40 << 20)
	ok(t, m.put("big", data))
	ok(t, m.put("small", "small"))
	m.flush()
	eq(t, "events", len(m.events), 0)
	if b.n.Load() > 0 {
		t.Fatal("nothing was barred")
	}
	o := boot(t, noCache(testConfig(b, t.TempDir())))
	eq(t, "content", o.mustGet("big") == data, true)
	eq(t, "small", o.mustGet("small"), "small")
}

// gets counts requests for packs.
type gets struct {
	flaky
	mu sync.Mutex
	n  map[string]int
}

func (g *gets) count(k string) {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.n == nil {
		g.n = map[string]int{}
	}
	g.n[k]++
}

func (g *gets) Get(ctx context.Context, k string, off, n int64) (io.ReadCloser, error) {
	g.count(k)
	return g.flaky.Get(ctx, k, off, n)
}

func (g *gets) GetWithInfo(ctx context.Context, k string, off, n int64) (io.ReadCloser, store.ObjectInfo, error) {
	g.count(k)
	return g.flaky.GetWithInfo(ctx, k, off, n)
}

func (g *gets) packs() (n int) {
	g.mu.Lock()
	defer g.mu.Unlock()
	for k, x := range g.n {
		if strings.HasPrefix(k, pack.KeyPrefix("s")) {
			n += x
		}
	}
	return n
}

// TestPartOfDeleted is gap A: a machine is away, changes a part of a file, and the rest
// of it is deleted meanwhile. That one change can't be uploaded. All others can, also
// more than the write log holds, and nothing that was saved is lost.
func TestPartOfDeleted(t *testing.T) {
	t.Parallel()
	b := newStore()
	g := &gets{flaky: flaky{Backend: b}}
	o := boot(t, testConfig(b, t.TempDir()))
	old, repl := noise(6<<20), noise(6<<20)
	ok(t, o.put("db", old))
	o.flush()
	c := newCleaner(t, b)
	ids := c.packs(metalog.PackLive)

	conf := noCache(testConfig(g, t.TempDir()))
	conf.WAL = wal.Options{SegmentSize: 16 << 20, MaxBytes: 64 << 20}
	tune := conf.Ingest
	conf.Ingest = func(i *ingest.Config) { tune(i); i.FullWait = 20 * time.Second }
	m := boot(t, conf)
	_, err := m.Resolve(bg, "db")
	ok(t, err)
	g.down.Store(true)
	h, err := m.open("db", Flags{Write: true})
	ok(t, err)
	_, err = h.WriteAt(bg, []byte("changed"), 3<<20)
	ok(t, err)
	ok(t, h.Close())

	ok(t, o.put("db", repl))
	o.flush()
	c.delete(ids...)
	g.down.Store(false)

	// More than the write log can hold goes through beside it.
	for i := range 100 {
		ok(t, m.put(fmt.Sprint("other", i), noise(1<<20)))
	}
	eventually(t, "the other files", func() error {
		_, err := o.Resolve(bg, "other99")
		return err
	})
	parked := func() {
		t.Helper()
		eventually(t, "it is told", func() error {
			if p := m.Status(bg).Parked; len(p) != 1 || p[0].Path != "db" {
				return fmt.Errorf("parked %+v", p)
			}
			return nil
		})
	}
	parked()
	before := g.packs()
	time.Sleep(2 * time.Second)
	if n := g.packs() - before; n > 5 {
		t.Errorf("%d requests for packs in 2 seconds, it does not give up", n)
	}
	eq(t, "the new file", o.mustGet("db") == repl, true)

	// What was changed is still there after a restart, and so is the message.
	m = m.again()
	h, err = m.open("db", Flags{})
	ok(t, err)
	buf := make([]byte, 7)
	_, err = h.ReadAt(bg, buf, 3<<20)
	ok(t, err)
	eq(t, "the change", string(buf), "changed")
	_, err = h.ReadAt(bg, buf, 100)
	eq(t, "the part that is gone", Errno(err), syscall.EIO)
	ok(t, h.Close())
	parked()

	// Other files go on, also one with a new content for this one under another name.
	ok(t, m.put("db2", "all new"))
	eq(t, "another name", o.mustGetSoon("db2"), "all new")
	eq(t, "the new file in the end", o.mustGet("db") == repl, true)
}

// TestOpenWhileDeleted: a program has a file open that was removed on another machine,
// and its packs are deleted.
func TestOpenWhileDeleted(t *testing.T) {
	t.Parallel()
	for _, replaced := range []bool{false, true} {
		b := newStore()
		o := boot(t, testConfig(b, t.TempDir()))
		data, repl := noise(20<<20), noise(20<<20)
		ok(t, o.put("film", data))
		o.flush()
		c := newCleaner(t, b)
		ids := c.packs(metalog.PackLive)
		m := boot(t, noCache(testConfig(b, t.TempDir())))
		h, err := m.open("film", Flags{})
		ok(t, err)
		buf := make([]byte, 1000)
		_, err = h.ReadAt(bg, buf, 0)
		ok(t, err)
		if replaced {
			ok(t, o.put("film", repl))
		} else {
			ok(t, o.remove("film", false))
		}
		o.flush()
		c.delete(ids...)
		ok(t, m.ask())
		_, err = h.ReadAt(bg, buf, 15<<20)
		if replaced { // it goes over to the new version
			ok(t, err)
			eq(t, "the new version", string(buf) == repl[15<<20:15<<20+len(buf)], true)
		} else {
			eq(t, "a part that is gone", Errno(err), syscall.EIO)
		}
		ok(t, h.Close())
		ok(t, m.put("other", "other"))
		m.flush()
		eq(t, "goes on", o.mustGetSoon("other"), "other")
	}
}

func (m *machine) mustGetSoon(p string) (s string) {
	m.t.Helper()
	eventually(m.t, p, func() (err error) { s, err = m.get(p); return err })
	return s
}

// TestSleptWhileDeleted: a machine sleeps while files, their packs and several
// checkpoints go. It has changes that are not uploaded.
func TestSleptWhileDeleted(t *testing.T) {
	t.Parallel()
	b := newStore()
	f := &flaky{Backend: b}
	o := boot(t, testConfig(b, t.TempDir()))
	c := newCleaner(t, b)
	want := map[string]string{}
	for i := range 5 {
		ok(t, o.put(fmt.Sprint("f", i), noise(300<<10)))
	}
	o.flush()
	c.checkpoint()
	old := c.packs(metalog.PackLive)
	m := boot(t, testConfig(f, t.TempDir()))
	want["f0"] = m.mustGet("f0")
	f.down.Store(true)
	ok(t, m.put("mine", "mine"))
	want["mine"] = "mine"
	m.halt(50 * time.Millisecond)

	for i := range 5 {
		s := noise(300 << 10)
		ok(t, o.put(fmt.Sprint("f", i), s))
		want[fmt.Sprint("f", i)] = s
	}
	o.flush()
	latest := func() *checkpoint.Reader {
		root, err := metalog.LoadRoot(bg, b, "s")
		ok(t, err)
		r, err := checkpoint.OpenReader(bg, checkpoint.Store{Backend: b, Space: "s"}, root, 0)
		ok(t, err)
		return r
	}
	c.delete(old...)
	lists := &checkpoint.Lists{}
	for i := 0; len(lists.Dropped) == 0; i++ {
		if i == 10 {
			t.Fatal("this test needs a checkpoint that was replaced")
		}
		ok(t, o.put(fmt.Sprint("more", i), "more"))
		o.flush()
		c.checkpoint()
		var err error
		lists, err = latest().Walk(bg, nil)
		ok(t, err)
	}
	for _, x := range lists.Dropped {
		ok(t, b.Delete(bg, pack.Key("s", x.ID)))
	}
	f.down.Store(false)
	m = boot(t, m.cfg)
	m.flush()
	for p, s := range want {
		eq(t, p, m.mustGetSoon(p) == s, true)
		eq(t, p+" over there", o.mustGetSoon(p) == s, true)
	}
	eq(t, "events", len(m.events), 0)

	// It makes a checkpoint, with all that was deleted in the log.
	c.checkpoint()
	ok(t, latest().Verify(bg))
	eq(t, "from the checkpoint", boot(t, testConfig(b, t.TempDir())).mustGet("mine"), "mine")
}
