package pipeline

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/minio/minio-go/v7"

	"github.com/tejaswankalluri/open-spacefs/internal/config"
	"github.com/tejaswankalluri/open-spacefs/internal/store"
	"github.com/tejaswankalluri/open-spacefs/proto"
)

// These tests have two machines: that of gcRig, which saves files, and another one that is
// mounted or cleans up meanwhile. See BlockAge.

// twoMachines is a gcRig with a clock for the server and the machine, that a test can move.
type twoMachines struct {
	*gcRig
	mem *store.Memory
	off atomic.Int64
}

func newTwoMachines(t *testing.T, cdc bool) *twoMachines {
	m := &twoMachines{}
	old := wallClock
	wallClock = func() time.Time { return old().Add(time.Duration(m.off.Load())) }
	t.Cleanup(func() { wallClock = old })
	m.gcRig = newGCRig(t, cdc)
	m.mem = m.b.Backend.(*store.Memory)
	m.mem.SetClock(wallClock)
	return m
}

func bothForms(t *testing.T, test func(t *testing.T, m *twoMachines)) {
	t.Run("fixed blocks", func(t *testing.T) { test(t, newTwoMachines(t, false)) })
	t.Run("cdc", func(t *testing.T) { test(t, newTwoMachines(t, true)) })
}

func (m *twoMachines) pass(d time.Duration) { m.off.Add(int64(d)) }

// mount is the clean-up of the other machine when it mounts the space. b is its bucket.
func (m *twoMachines) mount(b store.Backend) int {
	m.t.Helper()
	stats, err := Recover(m.t.Context(), b, openJournalDB(m.t), "sp", m.t.TempDir(), RecoverOpts{})
	if err != nil {
		m.t.Error(err)
		return 0
	}
	return stats.OrphansDeleted
}

// otherGC is that of the other machine. It works when it is closed.
func (m *twoMachines) otherGC(b store.Backend, keys ...string) *GC {
	gc := NewGC(b, time.Hour, NewSpaceRefs(b, "sp", time.Hour, BlockAge))
	gc.Enqueue("sp", keys)
	return gc
}

func (m *twoMachines) garbage(data []byte) string {
	m.t.Helper()
	key := payloadKey(data)
	if err := m.mem.Put(m.t.Context(), proto.BlockKey("sp", key), bytes.NewReader(data), int64(len(data))); err != nil {
		m.t.Fatal(err)
	}
	return key
}

// keys returns those of all blocks in the bucket.
func (m *twoMachines) keys() (keys []string) {
	objs, err := m.mem.List(m.t.Context(), "spaces/sp/blocks/")
	if err != nil {
		m.t.Fatal(err)
	}
	for _, o := range objs {
		keys = append(keys, o.Key[len("spaces/sp/blocks/"):])
	}
	return keys
}

func (m *twoMachines) has(key string) bool {
	_, err := m.mem.Stat(m.t.Context(), proto.BlockKey("sp", key))
	return err == nil
}

// The other machine cleans up when all blocks of a new file are stored, but not its manifest.
func TestCleanUpBeforeManifest(t *testing.T) {
	data := bytes.Join([][]byte{blockPayload(t, 1, int(cbs)), blockPayload(t, 2, int(cbs))}, nil)
	bothForms(t, func(t *testing.T, m *twoMachines) {
		m.b.set(once("put", "/files/", func() {
			if len(m.keys()) == 0 {
				t.Error("setup: no blocks yet")
			}
			m.mount(m.mem)
			m.otherGC(m.mem, m.keys()...).Close()
		}), nil)
		m.store("new", data)
		m.want("new", data)
	})
}

// The content was garbage for long, and becomes a file again: before the other machine
// starts, or while it reads the manifests or the blocks.
func TestGarbageIsUsedAgain(t *testing.T) {
	data := bytes.Join([][]byte{blockPayload(t, 1, int(cbs)), blockPayload(t, 2, int(cbs))}, nil)
	for _, c := range []struct {
		name, at string
		clean    func(m *twoMachines, b store.Backend)
	}{
		{"before the mount", "", func(m *twoMachines, b store.Backend) { m.mount(b) }},
		{"mount reads the manifests", "/files/", func(m *twoMachines, b store.Backend) { m.mount(b) }},
		{"mount lists the blocks", "/blocks/", func(m *twoMachines, b store.Backend) { m.mount(b) }},
		{"before the gc", "", func(m *twoMachines, b store.Backend) { m.otherGC(b, m.keys()...).Close() }},
		{"gc reads the manifests", "/files/", func(m *twoMachines, b store.Backend) { m.otherGC(b, m.keys()...).Close() }},
	} {
		t.Run(c.name, func(t *testing.T) {
			bothForms(t, func(t *testing.T, m *twoMachines) {
				m.remove("old", m.store("old", data))
				m.pass(2 * BlockAge)
				hold, uploaded, done := make(chan struct{}), make(chan struct{}), make(chan error, 1)
				m.b.set(once("put", "/files/", func() { close(uploaded); <-hold }), nil)
				s := m.write("new", data)
				upload := func() {
					go func() { done <- m.commit(s) }()
					select {
					case <-uploaded:
					case err := <-done:
						t.Errorf("setup: the commit ended early: %v", err)
						done <- err
					}
				}
				other := &hooked{Backend: m.mem}
				if c.at == "" {
					upload()
				} else {
					other.set(nil, once("list", c.at, upload))
				}
				c.clean(m, other)
				close(hold)
				if err := <-done; err != nil {
					t.Fatal(err)
				}
				m.want("new", data)
			})
		})
	}
}

// The other machine sleeps for days between its look at the manifests and what comes after.
func TestSleepDuringCleanUp(t *testing.T) {
	data := blockPayload(t, 1, int(cbs))
	for _, c := range []struct{ op, part string }{{"list", "/files/"}, {"list", "/blocks/"}, {"stat", "/blocks/"}} {
		t.Run(c.op+c.part, func(t *testing.T) {
			m := newTwoMachines(t, false)
			old := m.garbage([]byte("old"))
			m.garbage(data) // becomes a file during the sleep
			m.pass(2 * BlockAge)
			sleep := func() {
				m.store("new", data)
				m.pass(2 * BlockAge)
			}
			other := &hooked{Backend: m.mem}
			if c.op == "list" {
				other.set(nil, once(c.op, c.part, sleep))
			} else {
				other.set(once(c.op, c.part, sleep), nil)
			}
			m.mount(other)
			m.want("new", data)
			if m.has(old) {
				t.Error("garbage is left")
			}
		})
	}
	t.Run("gc", func(t *testing.T) {
		m := newTwoMachines(t, false)
		m.garbage(data)
		m.pass(2 * BlockAge)
		other := &hooked{Backend: m.mem}
		other.set(nil, once("list", "/files/", func() {
			m.store("new", data)
			m.pass(2 * BlockAge)
		}))
		m.otherGC(other, payloadKey(data)).Close()
		m.want("new", data)
	})
}

// slowList is a server whose list of manifests has two pages, with something in between.
// The new manifest belongs on the first one.
type slowList struct {
	*store.Memory
	between func()
}

func (b *slowList) List(ctx context.Context, prefix string) ([]store.ObjectInfo, error) {
	objs, err := b.Memory.List(ctx, prefix)
	if f := b.between; f != nil && prefix == "spaces/sp/files/" {
		b.between = nil
		f()
		_, _ = b.Stat(ctx, "none") // the time of the second page
	}
	return objs, err
}

func TestSleepBetweenPages(t *testing.T) {
	m := newTwoMachines(t, false)
	data := blockPayload(t, 1, int(cbs))
	m.garbage(data)
	m.pass(2 * BlockAge)
	other := &slowList{m.mem, func() {
		m.store("new", data)
		m.pass(2 * BlockAge)
	}}
	m.otherGC(other, payloadKey(data)).Close()
	m.want("new", data)
}

// A manifest that comes late, with blocks that are old: from a machine that slept, or one
// with a version that does not upload what is there. It is found if it comes before the
// last look, also if it takes the place of another one.
func TestLateManifest(t *testing.T) {
	for _, change := range []bool{false, true} {
		m := newTwoMachines(t, false)
		data := blockPayload(t, 1, int(cbs))
		if change {
			m.store("f", blockPayload(t, 2, int(cbs)))
		}
		key := m.garbage(data)
		m.pass(2 * BlockAge)
		other := &hooked{Backend: m.mem}
		other.set(nil, once("list", "/blocks/", func() {
			man := &proto.Manifest{
				Version: 2, FileUUID: "f", Space: "sp", Path: "f", Size: cbs, BlockSize: cbs, MtimeUnix: 1,
				Blocks: []proto.Block{{Key: key, Len: cbs}},
			}
			if err := m.c.putManifest(t.Context(), man, nil); err != nil {
				t.Error(err)
			}
		}))
		m.mount(other)
		m.want("f", data)
	}
}

// A commit for which the machine slept, or a file that was open for long, does not count on
// blocks that another machine may have deleted.
func TestSleepDuringCommit(t *testing.T) {
	data := bytes.Join([][]byte{blockPayload(t, 1, int(cbs)), blockPayload(t, 2, int(cbs)), []byte("end")}, nil)
	bothForms(t, func(t *testing.T, m *twoMachines) {
		var n atomic.Int32
		m.b.set(nil, func(op, key string) error {
			if op == "put" && n.Add(1) == 1 {
				m.pass(2 * BlockAge)
				if m.mount(m.mem) == 0 {
					t.Error("setup: nothing was deleted")
				}
			}
			return nil
		})
		m.store("new", data)
		m.want("new", data)
	})
	t.Run("uploaded ahead", func(t *testing.T) {
		m := newTwoMachines(t, false)
		s := m.write("new", data)
		if err := m.f.FlushAll(t.Context(), s); err != nil {
			t.Fatal(err)
		}
		m.pass(2 * BlockAge)
		if n := m.mount(m.mem); n != 2 {
			t.Errorf("setup: %d blocks were deleted", n)
		}
		if err := m.commit(s); err != nil {
			t.Fatal(err)
		}
		m.want("new", data)

		// What is in the stored version is not uploaded again, however old it is.
		m.pass(2 * BlockAge)
		if _, err := s.WriteAt([]byte("END"), 2*cbs); err != nil {
			t.Fatal(err)
		}
		var puts atomic.Int32
		m.b.set(func(op, _ string) error {
			if op == "put" {
				puts.Add(1)
			}
			return nil
		}, nil)
		if err := m.commit(s); err != nil {
			t.Fatal(err)
		}
		if n := puts.Load(); n != 2 {
			t.Errorf("%d PUT, want one for the end and one for the manifest", n)
		}
		m.want("new", append(bytes.Clone(data[:2*cbs]), "END"...))
	})
}

// The machine sleeps between two tries of the request for the manifest.
func TestSleepDuringManifestPut(t *testing.T) {
	data := bytes.Join([][]byte{blockPayload(t, 1, int(cbs)), []byte("end")}, nil)
	bothForms(t, func(t *testing.T, m *twoMachines) {
		m.b.set(once("put", "/files/", func() {
			m.pass(2 * BlockAge)
			if m.mount(m.mem) == 0 {
				t.Error("setup: nothing was deleted")
			}
		}), nil)
		m.store("new", data)
		m.want("new", data)
	})
}

// A block that was there already counts from its upload, not from when it was found.
func TestFoundBlockGetsOld(t *testing.T) {
	m := newTwoMachines(t, true)
	data := blockPayload(t, 1, int(cbs))
	m.remove("old", m.store("old", data))
	m.pass(reuseLimit - time.Hour)
	var puts atomic.Int32
	late := once("put", "/files/", func() {
		if puts.Load() != 0 {
			t.Error("setup: the blocks were not found")
		}
		m.pass(2 * time.Hour)
	})
	m.b.set(func(op, key string) error {
		if op == "put" && strings.Contains(key, "/blocks/") {
			puts.Add(1)
		}
		return late(op, key)
	}, nil)
	m.store("new", data)
	if puts.Load() == 0 {
		t.Error("the manifest counts on blocks that are too old")
	}
}

// The machine sleeps between two tries with the real client, which repeats the request by itself.
func TestStaleBetweenTries(t *testing.T) {
	unit := minio.DefaultRetryUnit
	minio.DefaultRetryUnit = time.Millisecond
	defer func() { minio.DefaultRetryUnit = unit }()
	var broken, whole atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if _, err := io.Copy(io.Discard, r.Body); r.Method != http.MethodPut || err != nil {
			return
		}
		if broken.CompareAndSwap(0, 1) {
			if c, _, err := w.(http.Hijacker).Hijack(); err == nil {
				c.Close()
			}
			return
		}
		whole.Add(1)
	}))
	defer srv.Close()
	b, err := store.OpenS3(config.Storage{
		Endpoint: srv.URL, Region: "us-east-1", Bucket: "bkt", AccessKeyID: "test", SecretAccessKey: "test-secret",
	})
	if err != nil {
		t.Fatal(err)
	}
	defer b.Close()
	man := &proto.Manifest{
		Version: 1, FileUUID: "f", Space: "sp", Path: "f", Size: 1, BlockSize: cbs, MtimeUnix: 1,
		Blocks: []proto.Block{{Key: payloadKey([]byte("x")), Len: 1}},
	}
	c := &Committer{b: b}
	if err := c.putManifest(t.Context(), man, func() bool { return broken.Load() > 0 }); !errors.Is(err, errStale) || whole.Load() > 0 {
		t.Errorf("%v, stored %d times", err, whole.Load())
	}
	broken.Store(0)
	if err := c.putManifest(t.Context(), man, func() bool { return false }); err != nil || whole.Load() != 1 {
		t.Errorf("not stale: %v, stored %d times", err, whole.Load())
	}
}

// slow is a server that takes long for some requests.
type slow struct {
	store.Backend
	takes func(op, key string) time.Duration
}

func (b *slow) wait(ctx context.Context, op, key string) error {
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-time.After(b.takes(op, key)):
		return nil
	}
}

func (b *slow) List(ctx context.Context, prefix string) ([]store.ObjectInfo, error) {
	if err := b.wait(ctx, "list", prefix); err != nil {
		return nil, err
	}
	return b.Backend.List(ctx, prefix)
}

func (b *slow) Stat(ctx context.Context, key string) (store.ObjectInfo, error) {
	if err := b.wait(ctx, "stat", key); err != nil {
		return store.ObjectInfo{}, err
	}
	return b.Backend.Stat(ctx, key)
}

func (b *slow) Delete(ctx context.Context, key string) error {
	if err := b.wait(ctx, "delete", key); err != nil {
		return err
	}
	return b.Backend.Delete(ctx, key)
}

// A mount waits only so long for the clean-up. What is left goes away at later ones.
func TestCleanUpTakesLong(t *testing.T) {
	const blocks = 1000
	hang := func(op, part string, from int32) func(string, string) time.Duration {
		var n atomic.Int32
		return func(o, key string) time.Duration {
			if o == op && strings.Contains(key, part) && n.Add(1) >= from {
				return 1000 * time.Hour
			}
			return 0
		}
	}
	for _, c := range []struct {
		name  string
		takes func(op, key string) time.Duration
		bound int64
		least int // blocks that go at the first mount
	}{
		{"slow", func(string, string) time.Duration { return 100 * time.Millisecond }, blocks, 350},
		{"bound", func(string, string) time.Duration { return 100 * time.Millisecond }, 20, 20},
		{"list of blocks hangs", hang("list", "/blocks/", 1), blocks, 0},
		{"second look hangs", hang("list", "/files/", 2), blocks, 0},
		{"stat hangs", hang("stat", "/blocks/", 21), blocks, 20},
		{"delete hangs", hang("delete", "/blocks/", 21), blocks, 20},
	} {
		t.Run(c.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				mem := store.NewMemory()
				for i := range blocks {
					data := fmt.Appendf(nil, "block %d", i)
					if err := mem.Put(t.Context(), proto.BlockKey("sp", payloadKey(data)), bytes.NewReader(data), int64(len(data))); err != nil {
						t.Fatal(err)
					}
				}
				time.Sleep(2 * BlockAge)
				mount := func(b store.Backend, bound int64) int {
					t.Helper()
					stored, err := storageIndex(t.Context(), b, "sp", nil)
					if err != nil {
						t.Fatal(err)
					}
					began := time.Now()
					n, err := deleteOrphans(t.Context(), b, "sp", stored,
						RecoverOpts{MaxOrphanDeletes: bound, MinAge: BlockAge, OrphanTime: 10 * time.Second})
					if took := time.Since(began); err != nil || took > 10*time.Second {
						t.Errorf("%v after %v", err, took)
					}
					return n
				}
				n := mount(&slow{mem, c.takes}, c.bound)
				if n < c.least || n == blocks || int64(n) > c.bound {
					t.Errorf("%d blocks deleted, want at least %d", n, c.least)
				}
				if again := mount(mem, blocks); n+again != blocks {
					t.Errorf("%d and then %d blocks deleted, want %d", n, again, blocks)
				}
			})
		})
	}
}

// Garbage goes away when it is old enough, and not before.
func TestGarbageGoesAway(t *testing.T) {
	m := newTwoMachines(t, false)
	data := blockPayload(t, 1, int(cbs))
	m.remove("f", m.store("f", data))
	key := payloadKey(data)
	m.pass(BlockAge - time.Minute)
	gc := m.otherGC(m.mem, key)
	gc.Close()
	if m.mount(m.mem) != 0 || !m.has(key) {
		t.Error("deleted too early")
	}
	m.pass(2 * time.Minute)
	if n := m.mount(m.mem); n != 1 || m.has(key) {
		t.Errorf("%d blocks deleted at the mount", n)
	}
	m.garbage(data)
	m.pass(BlockAge + time.Minute)
	m.otherGC(m.mem, key).Close()
	if m.has(key) {
		t.Error("left by the gc")
	}
}

// The GC of a running machine keeps a new block in mind until it is old enough. Nothing is
// listed for it before.
func TestYoungBlockWaits(t *testing.T) {
	b := &hooked{Backend: store.NewMemory()}
	const age = 2 * time.Second
	gc := NewGC(b, 0, NewSpaceRefs(b, "sp", 10*time.Millisecond, age))
	defer gc.Close()
	data := []byte("x")
	if err := b.Put(t.Context(), proto.BlockKey("sp", payloadKey(data)), bytes.NewReader(data), 1); err != nil {
		t.Fatal(err)
	}
	started := time.Now()
	gc.Enqueue("sp", []string{payloadKey(data)})
	time.Sleep(age / 4)
	b.mu.Lock()
	if b.lists != 0 {
		t.Errorf("listed %d times for a new block", b.lists)
	}
	b.mu.Unlock()
	waitGone(t, b.Backend, "sp", payloadKey(data))
	if took := time.Since(started); took < age {
		t.Errorf("deleted after %v", took)
	}
}

// timeless is a server that does not say what time it is, or how old an object is.
type timeless struct {
	store.Backend
	date bool
}

func (b timeless) ctx(ctx context.Context) context.Context {
	if b.date {
		return ctx
	}
	return store.WithServerTime(ctx, new(store.ServerTime))
}

func (b timeless) Stat(ctx context.Context, key string) (store.ObjectInfo, error) {
	info, err := b.Backend.Stat(b.ctx(ctx), key)
	if b.date {
		info.ModTime = time.Time{}
	}
	return info, err
}

func (b timeless) List(ctx context.Context, prefix string) ([]store.ObjectInfo, error) {
	return b.Backend.List(b.ctx(ctx), prefix)
}

func TestAgeUnknown(t *testing.T) {
	for _, date := range []bool{false, true} {
		m := newTwoMachines(t, false)
		key := m.garbage([]byte("old"))
		m.pass(2 * BlockAge)
		b := timeless{m.mem, date}
		m.mount(b)
		m.otherGC(b, key).Close()
		if !m.has(key) {
			t.Errorf("deleted by a guess, date %v", date)
		}
	}
}
