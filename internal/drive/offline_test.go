package drive

import (
	"context"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/tejaswankalluri/open-spacefs/internal/ingest"
	"github.com/tejaswankalluri/open-spacefs/internal/store"
	"github.com/tejaswankalluri/open-spacefs/internal/wal"
)

// flaky is a store whose network can fail or hang.
type flaky struct {
	store.Backend
	down, hang atomic.Bool
}

var errDown = fmt.Errorf("dial tcp: %w", syscall.ENETUNREACH)

func (f *flaky) up(ctx context.Context) error {
	for end := time.Now().Add(3 * time.Second); f.hang.Load() && time.Now().Before(end); { // as a client gives up some time
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(10 * time.Millisecond):
		}
	}
	if f.hang.Load() {
		return errDown
	}
	if f.down.Load() {
		return errDown
	}
	return nil
}

func (f *flaky) Get(ctx context.Context, k string, off, n int64) (io.ReadCloser, error) {
	if err := f.up(ctx); err != nil {
		return nil, err
	}
	return f.Backend.Get(ctx, k, off, n)
}

func (f *flaky) GetWithInfo(ctx context.Context, k string, off, n int64) (io.ReadCloser, store.ObjectInfo, error) {
	if err := f.up(ctx); err != nil {
		return nil, store.ObjectInfo{}, err
	}
	return f.Backend.GetWithInfo(ctx, k, off, n)
}

func (f *flaky) Stat(ctx context.Context, k string) (store.ObjectInfo, error) {
	if err := f.up(ctx); err != nil {
		return store.ObjectInfo{}, err
	}
	return f.Backend.Stat(ctx, k)
}

func (f *flaky) Put(ctx context.Context, k string, r io.Reader, n int64) error {
	if err := f.up(ctx); err != nil {
		return err
	}
	return f.Backend.Put(ctx, k, r, n)
}

func (f *flaky) PutIfAbsent(ctx context.Context, k string, b []byte) (string, error) {
	if err := f.up(ctx); err != nil {
		return "", errors.Join(store.ErrAmbiguousWrite, err)
	}
	return f.Backend.PutIfAbsent(ctx, k, b)
}

func (f *flaky) PutIfMatch(ctx context.Context, k string, b []byte, tag string) (string, error) {
	if err := f.up(ctx); err != nil {
		return "", errors.Join(store.ErrAmbiguousWrite, err)
	}
	return f.Backend.PutIfMatch(ctx, k, b, tag)
}

func (f *flaky) ListAfter(ctx context.Context, p, after string, n int) ([]store.ObjectInfo, error) {
	if err := f.up(ctx); err != nil {
		return nil, err
	}
	return f.Backend.ListAfter(ctx, p, after, n)
}

func noise(n int) string {
	b, x := make([]byte, n), uint64(0)
	for i := range b {
		if i%8 == 0 {
			x = rand.Uint64()
		}
		b[i] = byte(x >> (i % 8 * 8))
	}
	return string(b)
}

// TestSavedHereOffline reads files that were saved on this computer, and never read,
// while the store cannot be reached. The files are in packs by then.
func TestSavedHereOffline(t *testing.T) {
	f := &flaky{Backend: newStore()}
	c := testConfig(f, t.TempDir())
	c.ReadTimeout = 2 * time.Second
	m := boot(t, c)
	big, small := noise(5<<20), noise(20<<10)
	ok(t, m.put("big", big))
	ok(t, m.put("small", small))
	m.flush()
	time.Sleep(200 * time.Millisecond) // the cache takes them in the background
	f.down.Store(true)
	eq(t, "big", m.mustGet("big"), big)
	eq(t, "small", m.mustGet("small"), small)
	f.down.Store(false)
}

func TestOffline(t *testing.T) {
	for _, hang := range []bool{false, true} {
		t.Run(fmt.Sprint("hang=", hang), func(t *testing.T) {
			t.Parallel()
			f := &flaky{Backend: newStore()}
			o := boot(t, testConfig(f, t.TempDir()))
			far := noise(3 << 20)
			ok(t, o.put("far", far))
			ok(t, o.put("near", "near"))
			ok(t, o.mkdir("d"))
			o.flush()

			c := testConfig(f, t.TempDir())
			c.ReadTimeout, c.StartWait = time.Second, 300*time.Millisecond
			m := boot(t, c)
			eq(t, "near", m.mustGet("near"), "near")
			ok(t, m.put("before", "before"))
			set := func(v bool) { f.down.Store(v && !hang); f.hang.Store(v && hang) }
			set(true)

			work := func(tag string) {
				t.Helper()
				start := time.Now()
				for i := range 50 {
					ok(t, m.put(fmt.Sprintf("d/%s%d", tag, i), fmt.Sprint(tag, i)))
				}
				ok(t, m.rename("d/"+tag+"0", "d/"+tag+"renamed"))
				ok(t, m.remove("d/"+tag+"1", false))
				ok(t, m.put("near", "near "+tag))
				eq(t, "near", m.mustGet("near"), "near "+tag)
				eq(t, "saved before", m.mustGet("before"), "before")
				if d := time.Since(start); d > 5*time.Second {
					t.Errorf("work took %v", d)
				}
				start = time.Now()
				_, err := m.get("far")
				eq(t, "read of what is not here", Errno(err), syscall.EIO)
				if d := time.Since(start); d > 3*time.Second {
					t.Errorf("a read took %v to fail", d)
				}
				a, err := m.Resolve(bg, "far")
				ok(t, err)
				eq(t, "size", a.Size, int64(len(far)))
				m.Forget(a.ID, 1)
			}
			work("first")
			eq(t, "why", m.Status(bg).ReadOnly, nil)
			start := time.Now()
			m = m.again() // without a network
			if d := time.Since(start); d > 5*time.Second {
				t.Errorf("restart took %v", d)
			}
			eq(t, "connected", m.Status(bg).Connected, false)
			eq(t, "after a restart", m.mustGet("d/firstrenamed"), "first0")
			work("second")
			m = m.again()
			work("third")

			set(false)
			m.flush()
			eq(t, "far", m.mustGet("far") == far, true)
			ok(t, m.ask())
			eq(t, "connected", m.Status(bg).Connected, true)
			ok(t, o.ask())
			if d := diffTrees(m.tree(), o.tree()); d != "" {
				t.Fatal(d)
			}
			eq(t, "over there", o.mustGet("d/thirdrenamed"), "third0")
			eq(t, "events", len(m.events), 0)
		})
	}
}

// TestFirstStart checks that a drive is not shown before it is known.
func TestFirstStart(t *testing.T) {
	f := &flaky{Backend: newStore()}
	o := boot(t, testConfig(f, t.TempDir()))
	ok(t, o.put("a", "a"))
	o.flush()
	c := testConfig(f, t.TempDir())
	f.down.Store(true)
	if _, err := Open(bg, c); !errors.Is(err, syscall.ENETUNREACH) {
		t.Fatalf("first start without a network: %v", err)
	}
	f.down.Store(false)
	m := boot(t, c)
	eq(t, "a", m.mustGet("a"), "a")
	if _, err := os.Stat(filepath.Join(c.Dir, newMark)); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("mark: %v", err)
	}
	// As if it had ended in the middle of its first CatchUp.
	m.halt(time.Second)
	ok(t, os.WriteFile(filepath.Join(c.Dir, newMark), nil, 0o600))
	f.down.Store(true)
	if _, err := Open(bg, c); !errors.Is(err, syscall.ENETUNREACH) {
		t.Fatalf("start with half of the names: %v", err)
	}
	f.down.Store(false)
	eq(t, "a", boot(t, c).mustGet("a"), "a")
}

func TestFullWriteLog(t *testing.T) {
	t.Parallel()
	f := &flaky{Backend: newStore()}
	c := testConfig(f, t.TempDir())
	c.WAL = wal.Options{SegmentSize: 16 << 20, MaxBytes: 64 << 20}
	old := c.Ingest
	c.Ingest = func(i *ingest.Config) { old(i); i.FullWait = 300 * time.Millisecond }
	m := boot(t, c)
	ok(t, m.mkdir("d"))
	m.flush()
	f.down.Store(true)
	saved := map[string]string{}
	var err error
	for i := range 200 {
		p, s := fmt.Sprint("d/", i), noise(1<<20)
		if err = m.put(p, s); err != nil {
			break
		}
		saved[p] = s
	}
	eq(t, "when it is full", Errno(err), syscall.ENOSPC)
	if len(saved) < 10 {
		t.Fatalf("only %d files fit", len(saved))
	}
	for p, s := range saved {
		eq(t, p, m.mustGet(p) == s, true)
	}
	_, err = m.get("nothing")
	eq(t, "other calls", Errno(err), syscall.ENOENT)
	m = m.again() // with a full log
	for p, s := range saved {
		eq(t, p, m.mustGet(p) == s, true)
	}
	// A program that waits goes on once there is room.
	c.Ingest = func(i *ingest.Config) { old(i); i.FullWait = 20 * time.Second }
	m.cfg = c
	m = m.again()
	done := make(chan error, 1)
	go func() { done <- m.put("d/late", strings.Repeat("x", 1<<20)) }()
	time.Sleep(300 * time.Millisecond)
	select {
	case err := <-done:
		t.Fatalf("did not wait: %v", err)
	default:
	}
	f.down.Store(false)
	ok(t, <-done)
	saved["d/late"] = strings.Repeat("x", 1<<20)
	m.flush()
	o := boot(t, testConfig(f, t.TempDir()))
	for p, s := range saved {
		eq(t, p, o.mustGet(p) == s, true)
	}
}

// TestSyncDoesNotUpload checks that fsync works without a network, that Flush gives
// up in time, and that Status names what is parked.
func TestSyncDoesNotUpload(t *testing.T) {
	f := &flaky{Backend: newStore()}
	c := testConfig(f, t.TempDir())
	c.FlushLimit = 300 * time.Millisecond
	m := boot(t, c)
	f.down.Store(true)
	ok(t, m.put("a", "a"))
	h, err := m.open("a", Flags{Write: true})
	ok(t, err)
	start := time.Now()
	ok(t, h.Sync(bg))
	ok(t, m.Sync(bg))
	ok(t, h.Close())
	if d := time.Since(start); d > time.Second {
		t.Errorf("fsync took %v", d)
	}
	start = time.Now()
	if err := m.Flush(bg); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("flush: %v", err)
	}
	if d := time.Since(start); d > 2*time.Second {
		t.Errorf("flush gave up after %v", d)
	}
	m.event(ingest.Event{Kind: ingest.Parked, Op: "write", Ino: 7, Name: "bad", Err: errDown})
	if p := m.Status(bg).Parked; len(p) != 1 || p[0].Name != "bad" {
		t.Fatalf("parked: %+v", p)
	}
}
