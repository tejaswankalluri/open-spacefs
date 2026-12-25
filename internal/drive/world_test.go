package drive

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"maps"
	"os"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/tejaswankalluri/open-spacefs/internal/chunkcache"
	"github.com/tejaswankalluri/open-spacefs/internal/ingest"
	"github.com/tejaswankalluri/open-spacefs/internal/metalog"
	"github.com/tejaswankalluri/open-spacefs/internal/scaletest"
	"github.com/tejaswankalluri/open-spacefs/internal/store"
	"github.com/tejaswankalluri/open-spacefs/internal/wal"
)

var bg = context.Background()

type testLog struct {
	mu sync.Mutex
	t  testing.TB
}

func (l *testLog) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.t != nil {
		l.t.Logf("%s", bytes.TrimSpace(p))
	}
	return len(p), nil
}

type machine struct {
	t testing.TB
	*Drive
	cfg    Config
	mu     sync.Mutex
	events []ingest.Event
	log    *testLog
	// others is set by tests that put something into the log without a machine.
	others bool
}

// booted has the machines of each test. If there was only one, with one folder, nothing
// may ever become a conflict copy.
var booted struct {
	mu sync.Mutex
	by map[testing.TB][]*machine
}

func alone(t testing.TB) bool {
	booted.mu.Lock()
	defer booted.mu.Unlock()
	ms := booted.by[t]
	for _, m := range ms {
		if m.others || m.cfg.Dir != ms[0].cfg.Dir {
			return false
		}
	}
	return true
}

// full runs the random tests as long as is good before a release. Otherwise they only
// look whether something is broken altogether.
var full = os.Getenv("DRIVE_FULL") != ""

// few returns n, or less of it if not all is to run.
func few(n, less int) int {
	if full {
		return n
	}
	return less
}

func newStore() *scaletest.Instrumented { return scaletest.Wrap(store.NewMemory()) }

func testConfig(b store.Backend, dir string) Config {
	_, _ = metalog.CreateRoot(bg, b, "s") // it may be there, and the network may be down
	return Config{
		Backend: b, Space: "s", Host: "host", Dir: dir,
		Cache: chunkcache.Options{DiskBytes: 64 << 20, RAMBytes: 8 << 20},
		WAL:   wal.Options{SegmentSize: 16 << 20, MaxBytes: 128 << 20},
		Poll:  50 * time.Millisecond, PollIdle: 50 * time.Millisecond, StartWait: time.Second, RepairWait: 10 * time.Second,
		Ingest: func(c *ingest.Config) {
			c.Interval, c.Linger, c.CreditEvery = 10*time.Millisecond, 2*time.Millisecond, -1
		},
	}
}

func boot(t testing.TB, c Config) *machine {
	t.Helper()
	m := &machine{t: t, cfg: c, log: &testLog{t: t}}
	if c.Logger == nil {
		c.Logger = slog.New(slog.NewTextHandler(m.log, &slog.HandlerOptions{Level: slog.LevelWarn}))
	}
	c.OnEvent = func(e ingest.Event) {
		m.mu.Lock()
		m.events = append(m.events, e)
		m.mu.Unlock()
	}
	d, err := Open(bg, c)
	if err != nil {
		t.Fatal(err)
	}
	m.Drive = d
	booted.mu.Lock()
	if booted.by == nil {
		booted.by = map[testing.TB][]*machine{}
	}
	booted.by[t] = append(booted.by[t], m)
	booted.mu.Unlock()
	t.Cleanup(func() {
		m.halt(50 * time.Millisecond)
		if n := m.conflicts(); n > 0 && alone(t) {
			t.Errorf("%d conflicts, and there is only one machine", n)
		}
		m.Drive.mu.Lock()
		if n := m.Drive.retired; n > 0 && alone(t) {
			t.Errorf("%d IDs were given up, and there is only one machine", n)
		}
		m.Drive.mu.Unlock()
		if n := m.landings.Load(); n > 0 && alone(t) {
			t.Errorf("%d calls waited for the outcome of a conflict, and there is only one machine", n)
		}
		m.log.mu.Lock()
		m.log.t = nil
		m.log.mu.Unlock()
	})
	return m
}

// halt closes the drive, with only so much time for uploads.
func (m *machine) halt(d time.Duration) {
	ctx, cancel := context.WithTimeout(bg, d)
	defer cancel()
	if err := m.Close(ctx); err != nil && !errors.Is(err, ErrNotUploaded) && !errors.Is(err, ErrClosed) {
		m.t.Errorf("close: %v", err)
	}
}

func (m *machine) again() *machine {
	m.t.Helper()
	m.halt(50 * time.Millisecond)
	return boot(m.t, m.cfg)
}

func (m *machine) flush() {
	m.t.Helper()
	ctx, cancel := context.WithTimeout(bg, 30*time.Second)
	defer cancel()
	ok(m.t, m.Flush(ctx))
}

func ok(t testing.TB, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func eq[T comparable](t testing.TB, what string, got, want T) {
	t.Helper()
	if got != want {
		t.Fatalf("%s: got %.300q, want %.300q", what, fmt.Sprint(got), fmt.Sprint(want))
	}
}

// dir calls fn with the ID of the folder of path, and the last name.
func (m *machine) dir(path string, fn func(dir uint64, name string) error) error {
	i := strings.LastIndexByte(path, '/')
	a, err := m.Resolve(bg, path[:max(i, 0)])
	if err != nil {
		return err
	}
	if a.ID != RootID {
		defer m.Forget(a.ID, 1)
	}
	return fn(a.ID, path[i+1:])
}

func (m *machine) put(path, content string) error {
	return m.dir(path, func(dir uint64, name string) error {
		a, h, err := m.Create(bg, dir, name, 0o644, Flags{Trunc: true})
		if err != nil {
			return err
		}
		defer m.Forget(a.ID, 1)
		_, err = h.WriteAt(bg, []byte(content), 0)
		return errors.Join(err, h.Close())
	})
}

func (m *machine) open(path string, fl Flags) (*Handle, error) {
	a, err := m.Resolve(bg, path)
	if err != nil {
		return nil, err
	}
	defer m.Forget(a.ID, 1)
	return m.OpenFile(bg, a.ID, fl)
}

func readAll(h *Handle) (string, error) {
	var out []byte
	buf := make([]byte, 100_000)
	for {
		n, err := h.ReadAt(bg, buf, int64(len(out)))
		out = append(out, buf[:n]...)
		if errors.Is(err, io.EOF) {
			return string(out), nil
		}
		if err != nil {
			return "", err
		}
	}
}

func (m *machine) get(path string) (string, error) {
	h, err := m.open(path, Flags{})
	if err != nil {
		return "", err
	}
	defer h.Close()
	return readAll(h)
}

func (m *machine) mustGet(path string) string {
	m.t.Helper()
	s, err := m.get(path)
	ok(m.t, err)
	return s
}

func (m *machine) mkdir(path string) error {
	return m.dir(path, func(dir uint64, name string) error {
		a, err := m.Mkdir(bg, dir, name, 0o755)
		if err == nil {
			m.Forget(a.ID, 1)
		}
		return err
	})
}

func (m *machine) remove(path string, rmdir bool) error {
	return m.dir(path, func(dir uint64, name string) error { return m.Remove(bg, dir, name, rmdir) })
}

func (m *machine) rename(from, to string) error {
	return m.dir(from, func(d1 uint64, n1 string) error {
		return m.dir(to, func(d2 uint64, n2 string) error { return m.Rename(bg, d1, n1, d2, n2) })
	})
}

// tree returns all that the drive shows: a folder as "", a file as its content.
func (m *machine) tree() map[string]string {
	m.t.Helper()
	t, err := m.walk()
	ok(m.t, err)
	return t
}

func (m *machine) walk() (map[string]string, error) {
	out := map[string]string{}
	var walk func(id uint64, path string) error
	walk = func(id uint64, path string) error {
		after := ""
		for {
			var es []Entry
			_, err := m.ReadDir(bg, id, after, 7, true, func(e *Entry) bool { es = append(es, *e); return true })
			if err != nil {
				return fmt.Errorf("list %q: %w", path, err)
			}
			if len(es) == 0 {
				return nil
			}
			for _, e := range es {
				if e.Name <= after {
					return fmt.Errorf("%q comes after %q in %q", e.Name, after, path)
				}
				after = e.Name
				p := path + e.Name
				a, err := m.Lookup(bg, id, e.Name)
				if err != nil {
					return fmt.Errorf("look up %q: %w", p, err)
				}
				m.Forget(a.ID, 1)
				if a.ID != e.ID || a.Size != e.Size || a.Mode != e.Mode || a.Mtime != e.Mtime || a.Type != e.Type {
					return fmt.Errorf("%q: listing says %+v, lookup %+v", p, e.Attr, a)
				}
				if e.Type == metalog.TypeDir {
					out[p+"/"] = fmt.Sprintf("%o", e.Mode)
					if err := walk(e.ID, p+"/"); err != nil {
						return err
					}
				} else if e.Type == metalog.TypeSymlink {
					to, err := m.Readlink(bg, e.ID)
					if err != nil {
						return fmt.Errorf("read link %q: %w", p, err)
					}
					out[p] = "link " + to
				} else {
					h, err := m.OpenFile(bg, e.ID, Flags{})
					if err != nil {
						return fmt.Errorf("open %q: %w", p, err)
					}
					s, err := readAll(h)
					_ = h.Close()
					if err != nil {
						return fmt.Errorf("read %q: %w", p, err)
					}
					if int64(len(s)) != e.Size {
						return fmt.Errorf("%q has %d bytes, its size is %d", p, len(s), e.Size)
					}
					out[p] = fmt.Sprintf("%o ", e.Mode) + s
				}
				m.Forget(e.ID, 1)
			}
		}
	}
	return out, walk(RootID, "")
}

func diffTrees(a, b map[string]string) string {
	var out []string
	for _, p := range slices.Sorted(maps.Keys(a)) {
		if s, ok := b[p]; !ok {
			out = append(out, fmt.Sprintf("only the first has %s %.40q", p, a[p]))
		} else if s != a[p] {
			out = append(out, fmt.Sprintf("%s: %d %.40q and %d %.40q", p, len(a[p]), a[p], len(s), s))
		}
	}
	for _, p := range slices.Sorted(maps.Keys(b)) {
		if _, ok := a[p]; !ok {
			out = append(out, fmt.Sprintf("only the second has %s %.40q", p, b[p]))
		}
	}
	return strings.Join(out[:min(len(out), 10)], "\n")
}

// eventually waits until f returns nil.
func eventually(t testing.TB, what string, f func() error) {
	t.Helper()
	within(t, 20*time.Second, what, f)
}

func within(t testing.TB, d time.Duration, what string, f func() error) {
	t.Helper()
	var err error
	for end := time.Now().Add(d); time.Now().Before(end); time.Sleep(5 * time.Millisecond) {
		if err = f(); err == nil {
			return
		}
	}
	t.Fatalf("%s: %v", what, err)
}

// atRest checks that nothing is left in the tables once all is uploaded and nobody
// holds anything.
func (m *machine) atRest() {
	m.t.Helper()
	eventually(m.t, "at rest", func() error {
		m.Drive.mu.Lock()
		defer m.Drive.mu.Unlock()
		if len(m.ids) != 1 || len(m.inos) != 1 || len(m.dirty) != 0 || m.places.n != 0 || m.unsure {
			return fmt.Errorf("%d ids, %d inodes, %d dirty, %d places, unsure %t", len(m.ids), len(m.inos), len(m.dirty), m.places.n, m.unsure)
		}
		return nil
	})
}

// settled waits until nothing is local any more, also of files that are open.
func (m *machine) settled() {
	m.t.Helper()
	m.settledIn(20 * time.Second)
}

func (m *machine) settledIn(d time.Duration) {
	m.t.Helper()
	within(m.t, d, "settled", func() error {
		m.Drive.mu.Lock()
		defer m.Drive.mu.Unlock()
		if len(m.dirty) != 0 || m.places.n != 0 || m.unsure {
			return fmt.Errorf("%d dirty, %d places, unsure %t", len(m.dirty), m.places.n, m.unsure)
		}
		return nil
	})
}

func object(t testing.TB, b store.Backend, key string) []byte {
	t.Helper()
	r, err := b.Get(bg, key, 0, 0)
	ok(t, err)
	defer r.Close()
	s, err := io.ReadAll(r)
	ok(t, err)
	return s
}
