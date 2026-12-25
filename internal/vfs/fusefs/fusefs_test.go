//go:build linux

package fusefs

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math/rand/v2"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/tejaswankalluri/open-spacefs/internal/chunkcache"
	"github.com/tejaswankalluri/open-spacefs/internal/drive"
	"github.com/tejaswankalluri/open-spacefs/internal/ingest"
	"github.com/tejaswankalluri/open-spacefs/internal/metalog"
	"github.com/tejaswankalluri/open-spacefs/internal/scaletest"
	"github.com/tejaswankalluri/open-spacefs/internal/store"
	"github.com/tejaswankalluri/open-spacefs/internal/wal"
)

type mount struct {
	store store.Backend
	tune  tune
	t     testing.TB
	dir   string // the mount point
	d     *drive.Drive
	fs    *FS
	m     *Mounted
	state string
	down  bool
}

type testLog struct{ t testing.TB }

func (l testLog) Write(p []byte) (int, error) { l.t.Logf("%s", bytes.TrimSpace(p)); return len(p), nil }

func newStore() *scaletest.Instrumented { return scaletest.Wrap(store.NewMemory()) }

type tune struct {
	drive func(*drive.Config)
	fs    func(*Options)
}

// full runs all that is good before a release, see also internal/drive.
var full = os.Getenv("DRIVE_FULL") != ""

// few returns n, or less of it if not all is to run.
func few(n, less int) int {
	if full {
		return n
	}
	return less
}

func start(t testing.TB, b store.Backend, state string, tn tune) *mount {
	t.Helper()
	if _, err := os.Stat("/dev/fuse"); err != nil {
		t.Skip("no /dev/fuse")
	}
	if _, err := exec.LookPath("fusermount3"); err != nil {
		t.Skip("no fusermount3")
	}
	l := slog.New(slog.NewTextHandler(testLog{t}, &slog.HandlerOptions{Level: slog.LevelWarn}))
	o := Options{FSName: fmt.Sprintf("ospacefs-test-%d-%d", os.Getpid(), rand.Uint32()), Logger: l}
	if tn.fs != nil {
		tn.fs(&o)
	}
	_, _ = metalog.CreateRoot(context.Background(), b, "s") // it may be there
	fs := New(o)
	c := drive.Config{
		Backend: b, Space: "s", Host: "host", Dir: state, OnChange: fs.Changed, Logger: l,
		Cache: chunkcache.Options{DiskBytes: 256 << 20, RAMBytes: 32 << 20},
		WAL:   wal.Options{SegmentSize: 16 << 20, MaxBytes: 512 << 20},
		Poll:  100 * time.Millisecond, PollIdle: 100 * time.Millisecond,
		Ingest: func(c *ingest.Config) {
			c.Interval, c.Linger, c.CreditEvery = 20*time.Millisecond, 5*time.Millisecond, -1
		},
	}
	if tn.drive != nil {
		tn.drive(&c)
	}
	d, err := drive.Open(context.Background(), c)
	if err != nil {
		t.Fatal(err)
	}
	m := &mount{t: t, dir: t.TempDir(), d: d, fs: fs, state: state, store: b, tune: tn}
	if m.m, err = fs.Mount(m.dir, d); err != nil {
		_ = d.Close(context.Background())
		t.Fatal(err)
	}
	t.Cleanup(m.stop)
	return m
}

func (m *mount) unmount() {
	m.t.Helper()
	var err error
	for range 100 {
		if err = m.m.Unmount(); err == nil {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	if err != nil {
		m.t.Errorf("unmount %s: %v", m.dir, err)
		_ = exec.Command("fusermount3", "-uz", m.dir).Run() // only ours
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	if err := m.m.Wait(ctx); err != nil {
		m.t.Errorf("serve: %v", err)
	}
}

func (m *mount) stop() {
	if m.down {
		return
	}
	m.down = true
	m.unmount()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	if err := m.d.Close(ctx); err != nil && !errors.Is(err, drive.ErrNotUploaded) {
		m.t.Errorf("close: %v", err)
	}
}

func (m *mount) path(p string) string { return filepath.Join(m.dir, p) }

func ok(t testing.TB, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func (m *mount) write(p, s string) { m.t.Helper(); ok(m.t, os.WriteFile(m.path(p), []byte(s), 0o644)) }

func (m *mount) read(p string) string {
	m.t.Helper()
	b, err := os.ReadFile(m.path(p))
	ok(m.t, err)
	return string(b)
}

func (m *mount) names(p string) string {
	m.t.Helper()
	es, err := os.ReadDir(m.path(p))
	ok(m.t, err)
	var out []string
	for _, e := range es {
		out = append(out, e.Name())
	}
	slices.Sort(out)
	return strings.Join(out, " ")
}

func (m *mount) flush() {
	m.t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	ok(m.t, m.d.Flush(ctx))
}

func want(t testing.TB, what string, got, want any) {
	t.Helper()
	if got != want {
		t.Fatalf("%s: got %.200q, want %.200q", what, fmt.Sprint(got), fmt.Sprint(want))
	}
}

func TestFirstSteps(t *testing.T) {
	b, state := newStore(), t.TempDir()
	m := start(t, b, state, tune{})
	m.write("a.txt", "hello")
	want(t, "read", m.read("a.txt"), "hello")
	ok(t, os.MkdirAll(m.path("d/e"), 0o755))
	m.write("d/e/f", "deep")
	big := make([]byte, 9<<20)
	for i := range big {
		big[i] = byte(rand.Uint32())
	}
	ok(t, os.WriteFile(m.path("d/big"), big, 0o600))
	ok(t, os.Symlink("d/big", m.path("link")))
	ok(t, os.Rename(m.path("a.txt"), m.path("d/b.txt")))
	ok(t, os.Remove(m.path("d/e/f")))
	ok(t, os.Remove(m.path("d/e")))
	check := func(m *mount) {
		t.Helper()
		want(t, "top", m.names("."), "d link")
		want(t, "d", m.names("d"), "b.txt big")
		want(t, "moved", m.read("d/b.txt"), "hello")
		if got := m.read("link"); got != string(big) {
			t.Fatal("big file differs")
		}
		st, err := os.Stat(m.path("d/big"))
		ok(t, err)
		want(t, "mode", st.Mode(), os.FileMode(0o600))
		_, err = os.Stat(m.path("a.txt"))
		want(t, "old name", errors.Is(err, os.ErrNotExist), true)
	}
	check(m)
	m.flush()
	check(m)
	m.stop()
	check(start(t, b, state, tune{}))       // the same machine again
	check(start(t, b, t.TempDir(), tune{})) // another one
}

func TestOpenAndRemoved(t *testing.T) {
	m := start(t, newStore(), t.TempDir(), tune{})
	for _, flush := range []bool{false, true} {
		m.write("x", "0123456789")
		m.write("y", "yyy")
		if flush {
			m.flush()
		}
		f, err := os.OpenFile(m.path("x"), os.O_RDWR, 0)
		ok(t, err)
		_, err = f.WriteAt([]byte("AB"), 2)
		ok(t, err)
		ok(t, os.Rename(m.path("y"), m.path("x")))
		b, err := io.ReadAll(f)
		ok(t, err)
		want(t, "replaced", string(b), "01AB456789")
		_, err = f.WriteAt([]byte("end"), 12)
		ok(t, err)
		m.flush()
		got := make([]byte, 20)
		n, _ := f.ReadAt(got, 0)
		want(t, "after a write", string(got[:n]), "01AB456789\x00\x00end")
		st, err := f.Stat()
		ok(t, err)
		want(t, "size", st.Size(), int64(15))
		ok(t, f.Close())
		want(t, "the new one", m.read("x"), "yyy")
		want(t, "names", m.names("."), "x")
	}
}

func TestTwoMachines(t *testing.T) {
	b := newStore()
	m, o := start(t, b, t.TempDir(), tune{}), start(t, b, t.TempDir(), tune{})
	eventually := func(what string, f func() string, want string) {
		t.Helper()
		var got string
		for end := time.Now().Add(5 * time.Second); time.Now().Before(end); time.Sleep(10 * time.Millisecond) {
			if got = f(); got == want {
				return
			}
		}
		t.Fatalf("%s: got %q, want %q", what, got, want)
	}
	cat := func(m *mount, p string) func() string {
		return func() string { b, err := os.ReadFile(m.path(p)); return fmt.Sprint(string(b), err) }
	}
	_, err := os.Stat(o.path("f")) // now it is known not to exist
	want(t, "absent", errors.Is(err, syscall.ENOENT), true)
	want(t, "listing", o.names("."), "")
	m.write("f", "one")
	eventually("new file", cat(o, "f"), "one<nil>")
	eventually("listing", func() string { return o.names(".") }, "f")
	r, err := os.Open(o.path("f"))
	ok(t, err)
	defer r.Close()
	m.write("f", "second")
	eventually("new content", cat(o, "f"), "second<nil>")
	eventually("in an open file", func() string {
		p := make([]byte, 10)
		n, _ := r.ReadAt(p, 0)
		return string(p[:n])
	}, "second")
	ok(t, os.Rename(m.path("f"), m.path("g")))
	eventually("renamed", func() string { return o.names(".") }, "g")
	ok(t, os.Remove(m.path("g")))
	eventually("removed", func() string { return o.names(".") }, "")
	p := make([]byte, 10)
	n, _ := r.ReadAt(p, 0)
	want(t, "removed there, open here", string(p[:n]), "second")
}
