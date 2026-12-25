//go:build linux

package drive_test

import (
	"context"
	"errors"
	"log/slog"
	"os"
	"os/exec"
	"path/filepath"
	"runtime/debug"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/tejaswankalluri/open-spacefs/internal/chunkcache"
	"github.com/tejaswankalluri/open-spacefs/internal/drive"
	"github.com/tejaswankalluri/open-spacefs/internal/ingest"
	"github.com/tejaswankalluri/open-spacefs/internal/metalog"
	"github.com/tejaswankalluri/open-spacefs/internal/store"
	"github.com/tejaswankalluri/open-spacefs/internal/vfs/fusefs"
	"github.com/tejaswankalluri/open-spacefs/internal/wal"
)

func ok(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

// held is a store that takes no commits while down is set.
type held struct {
	store.Backend
	down atomic.Bool
}

func (h *held) PutIfAbsent(ctx context.Context, key string, body []byte) (string, error) {
	if h.down.Load() && strings.Contains(key, "/log/") {
		return "", errors.New("dial tcp: network is unreachable")
	}
	return h.Backend.PutIfAbsent(ctx, key, body)
}

// look reads a mapping, or says that this gives a SIGBUS.
func look(p []byte) (s string, fault bool) {
	defer debug.SetPanicOnFault(debug.SetPanicOnFault(true))
	defer func() { fault = recover() != nil }()
	return string(p), false
}

// TestRetiredMount is TestRetired as a program sees it, through the kernel: it has opened
// a new conflict copy by its name, with something pending, and its ID is given up. close
// is the last call that can tell it.
func TestRetiredMount(t *testing.T) {
	if _, err := os.Stat("/dev/fuse"); err != nil {
		t.Skip("no /dev/fuse")
	}
	if _, err := exec.LookPath("fusermount3"); err != nil {
		t.Skip("no fusermount3")
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	b := &held{Backend: store.NewMemory()}
	_, err := metalog.CreateRoot(ctx, b, "s")
	ok(t, err)
	l := slog.New(slog.DiscardHandler)
	open := func(b store.Backend, changed func([]drive.Change)) *drive.Drive {
		d, err := drive.Open(ctx, drive.Config{
			Backend: b, Space: "s", Host: "host", Dir: t.TempDir(), OnChange: changed, Logger: l,
			Cache: chunkcache.Options{DiskBytes: 64 << 20, RAMBytes: 8 << 20},
			WAL:   wal.Options{SegmentSize: 16 << 20, MaxBytes: 128 << 20},
			Poll:  50 * time.Millisecond, PollIdle: 50 * time.Millisecond,
			Ingest: func(c *ingest.Config) {
				c.Interval, c.Linger, c.CreditEvery = 10*time.Millisecond, 2*time.Millisecond, -1
			},
		})
		ok(t, err)
		return d
	}
	soon := func(what string, f func() bool) {
		t.Helper()
		for !f() {
			if ctx.Err() != nil {
				t.Fatal(what)
			}
			time.Sleep(5 * time.Millisecond)
		}
	}
	other := open(b.Backend, nil)
	defer other.Close(ctx)
	fs := fusefs.New(fusefs.Options{FSName: "ospacefs-test-retired", Logger: l})
	d := open(b, fs.Changed)
	defer d.Close(ctx)
	dir := t.TempDir()
	m, err := fs.Mount(dir, d)
	ok(t, err)
	var files []*os.File
	defer func() {
		for _, f := range files {
			_ = f.Close()
		}
		soon("unmount", func() bool { return m.Unmount() == nil })
		ok(t, m.Wait(ctx))
	}()
	file := func(name string, flags int) *os.File {
		t.Helper()
		f, err := os.OpenFile(filepath.Join(dir, name), flags, 0)
		ok(t, err)
		files = append(files, f)
		return f
	}
	stale := func(what string, err error) {
		t.Helper()
		if !errors.Is(err, syscall.ESTALE) {
			t.Errorf("%s: %v, want ESTALE", what, err)
		}
	}

	// The first program cannot read, and is busy when its file becomes a copy.
	ok(t, os.WriteFile(filepath.Join(dir, "x"), []byte("................"), 0o644))
	ok(t, d.Flush(ctx))
	soon("the other machine has x", func() bool { a, err := other.Lookup(ctx, drive.RootID, "x"); return err == nil && a.Size == 16 })
	a := file("x", os.O_WRONLY)
	b.down.Store(true)
	_, err = a.WriteAt([]byte("AAAA"), 0)
	ok(t, err)
	at, err := other.Lookup(ctx, drive.RootID, "x")
	ok(t, err)
	h, err := other.OpenFile(ctx, at.ID, drive.Flags{Write: true})
	ok(t, err)
	_, err = h.WriteAt(ctx, []byte("THEIRS"), 0)
	ok(t, err)
	ok(t, h.Close())
	ok(t, other.Flush(ctx))
	release, err := d.HoldFile("x")
	ok(t, err)
	b.down.Store(false)
	ok(t, d.Flush(ctx))
	name := ""
	soon("a copy", func() bool {
		_, err := d.ReadDir(ctx, drive.RootID, "", 10, false, func(e *drive.Entry) bool {
			if e.Name != "x" {
				name = e.Name
			}
			return true
		})
		return err == nil && name != ""
	})

	// The others open the copy by its name.
	w, silent, reader := file(name, os.O_RDWR), file(name, os.O_RDWR), file(name, os.O_RDONLY)
	mapped, err := syscall.Mmap(int(reader.Fd()), 0, 16, syscall.PROT_READ, syscall.MAP_SHARED)
	ok(t, err)
	defer syscall.Munmap(mapped)
	buf := make([]byte, 16)
	_, err = reader.ReadAt(buf, 0)
	ok(t, err)
	if string(buf) != "AAAA............" || string(mapped) != string(buf) {
		t.Fatalf("the copy has %q, mapped %q", buf, mapped)
	}
	b.down.Store(true)
	_, err = w.WriteAt([]byte("BBBB"), 12)
	ok(t, err)
	if n := d.Retired(); n != 0 {
		t.Fatalf("%d IDs were given up too early", n)
	}
	release()
	soon("the ID is given up", func() bool { return d.Retired() == 1 })

	_, err = w.WriteAt([]byte("no"), 0)
	stale("write", err)
	stale("fsync", w.Sync())
	stale("ftruncate", w.Truncate(1))
	// The kernel is told by another goroutine. For any error of a read it says EIO.
	soon("a read gives an error", func() bool { _, err := reader.ReadAt(buf, 0); return errors.Is(err, syscall.EIO) })
	if s, fault := look(mapped); !fault {
		t.Errorf("the mapped page still has %q", s)
	}
	stale("close", w.Close())
	stale("close of one that has done nothing after that", silent.Close())
	ok(t, reader.Close()) // it has not written

	// Opening it again works at once, and nothing is lost that was accepted.
	again := file(name, os.O_RDWR)
	_, err = again.WriteAt([]byte("b"), 8)
	ok(t, err)
	_, err = a.WriteAt([]byte("aaaa"), 4)
	ok(t, err)
	b.down.Store(false)
	ok(t, d.Flush(ctx))
	ok(t, again.Close())
	ok(t, a.Close())
	for name, want := range map[string]string{"x": "THEIRS..........", name: "AAAAaaaab...BBBB"} {
		s, err := os.ReadFile(filepath.Join(dir, name))
		ok(t, err)
		if string(s) != want {
			t.Errorf("%s: %q, want %q", name, s, want)
		}
	}
}
