//go:build linux

package fusefs

import (
	"context"
	"fmt"
	"io"
	"os"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/tejaswankalluri/open-spacefs/internal/drive"
	"github.com/tejaswankalluri/open-spacefs/internal/ingest"
	"github.com/tejaswankalluri/open-spacefs/internal/store"
)

// cable is the network of one machine.
type cable struct {
	store.Backend
	cut atomic.Bool
}

func (c *cable) err() error {
	if c.cut.Load() {
		return fmt.Errorf("dial tcp: %w", syscall.ENETUNREACH)
	}
	return nil
}

func (c *cable) GetWithInfo(ctx context.Context, k string, off, n int64) (io.ReadCloser, store.ObjectInfo, error) {
	if err := c.err(); err != nil {
		return nil, store.ObjectInfo{}, err
	}
	return c.Backend.GetWithInfo(ctx, k, off, n)
}

func (c *cable) Get(ctx context.Context, k string, off, n int64) (io.ReadCloser, error) {
	if err := c.err(); err != nil {
		return nil, err
	}
	return c.Backend.Get(ctx, k, off, n)
}

func (c *cable) Stat(ctx context.Context, k string) (store.ObjectInfo, error) {
	if err := c.err(); err != nil {
		return store.ObjectInfo{}, err
	}
	return c.Backend.Stat(ctx, k)
}

func (c *cable) PutIfAbsent(ctx context.Context, k string, b []byte) (string, error) {
	if err := c.err(); err != nil {
		return "", err
	}
	return c.Backend.PutIfAbsent(ctx, k, b)
}

func (c *cable) Put(ctx context.Context, k string, r io.Reader, n int64) error {
	if err := c.err(); err != nil {
		return err
	}
	return c.Backend.Put(ctx, k, r, n)
}

type events struct {
	mu sync.Mutex
	es []ingest.Event
}

func (e *events) add(x ingest.Event) { e.mu.Lock(); e.es = append(e.es, x); e.mu.Unlock() }
func (e *events) count(k ingest.EventKind) (n int) {
	e.mu.Lock()
	defer e.mu.Unlock()
	for _, x := range e.es {
		if x.Kind == k {
			n++
		}
	}
	return n
}

func within(t testing.TB, what string, f func() error) {
	t.Helper()
	var err error
	for end := time.Now().Add(10 * time.Second); time.Now().Before(end); time.Sleep(10 * time.Millisecond) {
		if err = f(); err == nil {
			return
		}
	}
	t.Fatalf("%s: %v", what, err)
}

// TestConflictCopy lets two machines change the same file while one has no network.
func TestConflictCopy(t *testing.T) {
	for _, open := range []bool{false, true} {
		t.Run(fmt.Sprint("open=", open), func(t *testing.T) {
			b := newStore()
			c := &cable{Backend: b}
			var ev events
			m := start(t, b, t.TempDir(), tune{})
			o := start(t, c, t.TempDir(), tune{drive: func(c *drive.Config) { c.OnEvent = ev.add }})
			ok(t, os.Mkdir(m.path("d"), 0o755))
			m.write("d/x", "base")
			m.flush()
			within(t, "base", func() error { _, err := os.Stat(o.path("d/x")); return err })
			want(t, "base", o.read("d/x"), "base")

			c.cut.Store(true)
			f, err := os.OpenFile(o.path("d/x"), os.O_RDWR, 0)
			ok(t, err)
			_, err = f.WriteAt([]byte("OURS"), 0)
			ok(t, err)
			st, err := f.Stat()
			ok(t, err)
			ino := st.Sys().(*syscall.Stat_t).Ino
			if !open {
				ok(t, f.Close())
			}
			want(t, "ours, at once", o.read("d/x"), "OURS")
			m.write("d/x", "theirs")
			m.flush()
			c.cut.Store(false)
			o.flush()

			check := func(what string, copied string) {
				t.Helper()
				for _, x := range []*mount{m, o} {
					within(t, what, func() error {
						es, err := os.ReadDir(x.path("d"))
						if err != nil {
							return err
						}
						got := map[string]bool{}
						for _, e := range es {
							b, err := os.ReadFile(x.path("d/" + e.Name()))
							if err != nil {
								return err
							}
							got[string(b)] = true
							if e.Name() == "x" && string(b) != "theirs" {
								return fmt.Errorf("x has %q", b)
							}
						}
						if len(es) != 2 || !got["theirs"] || !got[copied] {
							return fmt.Errorf("%d entries, %v", len(es), got)
						}
						return nil
					})
				}
			}
			check("after the conflict", "OURS")
			if ev.count(ingest.Conflict) == 0 {
				t.Error("no event")
			}
			if !open {
				return
			}
			// The open file is the copy now, and still the same for the program.
			_, err = f.WriteAt([]byte("MINE!"), 0)
			ok(t, err)
			p := make([]byte, 10)
			n, _ := f.ReadAt(p, 0)
			want(t, "in the open file", string(p[:n]), "MINE!")
			st, err = f.Stat()
			ok(t, err)
			want(t, "inode number", st.Sys().(*syscall.Stat_t).Ino, ino)
			ok(t, f.Close())
			o.flush()
			check("after more writes", "MINE!")
		})
	}
}

// TestEditors checks that saving the way editors do makes no conflict copies.
func TestEditors(t *testing.T) {
	var ev events
	m := start(t, newStore(), t.TempDir(), tune{drive: func(c *drive.Config) { c.OnEvent = ev.add }})
	m.write("doc", "v0")
	for i := range 30 {
		s := fmt.Sprintf("version %d", i)
		switch i % 3 {
		case 0: // write beside it and rename
			m.write("doc.tmp", s)
			ok(t, os.Rename(m.path("doc.tmp"), m.path("doc")))
		case 1: // keep a backup
			ok(t, os.Rename(m.path("doc"), m.path("doc~")))
			m.write("doc", s)
			ok(t, os.Remove(m.path("doc~")))
		case 2: // in place
			m.write("doc", s)
		}
		want(t, "doc", m.read("doc"), s)
		if i%4 == 0 {
			m.flush()
		}
	}
	m.flush()
	want(t, "files", m.names("."), "doc")
	want(t, "events", len(ev.es), 0)
}

// TestStaleWriter has a program that read a file before another machine saved it
// again, and writes a part of it then. It must not end up in the new version. After
// a conflict copy was made the program goes on with that.
func TestStaleWriter(t *testing.T) {
	b := newStore()
	var ev events
	m := start(t, b, t.TempDir(), tune{})
	o := start(t, b, t.TempDir(), tune{drive: func(c *drive.Config) { c.OnEvent = ev.add }})
	copies := func(x *mount) []string {
		var s []string
		es, err := os.ReadDir(x.dir)
		ok(t, err)
		for _, e := range es {
			if e.Name() != "f" {
				s = append(s, x.read(e.Name()))
			}
		}
		return s
	}
	m.write("f", "version 1")
	m.flush()
	within(t, "version 1", func() error { _, err := os.Stat(o.path("f")); return err })
	want(t, "f", o.read("f"), "version 1") // now the kernel has it
	var fs [2]*os.File
	for i := range fs {
		f, err := os.OpenFile(o.path("f"), os.O_RDWR, 0)
		ok(t, err)
		defer f.Close()
		p := make([]byte, 9)
		_, err = f.ReadAt(p, 0) // answered by the kernel
		ok(t, err)
		fs[i] = f
	}
	m.write("f", "VERSION 2")
	m.flush()
	ok(t, o.d.Flush(context.Background()))
	time.Sleep(time.Second) // it has arrived, but the program does not look
	_, err := fs[0].WriteAt([]byte("X"), 0)
	ok(t, err)
	ok(t, fs[0].Sync())
	o.flush()
	time.Sleep(300 * time.Millisecond)
	_, err = fs[1].WriteAt([]byte("Y"), 1)
	ok(t, err)
	ok(t, fs[1].Sync())
	o.flush()
	_, err = fs[0].WriteAt([]byte("Z"), 2)
	ok(t, err)
	for _, f := range fs {
		p := make([]byte, 9)
		_, err = f.ReadAt(p, 0)
		ok(t, err)
		want(t, "in the program", string(p), "XYZsion 1")
	}
	o.flush()
	for _, x := range []*mount{m, o} {
		within(t, "one copy", func() error {
			if f, c := x.read("f"), copies(x); f != "VERSION 2" || len(c) != 1 || c[0] != "XYZsion 1" {
				return fmt.Errorf("f %q, copies %q", f, c)
			}
			return nil
		})
	}
	want(t, "events", ev.count(ingest.Conflict), 1)
}
