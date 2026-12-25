//go:build linux

package fusefs

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/jacobsa/fuse/fuseops"
	"golang.org/x/sys/unix"

	"github.com/tejaswankalluri/open-spacefs/internal/drive"
	"github.com/tejaswankalluri/open-spacefs/internal/store"
)

// TestOpenSeesEachChange reads an open file again and again, as tail does, while another
// machine changes it several times, always at the same size. Nothing is opened here
// meanwhile, so only what the kernel is told helps.
func TestOpenSeesEachChange(t *testing.T) {
	b := newStore()
	o, m := start(t, b, t.TempDir(), tune{}), start(t, b, t.TempDir(), tune{})
	o.write("f", "version 0")
	o.flush()
	within(t, "to see it", func() error { _, err := os.Stat(m.path("f")); return err })
	f, err := os.Open(m.path("f"))
	ok(t, err)
	defer f.Close()
	read := func() string {
		p := make([]byte, 20)
		n, _ := f.ReadAt(p, 0)
		return string(p[:n])
	}
	want(t, "first", read(), "version 0")
	for i := 1; i <= 4; i++ {
		s := fmt.Sprint("version ", i)
		x, err := os.OpenFile(o.path("f"), os.O_WRONLY, 0)
		ok(t, err)
		_, err = x.WriteAt([]byte(s), 0)
		ok(t, err)
		ok(t, x.Close())
		o.flush()
		within(t, s, func() error {
			if got := read(); got != s {
				return fmt.Errorf("the open file has %q", got)
			}
			return nil
		})
		if i == 2 { // also when nothing is to be sent again
			time.Sleep(resend + 200*time.Millisecond)
		}
	}
}

// TestAllChanged changes something behind the back of the kernel, and then says that
// anything may have changed.
func TestAllChanged(t *testing.T) {
	m := start(t, newStore(), t.TempDir(), tune{})
	ok(t, os.Mkdir(m.path("d"), 0o755))
	m.write("d/f", "old")
	m.write("d/g", "g")
	mode := func() os.FileMode { i, err := os.Stat(m.path("d/f")); ok(t, err); return i.Mode() }
	want(t, "mode", mode(), os.FileMode(0o644))
	_, err := os.Stat(m.path("d/g"))
	ok(t, err)
	a, err := m.d.Resolve(context.Background(), "d/f")
	ok(t, err)
	d, err := m.d.Resolve(context.Background(), "d")
	ok(t, err)
	to := uint32(0o600)
	_, err = m.d.SetAttr(context.Background(), a.ID, drive.SetAttr{Mode: &to})
	ok(t, err)
	ok(t, m.d.Remove(context.Background(), d.ID, "g", false))
	want(t, "the kernel has kept the mode", mode(), os.FileMode(0o644))
	_, err = os.Stat(m.path("d/g"))
	ok(t, err)
	m.fs.Changed([]drive.Change{{All: true}})
	within(t, "the mode", func() error {
		if x := mode(); x != 0o600 {
			return fmt.Errorf("%v", x)
		}
		return nil
	})
	within(t, "the name", func() error {
		if _, err := os.Stat(m.path("d/g")); !errors.Is(err, syscall.ENOENT) {
			return fmt.Errorf("%v", err)
		}
		return nil
	})
}

// TestSyncReaches closes the drive under the mount. Whatever has to make something last
// must fail now, or it does nothing.
func TestSyncReaches(t *testing.T) {
	m := start(t, newStore(), t.TempDir(), tune{})
	ok(t, os.Mkdir(m.path("d"), 0o755))
	f, err := os.Create(m.path("d/f"))
	ok(t, err)
	d, err := os.Open(m.path("d"))
	ok(t, err)
	_, err = f.WriteString("x")
	ok(t, err)
	calls := map[string]func() error{
		"fsync":             f.Sync,
		"fdatasync":         func() error { return unix.Fdatasync(int(f.Fd())) },
		"fsync of a folder": d.Sync,
		"syncfs":            func() error { return unix.Syncfs(int(d.Fd())) },
	}
	for name, call := range calls {
		if err := call(); err != nil {
			t.Errorf("%s: %v", name, err)
		}
	}
	ok(t, m.d.Close(context.Background()))
	defer func() { // the drive is closed already
		_, _ = d.Close(), f.Close()
		m.down = true
		m.unmount()
	}()
	delete(calls, "syncfs") // the kernel does not pass it on, and says it is fine
	for name, call := range calls {
		if err := call(); err == nil {
			t.Errorf("%s: no error, but nothing was synced", name)
		}
	}
}

// failing is a store that fails to read.
type failing struct {
	*cable
	with error
}

func (f failing) GetWithInfo(ctx context.Context, k string, off, n int64) (io.ReadCloser, store.ObjectInfo, error) {
	r, i, err := f.cable.GetWithInfo(ctx, k, off, n)
	if err != nil && f.cut.Load() {
		err = f.with
	}
	return r, i, err
}

func (f failing) Get(ctx context.Context, k string, off, n int64) (io.ReadCloser, error) {
	r, err := f.cable.Get(ctx, k, off, n)
	if err != nil && f.cut.Load() {
		err = f.with
	}
	return r, err
}

// TestReadFails reads what cannot be fetched. A program must not take that for the end of
// the file, or for a signal, after which it would try again for ever.
func TestReadFails(t *testing.T) {
	for _, with := range []error{errors.New("broken"), context.Canceled} {
		t.Run(with.Error(), func(t *testing.T) {
			b := newStore()
			o := start(t, b, t.TempDir(), tune{})
			c := &cable{Backend: b}
			m := start(t, failing{c, with}, t.TempDir(), tune{drive: func(c *drive.Config) { c.ReadTimeout = time.Second }})
			o.write("f", strings.Repeat("0123456789", 100_000))
			o.flush()
			within(t, "to see it", func() error { _, err := os.Stat(m.path("f")); return err })
			c.cut.Store(true)
			defer c.cut.Store(false)
			f, err := os.Open(m.path("f"))
			ok(t, err)
			defer f.Close()
			n, err := syscall.Pread(int(f.Fd()), make([]byte, 100), 500_000)
			if n > 0 || !errors.Is(err, syscall.EIO) {
				t.Errorf("%d, %v", n, err)
			}
		})
	}
}

// TestInterrupt says how long a request may go on.
func TestInterrupt(t *testing.T) {
	in, interrupt := context.WithCancel(context.Background())
	out, end := patient(in)
	defer end()
	interrupt()
	at := time.Now()
	select {
	case <-out.Done():
	case <-time.After(10 * interruptGrace):
		t.Fatal("goes on for ever")
	}
	if d := time.Since(at); d < interruptGrace*9/10 {
		t.Errorf("ended after %v", d)
	}
	want(t, "why", out.Err(), context.Canceled)
}

// TestHandlesMatter does the same change through handles of different kinds, after
// another machine has changed the file. What counts is what the program could know.
func TestHandlesMatter(t *testing.T) {
	for _, c := range []struct {
		name   string
		flags  int
		do     func(f *os.File) error
		copies bool
		want   string
	}{
		{"write, may have been read", os.O_RDWR, func(f *os.File) error { _, err := f.WriteAt([]byte("mine"), 0); return err }, true, "theirs, longer"},
		{"write only", os.O_WRONLY, func(f *os.File) error { _, err := f.WriteAt([]byte("MINE"), 0); return err }, false, "MINErs, longer"},
		{"truncate, may have been read", os.O_RDWR, func(f *os.File) error { return f.Truncate(3) }, true, "theirs, longer"},
		{"truncate, write only", os.O_WRONLY, func(f *os.File) error { return f.Truncate(3) }, false, "the"},
		{"append", os.O_WRONLY | os.O_APPEND, func(f *os.File) error { _, err := f.WriteString("+"); return err }, false, "theirs, longer+"},
	} {
		t.Run(c.name, func(t *testing.T) {
			b := newStore()
			o, m := start(t, b, t.TempDir(), tune{}), start(t, b, t.TempDir(), tune{})
			ok(t, os.Mkdir(o.path("d"), 0o755))
			o.write("d/f", "version 0")
			o.flush()
			within(t, "to see it", func() error { _, err := os.Stat(m.path("d/f")); return err })
			f, err := os.OpenFile(m.path("d/f"), c.flags, 0)
			ok(t, err)
			defer f.Close()
			if c.flags&3 == os.O_RDWR {
				_, err = f.ReadAt(make([]byte, 9), 0)
				ok(t, err)
			}
			o.write("d/f", "theirs, longer")
			o.flush()
			within(t, "the change", func() error {
				a, err := m.d.Resolve(context.Background(), "d/f")
				if err == nil {
					m.d.Forget(a.ID, 1)
				}
				if a.Size != 14 {
					return fmt.Errorf("%d bytes, %v", a.Size, err)
				}
				return nil
			})
			ok(t, c.do(f))
			ok(t, f.Close())
			m.flush()
			within(t, "the result", func() error {
				got, err := os.ReadFile(o.path("d/f"))
				if err != nil || string(got) != c.want {
					return fmt.Errorf("%q, %v", got, err)
				}
				return nil
			})
			es, err := os.ReadDir(m.path("d"))
			ok(t, err)
			want(t, "copies", len(es)-1, map[bool]int{true: 1}[c.copies])
		})
	}
}

// TestPanic checks that a log does not get what people write.
func TestPanic(t *testing.T) {
	var log bytes.Buffer
	fs := New(Options{Logger: slog.New(slog.NewTextHandler(&log, nil))})
	h := fs.addHandle((*drive.Handle)(nil))
	err := fs.serve(context.Background(), &fuseops.WriteFileOp{Handle: h, Data: []byte("secret")})
	want(t, "answer", err, error(syscall.EIO))
	if s := log.String(); !strings.Contains(s, "WriteFileOp") || strings.Contains(s, "secret") || strings.Contains(s, "115 101 99") {
		t.Errorf("logged: %s", s)
	}
}
