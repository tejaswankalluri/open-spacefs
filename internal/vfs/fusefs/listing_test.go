//go:build linux

package fusefs

import (
	"errors"
	"fmt"
	"math/rand/v2"
	"os"
	"path/filepath"
	"syscall"
	"testing"
	"time"
)

// lister lists a folder again and again, in small steps, and looks at some of the
// files, until stop is called. Then nothing of the mount is open any more.
func (m *mount) lister(dir string) (stop func()) {
	end, done := make(chan struct{}), make(chan struct{})
	pass := func() {
		fd, err := syscall.Open(m.path(dir), syscall.O_RDONLY|syscall.O_DIRECTORY, 0)
		if err != nil {
			return
		}
		defer syscall.Close(fd)
		buf := make([]byte, 1024)
		for {
			n, err := syscall.ReadDirent(fd, buf)
			if err != nil || n == 0 {
				return
			}
			_, _, names := syscall.ParseDirent(buf[:n], -1, nil)
			for _, name := range names[:min(3, len(names))] {
				_, _ = os.Lstat(filepath.Join(m.path(dir), name)) // the kernel asks for attributes then
			}
			select {
			case <-end:
				return
			case <-time.After(time.Duration(rand.IntN(2000)) * time.Microsecond):
			}
		}
	}
	go func() {
		defer close(done)
		for {
			select {
			case <-end:
				return
			default:
				pass()
			}
		}
	}()
	return func() { close(end); <-done }
}

// TestChangeWhileListing has a program list a folder in steps and look at what it
// gets, as ls -l, find or a file manager do. Between two steps another program of this
// machine changes a file further down the list.
func TestChangeWhileListing(t *testing.T) {
	const n, changed = 250, 200
	m := start(t, newStore(), t.TempDir(), tune{})
	name := func(i int) string { return fmt.Sprintf("d/file-with-a-name-%04d", i) }
	for _, flushed := range []bool{false, true} {
		for _, what := range []string{"grow", "append", "replace", "remove", "chmod"} {
			t.Run(fmt.Sprint(what, " flushed ", flushed), func(t *testing.T) {
				_ = os.RemoveAll(m.path("d"))
				ok(t, os.Mkdir(m.path("d"), 0o755))
				for i := range n {
					m.write(name(i), "old")
				}
				if flushed {
					m.flush()
				}
				victim := m.path(name(changed))
				app, err := os.OpenFile(victim, os.O_APPEND|os.O_WRONLY, 0)
				ok(t, err)
				defer app.Close()
				fd, err := syscall.Open(m.path("d"), syscall.O_RDONLY|syscall.O_DIRECTORY, 0)
				ok(t, err)
				defer func() {
					if fd >= 0 {
						syscall.Close(fd)
					}
				}()
				buf := make([]byte, 4096)
				var st syscall.Stat_t
				read := 0
				for step := 0; ; step++ {
					// a stat makes the kernel ask for attributes with the next names
					ok(t, syscall.Stat(m.path(name(step%20)), &st))
					k, err := syscall.ReadDirent(fd, buf)
					ok(t, err)
					if k == 0 {
						break
					}
					read++
					if step == 1 {
						switch what {
						case "grow":
							ok(t, os.WriteFile(victim, []byte("much longer than before"), 0o644))
						case "append":
							_, err := app.WriteString("+one")
							ok(t, err)
						case "replace":
							m.write("tmp", "the new version")
							ok(t, os.Rename(m.path("tmp"), victim))
						case "remove":
							ok(t, os.Remove(victim))
						case "chmod":
							ok(t, os.Chmod(victim, 0o600))
						}
					}
				}
				b, err := os.ReadFile(victim)
				switch what {
				case "grow":
					if string(b) != "much longer than before" {
						t.Errorf("reads %q, %v", b, err)
					}
				case "append":
					if string(b) != "old+one" {
						t.Errorf("reads %q, %v", b, err)
					}
					_, err := app.WriteString("+two")
					ok(t, err)
					time.Sleep(50 * time.Millisecond)
					fd2, err := os.OpenFile(victim, os.O_RDONLY|syscall.O_DIRECT, 0)
					ok(t, err)
					p := aligned(4096)
					k, _ := fd2.ReadAt(p, 0)
					fd2.Close()
					if string(p[:k]) != "old+one+two" {
						t.Errorf("LOST: the file has %q", p[:k])
					}
				case "replace":
					if string(b) != "the new version" {
						t.Errorf("reads %q, %v", b, err)
					}
					// somebody edits it in place now
					if f, err := os.OpenFile(victim, os.O_WRONLY, 0); err == nil {
						_, err = f.WriteString("THE")
						ok(t, errors.Join(err, f.Close()))
						ok(t, errors.Join(app.Close(), syscall.Close(fd))) // or else it stays mounted
						fd = -1
						m = m.again()
						if got := m.read(name(changed)); got != "THE new version" {
							t.Errorf("LOST: a write that succeeded, there is %q", got)
						}
					} else {
						t.Errorf("open: %v", err)
					}
				case "remove":
					if err := syscall.Stat(victim, &st); err != syscall.ENOENT {
						t.Errorf("a removed file: stat says %v; read %q, %v; create: %v", err, b, err, os.WriteFile(victim, []byte("x"), 0o644))
					}
				case "chmod":
					ok(t, syscall.Stat(victim, &st))
					if st.Mode&0o777 != 0o600 {
						t.Errorf("mode %o", st.Mode)
					}
				}
				t.Log("requests of the listing:", read)
			})
		}
	}
}
