package drive

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/tejaswankalluri/open-spacefs/internal/metalog"
	"github.com/tejaswankalluri/open-spacefs/internal/nsdb"
)

// afterApply calls fn after each Apply, before ingest can hear of the outcome.
type afterApply struct {
	Namespace
	fn *atomic.Pointer[func()]
}

func (a afterApply) Apply(ctx context.Context, s *metalog.Segment) error {
	err := a.Namespace.Apply(ctx, s)
	if fn := a.fn.Load(); fn != nil {
		(*fn)()
	}
	return err
}

// newCopy is a machine whose change of x has just become a conflict copy, of which ingest
// does not know yet. a is open, and has written AAAA. goOn lets the outcome through.
func newCopy(t *testing.T) (m *machine, a *Handle, name string, goOn func()) {
	b := newStore()
	c := testConfig(b, t.TempDir())
	var hook atomic.Pointer[func()]
	c.Namespace = func(_ context.Context, dir string) (Namespace, error) {
		ns, err := nsdb.Open(dir)
		return afterApply{ns, &hook}, err
	}
	down := &noCommit{Backend: b}
	c.Backend = down
	o := boot(t, testConfig(b, t.TempDir()))
	m = boot(t, c)
	ok(t, o.put("x", "................"))
	ok(t, o.put("y", "y"))
	o.flush()
	ok(t, m.ask())
	a, err := m.open("x", Flags{Write: true})
	ok(t, err)
	_, err = readAll(a)
	ok(t, err)
	down.down.Store(true)
	_, err = a.WriteAt(bg, []byte("AAAA"), 0)
	ok(t, err)
	ok(t, o.put("x", "THEIRS"))
	o.flush()

	found, free := make(chan string, 1), make(chan struct{})
	fn := func() {
		n := ""
		_, _ = m.ReadDir(bg, RootID, "", 100, false, func(e *Entry) bool {
			if strings.HasPrefix(e.Name, "x (") {
				n = e.Name
			}
			return true
		})
		if n != "" {
			select {
			case found <- n:
			default:
			}
			<-free
		}
	}
	hook.Store(&fn)
	down.down.Store(false)
	ctx, cancel := context.WithCancel(bg)
	go func() { _ = m.Drive.Flush(ctx) }()
	select {
	case name = <-found:
	case <-time.After(20 * time.Second):
		t.Fatal("no copy")
	}
	open := true
	goOn = func() {
		if open {
			open = false
			hook.Store(nil)
			close(free)
			cancel()
		}
	}
	t.Cleanup(goOn)
	return m, a, name, goOn
}

// changesOfCopy are what a second program can do to it.
var changesOfCopy = map[string]func(ctx context.Context, m *machine, name string) error{
	"write": func(ctx context.Context, m *machine, name string) error {
		h, err := m.open(name, Flags{Write: true})
		if err != nil {
			return err
		}
		if _, err = readAll(h); err == nil {
			_, err = h.WriteAt(ctx, []byte("BBBB"), 12)
		}
		return errors.Join(err, h.Close())
	},
	"append": func(ctx context.Context, m *machine, name string) error {
		h, err := m.open(name, Flags{Write: true, Append: true})
		if err != nil {
			return err
		}
		_, err = h.WriteAt(ctx, []byte("BBBB"), 16)
		return errors.Join(err, h.Close())
	},
	"chmod": func(ctx context.Context, m *machine, name string) error {
		a, err := m.Lookup(ctx, RootID, name)
		if err != nil {
			return err
		}
		defer m.Forget(a.ID, 1)
		mode := uint32(0o600)
		_, err = m.SetAttr(ctx, a.ID, SetAttr{Mode: &mode})
		return err
	},
	"rename": func(ctx context.Context, m *machine, name string) error {
		return m.Rename(ctx, RootID, name, RootID, "z")
	},
	"replace": func(ctx context.Context, m *machine, name string) error {
		return m.Rename(ctx, RootID, "y", RootID, name)
	},
	"remove": func(ctx context.Context, m *machine, name string) error {
		return m.Remove(ctx, RootID, name, false)
	},
}

// TestNewCopyWaits: who changes a new conflict copy before ingest knows of it waits, holds
// up nobody, and does the change once.
func TestNewCopyWaits(t *testing.T) {
	t.Parallel()
	for what, change := range changesOfCopy {
		t.Run(what, func(t *testing.T) {
			t.Parallel()
			m, a, name, goOn := newCopy(t)
			if s := m.mustGet(name); s != "AAAA............" {
				t.Fatalf("%q", s)
			}
			done := make(chan error, 1)
			go func() { done <- change(bg, m, name) }()
			time.Sleep(50 * time.Millisecond)

			free := make(chan error, 1)
			go func() { // whatever takes the same locks, and a write to the file itself
				_, err := a.WriteAt(bg, []byte("aaaa"), 4)
				free <- errors.Join(err, m.put("n", "n"), m.Rename(bg, RootID, "n", RootID, "n2"), m.put("n3", "n"),
					m.Remove(bg, RootID, "n3", false), m.put("x3", "n"))
			}()
			select {
			case err := <-free:
				ok(t, err)
			case <-time.After(5 * time.Second):
				t.Fatal("others have to wait too")
			}
			if s := m.mustGet(name); s != "AAAA............" {
				t.Errorf("reads %q", s)
			}
			select {
			case err := <-done:
				t.Fatalf("it does not wait: %v", err)
			default:
			}
			goOn()
			select {
			case err := <-done:
				ok(t, err)
			case <-time.After(5 * time.Second):
				t.Fatal("it waits on")
			}
			_, _ = a.WriteAt(bg, []byte("zzzz"), 8) // the ID may be retired
			_ = a.Close()
			m.flush()
			m.settled()
			got := m.tree()
			t.Logf("%q", got)
			copies := map[string]string{}
			for n, s := range got {
				if strings.HasPrefix(n, "x (") || n == "z" {
					copies[n] = s
				}
			}
			switch c := copies[name]; what {
			case "write", "append":
				if !strings.HasPrefix(c, "AAAAaaaa") || strings.Count(c, "BBBB") != 1 || len(copies) != 1 {
					t.Errorf("%q", copies)
				}
			case "chmod":
				if !strings.HasPrefix(c, "AAAAaaaa") || len(copies) != 1 {
					t.Errorf("%q", copies)
				}
			case "rename":
				if !strings.HasPrefix(copies["z"], "AAAAaaaa") || len(copies) != 1 {
					t.Errorf("%q", copies)
				}
			case "replace":
				if c != "y" || got["y"] != "" || len(copies) != 1 {
					t.Errorf("%q", got)
				}
			case "remove":
				if len(copies) != 0 {
					t.Errorf("%q", copies)
				}
			}
			if got["x"] != "THEIRS" {
				t.Errorf("x has %q", got["x"])
			}
		})
	}
}

// TestNewCopyEnds: the wait has an end of its own, and it ends with the program, a repair
// and Close.
func TestNewCopyEnds(t *testing.T) {
	t.Parallel()
	for what, change := range changesOfCopy {
		for _, how := range []string{"limit", "interrupt", "repair", "close"} {
			t.Run(fmt.Sprintf("%s, %s", what, how), func(t *testing.T) {
				t.Parallel()
				m, a, name, goOn := newCopy(t)
				if how == "limit" {
					m.landWait.Store(int64(100 * time.Millisecond))
				}
				ctx, cancel := context.WithCancel(bg)
				defer cancel()
				done := make(chan error, 1)
				go func() { done <- change(ctx, m, name) }()
				time.Sleep(50 * time.Millisecond)
				closed := make(chan struct{})
				switch how {
				case "limit":
				case "interrupt":
					cancel()
				case "repair":
					m.repair(m.engine(), metalog.ErrClosed)
					go goOn() // the engine cannot end before
				case "close":
					go func() {
						defer close(closed)
						ctx, cancel := context.WithTimeout(bg, 50*time.Millisecond)
						defer cancel()
						_ = m.Drive.Close(ctx)
					}()
				}
				var err error
				select {
				case err = <-done:
				case <-time.After(8 * time.Second):
					t.Fatal("it waits on")
				}
				switch how {
				case "limit":
					if !errors.Is(err, ErrLanding) || Errno(err) != syscall.EBUSY {
						t.Fatal(err)
					}
				case "interrupt":
					if Errno(err) != syscall.EINTR {
						t.Fatal(err)
					}
				case "repair":
					ok(t, err)
				case "close":
					if err == nil {
						t.Fatal("no error")
					}
					goOn()
					<-closed
					return
				}
				goOn()
				if how != "repair" { // nothing was done, and it works now
					if s := m.mustGet(name); s != "AAAA............" {
						t.Errorf("%q", s)
					}
					ok(t, change(bg, m, name))
				}
				_ = a.Close()
				m.flush()
				m.settled()
				if got := m.tree(); got["x"] != "THEIRS" {
					t.Errorf("%q", got)
				}
			})
		}
	}
}
