package drive

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"math/rand/v2"
	"os"
	"path/filepath"
	"slices"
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
			checkCopies(t, m, name, what, "AAAAaaaa")
		})
	}
}

// TestNewCopyEnds: the wait has an end of its own, and it ends with the program, a repair
// and Close.
func TestNewCopyEnds(t *testing.T) {
	t.Parallel()
	for what, change := range changesOfCopy {
		for _, how := range []string{"limit", "interrupt", "repair", "close", "crash"} {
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
				case "crash": // what a new process finds is what is on disk now
					c := m.cfg
					c.Dir = filepath.Join(t.TempDir(), "state")
					ok(t, os.CopyFS(c.Dir, os.DirFS(m.cfg.Dir)))
					c.Backend.(*noCommit).down.Store(true) // the old one does nothing more
					go goOn()
					m.halt(50 * time.Millisecond)
					select {
					case <-done:
					case <-time.After(8 * time.Second):
						t.Fatal("it waits on")
					}
					c.Backend.(*noCommit).down.Store(false)
					m = boot(t, c)
					if s := m.mustGet(name); s != "AAAA............" {
						t.Errorf("after the crash: %q", s)
					}
					ok(t, change(bg, m, name))
					m.flush()
					m.settled()
					checkCopies(t, m, name, what, "AAAA....")
					return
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
					s, err := m.get(name)
					if errors.Is(err, ErrStale) { // see treeAgain
						s, err = m.get(name)
					}
					if ok(t, err); s != "AAAA............" {
						t.Errorf("%q", s)
					}
					err = change(bg, m, name)
					if errors.Is(err, ErrStale) {
						err = change(bg, m, name)
					}
					ok(t, err)
				}
				_ = a.Close()
				m.flush()
				m.settled()
				checkCopies(t, m, name, what, "AAAA....")
			})
		}
	}
}

// checkCopies looks whether what a second program did to the copy is there once, and what
// the first one wrote.
func checkCopies(t *testing.T, m *machine, name, what, begin string) {
	t.Helper()
	all := m.treeAgain()
	mode := all[name]
	got := noModes(all)
	copies := map[string]string{}
	for n, s := range got {
		if strings.HasPrefix(n, "x (") || n == "z" {
			copies[n] = s
		}
	}
	good := len(copies) == 1
	switch c := copies[name]; what {
	case "write", "append":
		good = good && strings.HasPrefix(c, begin) && strings.Count(c, "BBBB") == 1
	case "chmod":
		good = good && strings.HasPrefix(c, begin) && strings.HasPrefix(mode, "600 ")
	case "rename":
		good = good && strings.HasPrefix(copies["z"], begin)
	case "replace":
		good = good && c == "y" && got["y"] == ""
	case "remove":
		good = len(copies) == 0
	}
	if !good || got["x"] != "THEIRS" {
		t.Errorf("%q", got)
	}
}

// TestNewCopyHeir: the ID with which a second program waits is given up, as the file of the
// first one goes on there. Its change is done all the same.
func TestNewCopyHeir(t *testing.T) {
	t.Parallel()
	for _, what := range []string{"write", "append", "truncate", "truncate by name"} {
		for _, more := range []bool{false, true} { // the first program writes once more
			for _, repair := range []bool{false, true} {
				t.Run(fmt.Sprintf("%s, more %v, repair %v", what, more, repair), func(t *testing.T) {
					t.Parallel()
					m, a, name, goOn := newCopy(t)
					h, err := m.open(name, Flags{Write: true, Append: what == "append"})
					ok(t, err)
					_, err = readAll(h)
					ok(t, err)
					done := make(chan error, 1)
					go func() {
						var err error
						switch what {
						case "write":
							_, err = h.WriteAt(bg, []byte("BBBB"), 12)
						case "append":
							_, err = h.WriteAt(bg, []byte("BBBB"), 16)
						case "truncate":
							err = h.Truncate(bg, 12)
						case "truncate by name":
							size := int64(12)
							_, err = m.SetAttr(bg, h.ID(), SetAttr{Size: &size})
						}
						done <- err
					}()
					for m.landings.Load() == 0 {
						time.Sleep(time.Millisecond)
					}
					want := "AAAA............"
					if more {
						_, err = a.WriteAt(bg, []byte("aaaa"), 4)
						ok(t, err)
						want = "AAAAaaaa........"
					}
					if repair {
						// The new engine is asked before it has the outcome.
						down := m.cfg.Backend.(*noCommit)
						down.down.Store(true)
						m.repair(m.engine(), metalog.ErrClosed)
						time.AfterFunc(500*time.Millisecond, func() { down.down.Store(false) })
					}
					go goOn()
					err = <-done
					retired := h.Err() != nil
					ok(t, err)
					switch what {
					case "write":
						want = want[:12] + "BBBB"
					case "append":
						want += "BBBB"
					default:
						want = want[:12]
					}
					t.Logf("retired %v", retired)
					_ = h.Close()
					// Its file may follow to the copy a moment later.
					var s string
					for range 200 {
						if s, err = readAll(a); err != nil || s == want {
							break
						}
						time.Sleep(10 * time.Millisecond)
					}
					if err != nil && !errors.Is(err, ErrStale) || err == nil && s != want {
						t.Errorf("the first program reads %q, %v, not %q", s, err, want)
					}
					_ = a.Close()
					m.flush()
					m.settled()
					if got := noModes(m.treeAgain()); got[name] != want || got["x"] != "THEIRS" || len(got) != 3 {
						t.Errorf("%q, not %q", got, want)
					}
				})
			}
		}
	}
}

// TestNewCopyPages: the kernel sends the pages of a mapping in any order, and each once. So
// they do not wait for the outcome, and all of them are in one file in the end. What the
// first program has written is in one as well, but that can be another.
func TestNewCopyPages(t *testing.T) {
	t.Parallel()
	const all = "BCDEFGHIJKLMNOPQRSTU"
	orders := [][]int{{0, 1}, {1, 0}, {0, 1, 2}, {0, 2, 1}, {1, 0, 2}, {1, 2, 0}, {2, 0, 1}, {2, 1, 0}}
	for range 4 {
		orders = append(orders, rand.Perm(8))
	}
	for _, order := range orders {
		for _, size := range []int{16, 20} { // 20 is more than the file has
			for _, more := range []bool{false, true} { // the first program writes in between
				t.Run(fmt.Sprintf("%v, size %d, more %v", order, size, more), func(t *testing.T) {
					t.Parallel()
					m, a, name, goOn := newCopy(t)
					h, err := m.open(name, Flags{Write: true})
					ok(t, err)
					_, err = readAll(h)
					ok(t, err)
					done := make(chan error, len(order))
					for i, page := range order {
						if more && i == len(order)/2 {
							_, err = a.WriteAt(bg, []byte("aaaa"), 4)
							ok(t, err)
						}
						go func() {
							from := page * size / len(order)
							_, err := h.WriteBack(bg, []byte(all[from:(page+1)*size/len(order)]), int64(from))
							done <- err
						}()
					}
					for range order { // before the outcome
						select {
						case err := <-done:
							ok(t, err)
						case <-time.After(10 * time.Second):
							t.Fatal("a page waits")
						}
					}
					goOn()
					_ = h.Close()
					_ = a.Close()
					m.flush()
					m.settled()
					if more {
						m.hasFiles("AAAAaaaa", all[:size])
					} else { // the pages have what the first program had written before
						m.hasFiles(all[:size])
					}
				})
			}
		}
	}
}

// TestNewCopyPageWakes: a write that waits goes on with a page of the same program, into
// the same file. A byte that is set and set back is as it was.
func TestNewCopyPageWakes(t *testing.T) {
	t.Parallel()
	for _, gone := range []bool{false, true} { // the first program has ended
		t.Run(fmt.Sprintf("gone %v", gone), func(t *testing.T) {
			t.Parallel()
			m, a, name, goOn := newCopy(t)
			m.landWait.Store(int64(time.Minute))
			h, err := m.open(name, Flags{Write: true})
			ok(t, err)
			_, err = readAll(h)
			ok(t, err)
			if gone {
				ok(t, a.Close())
			}
			done := make(chan error, 1)
			go func() {
				_, err := h.WriteAt(bg, []byte("BBBB"), 4)
				done <- err
			}()
			for m.landings.Load() == 0 {
				time.Sleep(time.Millisecond)
			}
			for _, s := range []string{"1", "."} {
				_, err = h.WriteBack(bg, []byte(s), 12)
				ok(t, err)
			}
			select {
			case err := <-done:
				ok(t, err)
			case <-time.After(10 * time.Second):
				t.Fatal("the write waits on")
			}
			goOn()
			_ = h.Close()
			_ = a.Close()
			m.flush()
			m.settled()
			m.hasFiles("AAAABBBB........")
		})
	}
}

// TestOldCopyIsFree: a copy whose outcome is known does not wait for a later change of the
// file that it is a copy of.
func TestOldCopyIsFree(t *testing.T) {
	t.Parallel()
	m, a, name, goOn := newCopy(t)
	goOn()
	ok(t, a.Close())
	m.flush()
	m.settled()
	n := m.landings.Load()
	down := m.cfg.Backend.(*noCommit)
	down.down.Store(true)
	ok(t, m.put("x", "mine"))
	time.Sleep(300 * time.Millisecond) // it is sent
	ok(t, m.put(name, "mine too"))
	if k := m.landings.Load(); k != n {
		t.Errorf("%d waits", k-n)
	}
	down.down.Store(false)
	m.flush()
	m.settled()
	if got := noModes(m.treeAgain()); got["x"] != "mine" || got[name] != "mine too" || len(got) != 3 {
		t.Errorf("%q", got)
	}
}

// TestNewCopyAppend: a second program shortens the copy, and the ID with which it waited is
// given up just before. The first one has not heard of the size, and its next append is at
// the end all the same.
func TestNewCopyAppend(t *testing.T) {
	t.Parallel()
	m, a, name, goOn := newCopy(t)
	h1, err := m.OpenFile(bg, a.ID(), Flags{Write: true, Append: true})
	ok(t, err)
	_, err = h1.WriteAt(bg, []byte("++"), 16)
	ok(t, err)
	h, err := m.open(name, Flags{Write: true})
	ok(t, err)
	_, err = readAll(h)
	ok(t, err)
	done := make(chan error, 1)
	go func() { done <- h.Truncate(bg, 12) }()
	for m.landings.Load() == 0 {
		time.Sleep(time.Millisecond)
	}
	var busy atomic.Bool
	look := func(bool) {
		if busy.CompareAndSwap(false, true) { // not for the lookup itself
			if a, err := m.Lookup(bg, RootID, name); err == nil {
				m.Forget(a.ID, 1)
			}
			busy.Store(false)
		}
	}
	m.looking.Store(&look)
	goOn()
	ok(t, <-done)
	m.looking.Store(nil)
	if h.Err() == nil {
		t.Error("the ID is not given up, so this tests nothing")
	}
	_, err = h1.WriteAt(bg, []byte("BBBB"), 18)
	ok(t, err)
	ok(t, errors.Join(h.Close(), h1.Close(), a.Close()))
	m.flush()
	m.settled()
	m.hasFiles("AAAA........BBBB")
}

// hasFiles checks that for each of begins a file begins so, and that x is as it was.
func (m *machine) hasFiles(begins ...string) {
	m.t.Helper()
	got := noModes(m.treeAgain())
	for _, b := range begins {
		if !slices.ContainsFunc(slices.Collect(maps.Values(got)), func(s string) bool { return strings.HasPrefix(s, b) }) {
			m.t.Errorf("%q is in none of %q", b, got)
		}
	}
	if got["x"] != "THEIRS" {
		m.t.Errorf("%q", got)
	}
	m.t.Logf("%q", got)
}

// treeAgain is tree, but an ID can be given up between a listing and the open, and the next
// lookup finds the other one, see "Numbers".
func (m *machine) treeAgain() map[string]string {
	m.t.Helper()
	for range 3 {
		if tree, err := m.walk(); !errors.Is(err, ErrStale) {
			ok(m.t, err)
			return tree
		}
	}
	return m.tree()
}

// noModes takes away the modes that machine.tree puts in front of what files have.
func noModes(tree map[string]string) map[string]string {
	for name, s := range tree {
		_, tree[name], _ = strings.Cut(s, " ")
	}
	return tree
}
