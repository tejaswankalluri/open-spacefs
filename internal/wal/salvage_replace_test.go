package wal

import (
	"errors"
	"fmt"
	"io"
	"io/fs"
	"math/rand/v2"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"syscall"
	"testing"
	"time"

	"golang.org/x/sys/unix"
)

func everything(SalvagedRecord) bool { return true }

// replaceSetup is a damaged log of 5 records and a new one with the other 4.
type replaceSetup struct {
	base, dir, from, aside string
	oldID, newID           uint64
	s                      *Salvage
}

func damagedLog(t *testing.T) (x replaceSetup) {
	t.Helper()
	x.base = t.TempDir()
	x.dir, x.from, x.aside = filepath.Join(x.base, "wal"), filepath.Join(x.base, "new"), filepath.Join(x.base, "damaged")
	x.oldID = smallLog(t, x.dir)
	p := filepath.Join(x.dir, segName(1))
	b, err := os.ReadFile(p)
	noErr(t, err)
	b[200] ^= 1
	noErr(t, os.WriteFile(p, b, 0o600))
	return x
}

func newReplaceSetup(t *testing.T) (x replaceSetup) {
	t.Helper()
	x = damagedLog(t)
	var err error
	x.s, err = OpenSalvage(x.dir, SalvageOptions{})
	noErr(t, err)
	t.Cleanup(func() { x.s.Close() })
	if err := x.s.Replace(x.aside); err == nil {
		t.Fatal("replaced by nothing")
	}
	noErr(t, second(x.s.Rewrite(bg, x.from, everything, nil)))
	x.newID = idOf(x.from)
	return x
}

func idOf(dir string) uint64 {
	b, err := os.ReadFile(filepath.Join(dir, "synced"))
	if err != nil {
		return 0
	}
	id, _, _, _ := decodeSynced(b)
	return id
}

// where returns the names under which a log exists.
func (x *replaceSetup) where(id uint64) (out []string) {
	for _, d := range []string{x.dir, x.from, x.aside} {
		if idOf(d) == id {
			out = append(out, filepath.Base(d))
		}
	}
	return out
}

// checkNew opens the log that should now be the new one.
func (x *replaceSetup) checkNew(t *testing.T, records int) {
	t.Helper()
	l, err := Open(x.dir, Options{})
	noErr(t, err)
	if l.ID() != x.newID || len(l.Live()) != records {
		t.Errorf("log %x with %d records, want %x with %d", l.ID(), len(l.Live()), x.newID, records)
	}
	noErr(t, l.Close())
}

func TestSalvageReplace(t *testing.T) {
	x := newReplaceSetup(t)
	x.from = filepath.Join(x.base, "sub", "new") // both parents have to be synced
	noErr(t, second(x.s.Rewrite(bg, x.from, everything, nil)))
	x.newID = idOf(x.from)
	r := &recordFS{fsys: osFS{}}
	r.before = func(op string) {
		l, err := Open(x.dir, Options{})
		if err == nil {
			l.Close()
		}
		if !errors.Is(err, ErrLocked) {
			t.Errorf("before %s: %v", op, err)
		}
	}
	noErr(t, x.s.replace(r, x.aside))
	parent := "sync " + filepath.Base(x.base)
	if want := []string{"exchange wal new", parent, "sync sub", "rename new damaged", "sync sub", parent}; !slices.Equal(r.ops, want) {
		t.Errorf("%q", r.ops)
	}
	if a, b := x.where(x.oldID), x.where(x.newID); !slices.Equal(a, []string{"damaged"}) || !slices.Equal(b, []string{"wal"}) {
		t.Errorf("damaged log at %v, new one at %v", a, b)
	}
	if len(salvaged(t, x.s)) != 0 {
		t.Error("still readable")
	}
	if err := x.s.Replace(x.aside + "2"); err == nil || !strings.Contains(err.Error(), "there is no new log") {
		t.Errorf("replaced again: %v", err)
	}
	noErr(t, x.s.Close())
	x.checkNew(t, 4)

	for n := range r.ops {
		for _, die := range []bool{false, true} {
			x := newReplaceSetup(t)
			x.from = filepath.Join(x.base, "sub", "new")
			noErr(t, second(x.s.Rewrite(bg, x.from, everything, nil)))
			x.newID = idOf(x.from)
			err := x.s.replace(&recordFS{fsys: osFS{}, failAt: n + 1, die: die}, x.aside)
			noErr(t, x.s.Close())
			what := fmt.Sprintf("%d: %s fails, for good: %v", n, r.ops[n], die)
			a, b := x.where(x.oldID), x.where(x.newID)
			if err == nil || len(a) != 1 || len(b) != 1 {
				t.Fatalf("%s: %v; damaged log at %v, new one at %v", what, err, a, b)
			}
			if strings.Contains(err.Error(), "nothing was replaced") != (a[0] == "wal") || (n == 0) != (a[0] == "wal") {
				t.Errorf("%s: %v, but the damaged log is at %s", what, err, a[0])
			}
			if n > 0 {
				x.checkNew(t, 4)
			} else if _, err := Open(x.dir, Options{}); !errors.Is(err, ErrCorrupt) {
				t.Errorf("%s: %v", what, err)
			}
		}
	}
}

func TestReplaceRefuses(t *testing.T) {
	x := newReplaceSetup(t)
	unchanged := func(what string) {
		t.Helper()
		if a, b := x.where(x.oldID), x.where(x.newID); !slices.Equal(a, []string{"wal"}) || !slices.Equal(b, []string{"new"}) {
			t.Fatalf("%s: damaged log at %v, new one at %v", what, a, b)
		}
	}
	noErr(t, os.WriteFile(filepath.Join(x.base, "file"), nil, 0o600))
	noErr(t, os.Mkdir(filepath.Join(x.base, "empty"), 0o700)) // a rename would replace it
	noErr(t, os.Symlink("nothing", filepath.Join(x.base, "link")))
	for _, name := range []string{"wal", "new", "file", "empty", "link"} {
		if err := x.s.Replace(filepath.Join(x.base, name)); !errors.Is(err, fs.ErrExist) {
			t.Errorf("%s: %v", name, err)
		}
		unchanged(name)
	}
	for _, name := range []string{"wal/a", "sub/a"} {
		if err := x.s.Replace(filepath.Join(x.base, name)); err == nil {
			t.Errorf("renamed to %s", name)
		}
		unchanged(name)
	}
	l, err := Open(x.from, Options{})
	noErr(t, err)
	if err := x.s.Replace(x.aside); !errors.Is(err, ErrLocked) {
		t.Errorf("new log in use: %v", err)
	}
	noErr(t, l.Close())
	unchanged("in use")

	// The file system cannot do it. Everything stays as it is, and usable.
	r := &recordFS{fsys: osFS{}, noExchange: true}
	err = x.s.replace(r, x.aside)
	if !errors.Is(err, ErrNoExchange) || !strings.Contains(err.Error(), "nothing was replaced") || !strings.Contains(err.Error(), x.from) {
		t.Error(err)
	}
	if len(r.ops) != 0 {
		t.Errorf("%q", r.ops)
	}
	unchanged("not supported")
	if n := len(salvaged(t, x.s)); n != 4 {
		t.Errorf("%d records", n)
	}
	noErr(t, x.s.Replace(x.aside))
	noErr(t, x.s.Close())
	x.checkNew(t, 4)
}

func TestExchangeError(t *testing.T) {
	for _, errno := range []error{unix.ENOSYS, unix.EINVAL, unix.ENOTSUP} {
		if err := exchangeError("a", "b", errno); !errors.Is(err, ErrNoExchange) || !errors.Is(err, errno) {
			t.Error(err)
		}
	}
	for _, errno := range []error{unix.EXDEV, unix.ENOENT, unix.EIO, unix.EACCES} {
		if err := exchangeError("a", "b", errno); errors.Is(err, ErrNoExchange) || !errors.Is(err, errno) {
			t.Error(err)
		}
	}
	noErr(t, exchangeError("a", "b", nil))
}

// Without a lock file, two programs can repair the same log.
func TestReplaceTwice(t *testing.T) {
	x := damagedLog(t)
	noErr(t, os.Remove(filepath.Join(x.dir, "lock")))
	var repairs [3]*Salvage
	for i := range repairs {
		s, err := OpenSalvage(x.dir, SalvageOptions{})
		noErr(t, err)
		defer s.Close()
		noErr(t, second(s.Rewrite(bg, fmt.Sprint(x.from, i), everything, nil)))
		repairs[i] = s
	}
	if _, err := os.Lstat(filepath.Join(x.dir, "lock")); err == nil {
		t.Fatal("created a lock file too early")
	}
	x.newID = idOf(x.from + "0")

	// The first one finishes just when the second has checked the path.
	r := &recordFS{fsys: osFS{}}
	r.before = func(op string) {
		if op == "lock wal" && repairs[0] != nil {
			s := repairs[0]
			repairs[0] = nil
			noErr(t, s.Replace(x.aside+"0"))
			noErr(t, s.Close())
		}
	}
	if err := repairs[1].replace(r, x.aside+"1"); err == nil || repairs[0] != nil || !strings.Contains(err.Error(), "not the damaged log any more") {
		t.Errorf("swapped out the new log: %v", err)
	}
	if _, err := os.Lstat(filepath.Join(x.aside+"0", "lock")); err != nil {
		t.Error("did not lock the damaged log")
	}

	// The new log is in use, and must not be kept locked by the failed attempt.
	l, err := Open(x.dir, Options{})
	noErr(t, err)
	mustAppend(t, l, []byte("written after the repair"))
	if err := repairs[2].Replace(x.aside + "2"); err == nil || !strings.Contains(err.Error(), "not the damaged log any more") {
		t.Errorf("swapped out a log in use: %v", err)
	}
	noErr(t, l.Close())
	x.checkNew(t, 5)

	// A daemon that found the damaged log before it was locked fails to open it,
	// but another repair may hold the lock.
	x = damagedLog(t)
	noErr(t, os.Remove(filepath.Join(x.dir, "lock")))
	s, err := OpenSalvage(x.dir, SalvageOptions{})
	noErr(t, err)
	defer s.Close()
	noErr(t, second(s.Rewrite(bg, x.from, everything, nil)))
	lock, err := osFS{}.Lock(filepath.Join(x.dir, "lock"), true)
	noErr(t, err)
	if err := s.Replace(x.aside); !errors.Is(err, ErrLocked) {
		t.Error(err)
	}
	noErr(t, lock.Close())
	noErr(t, s.Replace(x.aside))
}

// A lock on a directory that has just been moved away is worthless.
func TestLockReplaced(t *testing.T) {
	p := filepath.Join(t.TempDir(), "lock")
	open := func() *os.File {
		f, err := os.OpenFile(p, os.O_RDWR|os.O_CREATE, 0o600)
		noErr(t, err)
		t.Cleanup(func() { f.Close() })
		return f
	}
	f := open()
	noErr(t, lockFile(f, p))
	if err := lockFile(open(), p); !errors.Is(err, ErrLocked) {
		t.Error(err)
	}
	noErr(t, os.Rename(p, p+"2"))
	if err := lockFile(f, p); !errors.Is(err, fs.ErrNotExist) {
		t.Error(err)
	}
	open()
	if err := lockFile(f, p); !errors.Is(err, ErrLocked) {
		t.Error(err)
	}
}

// A daemon that starts at any moment sees one of the two logs, never an empty one.
func TestOpenDuringReplace(t *testing.T) {
	for range 10 {
		x := newReplaceSetup(t)
		stop, done := make(chan struct{}), make(chan error)
		go func() {
			for {
				l, err := Open(x.dir, Options{})
				if err == nil {
					if l.ID() != x.newID || len(l.Live()) != 4 {
						err = fmt.Errorf("opened log %x with %d records", l.ID(), len(l.Live()))
					}
					err = errors.Join(err, l.Close())
				} else if errors.Is(err, ErrLocked) {
					err = nil
				}
				select {
				case <-stop:
					done <- err
					return
				default:
				}
				if err != nil {
					<-stop
					done <- err
					return
				}
			}
		}()
		err := x.s.Replace(x.aside)
		noErr(t, x.s.Close())
		close(stop)
		if e := <-done; err != nil || e != nil {
			t.Fatalf("Replace: %v, Open: %v", err, e)
		}
	}
}

// TestReplaceChild is the process that TestReplaceKilled kills.
func TestReplaceChild(t *testing.T) {
	dir := os.Getenv("WAL_REPLACE_DIR")
	if dir == "" {
		t.Skip("helper for TestReplaceKilled")
	}
	time.AfterFunc(20*time.Second, func() { os.Exit(3) }) // in case the parent died
	base := filepath.Dir(dir)
	s, err := OpenSalvage(dir, SalvageOptions{})
	noErr(t, err)
	noErr(t, second(s.Rewrite(bg, filepath.Join(base, "new"), everything, nil)))
	os.Stdout.WriteString("R")
	time.Sleep(2 * time.Millisecond) // so that some are killed before it starts
	noErr(t, s.Replace(filepath.Join(base, "damaged")))
	os.Stdout.WriteString("D")
	time.Sleep(time.Minute)
}

// Whenever Replace is killed, the path leads to one of the two complete logs, and
// the other one still exists.
func TestReplaceKilled(t *testing.T) {
	if testing.Short() {
		t.Skip("starts subprocesses")
	}
	contents := func(dir string) string {
		var out strings.Builder
		ents, err := os.ReadDir(dir)
		noErr(t, err)
		for _, e := range ents {
			b, err := os.ReadFile(filepath.Join(dir, e.Name()))
			noErr(t, err)
			fmt.Fprintf(&out, "%s %x\n", e.Name(), b)
		}
		return out.String()
	}
	took := 10 * time.Millisecond // how long Replace takes, with the pause before it
	states := map[string]int{}
	for range 25 * max(1, *modelRuns/100) {
		x := damagedLog(t)
		old := contents(x.dir)
		cmd := exec.Command(os.Args[0], "-test.run=^TestReplaceChild$")
		cmd.Env = append(os.Environ(), "WAL_REPLACE_DIR="+x.dir)
		out, err := cmd.StdoutPipe()
		noErr(t, err)
		noErr(t, cmd.Start())
		b := make([]byte, 1)
		if _, err := io.ReadFull(out, b); err != nil || b[0] != 'R' {
			cmd.Process.Kill()
			t.Fatalf("child: %q, %v", b, err)
		}
		start := time.Now()
		time.AfterFunc(rand.N(took*5/4), func() { cmd.Process.Signal(syscall.SIGKILL) })
		if n, _ := io.ReadFull(out, b); n == 1 {
			if b[0] != 'D' {
				rest, _ := io.ReadAll(out)
				t.Fatalf("child: %s%s", b, rest)
			}
			took = max(time.Since(start), 100*time.Microsecond)
		} else {
			took += took / 10 // it may be slower than thought
		}
		_ = cmd.Wait()

		x.newID = 0
		other := ""
		for _, d := range []string{x.dir, x.from, x.aside} {
			switch id := idOf(d); id {
			case 0:
				if _, err := os.Lstat(d); err == nil {
					t.Fatalf("%s is not a log", d)
				}
			case x.oldID:
				if contents(d) != old {
					t.Fatalf("damaged log at %s has changed", d)
				}
			default:
				x.newID = id
			}
			if d != x.dir && idOf(d) != 0 {
				if other != "" {
					t.Fatal("three logs")
				}
				other = d
			}
		}
		if x.newID == 0 || other == "" || idOf(x.dir) == idOf(other) {
			t.Fatalf("new log %x, other one at %q", x.newID, other)
		}
		state := "old"
		if idOf(x.dir) == x.newID {
			state = "new"
			x.checkNew(t, 4)
		} else {
			if _, err := Open(x.dir, Options{}); !errors.Is(err, ErrCorrupt) {
				t.Fatalf("damaged log: %v", err)
			}
			x := x
			x.dir = other
			x.checkNew(t, 4)
		}
		states[state+" in place, other at "+filepath.Base(other)]++
		noErr(t, os.RemoveAll(x.base))
	}
	t.Log(states)
}

// The number of records that Rewrite had to leave out is known even if the report
// has no more room for them.
func TestRewriteCountsLost(t *testing.T) {
	src, l := plainLog(t, 64<<10, 6, 100)
	noErr(t, l.Release(2))
	noErr(t, l.Close())
	flip(src, seg1, segHeaderSize+4*180+100) // payload of 5, known from the start
	s := mustSalvage(t, src)
	defer s.Close()
	for n := range salvageMaxList - len(s.report.Damaged) {
		s.report.Damaged = append(s.report.Damaged, SalvagedRecord{Record: Record{Location: Location{Seq: uint64(1000 + n)}}})
	}
	base := t.TempDir()
	rewrite := func(name string) (lost, kept, wrote int) {
		lost, err := s.Rewrite(bg, filepath.Join(base, name), func(SalvagedRecord) bool { kept++; return true },
			func(SalvagedRecord, Location) { wrote++ })
		noErr(t, err)
		return lost, kept, wrote
	}
	b := src.get(seg1)
	b[segHeaderSize+2*180+100] ^= 1 // payload of 3
	b[segHeaderSize+3*180+20] ^= 1  // header of 4
	b[segHeaderSize+1*180+20] ^= 1  // header of 2, which was released
	b[segHeaderSize+4*180+20] ^= 1  // and that of 5
	src.set(seg1, b)
	forget := func() { // what was read before
		if s.cur != nil {
			s.cur.f.Close()
			s.cur = nil
		}
	}
	forget()
	for _, name := range []string{"a", "b"} { // it is the same each time
		if lost, kept, wrote := rewrite(name); lost != 2 || kept != 3 || wrote != 2 {
			t.Errorf("%s: lost %d, kept %d, wrote %d", name, lost, kept, wrote)
		}
	}
	if !s.Report().Truncated || len(s.Report().Damaged) != salvageMaxList {
		t.Error("setup")
	}

	// The only copy of a relocated record.
	src, l = plainLog(t, 1024, 5, 100)
	mustAppend(t, l, fill(100, 's'))
	noErr(t, l.Relocate(bg, 2))
	noErr(t, l.Release(1, 3, 4, 5)) // deletes segment 1
	noErr(t, l.Close())
	s = mustSalvage(t, src)
	defer func() { s.Close() }()
	flip(src, wal(2), segHeaderSize+180+20)
	forget()
	for _, name := range []string{"c", "d"} {
		if lost, kept, wrote := rewrite(name); lost != 1 || kept != 1 || wrote != 1 {
			t.Errorf("%s: lost %d, kept %d, wrote %d", name, lost, kept, wrote)
		}
	}
}
