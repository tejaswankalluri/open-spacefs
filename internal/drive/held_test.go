package drive

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/tejaswankalluri/open-spacefs/internal/checkpoint"
	"github.com/tejaswankalluri/open-spacefs/internal/ingest"
	"github.com/tejaswankalluri/open-spacefs/internal/metalog"
	"github.com/tejaswankalluri/open-spacefs/internal/nsdb"
	"github.com/tejaswankalluri/open-spacefs/internal/wal"
)

// TestHeld checks for which reasons nothing may be sent. A reason that nobody has
// thought of is one of them.
func TestHeld(t *testing.T) {
	for _, c := range []struct {
		err  error
		want bool
	}{
		{nil, false},
		{metalog.ErrCorrupt, false},
		{fmt.Errorf("x: %w", checkpoint.ErrGone), false},
		{checkpoint.ErrCorrupt, false},
		{fmt.Errorf("%w: %w", metalog.ErrCorrupt, ErrNotAdmitted), true}, // both
		{metalog.ErrUnsupported, true},
		{checkpoint.ErrUnsupported, true},
		{metalog.ErrNoLog, true},
		{ErrOtherDrive, true},
		{ErrNotAdmitted, true},
		{metalog.ErrDiverged, true},
		{errors.New("something new"), true},
	} {
		if got := held(c.err); got != c.want {
			t.Errorf("%v: %v", c.err, got)
		}
	}
}

// TestSpaceGone removes the space under a drive that has changes to upload, at once or
// after a newer build has marked it. Nothing may be sent there. When the space is back,
// all goes up.
func TestSpaceGone(t *testing.T) {
	for _, newer := range []bool{false, true} {
		t.Run(fmt.Sprint("newer before ", newer), func(t *testing.T) {
			t.Parallel()
			b := newStore()
			f, large := &late{flaky: &flaky{Backend: b}}, noise(5<<20)
			m := boot(t, testConfig(f, t.TempDir()))
			ok(t, m.put("old", "old"))
			m.flush()
			before, key := objects(t, b), metalog.RootKey("s")
			reason := func(want string) {
				t.Helper()
				eventually(t, "the reason in Status", func() error {
					if s := m.Status(bg); !strings.HasPrefix(s.Problem, want) {
						return fmt.Errorf("%q", s.Problem)
					}
					return nil
				})
			}
			f.by.Store(int64(2 * time.Hour)) // ROOT is read each time
			if newer {
				raised := raise(t, before[key])
				ok(t, b.Delete(bg, key))
				_, err := b.PutIfAbsent(bg, key, raised)
				ok(t, err)
				reason("This drive was changed by a newer version")
				ok(t, m.put("new", large))
				restore(t, b, nil)
			} else {
				restore(t, b, nil)
				reason("This drive is not in the storage any more.")
				if err := m.put("new", "new"); !errors.Is(err, ErrHalted) {
					t.Fatalf("a change is taken: %v", err)
				}
			}
			for end := time.Now().Add(2 * time.Second); time.Now().Before(end); time.Sleep(50 * time.Millisecond) {
				for k := range objects(t, b) {
					t.Fatalf("%s in a space that is gone", k)
				}
			}
			eq(t, "old", m.mustGet("old"), "old")
			restore(t, b, before)
			reason("")
			eventually(t, "all right again", func() error {
				if s := m.Status(bg); s.Problem != "" {
					return errors.New(s.Problem)
				}
				return nil
			})
			want := map[string]string{"old": "644 old", "last": "644 last"}
			ok(t, m.put("last", "last"))
			if newer {
				want["new"] = "644 " + large
			}
			m.flush()
			o := boot(t, testConfig(b, t.TempDir()))
			if d := diffTrees(o.tree(), want); d != "" {
				t.Fatalf("%.300s", d)
			}
		})
	}
}

// TestRefusedThenNew has the first mount of a folder refused. That does not make it a
// folder of the log that is there at that moment.
func TestRefusedThenNew(t *testing.T) {
	t.Parallel()
	b := newStore()
	c := testConfig(b, t.TempDir())
	c.Admit = func(context.Context, metalog.State) error { return errRefused }
	for range 2 {
		if _, err := Open(bg, c); !errors.Is(err, errRefused) {
			t.Fatal(err)
		}
		restore(t, b, nil)
		_, err := metalog.CreateRoot(bg, b, "s")
		ok(t, err)
	}
	c.Admit = nil
	m := boot(t, c)
	ok(t, m.put("a", "a"))
	m.flush()
	m.halt(time.Second)

	// Now it is.
	restore(t, b, nil)
	_, err := metalog.CreateRoot(bg, b, "s")
	ok(t, err)
	if _, err := Open(bg, c); !errors.Is(err, ErrOtherDrive) {
		t.Fatalf("another log: %v", err)
	}
}

// TestMarks has the keeper look while a change waits, before ingest knows of it.
func TestMarks(t *testing.T) {
	t.Parallel()
	m := boot(t, testConfig(newStore(), t.TempDir()))
	ok(t, m.put("x", "x"))
	ok(t, m.mkdir("d"))
	m.flush()
	m.settled()
	a, err := m.Lookup(bg, RootID, "x")
	ok(t, err)
	d, err := m.Lookup(bg, RootID, "d")
	ok(t, err)
	at, to := metalog.Place{Parent: metalog.RootIno, Name: "x"}, metalog.Place{Parent: d.ID, Name: "x"}
	one := m.begin([]uint64{a.ID}, at, to)
	two := m.begin([]uint64{a.ID}, at)
	marks := func() (n int) {
		time.Sleep(300 * time.Millisecond)
		m.Drive.mu.Lock()
		defer m.Drive.mu.Unlock()
		return len(m.dirty) + len(m.places)
	}
	eq(t, "marks of two changes", marks(), 3)
	two()
	eq(t, "marks of one", marks(), 3)
	one()
	m.Forget(a.ID, 1)
	m.Forget(d.ID, 1)
	m.atRest()
	m.Drive.mu.Lock()
	defer m.Drive.mu.Unlock()
	eq(t, "changes under way", len(m.busy), 0)
}

// TestMarkAtTheEnd has a change begin before the keeper asks whether something is
// pending, and end after that.
func TestMarkAtTheEnd(t *testing.T) {
	t.Parallel()
	f := &flaky{Backend: newStore()}
	m := boot(t, testConfig(f, t.TempDir()))
	ok(t, m.put("x", "x"))
	m.flush()
	m.settled()
	a, err := m.Lookup(bg, RootID, "x")
	ok(t, err)
	f.down.Store(true)
	mode, done := uint32(0o600), make(chan error, 1)
	end := m.begin([]uint64{a.ID})
	change := func() {
		e := m.engine()
		err := e.ing.SetAttr(m.numbered(bg, e), a.ID, &mode, nil)
		end()
		done <- err
	}
	m.settling.Store(&change)
	kick(m.keep)
	ok(t, <-done)
	for range 5 {
		s, err := m.Stat(bg, a.ID)
		ok(t, err)
		eq(t, "mode", s.Mode, mode)
		time.Sleep(100 * time.Millisecond)
	}
}

// TestMarksWhileFull has changes wait for room in the write log for longer than the
// keeper needs. As soon as they are done they have to show, all the time.
func TestMarksWhileFull(t *testing.T) {
	for _, what := range []string{"remove", "rename", "chmod", "create"} {
		t.Run(what, func(t *testing.T) {
			t.Parallel()
			f := &flaky{Backend: newStore()}
			c := testConfig(f, t.TempDir())
			c.WAL = wal.Options{SegmentSize: 16 << 20, MaxBytes: 64 << 20}
			config := func(full time.Duration) func(*ingest.Config) {
				return func(i *ingest.Config) {
					i.Interval, i.Linger, i.FullWait = time.Second, 2*time.Millisecond, full
					i.Credit, i.CreditEvery = 1, 5*time.Second // few commits, so that the outcome comes late
				}
			}
			c.Ingest = config(time.Minute)
			m := boot(t, c)
			ok(t, m.put("old", "old"))
			ok(t, m.mkdir("d"))
			m.flush()
			m.settled()
			d, err := m.Lookup(bg, RootID, "d")
			ok(t, err)
			f.down.Store(true)
			i := 0
			for _, size := range []int{1 << 20, 64 << 10, 4 << 10, 300, 1, 0} {
				for {
					i++
					ctx, cancel := context.WithTimeout(bg, 300*time.Millisecond)
					a, h, err := m.Create(ctx, d.ID, fmt.Sprint(i), 0o644, Flags{})
					if err == nil {
						if size > 0 {
							_, err = h.WriteAt(ctx, []byte(noise(size)), 0)
						}
						_ = h.Close()
						m.Forget(a.ID, 1)
					}
					cancel()
					if err != nil {
						break
					}
				}
			}
			a, err := m.Lookup(bg, RootID, "old")
			ok(t, err)
			mode := uint32(0o600)
			done := make(chan error, 1)
			go func() {
				var err error
				switch what {
				case "remove":
					err = m.remove("old", false)
				case "rename":
					err = m.rename("old", "new")
				case "chmod":
					var s Attr
					if s, err = m.SetAttr(bg, a.ID, SetAttr{Mode: &mode}); err == nil && s.Mode != mode {
						t.Errorf("SetAttr answers %o", s.Mode)
					}
				case "create":
					err = m.put("new", "")
				}
				done <- err
			}()
			time.Sleep(time.Second)
			select {
			case err := <-done:
				t.Fatalf("it did not wait: %v, %+v", err, m.Status(bg).Upload)
			default:
			}
			f.down.Store(false)
			ok(t, <-done)
			for end := time.Now().Add(3 * time.Second); time.Now().Before(end); time.Sleep(time.Millisecond) {
				s, err := m.Lookup(bg, RootID, "old")
				if err == nil {
					m.Forget(s.ID, 1)
				}
				right := err == nil
				switch what {
				case "remove", "rename":
					right = isGone(err)
				case "chmod":
					right = err == nil && s.Mode == mode
				}
				if what == "rename" || what == "create" {
					s, err := m.Lookup(bg, RootID, "new")
					if err == nil {
						m.Forget(s.ID, 1)
					}
					right = right && err == nil
				}
				if !right {
					t.Fatalf("%s is done, and the old state shows", what)
				}
			}
		})
	}
}

// condemned counts how often its database was given up.
type condemned struct {
	Namespace
	n *int
}

func (c condemned) Condemn(why error) error { *c.n++; return c.Namespace.Condemn(why) }

// TestRebuildLimit has the log never fit the local database. To load it again and again
// would cost traffic and not help.
func TestRebuildLimit(t *testing.T) {
	t.Parallel()
	b := newStore()
	c := testConfig(b, t.TempDir())
	n := 0
	c.Namespace = func(_ context.Context, dir string) (Namespace, error) {
		ns, err := nsdb.Open(dir)
		return condemned{ns, &n}, err
	}
	m := boot(t, c)
	ok(t, m.put("a", "a"))
	m.flush()
	for range 5 {
		e, err := m.acquire(bg)
		ok(t, err)
		m.repair(e, metalog.ErrDiverged)
		m.release(e)
		m.rebuilt(e)
	}
	eq(t, "times that it was made anew", n, 2)
	eq(t, "a", m.mustGet("a"), "a")
}

// TestNoCheckpointWhileHalted damages the log after a point up to which a checkpoint
// would be due. Whatever is wrong there, this machine does not cut the log now.
func TestNoCheckpointWhileHalted(t *testing.T) {
	t.Parallel()
	b := newStore()
	c := often(testConfig(b, t.TempDir()))
	m := boot(t, c)
	m.Drive.mu.Lock()
	m.noCheckpoints = errors.New("not yet")
	m.Drive.mu.Unlock()
	time.Sleep(100 * time.Millisecond) // one may be under way
	for i := range 10 {
		ok(t, m.put(fmt.Sprint(i), "x"))
		m.flush()
	}
	was := m.Status(bg)
	key := metalog.SegmentKey("s", was.Position.Seq+1)
	_, err := b.PutIfAbsent(bg, key, []byte("garbage"))
	ok(t, err)
	eventually(t, "a halt", func() error {
		if err := m.Status(bg).ReadOnly; !errors.Is(err, metalog.ErrCorrupt) {
			return fmt.Errorf("%v", err)
		}
		return nil
	})
	m.Drive.mu.Lock()
	m.noCheckpoints = nil
	m.Drive.mu.Unlock()
	time.Sleep(500 * time.Millisecond)
	eq(t, "checkpoint", m.Status(bg).Checkpoint.Checkpoint, was.Checkpoint.Checkpoint)
	ok(t, b.Delete(bg, key))
	m.checkpointed(was.Position.Seq)
}

// TestMergedFolder has two machines make the same folder. Whoever has it open here goes
// on with it, whatever its number is now.
func TestMergedFolder(t *testing.T) {
	t.Parallel()
	b := newStore()
	f := &flaky{Backend: b}
	o, m := boot(t, testConfig(b, t.TempDir())), boot(t, testConfig(f, t.TempDir()))
	f.down.Store(true)
	d, err := m.Mkdir(bg, RootID, "d", 0o755)
	ok(t, err)
	x, h, err := m.Create(bg, d.ID, "mine", 0o644, Flags{})
	ok(t, err)
	_, err = h.WriteAt(bg, []byte("mine"), 0)
	ok(t, err)
	ok(t, o.mkdir("d"))
	ok(t, o.put("d/theirs", "theirs"))
	o.flush()
	f.down.Store(false)
	m.flush()
	m.settled()
	m.Drive.mu.Lock()
	ino := m.ids[d.ID].ino
	m.Drive.mu.Unlock()
	eq(t, "it is their folder now", ino, must(t)(o.engine().db.Lookup(bg, metalog.RootIno, "d")).Ino)
	s, err := m.Stat(bg, d.ID)
	ok(t, err)
	eq(t, "ID", s.ID, d.ID)
	for name, id := range map[string]uint64{"mine": x.ID, "theirs": 0} {
		l, err := m.Lookup(bg, d.ID, name)
		ok(t, err)
		if id != 0 {
			eq(t, "ID of "+name, l.ID, id)
		}
	}
	_, err = h.WriteAt(bg, []byte("MORE"), 0)
	ok(t, err)
	ok(t, h.Close())
	_, h, err = m.Create(bg, d.ID, "later", 0o644, Flags{})
	ok(t, err)
	ok(t, h.Close())
	m.flush()
	ok(t, o.ask())
	want := map[string]string{"d/": "755", "d/mine": "644 MORE", "d/theirs": "644 theirs", "d/later": "644 "}
	for _, x := range []*machine{m, o} {
		if d := diffTrees(x.tree(), want); d != "" {
			t.Fatal(d)
		}
	}
}

// TestAppendOnce has the write log fail in the middle of a long append. It is done again
// after the repair, and must not begin behind the part that was written.
func TestAppendOnce(t *testing.T) {
	t.Parallel()
	const size = 24 << 20
	for try := range 20 {
		m := boot(t, testConfig(newStore(), t.TempDir()))
		ok(t, m.put("log", "old"))
		h, err := m.open("log", Flags{Write: true, Append: true})
		ok(t, err)
		_, err = h.WriteAt(bg, []byte("+"), 3)
		ok(t, err)
		e, ino, p := m.engine(), m.ino(h.f.n), noise(size)
		done := make(chan error, 1)
		go func() {
			_, err := h.WriteAt(bg, []byte(p), 4)
			done <- err
		}()
		part := false
		for !part && len(done) == 0 {
			s, err := e.ing.Stat(m.numbered(bg, e), ino)
			part = err == nil && s.Size > 4 && s.Size < 4+size
		}
		_ = e.wal.Close()
		ok(t, <-done)
		repaired := m.engine() != e
		s, err := readAll(h)
		ok(t, err)
		if s != "old+"+p {
			t.Fatalf("%d bytes, want %d", len(s), 4+size)
		}
		ok(t, h.Close())
		if part && repaired {
			t.Logf("try %d", try)
			return
		}
	}
	t.Fatal("it never failed in the middle")
}
