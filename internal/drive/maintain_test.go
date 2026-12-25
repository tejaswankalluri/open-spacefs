package drive

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/tejaswankalluri/open-spacefs/internal/checkpoint"
	"github.com/tejaswankalluri/open-spacefs/internal/metalog"
	"github.com/tejaswankalluri/open-spacefs/internal/nsdb"
)

// often makes checkpoints all the time.
func often(c Config) Config {
	c.Policy = checkpoint.Policy{Segments: 4, Backlog: 4, Records: 1 << 30, IdleSegments: 1, Spread: 20 * time.Millisecond}
	c.Upkeep = 10 * time.Millisecond
	return c
}

func (m *machine) checkpointed(seq uint64) {
	m.t.Helper()
	eventually(m.t, "a checkpoint", func() error {
		if s := m.Status(bg); s.Checkpoint.Checkpoint < seq {
			return fmt.Errorf("at %d, want %d, %v", s.Checkpoint.Checkpoint, seq, s.NoCheckpoints)
		}
		return nil
	})
}

// withCheckpoint makes a space with a checkpoint and three folders.
func withCheckpoint(t *testing.T, f *flaky) (*machine, map[string]string) {
	o := boot(t, often(testConfig(f, t.TempDir())))
	want := map[string]string{}
	for _, d := range []string{"seen", "far", "gone"} {
		ok(t, o.mkdir(d))
		want[d+"/"] = "755"
		for i := range 5 {
			p, s := fmt.Sprintf("%s/%d", d, i), fmt.Sprint(d, i)
			ok(t, o.put(p, s))
			o.flush()
			want[p] = "644 " + s
		}
	}
	pos := o.Status(bg).Position.Seq
	for i := range 6 { // so that all of the folders are in the checkpoint
		ok(t, o.put("top", fmt.Sprint(i)))
		o.flush()
	}
	want["top"] = "644 5"
	o.checkpointed(pos)
	return o, want
}

func TestFromCheckpoint(t *testing.T) {
	t.Parallel()
	f := &flaky{Backend: newStore()}
	o, want := withCheckpoint(t, f)
	c := testConfig(f, t.TempDir())
	m := boot(t, c)
	if s := m.Status(bg); s.Checkpoint.Checkpoint == 0 || !s.Connected {
		t.Fatalf("did not begin with the checkpoint: %+v", s)
	}
	eq(t, "seen/1", m.mustGet("seen/1"), "seen1")

	// Without a network it shows what it has seen, before and after a restart.
	f.down.Store(true)
	check := func(what string) {
		t.Helper()
		eq(t, what, m.mustGet("seen/1"), "seen1")
		start := time.Now()
		_, err := m.get("far/1")
		eq(t, what+", a folder never seen", Errno(err), syscall.EIO)
		if d := time.Since(start); d > 5*time.Second {
			t.Errorf("that took %v", d)
		}
		_, err = m.get("seen/none")
		eq(t, what+", no such file", Errno(err), syscall.ENOENT)
	}
	eq(t, "offline", m.mustGet("seen/1"), "seen1")
	ok(t, m.put("seen/new", "new"))
	want["seen/new"] = "644 new"
	m = m.again()
	eq(t, "connected", m.Status(bg).Connected, false)
	// Before the restart the State may have had the pages of this folder in memory.
	if _, err := m.engine().db.ReadDir(bg, must(t)(m.engine().db.Lookup(bg, metalog.RootIno, "far")).Ino, "", 10); !errors.Is(err, metalog.ErrNotLoaded) {
		t.Fatalf("this test needs a folder that is not loaded: %v", err)
	}
	check("offline, after a restart")
	ok(t, m.put("seen/new2", "new2"))
	ok(t, m.rename("seen/2", "seen/two"))
	want["seen/new2"], want["seen/two"] = "644 new2", want["seen/2"]
	delete(want, "seen/2")
	// It cannot know whether there is such a file, so it must not make one.
	for _, p := range []string{"far/1", "far/none"} {
		if err := m.put(p, "wrong"); Errno(err) != syscall.EIO {
			t.Fatalf("%s in a folder never seen: %v", p, err)
		}
	}
	e := m.engine()
	f.down.Store(false)
	m.rebuilt(e)
	m.flush()
	if d := diffTrees(m.tree(), want); d != "" {
		t.Fatal(d)
	}
	ok(t, o.ask())
	if d := diffTrees(o.tree(), want); d != "" {
		t.Fatal(d)
	}
	eq(t, "events", len(m.events), 0)
	m.atRest()
}

// TestPendingAcrossReplace has changes waiting while the namespace falls so far
// behind that it starts again from a checkpoint and has forgotten the folder.
func TestPendingAcrossReplace(t *testing.T) {
	t.Parallel()
	f := &flaky{Backend: newStore()}
	o, want := withCheckpoint(t, f)
	c := testConfig(f, t.TempDir())
	m := boot(t, c)
	eq(t, "seen/1", m.mustGet("seen/1"), "seen1")
	_ = m.tree()
	f.down.Store(true)
	ok(t, m.put("seen/1", "changed"))
	ok(t, m.mkdir("far/sub"))
	ok(t, m.put("far/sub/x", "x"))
	ok(t, m.remove("gone/1", false))
	ok(t, m.rename("gone/2", "seen/came"))
	want["seen/1"], want["far/sub/"], want["far/sub/x"], want["seen/came"] = "644 changed", "755", "644 x", want["gone/2"]
	delete(want, "gone/1")
	delete(want, "gone/2")
	m.halt(50 * time.Millisecond)
	f.down.Store(false)

	ok(t, o.put("last", "last"))
	want["last"] = "644 last"
	for i := range 6 {
		ok(t, o.put("last", fmt.Sprint(i)))
		o.flush()
	}
	want["last"] = "644 5"
	o.checkpointed(o.Status(bg).Position.Seq - 3)
	var root *metalog.StoredRoot
	eventually(t, "new floor", func() (err error) { // o writes ROOT as well
		if root, err = metalog.LoadRoot(bg, f, "s"); err == nil {
			_, err = metalog.UpdateRoot(bg, f, "s", root, func(r *metalog.Root) error {
				r.LogFloor, r.LogFloorAt = r.Checkpoint.Seq, time.Now().UnixMilli()
				return nil
			})
		}
		return err
	})

	m = boot(t, c)
	if m.Status(bg).Checkpoint.Checkpoint < root.Checkpoint.Seq {
		t.Fatal("not on the new checkpoint")
	}
	m.flush()
	if d := diffTrees(m.tree(), want); d != "" {
		t.Fatal(d)
	}
	ok(t, o.ask())
	if d := diffTrees(o.tree(), want); d != "" {
		t.Fatal(d)
	}
	eq(t, "events", len(m.events), 0)
}

// failing answers Checkpoint with errors.
type failing struct {
	checkpointed
	calls chan error
}

func (f failing) Checkpoint(ctx context.Context, commit func(context.Context, []metalog.Op) error) (*checkpoint.Stats, error) {
	select {
	case err := <-f.calls:
		if err != nil {
			return nil, err
		}
	default:
	}
	return f.State.Checkpoint(ctx, commit)
}

func TestCheckpointErrors(t *testing.T) {
	t.Parallel()
	for _, c := range []struct {
		name    string
		errs    []error
		rebuilt bool
		stops   error // Status.NoCheckpoints
	}{
		{"superseded", []error{checkpoint.ErrSuperseded}, false, nil},
		{"bad log", []error{fmt.Errorf("%w: %w", checkpoint.ErrBadLog, metalog.ErrDiverged)}, false, checkpoint.ErrBadLog},
		{"corrupt", []error{checkpoint.ErrCorrupt}, false, checkpoint.ErrCorrupt},
		{"mismatch once", []error{checkpoint.ErrMismatch}, true, nil},
		{"mismatch again", []error{checkpoint.ErrMismatch, checkpoint.ErrMismatch}, true, checkpoint.ErrMismatch},
	} {
		t.Run(c.name, func(t *testing.T) {
			b := newStore()
			cfg := often(testConfig(b, t.TempDir()))
			calls := make(chan error, 10)
			for _, err := range c.errs {
				calls <- err
			}
			cfg.Namespace = func(ctx context.Context, dir string) (Namespace, error) {
				s, err := checkpoint.Open(ctx, checkpoint.Config{Store: checkpoint.Store{Backend: b, Space: "s"}, Dir: dir})
				return failing{checkpointed{s}, calls}, err
			}
			m := boot(t, cfg)
			e := m.engine()
			for i := range 10 {
				ok(t, m.put(fmt.Sprint(i), "x"))
				m.flush()
			}
			if c.stops == nil {
				m.checkpointed(8)
				eq(t, "status", m.Status(bg).NoCheckpoints, nil)
			} else {
				eventually(t, "the reason in Status", func() error {
					if err := m.Status(bg).NoCheckpoints; !errors.Is(err, c.stops) {
						return fmt.Errorf("it says %v", err)
					}
					return nil
				})
			}
			if len(calls) != 0 {
				t.Fatalf("%d errors left", len(calls))
			}
			eventually(t, "an engine", func() error {
				if m.engine() == nil {
					return errors.New("none")
				}
				return nil
			})
			eq(t, "new engine", m.engine() != e, c.rebuilt)
			ok(t, m.put("after", "after")) // files can be saved in any case
			m.flush()
			eq(t, "after", m.mustGet("after"), "after")
			eq(t, "read only", m.Status(bg).ReadOnly, nil)
			if c.stops != nil { // and no more attempts
				at := m.Status(bg).Checkpoint.Checkpoint
				for i := range 10 {
					ok(t, m.put(fmt.Sprint(i), "y"))
					m.flush()
				}
				time.Sleep(100 * time.Millisecond)
				eq(t, "checkpoint", m.Status(bg).Checkpoint.Checkpoint, at)
			}
		})
	}
}

// TestSameAction checks that the drive and the checkpoint package agree.
func TestSameAction(t *testing.T) {
	want := map[checkpoint.Action]Action{checkpoint.Retry: Retry, checkpoint.Reload: Reload, checkpoint.Rebuild: Rebuild, checkpoint.Stop: Stop}
	for _, err := range []error{
		metalog.ErrNeedCheckpoint, metalog.ErrForked, metalog.ErrDiverged, metalog.ErrCorrupt, metalog.ErrUnsupported, metalog.ErrGap,
		checkpoint.ErrMismatch, checkpoint.ErrCorrupt, checkpoint.ErrUnsupported, checkpoint.ErrGone, checkpoint.ErrBehind,
	} {
		if a, b := Classify(err), want[checkpoint.Recovery(err)]; a != b {
			t.Errorf("%v: %v and %v", err, a, b)
		}
	}
}

// TestCheckpointInTheWay measures saves and lookups while checkpoints are made.
func TestCheckpointInTheWay(t *testing.T) {
	t.Parallel()
	m := boot(t, often(testConfig(newStore(), t.TempDir())))
	for i := range 40 {
		ok(t, m.mkdir(fmt.Sprint(i)))
		for j := range 25 {
			ok(t, m.put(fmt.Sprintf("%d/%d", i, j), strings.Repeat("x", 100)))
		}
	}
	m.flush()
	var ds []time.Duration
	for end := time.Now().Add(2 * time.Second); time.Now().Before(end); {
		start := time.Now()
		ok(t, m.put("busy", "x"))
		_, err := m.get("3/3")
		ok(t, err)
		ds = append(ds, time.Since(start))
	}
	slices.Sort(ds)
	t.Logf("%d checkpoints up to %d; save and read: median %v, longest %v", m.Status(bg).Checkpoint.Checkpoint, m.Status(bg).Position.Seq, ds[len(ds)/2], ds[len(ds)-1])
	if m.Status(bg).Checkpoint.Checkpoint == 0 {
		t.Fatal("no checkpoint")
	}
}

func must(t testing.TB) func(nsdb.Entry, error) nsdb.Entry {
	return func(e nsdb.Entry, err error) nsdb.Entry { t.Helper(); ok(t, err); return e }
}

// newerPages cannot read the pages of the checkpoint.
type newerPages struct{ checkpointed }

func (n newerPages) Load(context.Context, []*metalog.NotLoadedError) error {
	return fmt.Errorf("page 7: %w", checkpoint.ErrUnsupported)
}

func (n newerPages) Stat(ctx context.Context, ino uint64) (nsdb.Entry, error) {
	return n.DB.Stat(ctx, ino)
}

func (n newerPages) Lookup(ctx context.Context, dir uint64, name string) (nsdb.Entry, error) {
	return n.DB.Lookup(ctx, dir, name)
}

// TestNewerPage checks that a page of a newer build stops all uploads, for good, but
// not the saving of files.
func TestNewerPage(t *testing.T) {
	t.Parallel()
	f := &flaky{Backend: newStore()}
	_, _ = withCheckpoint(t, f)
	c := testConfig(f, t.TempDir())
	c.Namespace = func(ctx context.Context, dir string) (Namespace, error) {
		s, err := checkpoint.Open(ctx, checkpoint.Config{Store: checkpoint.Store{Backend: f, Space: "s"}, Dir: dir})
		return newerPages{checkpointed{s}}, err
	}
	m := boot(t, c)
	eq(t, "problem", m.Status(bg).Problem, "")
	if _, err := m.get("far/1"); Errno(err) != syscall.EIO {
		t.Fatalf("a folder that cannot be read: %v", err)
	}
	pos := m.Status(bg).Position
	ok(t, m.put("here", "here"))
	time.Sleep(300 * time.Millisecond) // several polls, and ROOT is good
	s := m.Status(bg)
	if s.Newer == nil || s.ReadOnly != nil || s.Upload.Pending == 0 || s.Position != pos {
		t.Fatalf("%+v", s)
	}
	eq(t, "here", m.mustGet("here"), "here")
	c.Namespace = nil // the update
	m.halt(time.Second)
	m = boot(t, c)
	m.flush()
	eq(t, "far/1", m.mustGet("far/1"), "far1")
	eq(t, "here", m.mustGet("here"), "here")
}

// Close while somebody who has asked for a checkpoint gives up. This is for -race.
func TestCloseDuringDemand(t *testing.T) {
	t.Parallel()
	for i := range 40 {
		m := boot(t, testConfig(newStore(), t.TempDir()))
		ok(t, m.put("a", "x"))
		m.flush()
		var asked sync.WaitGroup
		for j := range 3 {
			asked.Go(func() {
				ctx, cancel := context.WithTimeout(bg, time.Duration(i*j)*50*time.Microsecond)
				defer cancel()
				_, _ = m.Checkpoint(ctx, 0)
			})
		}
		time.Sleep(time.Duration(i) * 20 * time.Microsecond)
		ok(t, m.Drive.Close(bg))
		asked.Wait()
	}
}

// TestCheckpointNow asks for checkpoints that no policy wants.
func TestCheckpointNow(t *testing.T) {
	t.Parallel()
	b := newStore()
	cfg := testConfig(b, t.TempDir())
	cfg.Policy = checkpoint.Policy{Segments: 1 << 30, Backlog: 1 << 30, Records: 1 << 30, IdleSegments: 1 << 30}
	calls := make(chan error, 10)
	cfg.Namespace = func(ctx context.Context, dir string) (Namespace, error) {
		s, err := checkpoint.Open(ctx, checkpoint.Config{Store: checkpoint.Store{Backend: b, Space: "s"}, Dir: dir})
		return failing{checkpointed{s}, calls}, err
	}
	m := boot(t, cfg)
	now := func() error {
		ctx, cancel := context.WithTimeout(bg, 20*time.Second)
		defer cancel()
		e, err := m.acquire(ctx)
		ok(t, err)
		defer m.release(e)
		return m.checkpointNow(ctx, e)
	}
	at := func() uint64 { return m.Status(bg).Checkpoint.Checkpoint }
	change := func(s string) {
		ok(t, m.put("a", s))
		m.flush()
	}
	for i := range 3 {
		change(fmt.Sprint(i))
		before := at()
		ok(t, now())
		if at() <= before {
			t.Fatalf("%d: the checkpoint is still at %d", i, before)
		}
		before = at()
		ok(t, now()) // nothing new
		eq(t, "checkpoint", at(), before)
	}

	change("superseded")
	calls <- checkpoint.ErrSuperseded
	ok(t, now())
	lost := errors.New("the network is gone")
	calls <- lost
	if err := now(); !errors.Is(err, lost) {
		t.Errorf("got %v", err)
	}
	ok(t, now()) // also if it was asked for again at once

	// An engine that is given up. Who waits must let go of it, or the repair waits for ever.
	change("damaged")
	e := m.engine()
	calls <- checkpoint.ErrMismatch
	if err := now(); err == nil {
		t.Error("no error")
	}
	eventually(t, "a new engine", func() error {
		if n := m.engine(); n == nil || n == e {
			return errors.New("not yet")
		}
		return nil
	})
	change("after")
	ok(t, now())
	if err := m.checkpointNow(bg, e); err == nil {
		t.Error("no error for an engine that is gone")
	}

	// One that will never work.
	change("bad")
	calls <- checkpoint.ErrCorrupt
	for range 2 {
		if err := now(); !errors.Is(err, checkpoint.ErrCorrupt) {
			t.Errorf("got %v", err)
		}
	}
	eq(t, "saved", m.mustGet("a"), "bad")
}
