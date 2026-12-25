package drive

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/tejaswankalluri/open-spacefs/internal/checkpoint"
	"github.com/tejaswankalluri/open-spacefs/internal/ingest"
	"github.com/tejaswankalluri/open-spacefs/internal/metalog"
)

func TestStatusDetails(t *testing.T) {
	c := testConfig(newStore(), t.TempDir())
	c.Upkeep = 20 * time.Millisecond
	c.Policy = checkpoint.Policy{Segments: 1, Records: 1, Spread: time.Millisecond}
	m := boot(t, c)
	ok(t, m.mkdir("Taxes"))
	ok(t, m.mkdir("Taxes/old"))
	m.flush()
	a, err := m.Resolve(bg, "Taxes/old")
	ok(t, err)
	ino := m.ids[a.ID].ino
	m.event(ingest.Event{Kind: ingest.Parked, Op: "write", Ino: 1007, Parent: ino, Name: "2026.ods", Err: errDown})
	m.event(ingest.Event{Kind: ingest.Parked, Op: "write", Ino: 1008, Parent: 999_999, Name: "lost", Err: errDown})
	m.event(ingest.Event{Kind: ingest.Parked, Op: "commit", Err: errDown})
	paths := func() string {
		var s []string
		for _, p := range m.Status(bg).Parked {
			s = append(s, p.Path)
		}
		return strings.Join(s, "|")
	}
	eq(t, "paths", paths(), "|.../lost|Taxes/old/2026.ods")
	eq(t, "the path of an event", m.PathOf(bg, ino, "2026.ods"), "Taxes/old/2026.ods")
	eq(t, "the path in a folder that is not known", m.PathOf(bg, 999_999, "lost"), ".../lost")
	ok(t, m.rename("Taxes", "Money"))
	eq(t, "paths after a rename", paths(), "|.../lost|Money/old/2026.ods")

	eventually(t, "a check", func() error {
		if s := m.Status(bg); s.Checked.At.IsZero() || s.Checked.Err != nil {
			return fmt.Errorf("%+v, checkpoint %d", s.Checked, s.Checkpoint.Checkpoint)
		}
		return nil
	})
}

// During a repair the number of waiting changes is not known.
func TestStatusInRepair(t *testing.T) {
	b := newStore()
	f := &flaky{Backend: b}
	m := boot(t, testConfig(f, t.TempDir()))
	ok(t, m.put("old", "old"))
	m.flush()
	f.down.Store(true)
	ok(t, m.put("p", "pending"))
	raised := raise(t, object(t, b, metalog.RootKey("s")))
	ok(t, b.Delete(bg, metalog.RootKey("s")))
	_, err := b.PutIfAbsent(bg, metalog.RootKey("s"), raised)
	ok(t, err)
	ok(t, m.engine().ns.Condemn(errors.New("test")))
	f.down.Store(false)
	_, _ = m.get("p")
	time.Sleep(2 * time.Second)
	s := m.Status(bg)
	t.Logf("pending %d, repairing %v, problem %q", s.Upload.Pending, s.Repairing, s.Problem)
	if s.Counted || strings.Contains(s.Problem, " 0 changes") {
		t.Errorf("it says that nothing is pending: counted %v", s.Counted)
	}
}

// If the write log cannot be opened again, Status says it as soon as calls fail.
func TestNoWriteLog(t *testing.T) {
	c := testConfig(newStore(), t.TempDir())
	c.RepairWait = 500 * time.Millisecond
	m := boot(t, c)
	ok(t, m.put("a", "a"))
	m.flush()
	dir := filepath.Join(c.Dir, "wal")
	e, err := m.acquire(bg)
	ok(t, err)
	ok(t, os.Chmod(dir, 0))
	defer os.Chmod(dir, 0o700)
	m.repair(e, metalog.ErrClosed)
	m.release(e)
	time.Sleep(2 * time.Second)
	start := time.Now()
	_, err = m.get("a")
	s := m.Status(bg)
	t.Logf("a call: %v after %v; problem %q, repairing %v", err, time.Since(start), s.Problem, s.Repairing)
	if s.Problem == "" {
		t.Error("the drive cannot be used, and Status.Problem is empty")
	}
	ok(t, os.Chmod(dir, 0o700))
	eventually(t, "back", func() error { _, err := m.get("a"); return err })
	if s := m.Status(bg); s.Problem != "" || !s.Counted {
		t.Errorf("after the repair: %q, counted %v", s.Problem, s.Counted)
	}
}

// Whoever waits for a repair does not wait longer than Close.
func TestCloseWakes(t *testing.T) {
	f := &flaky{Backend: newStore()}
	c := testConfig(f, t.TempDir())
	m := boot(t, c)
	ok(t, m.put("a", "a"))
	m.flush()
	f.down.Store(true)
	ok(t, m.engine().ns.Condemn(errors.New("test")))
	_, _ = m.Lookup(bg, RootID, "nothing") // begins the repair, waits
	done := make(chan error, 1)
	go func() { _, err := m.Lookup(bg, RootID, "a"); done <- err }()
	time.Sleep(200 * time.Millisecond)
	start := time.Now()
	cerr := m.Close(bg)
	if !errors.Is(cerr, ErrNotUploaded) {
		t.Errorf("close during a repair: %v", cerr)
	}
	t.Logf("close: %v", time.Since(start))
	err := <-done
	if !errors.Is(err, ErrClosed) {
		t.Errorf("the call: %v", err)
	}
	if d := time.Since(start); d > time.Second {
		t.Errorf("the call returns %v after it: %v", d, err)
	}
}
