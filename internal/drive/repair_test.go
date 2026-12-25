package drive

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/tejaswankalluri/open-spacefs/internal/metalog"
	"github.com/tejaswankalluri/open-spacefs/internal/nsdb"
)

// rebuilt waits until the engine is another one than e.
func (m *machine) rebuilt(e *engine) {
	m.t.Helper()
	eventually(m.t, "a new engine", func() error {
		m.Drive.mu.Lock()
		defer m.Drive.mu.Unlock()
		if m.eng == nil || m.eng == e {
			return errors.New("still the old one")
		}
		return nil
	})
}

func (m *machine) engine() *engine {
	m.Drive.mu.Lock()
	defer m.Drive.mu.Unlock()
	return m.eng
}

// TestRebuild condemns the database while files are open and changes are pending.
func TestRebuild(t *testing.T) {
	f := &flaky{Backend: newStore()}
	m := boot(t, testConfig(f, t.TempDir()))
	want := map[string]string{}
	for i := range 40 {
		p, s := fmt.Sprint("f", i), fmt.Sprint("content ", i)
		ok(t, m.put(p, s))
		want[p] = "644 " + s
	}
	m.flush()
	r, err := m.open("f1", Flags{})
	ok(t, err)
	w, err := m.open("f2", Flags{Write: true})
	ok(t, err)
	gone, err := m.open("f3", Flags{Write: true})
	ok(t, err)
	f.down.Store(true)
	_, err = w.WriteAt(bg, []byte("PENDING"), 0)
	ok(t, err)
	_, err = gone.WriteAt(bg, []byte("REMOVED"), 0)
	ok(t, err)
	ok(t, m.remove("f3", false))
	delete(want, "f3")
	ok(t, m.put("new", "new"))
	want["f2"], want["new"] = "644 PENDING 2", "644 new"

	e := m.engine()
	id := w.ID()
	ok(t, e.ns.Condemn(errors.New("test")))
	// Offline it cannot be built again. A call must not show an empty drive.
	m.cfg.RepairWait = 0
	m.Drive.cfg.RepairWait = 200 * time.Millisecond
	var wg sync.WaitGroup
	for range 4 {
		wg.Go(func() {
			if _, err := m.walk(); err == nil || isGone(err) {
				t.Errorf("a listing without a database: %v", err)
			}
		})
	}
	wg.Wait()
	s, err := readAll(gone)
	ok(t, err)
	eq(t, "removed file during the repair", s, "REMOVED 3")
	if m.Status(bg).Repairing == nil {
		t.Error("status says nothing about it")
	}
	m.Drive.cfg.RepairWait = 20 * time.Second
	f.down.Store(false)
	m.rebuilt(e)
	if d := diffTrees(m.tree(), want); d != "" {
		t.Fatal(d)
	}
	for h, s := range map[*Handle]string{r: "content 1", w: "PENDING 2", gone: "REMOVED 3"} {
		got, err := readAll(h)
		ok(t, err)
		eq(t, "open file", got, s)
	}
	_, err = w.WriteAt(bg, []byte("again.."), 0)
	ok(t, err)
	eq(t, "ID", w.ID(), id)
	want["f2"] = "644 again.. 2"
	for _, h := range []*Handle{r, w, gone} {
		ok(t, h.Close())
	}
	m.flush()
	if d := diffTrees(m.tree(), want); d != "" {
		t.Fatal(d)
	}
	o := boot(t, testConfig(f, t.TempDir()))
	if d := diffTrees(o.tree(), want); d != "" {
		t.Fatal(d)
	}
	m.atRest()
	eq(t, "events", len(m.events), 0)
	eq(t, "read only", m.Status(bg).ReadOnly, nil)
}

// TestDamagedFile starts with a database whose file is garbage.
func TestDamagedFile(t *testing.T) {
	b := newStore()
	c := testConfig(b, t.TempDir())
	m := boot(t, c)
	ok(t, m.put("a", "a"))
	m.flush()
	ok(t, m.put("b", "b"))
	m.halt(time.Second)
	n := 0
	ok(t, filepath.Walk(filepath.Join(c.Dir, "ns"), func(p string, i os.FileInfo, err error) error {
		if err != nil || !i.Mode().IsRegular() || i.Size() < 4096 {
			return err
		}
		n++
		f, err := os.OpenFile(p, os.O_WRONLY, 0)
		if err != nil {
			return err
		}
		_, err = f.WriteAt([]byte(noise(int(i.Size())-1000)), 1000)
		return errors.Join(err, f.Close())
	}))
	if n == 0 {
		t.Fatal("found no database")
	}
	m = boot(t, c)
	eq(t, "a", m.mustGet("a"), "a")
	eq(t, "b", m.mustGet("b"), "b")
}

// TestStop checks that a log that cannot be followed stops changes, but not reads,
// and that the drive goes on once it is repaired.
func TestStop(t *testing.T) {
	b := newStore()
	o := boot(t, testConfig(b, t.TempDir()))
	ok(t, o.put("a", "one"))
	o.flush()
	c := testConfig(b, t.TempDir())
	c.Poll, c.PollIdle = time.Hour, time.Hour
	m := boot(t, c)
	eq(t, "a", m.mustGet("a"), "one")
	pos := m.Status(bg).Position
	ok(t, o.put("a", "two"))
	o.flush()
	key := metalog.SegmentKey("s", pos.Seq+1)
	good := object(t, b, key)
	bad := append([]byte(nil), good...)
	bad[len(bad)/2] ^= 0xff
	ok(t, b.Delete(bg, key))
	_, err := b.PutIfAbsent(bg, key, bad)
	ok(t, err)

	if err := m.ask(); !errors.Is(err, metalog.ErrCorrupt) {
		t.Fatalf("damaged segment: %v", err)
	}
	err = m.put("b", "b")
	if !errors.Is(err, ErrHalted) || Errno(err).Error() != "read-only file system" {
		t.Fatalf("change after a stop: %v", err)
	}
	eq(t, "a", m.mustGet("a"), "one")
	if err := m.Status(bg).ReadOnly; !errors.Is(err, metalog.ErrCorrupt) {
		t.Fatalf("status says %v", err)
	}
	ok(t, b.Delete(bg, key))
	_, err = b.PutIfAbsent(bg, key, good)
	ok(t, err)
	ok(t, m.ask())
	eq(t, "status", m.Status(bg).ReadOnly, nil)
	eq(t, "a", m.mustGet("a"), "two")
	ok(t, m.put("b", "b"))
	m.flush()
}

func TestClassify(t *testing.T) {
	for _, c := range []struct {
		err  error
		want Action
	}{
		{nil, Answer},
		{fmt.Errorf("x: %w", nsdb.ErrDamaged), Rebuild},
		{fmt.Errorf("%w: %w", nsdb.ErrBadSegment, metalog.ErrDiverged), Stop},
		{metalog.ErrForked, Rebuild},
		{metalog.ErrNeedCheckpoint, Reload},
		{metalog.ErrGap, Stop},
		{metalog.ErrWriterReused, Reopen},
		{errDown, Retry},
		{nsdb.ErrNotExist, Answer},
	} {
		if got := Classify(c.err); got != c.want {
			t.Errorf("%v: %v, want %v", c.err, got, c.want)
		}
	}
}
