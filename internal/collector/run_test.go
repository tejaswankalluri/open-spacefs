package collector

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/tejaswankalluri/open-spacefs/internal/checkpoint"
	"github.com/tejaswankalluri/open-spacefs/internal/metalog"
	"github.com/tejaswankalluri/open-spacefs/internal/store"
)

// options are for a Collector on this machine that works with b.
func (m *machine) options(b store.Backend) Options {
	return Options{
		Store: checkpoint.Store{Backend: b, Space: testSpace}, Log: m.log, File: m.path(), Generation: fmt.Sprint("n", m.state), Rules: m.w.rules, clock: m.w.now,
		Checkpoint: func(ctx context.Context) error {
			_, _, err := checkpoint.Write(ctx, checkpoint.Store{Backend: b, Space: testSpace}, checkpoint.WriteOptions{})
			if errors.Is(err, checkpoint.ErrNothingNew) || errors.Is(err, checkpoint.ErrSuperseded) {
				return nil
			}
			return err
		},
	}
}

// memDir is a folder in memory if there is such a thing. The random worlds write the file
// of a Collector many thousand times, which no disk needs to see.
func memDir(t testing.TB) string {
	dir, err := os.MkdirTemp("/dev/shm", "collector")
	if err != nil {
		return t.TempDir()
	}
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	return dir
}

func (m *machine) path() string {
	if m.dir == "" {
		m.dir = memDir(m.w.t)
	}
	return filepath.Join(m.dir, "collector.json")
}

func open(t testing.TB, o Options) *Collector {
	t.Helper()
	return must[*Collector](t)(Open(o))
}

func run(t testing.TB, c *Collector, o Order) *Report {
	t.Helper()
	return must[*Report](t)(c.Run(ctx, o))
}

// TestLook: a Collector that may not act writes nothing to the bucket, but its waits
// go on, also after a restart.
func TestLook(t *testing.T) {
	w := newWorld(t, 30, 1)
	m := w.machines[0]
	i, ids := m.file("a", 1)
	m.remove(i)
	w.write()
	o := m.options(&reader{w: w}) // fails the test at a write
	c := open(t, o)
	if !c.Due() || !c.Status().Last.Time.IsZero() {
		t.Error("a new one is not due, or knows something")
	}
	rep := run(t, c, Order{})
	expect(t, "first", rep.Plan.of(ids[0]), Unused, Keep)
	if c.Due() {
		t.Error("due again at once")
	}
	s := c.Status()
	if s.Last.Waiting < i.Content.Size || s.Last.Limit != 8e9 || s.Last.Sums[Unused].Packs != 1 || s.Err != "" {
		t.Errorf("%+v", s)
	}
	w.ahead += 24*time.Hour - time.Minute
	if c.Due() {
		t.Error("due after less than a day")
	}
	w.ahead += time.Minute
	if !c.Due() {
		t.Error("not due after a day")
	}
	c = open(t, o)
	if got := c.Status(); got.Last.Waiting != s.Last.Waiting || !got.Last.Time.Equal(s.Last.Time) {
		t.Errorf("after a restart %+v, not %+v", got, s)
	}
	expect(t, "second", run(t, c, Order{}).Plan.of(ids[0]), Unused, Retire)

	// A dry run by somebody else has the same waits.
	cfg := w.config()
	cfg.Local = nil
	p, _, err := Sweep(ctx, cfg, must[*Memory](t)(Load(o.File, testSpace)))
	check(t, err)
	expect(t, "dry run", p.of(ids[0]), Unused, Retire)

	// The clock of the machine goes back by a week.
	o.clock = func() time.Time { return w.now().Add(-7 * day) }
	if !open(t, o).Due() {
		t.Error("not due although the clock was set back")
	}
}

// TestGeneration: the waits belong to one local namespace, all else to the machine.
func TestGeneration(t *testing.T) {
	w := newWorld(t, 31, 1)
	m := w.machines[0]
	i, ids := m.file("a", 1)
	m.remove(i)
	w.write()
	o := m.options(&reader{w: w})
	c := open(t, o)
	run(t, c, Order{})
	check(t, c.tell(LogEndLost, "news", func(*file) {}))
	owner := c.known().Owner
	w.ahead += 2 * day
	o.Generation = "two"
	c = open(t, o)
	expect(t, "of another namespace", run(t, c, Order{}).Plan.of(ids[0]), Unused, Keep)
	if f := c.known(); f.Owner != owner || len(f.News) != 1 {
		t.Errorf("the machine has forgotten who it is, or the news: %+v", f)
	}
	w.ahead += 2 * day
	c = open(t, o)
	expect(t, "the same again", run(t, c, Order{}).Plan.of(ids[0]), Unused, Retire)

	check(t, c.Acknowledge())
	if len(c.Status().News) != 0 || len(open(t, o).Status().News) != 0 {
		t.Error("the news are still there")
	}
	for _, bad := range []func(*Options){
		func(o *Options) { o.Generation = "" }, func(o *Options) { o.Log = nil }, func(o *Options) { o.File = "" },
		func(o *Options) { o.Checkpoint = nil }, func(o *Options) { o.Rules.Wait = time.Hour },
	} {
		x := o
		if bad(&x); true {
			if _, err := Open(x); err == nil {
				t.Errorf("%+v is accepted", x)
			}
		}
	}
}

// TestLostEndIsTold: the end of the log is lost after a sweep has seen a pack
// retiring in it. A person is told once, and all waits begin again (D1).
func TestLostEndIsTold(t *testing.T) {
	w := newWorld(t, 32, 1)
	m := w.machines[0]
	i, ids := m.file("a", 1)
	m.file("keep", 1)
	m.remove(i)
	w.write()
	seq := uint64(len(w.h.segs))
	must[metalog.Result](t)(m.commit(&metalog.SetPackState{Pack: ids[0], State: metalog.PackRetiring}))
	o := m.options(&reader{w: w})
	var told []News
	o.News = func(n News) { told = append(told, n) }
	c := open(t, o)
	expect(t, "retired", run(t, c, Order{}).Plan.of(ids[0]), Dead, Keep)
	w.ahead += 3 * day

	// A listing without the end is not enough.
	x := o
	x.Store.Backend = &shortLog{reader: &reader{w: w}, n: 1}
	c = open(t, x)
	if run(t, c, Order{}); len(told) != 0 || c.known().Memory.Packs[ids[0]].Reason != Dead {
		t.Errorf("one wrong listing: %v", told)
	}

	check(t, w.b.Delete(ctx, metalog.SegmentKey(testSpace, seq+1)))
	w.h = newHistory()
	m.open() // the drive makes its state again, but the generation got lost
	o.Log = m.log
	c = open(t, o)
	rep := run(t, c, Order{})
	expect(t, "live again", rep.Plan.of(ids[0]), Unused, Keep)
	if len(told) != 1 || told[0].Kind != LogEndLost || !strings.Contains(told[0].Text, "last changes") {
		t.Errorf("told %v", told)
	}
	c = open(t, o)
	if n := c.Status().News; len(n) != 1 || n[0].Text != told[0].Text {
		t.Errorf("news after a restart: %v", n)
	}
	w.ahead += 2 * day
	expect(t, "goes on", run(t, c, Order{}).Plan.of(ids[0]), Unused, Retire)
	if len(told) != 1 {
		t.Error("told again")
	}

	// If the news can't be saved, the memory is not emptied either.
	mem := c.known().Memory
	mem.Packs[ids[0]] = Entry{Dead, 1}
	c.o.File = filepath.Join(m.dir, "missing", "x")
	if _, err := c.Run(ctx, Order{}); err == nil {
		t.Error("no error although nothing can be saved")
	}
	if len(told) != 1 {
		t.Error("told although it was not saved")
	}
}

// shortLog leaves the end of the log out, n times.
type shortLog struct {
	*reader
	n int
}

func (s *shortLog) ListAfter(ctx context.Context, prefix, after string, limit int) ([]store.ObjectInfo, error) {
	if prefix == metalog.LogPrefix(testSpace) && s.n > 0 {
		return nil, nil
	}
	return s.reader.ListAfter(ctx, prefix, after, limit)
}

func (s *shortLog) Stat(ctx context.Context, key string) (store.ObjectInfo, error) {
	if strings.HasPrefix(key, metalog.LogPrefix(testSpace)) && s.n > 0 {
		s.n--
		return store.ObjectInfo{}, store.ErrNotFound
	}
	return s.reader.Stat(ctx, key)
}

// TestRunFails: after an error the waits stay, and the next try comes later and later.
func TestRunFails(t *testing.T) {
	w := newWorld(t, 33, 1)
	m := w.machines[0]
	_, ids := m.file("a", 1)
	w.write()
	o := m.options(&reader{w: w})
	c := open(t, o)
	run(t, c, Order{})
	at := c.Status().Last.Time
	x := o
	x.Store.Backend = &brokenList{&reader{w: w}}
	c = open(t, x)
	for _, wait := range []time.Duration{1, 2, 4, 8, 16, 24, 24} {
		if rep, err := c.Run(ctx, Order{}); !errors.Is(err, errWrite) || rep == nil {
			t.Fatalf("%v, %v", rep, err)
		}
		if s := c.Status(); s.Err == "" || !s.Last.Time.Equal(at) {
			t.Errorf("status %+v", s)
		}
		w.ahead += wait*time.Hour - time.Minute
		if c.Due() {
			t.Errorf("due before %d hours", wait)
		}
		if w.ahead += time.Minute; !c.Due() {
			t.Errorf("not due after %d hours", wait)
		}
	}
	c = open(t, o)
	expect(t, "well again", run(t, c, Order{}).Plan.of(ids[0]), Used, Keep)
	if s := c.Status(); s.Err != "" || c.known().Fails != 0 {
		t.Errorf("status %+v", s)
	}

	done, cancel := context.WithCancel(ctx)
	cancel()
	if rep, err := c.Run(done, Order{}); !errors.Is(err, context.Canceled) || rep == nil || c.Status().Err != "" {
		t.Errorf("interrupted: %v, %v", err, c.Status())
	}

	// A new checkpoint during the sweep: it begins again by itself.
	w.after2(&o, 3, func() { m.file("b", 1); w.write() }) // the first look is for the lease
	expect(t, "after another checkpoint", run(t, open(t, o), Order{}).Plan.of(ids[0]), Used, Keep)

	check(t, os.WriteFile(o.File, []byte("x"), 0o600))
	c = open(t, o)
	if c.Status().Err != "" || c.known().Memory != nil || c.known().Owner.IsZero() {
		t.Error("a damaged file")
	}
}

// after2 is after for Options, at the nth look at ROOT.
func (w *world) after2(o *Options, nth int, do func()) {
	cfg := w.config()
	w.after(&cfg, metalog.RootKey(testSpace), nth, do)
	o.Store.Backend = cfg.Store.Backend
}
