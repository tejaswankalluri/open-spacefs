package metalog

import (
	"context"
	"errors"
	"fmt"
	"io"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	"github.com/tejaswankalluri/open-spacefs/internal/store"
)

// calendar is the clock of a server that a test moves on.
type calendar struct{ testClock }

func newCalendar(b *store.Memory) *calendar {
	c := &calendar{}
	b.SetClock(func() time.Time { return c.now().wall })
	return c
}

func (c *calendar) pass(d time.Duration) { c.off.Add(int64(d)) }

// dates is a Backend that reports another time than its server does.
type dates struct {
	store.Backend
	// change gets the kind of request and the true time.
	change func(what string, at time.Time) time.Time
}

func (d *dates) with(ctx context.Context, what string, do func(context.Context)) {
	var at store.ServerTime
	do(store.WithServerTime(ctx, &at))
	store.ReportServerTime(ctx, d.change(what, at.Time()))
}

func (d *dates) GetWithInfo(ctx context.Context, key string, off, n int64) (rc io.ReadCloser, info store.ObjectInfo, err error) {
	what := "get"
	if key == RootKey(testSpace) {
		what = "root"
	}
	d.with(ctx, what, func(ctx context.Context) { rc, info, err = d.Backend.GetWithInfo(ctx, key, off, n) })
	return rc, info, err
}

func (d *dates) Stat(ctx context.Context, key string) (info store.ObjectInfo, err error) {
	d.with(ctx, "head", func(ctx context.Context) { info, err = d.Backend.Stat(ctx, key) })
	return info, err
}

func (d *dates) ListAfter(ctx context.Context, prefix, after string, limit int) (objs []store.ObjectInfo, err error) {
	d.with(ctx, "list", func(ctx context.Context) { objs, err = d.Backend.ListAfter(ctx, prefix, after, limit) })
	return objs, err
}

func (d *dates) PutIfAbsent(ctx context.Context, key string, body []byte) (etag string, err error) {
	d.with(ctx, "put", func(ctx context.Context) { etag, err = d.Backend.PutIfAbsent(ctx, key, body) })
	return etag, err
}

func (d *dates) PutIfMatch(ctx context.Context, key string, body []byte, old string) (etag string, err error) {
	d.with(ctx, "put", func(ctx context.Context) { etag, err = d.Backend.PutIfMatch(ctx, key, body, old) })
	return etag, err
}

func TestRootServerTime(t *testing.T) {
	now := time.Date(2026, 12, 25, 12, 0, 0, 0, time.UTC)
	for _, c := range []struct {
		name        string
		at, written time.Time
		local       time.Time
		ok          bool
	}{
		{"all agree", now, now.Add(-time.Hour), now.Add(time.Second), true},
		{"written this second", now, now.Add(900 * time.Millisecond), now, true},
		{"written unknown", now, time.Time{}, now, true},
		{"no date", time.Time{}, now, now, false},
		{"no date and no local clock", time.Time{}, time.Time{}, time.Time{}, false},
		{"local clock just within", now, now, now.Add(MaxClockError), true},
		{"local clock fast", now, now, now.Add(MaxClockError + time.Second), false},
		{"local clock slow", now, now, now.Add(-MaxClockError - time.Second), false},
		{"server from the future", now.Add(100 * 24 * time.Hour), now, now, false},
		{"server from the past", time.Unix(0, 0), now, now, false},
		{"before root was written", now, now.Add(5 * time.Minute), now, false},
	} {
		at, err := (&StoredRoot{At: c.at, Written: c.written}).ServerTime(c.local)
		if c.ok && (err != nil || !at.Equal(c.at)) || !c.ok && (!errors.Is(err, ErrClock) || !at.IsZero()) {
			t.Errorf("%s: %v, %v", c.name, at, err)
		}
	}
}

// oldestTrust is how long the builds before T6-D7 trust a ROOT. Some are in use.
const oldestTrust = time.Hour

// TestRootSettled: whoever deletes waits until no build in use can still have the
// ROOT of before. TestRemovalWait in the importer is the same for its own wait.
func TestRootSettled(t *testing.T) {
	if longest := max(oldestTrust, RootMaxAge); rootSettled < 2*longest {
		t.Errorf("deletes after %v, but a ROOT is trusted for up to %v", rootSettled, longest)
	}
}

func TestMayTruncate(t *testing.T) {
	now := time.Date(2026, 12, 25, 12, 0, 0, 0, time.UTC)
	ago := func(d time.Duration) time.Time { return now.Add(-d) }
	log := NewID()
	root := func(floorAt, written, at time.Time) *StoredRoot {
		return &StoredRoot{Root: Root{LogID: log, LogFloor: 5, LogFloorAt: floorAt.UnixMilli()}, Written: written, At: at}
	}
	old := ago(TruncateGrace)
	other := func(change func(*StoredRoot)) *StoredRoot { r := root(old, old, old); change(r); return r }
	for _, c := range []struct {
		name    string
		r       *StoredRoot
		earlier *StoredRoot
		local   time.Time
		want    error
	}{
		{"both waits are over", root(old, ago(rootSettled), now), nil, now, nil},
		{"floor too new", root(ago(TruncateGrace-time.Second), ago(5*time.Hour), now), nil, now, ErrTooEarly},
		// The update that raised it was under way for days.
		{"root too new", root(old, ago(rootSettled-time.Second), now), nil, now, ErrTooEarly},
		{"root was seen before", root(old, now, now), root(old, ago(rootSettled), ago(time.Hour)), now, nil},
		{"seen before, but not for long", root(old, now, now), root(old, ago(time.Hour), now), now, ErrTooEarly},
		{"another floor was seen", root(old, now, now), other(func(r *StoredRoot) { r.LogFloor = 4 }), now, ErrTooEarly},
		{"another log was seen", root(old, now, now), other(func(r *StoredRoot) { r.LogID = NewID() }), now, ErrTooEarly},
		{"seen at an unknown time", root(old, now, now), other(func(r *StoredRoot) { r.Written = time.Time{} }), now, ErrTooEarly},
		{"earlier is newer", root(old, ago(3*time.Hour), now), root(old, now, now), now, nil},
		{"written unknown", root(old, time.Time{}, now), nil, now, ErrClock},
		{"written unknown, but seen before", root(old, time.Time{}, now), root(old, ago(3*time.Hour), now), now, nil},
		{"no date", root(old, old, time.Time{}), nil, now, ErrClock},
		{"server ahead", root(ago(time.Hour), ago(time.Hour), now.Add(100*time.Hour)), nil, now, ErrClock},
		{"local clock ahead", root(ago(time.Hour), ago(time.Hour), now), nil, now.Add(100 * time.Hour), ErrClock},
		{"local clock stood still", root(old, old, now), nil, ago(time.Hour), ErrClock},
		{"floor from the future", root(now.Add(time.Hour), old, now), nil, now, ErrTooEarly},
	} {
		if err := c.r.MayTruncate(c.earlier, c.local); !errors.Is(err, c.want) {
			t.Errorf("%s: %v, want %v", c.name, err, c.want)
		}
	}
}

// TestLateFloor: the machine that raises the floor stops for days with the update
// on its way. LogFloorAt is old when anybody can first see it.
func TestLateFloor(t *testing.T) {
	ctx := t.Context()
	b := newSpace(t)
	days := newCalendar(b)
	m := newMachine(t, b, "A")
	for i := range 6 {
		m.do(newFile(RootIno, fmt.Sprint(i), "x"))
	}
	f := &faulty{Backend: b}
	f.onPut(func(string, []byte) error { days.pass(3 * 24 * time.Hour); return nil })
	truncate(t, f, m.st, 5, false)

	load := func() *StoredRoot { return must[*StoredRoot](t)(LoadRoot(ctx, b, testSpace)) }
	may := func(r, earlier *StoredRoot) error { return r.MayTruncate(earlier, days.now().wall) }
	seen := load()
	wantErr(t, may(seen, nil), ErrTooEarly)
	days.pass(time.Hour)
	// Somebody takes the lease, which hides since when the floor is there.
	leased := must[*StoredRoot](t)(UpdateRoot(ctx, b, testSpace, load(), func(r *Root) error {
		r.GC = &Lease{Owner: NewID(), Epoch: 1}
		return nil
	}))
	days.pass(time.Hour + time.Second)
	wantErr(t, may(load(), nil), ErrTooEarly)
	wantErr(t, may(load(), leased), ErrTooEarly)
	check(t, may(load(), seen))
	days.pass(time.Hour)
	check(t, may(load(), nil))
}

// TestFrozenClock: no clock of the machine notices that it was paused for days,
// and meanwhile the log was truncated. The server's time shows it.
func TestFrozenClock(t *testing.T) {
	type world struct {
		f            *faulty
		m, awake     *machine
		pauseAndTrim func()
	}
	setup := func(t *testing.T, change func(string, time.Time) time.Time) *world {
		b := newSpace(t)
		days := newCalendar(b)
		w := &world{f: &faulty{Backend: b}, awake: newMachine(t, b, "awake")}
		still := now()
		w.m = newMachine(t, &dates{w.f, change}, "paused", func(l *Log) { l.clock = func() stamp { return still } })
		w.m.do(newFile(RootIno, "f", "x"))
		w.m.sync()
		w.awake.sync()
		for i := range 5 {
			w.awake.do(newFile(RootIno, fmt.Sprint("a", i), "x"))
		}
		w.pauseAndTrim = func() {
			days.pass(time.Hour)
			truncate(t, b, w.awake.st, 5, true)
			days.pass(72 * time.Hour)
		}
		return w
	}
	truth := func(_ string, at time.Time) time.Time { return at }
	refused := func(t *testing.T, w *world, err error) {
		t.Helper()
		wantErr(t, err, ErrNeedCheckpoint)
		if p := w.m.pos(); p.Seq != 1 {
			t.Errorf("moved on to %d", p.Seq)
		}
	}
	t.Run("PUT", func(t *testing.T) {
		w := setup(t, truth)
		w.pauseAndTrim()
		_, err := w.m.try(newFile(RootIno, "g", "x"))
		refused(t, w, err)
		wantErr(t, err, ErrOutcomeUnknown) // it did succeed, at the place of a deleted one
	})
	t.Run("PUT with a lost answer", func(t *testing.T) {
		w := setup(t, truth)
		w.pauseAndTrim()
		w.f.lostAfter = 100
		w.f.onPut(func(string, []byte) error {
			if w.f.puts.Load() == 3 {
				w.f.lostAfter = 0
			}
			return nil
		})
		_, err := w.m.try(newFile(RootIno, "g", "x"))
		refused(t, w, err)
		wantErr(t, err, ErrOutcomeUnknown)
	})
	t.Run("HasNew", func(t *testing.T) {
		w := setup(t, truth)
		w.pauseAndTrim()
		_, err := w.m.l.HasNew(t.Context())
		refused(t, w, err)
	})
	t.Run("CatchUp", func(t *testing.T) {
		w := setup(t, truth)
		w.pauseAndTrim()
		refused(t, w, w.m.l.CatchUp(t.Context()))
	})
	t.Run("a refusal", func(t *testing.T) { // must not rest on an old state
		w := setup(t, truth)
		w.pauseAndTrim()
		_, err := w.m.try(&Rename{Ino: 12345, Parent: RootIno, Name: "x"})
		refused(t, w, err)
	})
	t.Run("paused with the PUT on its way", func(t *testing.T) {
		w := setup(t, truth)
		w.f.onPut(func(string, []byte) error { w.pauseAndTrim(); w.f.onPut(nil); return nil })
		_, err := w.m.try(newFile(RootIno, "g", "x"))
		refused(t, w, err)
	})
	t.Run("time goes back", func(t *testing.T) { // wrong, but a reason to look
		w := setup(t, func(what string, at time.Time) time.Time { return shift(at, what == "put", -100*time.Hour) })
		w.pauseAndTrim()
		_, err := w.m.try(newFile(RootIno, "g", "x"))
		refused(t, w, err)
	})
	without := func(what string) func(string, time.Time) time.Time {
		return func(kind string, at time.Time) time.Time {
			if kind == what {
				return time.Time{}
			}
			return at
		}
	}
	t.Run("no date for put", func(t *testing.T) { // but for the look at the next one
		w := setup(t, without("put"))
		w.pauseAndTrim()
		_, err := w.m.try(newFile(RootIno, "g", "x"))
		refused(t, w, err)
		wantErr(t, err, ErrOutcomeUnknown)
	})
	// Without the server's time only the local clocks are left. This is the case
	// that the package doc admits.
	t.Run("no date for root", func(t *testing.T) {
		w := setup(t, without("root"))
		w.pauseAndTrim()
		_, err := w.m.try(newFile(RootIno, "g", "x"))
		check(t, err)
	})
}

// TestAbsurdDates: a server whose time makes no sense costs a few requests, but
// commits and reads go on.
func TestAbsurdDates(t *testing.T) {
	var n atomic.Int64
	for name, change := range map[string]func(string, time.Time) time.Time{
		"PUT in the future":  func(what string, at time.Time) time.Time { return shift(at, what == "put", 1e5*time.Hour) },
		"ROOT in the future": func(what string, at time.Time) time.Time { return shift(at, what == "root", 1e5*time.Hour) },
		"ROOT in the past":   func(what string, at time.Time) time.Time { return shift(at, what == "root", -1e5*time.Hour) },
		"reads in the past":  func(what string, at time.Time) time.Time { return shift(at, what != "root", -1e5*time.Hour) },
		"jumping": func(_ string, at time.Time) time.Time {
			return at.Add(time.Duration(n.Add(1)%7-3) * 2 * time.Hour)
		},
		"none": func(string, time.Time) time.Time { return time.Time{} },
	} {
		t.Run(name, func(t *testing.T) {
			f := &faulty{Backend: newSpace(t)}
			other := newMachine(t, f.Backend, "B")
			m := newMachine(t, &dates{f, change}, "A")
			var want []string
			for i := range 10 {
				other.sync()
				other.do(newFile(RootIno, fmt.Sprint("b", i), "x"))
				if isNew, err := m.l.HasNew(t.Context()); !isNew || err != nil {
					t.Fatalf("HasNew: %v, %v", isNew, err)
				}
				m.sync()
				f.gets.Store(0)
				m.do(newFile(RootIno, fmt.Sprint("a", i), "x"))
				if g := f.gets.Load(); g > 2 { // one of them for ROOT
					t.Errorf("a commit cost %d GETs", g)
				}
				want = append(want, fmt.Sprintf("a%d=x", i), fmt.Sprintf("b%d=x", i))
			}
			slices.Sort(want)
			wantTree(t, m.st, want...)
		})
	}
}

func shift(at time.Time, on bool, by time.Duration) time.Time {
	if on {
		return at.Add(by)
	}
	return at
}
