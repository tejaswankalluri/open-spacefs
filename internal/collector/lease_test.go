package collector

import (
	"bytes"
	"context"
	"errors"
	"maps"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/tejaswankalluri/open-spacefs/internal/metalog"
	"github.com/tejaswankalluri/open-spacefs/internal/pack"
	"github.com/tejaswankalluri/open-spacefs/internal/store"
)

func (w *world) storedRoot() *metalog.StoredRoot {
	w.t.Helper()
	return must[*metalog.StoredRoot](w.t)(metalog.LoadRoot(ctx, w.b, testSpace))
}

// TestClearOnlyTheSeenAlarm: a person clears an alarm, and the machine sleeps in that
// moment. The alarm that another one raises meanwhile is a new one, and stays.
func TestClearOnlyTheSeenAlarm(t *testing.T) {
	for _, updates := range []int{0, 25} { // with many, nobody can say what has landed
		w, m, _ := daily(t, 140, 3)
		w.setLease(metalog.Lease{Owner: alarmOwner, Epoch: 5, Expires: w.now().UnixMilli() + alarmFor})
		o := m.options(w.b)
		slept := false
		o.Store.Backend = &hooked{Backend: w.b, before: func(string) error {
			if !slept {
				slept = true
				w.setLease(metalog.Lease{Owner: metalog.NewID(), Epoch: 6, Expires: 1})
				for range updates {
					must[*metalog.StoredRoot](t)(metalog.UpdateRoot(ctx, w.b, testSpace, w.storedRoot(), func(*metalog.Root) error { return nil }))
				}
				w.setLease(metalog.Lease{Owner: alarmOwner, Epoch: 7, Expires: w.now().UnixMilli() + alarmFor})
			}
			return nil
		}}
		c := open(t, o)
		var alarm *AlarmError
		if err := c.ClearAlarm(ctx); !errors.As(err, &alarm) {
			t.Errorf("%d updates: %v", updates, err)
		}
		if _, ok := alarmIn(w.storedRoot().GC); !ok {
			t.Errorf("%d updates: the new alarm is gone", updates)
		}
		check(t, c.ClearAlarm(ctx)) // now it is known
	}
}

// rootOnly fails the test if anything but ROOT is read or written.
type rootOnly struct {
	store.Backend
	t *testing.T
}

func (r *rootOnly) ListAfter(_ context.Context, prefix, _ string, _ int) ([]store.ObjectInfo, error) {
	r.t.Errorf("a listing of %s", prefix)
	return nil, errWrite
}

func wantLease(t testing.TB, err error, until time.Time) {
	t.Helper()
	var e *LeaseError
	if !errors.As(err, &e) || !e.Until.Equal(until) {
		t.Fatalf("%v, want another's lease until %v", err, until)
	}
}

// TestLease goes through the life of a lease with two machines.
func TestLease(t *testing.T) {
	w := newWorld(t, 40, 2)
	w.machines[0].file("a", 1)
	w.write()
	a, b := open(t, w.machines[0].options(w.b)), open(t, w.machines[1].options(w.b))
	do := Order{Act: true}

	// Who only looks takes none.
	run(t, a, Order{})
	if l := w.storedRoot().GC; l != nil {
		t.Fatalf("lease %+v", l)
	}
	if _, err := a.Run(ctx, Order{TakeLease: true}); err == nil {
		t.Error("takes the lease although it may not act")
	}
	// Nor does one that does not get through a sweep.
	broken := w.machines[0].options(&onlyList{w.b})
	if _, err := open(t, broken).Run(ctx, do); !errors.Is(err, errWrite) {
		t.Fatal(err)
	}
	if l := w.storedRoot().GC; l != nil {
		t.Fatalf("lease %+v without a complete sweep", l)
	}

	a = open(t, w.machines[0].options(w.b))
	run(t, a, do)
	r := w.storedRoot()
	first := *r.GC
	end := time.UnixMilli(first.Expires)
	if d := end.Sub(r.At); first.Owner != a.known().Owner || first.Epoch != 1 || d > 7*24*time.Hour || d < 7*24*time.Hour-time.Minute {
		t.Fatalf("lease %+v, it is %v", first, r.At)
	}
	if s := a.Status().Lease; !s.Mine || !s.Until.Equal(end) {
		t.Errorf("status %+v", s)
	}

	// The other one does nothing, not even a sweep.
	o := w.machines[1].options(&rootOnly{w.b, t})
	c := open(t, o)
	_, err := c.Run(ctx, do)
	wantLease(t, err, end)
	if s := c.Status(); s.Lease.Mine || !s.Lease.Until.Equal(end) || s.Err != "" {
		t.Errorf("status %+v", s)
	}
	w.ahead += 6*time.Hour - time.Minute
	if c.Due() {
		t.Error("due after less than 6 hours")
	}
	if w.ahead += time.Minute; !c.Due() {
		t.Error("not due after 6 hours")
	}
	run(t, open(t, w.machines[1].options(w.b)), Order{}) // it may look

	// It is renewed when less than 4 days are left.
	w.ahead += end.Sub(w.now()) - 4*24*time.Hour - time.Minute
	run(t, a, do)
	if l := *w.storedRoot().GC; l != first {
		t.Errorf("renewed too early: %+v", l)
	}
	w.ahead += 2 * time.Minute
	run(t, a, do)
	if l := *w.storedRoot().GC; l.Owner != first.Owner || l.Epoch != 1 || l.Expires <= first.Expires {
		t.Errorf("not renewed: %+v", l)
	}

	// The other one takes over when it ends, and not before.
	end = time.UnixMilli(w.storedRoot().GC.Expires)
	b = open(t, w.machines[1].options(w.b))
	w.ahead += end.Sub(w.now()) - time.Minute
	_, err = b.Run(ctx, do)
	wantLease(t, err, end)
	early := w.machines[1].options(w.b)
	early.Clock = func() time.Time { return w.now().Add(10 * time.Minute) } // only the server's time counts
	_, err = open(t, early).Run(ctx, do)
	wantLease(t, err, end)
	w.ahead += time.Minute + time.Second
	run(t, b, do)
	if l := *w.storedRoot().GC; l.Owner != b.known().Owner || l.Epoch != 2 {
		t.Errorf("not taken over: %+v", l)
	}
	_, err = a.Run(ctx, do)
	wantLease(t, err, time.UnixMilli(w.storedRoot().GC.Expires))

	// A person can take it at once.
	run(t, a, Order{Act: true, TakeLease: true})
	if l := *w.storedRoot().GC; l.Owner != a.known().Owner || l.Epoch != 3 {
		t.Errorf("not taken: %+v", l)
	}

	// Without the right time nobody knows whether a lease has ended.
	x := w.machines[1].options(w.b)
	x.Clock = func() time.Time { return w.now().Add(30 * day) }
	if _, err := open(t, x).Run(ctx, do); !errors.Is(err, metalog.ErrClock) {
		t.Errorf("with a wrong clock: %v", err)
	}

	// Other builds keep it when they write a checkpoint.
	l := *w.storedRoot().GC
	w.machines[0].file("b", 1)
	w.write()
	if got := *w.storedRoot().GC; got != l {
		t.Errorf("after a checkpoint %+v, not %+v", got, l)
	}
}

// onlyList has no packs to list.
type onlyList struct{ store.Backend }

func (*onlyList) ListAfter(context.Context, string, string, int) ([]store.ObjectInfo, error) {
	return nil, errWrite
}

// TestLeaseRace: another machine is faster, between the look at ROOT and the change.
func TestLeaseRace(t *testing.T) {
	w := newWorld(t, 41, 2)
	w.machines[0].file("a", 1)
	w.write()
	b := open(t, w.machines[1].options(w.b))
	for _, take := range []bool{false, true} {
		n := 0
		o := w.machines[0].options(&hooked{Backend: w.b, before: func(string) error {
			if n++; n == 1 {
				run(t, b, Order{Act: true, TakeLease: true})
			}
			return nil
		}})
		a := open(t, o)
		_, err := a.Run(ctx, Order{Act: true, TakeLease: take})
		l := *w.storedRoot().GC
		if take { // it was asked to, whoever has it
			check(t, err)
			if l.Owner != a.known().Owner {
				t.Errorf("lease %+v", l)
			}
			continue
		}
		wantLease(t, err, time.UnixMilli(l.Expires))
		if l.Owner != b.known().Owner || n != 1 {
			t.Errorf("lease %+v after %d writes", l, n)
		}
	}
	// ROOT changes for another reason: it tries again.
	n := 0
	o := w.machines[0].options(&hooked{Backend: w.b, before: func(string) error {
		if n++; n < 3 {
			w.machines[0].file("x", 1)
			w.write()
		}
		return nil
	}})
	w.ahead += 8 * day
	a := open(t, o)
	run(t, a, Order{Act: true})
	if l := w.storedRoot().GC; l.Owner != a.known().Owner || n != 3 {
		t.Errorf("lease %+v after %d writes", l, n)
	}
}

// alarmed is a world in which the first machine has seen a dead pack in use.
func alarmed(t *testing.T, seed uint64) (*world, Options, metalog.Inode) {
	w := newWorld(t, seed, 3)
	m := w.machines[0]
	i, ids := m.file("holiday.jpg", 1)
	w.write()
	must[metalog.Result](t)(m.commit(&metalog.SetPackState{Pack: ids[0], State: metalog.PackRetiring}))
	o := m.options(w.b)
	o.State = nil // compaction would take the file out of the pack
	c := open(t, o)
	run(t, c, Order{Act: true})
	check(t, c.update(func(f *file) { f.Memory.Packs[ids[0]] = Entry{Dead, w.now().UnixMilli()} }))
	return w, o, i
}

func wantAlarm(t testing.TB, err error, packs int) time.Time {
	t.Helper()
	var e *AlarmError
	if !errors.As(err, &e) || len(e.Packs) != packs {
		t.Fatalf("%v, want an alarm with %d packs", err, packs)
	}
	return e.Since
}

// TestAlarmForAll: every machine obeys the alarm of one of them, until a person clears
// it on any machine (D4).
func TestAlarmForAll(t *testing.T) {
	for _, act := range []bool{true, false} {
		w, o, _ := alarmed(t, 42)
		var told []News
		o.News = func(n News) { told = append(told, n) }
		a := open(t, o)
		rep, err := a.Run(ctx, Order{Act: act})
		since := wantAlarm(t, err, 1)
		if rep.Plan == nil || !since.After(w.now().Add(-time.Minute)) || since.After(w.now()) {
			t.Errorf("since %v, it is %v", since, w.now())
		}
		if len(told) != 1 || told[0].Kind != AlarmRaised || !strings.Contains(told[0].Text, `"holiday.jpg"`) {
			t.Errorf("told %v", told)
		}
		if s := a.Status(); s.Alarm == nil || len(s.Alarm.Packs) != 1 || !s.Alarm.Since.Equal(since) || s.Err != "" {
			t.Errorf("status %+v", s)
		}

		// Others, for ever, also by command, and also with a build that knows no alarm.
		b := open(t, w.machines[1].options(&rootOnly{w.b, t}))
		for range 3 {
			for _, x := range []Order{{Act: true}, {Act: true, TakeLease: true}} {
				if _, err := b.Run(ctx, x); !wantAlarm(t, err, 0).Equal(since) {
					t.Error(err)
				}
			}
			if s := b.Status().Alarm; s == nil || !s.Since.Equal(since) {
				t.Errorf("status of the other one: %+v", s)
			}
			w.machines[2].file("new", 1) // like v0.1.0: it writes and makes checkpoints
			w.write()
			w.ahead += 3000 * day
		}
		// Who only looks still sees the sums.
		b = open(t, w.machines[1].options(w.b))
		rep, err = b.Run(ctx, Order{})
		if wantAlarm(t, err, 0); rep.Plan == nil {
			t.Error("no plan to look at")
		}
		_, err = open(t, o).Run(ctx, Order{Act: true})
		if wantAlarm(t, err, 1); len(told) != 1 {
			t.Errorf("told %d times", len(told))
		}

		// A person clears it on the second machine. The first one finds out.
		check(t, b.ClearAlarm(ctx))
		if b.Status().Alarm != nil {
			t.Error("still an alarm")
		}
		if n := b.Status().News; len(n) != 1 || n[0].Kind != AlarmRaised {
			t.Errorf("news of the other one: %v", n)
		}
		a = open(t, o)
		run(t, a, Order{Act: true}) // at once: who cleared it does not hold the lease
		if s := a.Status(); s.Alarm != nil || len(a.known().Memory.Alarm) != 0 {
			t.Errorf("status of the first one: %+v", s)
		}
		if l := w.storedRoot().GC; l.Owner != a.known().Owner {
			t.Errorf("lease %+v", l)
		}
	}
}

// TestAlarmIsNotLost: ROOT can't be changed at first, or changes all the time.
func TestAlarmIsNotLost(t *testing.T) {
	w, o, _ := alarmed(t, 43)
	down := true
	busy := 0
	o.Store.Backend = &hooked{Backend: w.b, before: func(key string) error {
		if down {
			return errWrite
		}
		if busy++; busy < 3 {
			w.machines[1].file("x", 1)
			w.write()
		}
		return nil
	}}
	a := open(t, o)
	if _, err := a.Run(ctx, Order{Act: true}); !errors.Is(err, errWrite) {
		t.Fatal(err)
	}
	if s := a.Status(); s.Alarm == nil || s.Err == "" {
		t.Errorf("status %+v", s)
	}
	if _, ok := alarmIn(w.storedRoot().GC); ok {
		t.Fatal("it is there")
	}
	down = false
	o.Generation = "two" // and the drive builds its namespace anew
	a = open(t, o)
	_, err := a.Run(ctx, Order{})
	wantAlarm(t, err, 1)
	if _, ok := alarmIn(w.storedRoot().GC); !ok || busy != 3 {
		t.Errorf("no alarm in ROOT after %d writes", busy)
	}

	// The clock of the server is not to be trusted. An alarm does not wait for that.
	w2, o, _ := alarmed(t, 44)
	c := open(t, o)
	c.o.Clock = func() time.Time { return w2.now().Add(time.Hour) }
	mem := c.known().Memory
	_, err = c.Run(ctx, Order{Act: true})
	if !errors.Is(err, metalog.ErrClock) {
		t.Errorf("no plan without the time, but %v", err)
	}
	check(t, c.update(func(f *file) { f.Memory.Alarm = append(f.Memory.Alarm, slices.Collect(maps.Keys(mem.Packs))...) }))
	_, err = c.Run(ctx, Order{Act: true})
	wantAlarm(t, err, len(c.known().Memory.Alarm))
}

// TestAlarmDuringLook: a machine that only looks sweeps once a day during an alarm, and
// an error of its sweep is not hidden by the alarm.
func TestAlarmDuringLook(t *testing.T) {
	w, o, _ := alarmed(t, 45)
	_, err := open(t, o).Run(ctx, Order{Act: true})
	wantAlarm(t, err, 1)
	b := open(t, w.machines[1].options(w.b))
	_, err = b.Run(ctx, Order{})
	wantAlarm(t, err, 0)
	if w.ahead += 23 * time.Hour; b.Due() {
		t.Error("due again on the same day")
	}
	if w.ahead += time.Hour; !b.Due() {
		t.Error("not due after a day")
	}
	b = open(t, w.machines[1].options(&onlyList{w.b}))
	if _, err = b.Run(ctx, Order{}); !errors.Is(err, errWrite) || b.Status().Err == "" || b.Status().Alarm == nil {
		t.Errorf("%v, status %+v", err, b.Status())
	}
}

// TestAlarmIsTold: whatever happens to the change of ROOT, a person hears of it, and
// once only.
func TestAlarmIsTold(t *testing.T) {
	for _, lands := range []bool{false, true} { // the answer of the change is lost
		w, o, _ := alarmed(t, 46)
		var told []News
		o.News = func(n News) { told = append(told, n) }
		x := o
		x.Store.Backend = &hooked{Backend: w.b, before: func(string) error {
			if _, up := alarmIn(w.storedRoot().GC); lands && !up {
				w.setLease(metalog.Lease{Owner: alarmOwner, Epoch: epoch(w.storedRoot().GC) + 1, Expires: w.now().UnixMilli() + alarmFor})
			}
			return errWrite
		}}
		for range 2 {
			_, _ = open(t, x).Run(ctx, Order{})
		}
		if len(told) != 1 || !strings.Contains(told[0].Text, "holiday.jpg") {
			t.Errorf("lands %v: told %v", lands, told)
		}
		_, err := open(t, o).Run(ctx, Order{Act: true})
		if wantAlarm(t, err, 1); len(told) != 1 {
			t.Errorf("lands %v: told %d times in the end", lands, len(told))
		}
	}
}

// TestSecondFinding: a machine that only looks finds another pack during an alarm. Who
// clears that one elsewhere knows nothing of it, so it becomes an alarm of its own.
func TestSecondFinding(t *testing.T) {
	w, o, _ := alarmed(t, 47)
	a := open(t, o)
	_, err := a.Run(ctx, Order{Act: true})
	wantAlarm(t, err, 1)
	m := w.machines[1]
	_, ids := m.file("second.jpg", 1)
	w.write()
	must[metalog.Result](t)(m.commit(&metalog.SetPackState{Pack: ids[0], State: metalog.PackRetiring}))
	b := open(t, m.options(w.b))
	_, err = b.Run(ctx, Order{})
	wantAlarm(t, err, 0)
	check(t, b.update(func(f *file) { f.Memory.Packs[ids[0]] = Entry{Dead, w.now().UnixMilli()} }))
	_, err = b.Run(ctx, Order{})
	wantAlarm(t, err, 0) // that of ROOT, as it was before the sweep
	if n := b.Status().News; len(n) != 2 || !strings.Contains(n[1].Text, "second.jpg") {
		t.Fatalf("news %v", n)
	}
	check(t, a.ClearAlarm(ctx))
	_, err = b.Run(ctx, Order{Act: true})
	wantAlarm(t, err, 1)
	if _, err = a.Run(ctx, Order{Act: true}); len(b.Status().News) != 2 {
		t.Error("told again")
	}
	wantAlarm(t, err, 0)
	check(t, a.ClearAlarm(ctx))
	run(t, b, Order{Act: true})
}

// TestOtherDrive: the drive is made again at the worst moment. Nothing is written to
// the new one.
func TestOtherDrive(t *testing.T) {
	w, o, _ := alarmed(t, 48)
	w.setLease(metalog.Lease{Owner: metalog.NewID(), Epoch: 5, Expires: 1})
	r := w.storedRoot().Root
	r.LogID = metalog.NewID()
	data := must[[]byte](t)(metalog.EncodeRoot(&r))
	check(t, w.b.Put(ctx, metalog.RootKey(testSpace), bytes.NewReader(data), int64(len(data))))
	c := open(t, o)
	log := c.known().Memory.LogID
	if err := c.raise(ctx, log, []pack.ID{{1}}, true); !errors.Is(err, metalog.ErrRootChanged) {
		t.Errorf("raise: %v", err)
	}
	if _, err := c.hold(ctx, log, false, false); !errors.Is(err, metalog.ErrRootChanged) {
		t.Errorf("hold: %v", err)
	}
	check(t, c.update(func(f *file) { f.Memory.Alarm = []pack.ID{{1}} }))
	check(t, c.checkAlarm(ctx, w.storedRoot())) // that alarm is of the old one
	if l := w.storedRoot().GC; l.Epoch != 5 {
		t.Errorf("lease %+v", l)
	}
}

// TestAlarmNotSaved: the disk is full when the alarm is found, and has room again when
// ROOT is changed. The next run tells it.
func TestAlarmNotSaved(t *testing.T) {
	w, o, _ := alarmed(t, 49)
	c := open(t, o)
	good := c.o.File
	c.o.planned = func(*Plan) { c.o.File = filepath.Join(good, "x") }
	c.o.Store.Backend = &hooked{Backend: w.b, before: func(string) error { c.o.File = good; return nil }}
	_, err := c.Run(ctx, Order{Act: true})
	if wantAlarm(t, err, 1); len(c.Status().News) != 0 {
		t.Fatal("this test needs news that were not saved")
	}
	c = open(t, o)
	_, _ = c.Run(ctx, Order{Act: true})
	if n := c.Status().News; len(n) != 1 || n[0].Kind != AlarmRaised {
		t.Errorf("news %v", n)
	}
}
