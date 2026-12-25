package collector

import (
	"bytes"
	"context"
	"errors"
	"io"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/tejaswankalluri/open-spacefs/internal/checkpoint"
	"github.com/tejaswankalluri/open-spacefs/internal/metalog"
	"github.com/tejaswankalluri/open-spacefs/internal/pack"
	"github.com/tejaswankalluri/open-spacefs/internal/store"
)

// first returns the number of the first segment that is there.
func (w *world) first() uint64 {
	w.t.Helper()
	for seq := uint64(1); ; seq++ {
		if _, err := w.b.Stat(ctx, metalog.SegmentKey(testSpace, seq)); err == nil {
			return seq
		} else if !store.IsNotFound(err) || seq > 10_000 {
			w.t.Fatal(err)
		}
	}
}

// daily is a world in which m saves something each day, and the first segment of each
// of these days.
func daily(t *testing.T, seed uint64, days int) (w *world, m *machine, began []uint64) {
	w = newWorld(t, seed, 2)
	m = w.machines[0]
	for range days {
		w.h.catchUp(t, w.b, w.now())
		began = append(began, uint64(len(w.h.segs))+1)
		m.file("a", 1)
		w.write()
		w.ahead += day
	}
	return w, m, began
}

// wellRead fails if a new machine can't read the drive, or knows something else.
func (w *world) wellRead() {
	w.t.Helper()
	root := w.storedRoot()
	check(w.t, must[*checkpoint.Reader](w.t)(checkpoint.OpenReader(ctx, w.store(), root, 0)).Verify(ctx))
	w.h.catchUp(w.t, w.b, w.now())
	for seq := root.LogFloor; seq <= uint64(len(w.h.segs)); seq++ {
		must[store.ObjectInfo](w.t)(w.b.Stat(ctx, metalog.SegmentKey(testSpace, seq)))
	}
}

// TestSegmentsWait: a segment goes when it is as old as a dead pack has to be, and soon
// after that. The present one of the checkpoint stays.
func TestSegmentsWait(t *testing.T) {
	for _, tt := range []struct {
		name  string
		rules Rules
		order Order
		wait  time.Duration
	}{
		{"normal", Rules{}, Order{Act: true}, 14 * day},
		{"too full", Rules{Full: 1}, Order{Act: true}, 7 * day},
		{"at once", Rules{}, Order{Act: true, AtOnce: true}, 48 * time.Hour},
		{"only looks", Rules{}, Order{}, 1000 * day},
	} {
		t.Run(tt.name, func(t *testing.T) {
			w, m, _ := daily(t, 110, 5)
			w.rules = tt.rules
			o := m.options(w.b)
			freed, segments := int64(0), 0
			for n := range 40 {
				m.file("b", 1)
				w.write()
				seen := w.first()
				last := must[store.ObjectInfo](t)(w.b.Stat(ctx, metalog.SegmentKey(testSpace, seen)))
				rep := run(t, open(t, o), tt.order)
				freed, segments = freed+rep.Freed, segments+rep.Segments
				if rep.Segments > 0 && w.storedRoot().LogFloor <= w.first() {
					t.Errorf("day %d: the floor was not raised after the deletion", n)
				}
				if w.wellRead(); w.first() != seen {
					if age := w.now().Sub(last.ModTime); age < tt.wait {
						t.Fatalf("day %d: a segment was deleted after %v", n, age)
					}
				}
				now := must[store.ObjectInfo](t)(w.b.Stat(ctx, metalog.SegmentKey(testSpace, w.first())))
				if age := w.now().Sub(now.ModTime); n > 20 && age > tt.wait+4*day {
					t.Fatalf("day %d: there is one that is %v old", n, age)
				}
				w.ahead += day + time.Minute
			}
			if (segments > 0) != tt.order.Act || (freed > 0) != tt.order.Act || open(t, o).Status().Freed != freed {
				t.Errorf("%d segments, %d bytes; status %d", segments, freed, open(t, o).Status().Freed)
			}
		})
	}
}

// TestFloorIsRemembered: ROOT changes every hour, and the program starts anew each day.
func TestFloorIsRemembered(t *testing.T) {
	w, m, _ := daily(t, 111, 20)
	o := m.options(w.b)
	for n := range 24 * 5 {
		must[*metalog.StoredRoot](t)(metalog.UpdateRoot(ctx, w.b, testSpace, w.storedRoot(), func(*metalog.Root) error { return nil }))
		if n%24 == 0 {
			run(t, open(t, o), Order{Act: true})
		}
		w.ahead += time.Hour
	}
	if w.first() == 1 {
		t.Error("nothing was deleted")
	}
}

// TestFloorLandedLate: the machine that has raised the floor slept for days in the middle
// of that. The others have only known it for an hour, whatever ROOT says.
func TestFloorLandedLate(t *testing.T) {
	w, m, _ := daily(t, 116, 5)
	o := m.options(w.b)
	root := w.storedRoot()
	sleepy := &hooked{Backend: w.b, before: func(string) error { w.ahead += 3 * day; return nil }}
	must[*metalog.StoredRoot](t)(metalog.UpdateRoot(ctx, sleepy, testSpace, root, func(r *metalog.Root) error {
		r.LogFloor, r.LogFloorAt = r.Checkpoint.Seq, root.At.UnixMilli()
		return nil
	}))
	for n := range 4 {
		run(t, open(t, o), Order{Act: true})
		if deleted := w.first() > 1; deleted != (n > 1) {
			t.Errorf("after %d hours: deleted %v", n, deleted)
		}
		w.ahead += time.Hour + time.Minute
	}
}

// TestSleepsWhileTruncating: the machine sleeps before any request of a run. Its clock is
// right after that, so no error may say something else.
func TestSleepsWhileTruncating(t *testing.T) {
	slept := false
	for at := 0; at == 0 || slept; at++ {
		w, _, o := raised(t, 117)
		slept = false
		b := &actor{reader: &reader{w: w, at: at, do: func() { slept = true; w.ahead += 3 * day }}}
		o.Store.Backend = b
		if _, err := open(t, o).Run(ctx, Order{Act: true}); errors.Is(err, metalog.ErrClock) {
			t.Errorf("at %d: %v", at, err)
		}
		w.wellRead()
	}
}

// TestSleepsWhileOthersWork: the machine sleeps before any request of a run that has all
// kinds of steps to do. Another one takes over, makes checkpoints and deletes what is old.
// The space is healthy, and no error may sound like damage.
func TestSleepsWhileOthersWork(t *testing.T) {
	slept := false
	for at := 0; at == 0 || slept; at++ {
		w, m, _ := daily(t, 142, 14)
		lost := w.lost(pack.KindData)
		o := m.options(w.b)
		run(t, open(t, o), Order{Act: true})
		w.seeFloor()
		for range 7 {
			w.ahead += 2*day + time.Minute
			i, _ := m.file("removed", 1)
			m.remove(i)
			w.write()
		}
		slept = false
		o.Store.Backend = &actor{reader: &reader{w: w, at: at, do: func() {
			slept = true
			other := w.machines[1]
			other.catchUp()
			for range 6 {
				w.ahead += day + time.Minute
				other.file("b", 1)
				w.write()
				run(t, open(t, other.options(w.b)), Order{Act: true, TakeLease: true})
			}
		}}}
		o.Checkpoint = func(context.Context) error { return nil }
		_, err := open(t, o).Run(ctx, Order{Act: true})
		if errors.Is(err, checkpoint.ErrGone) || err != nil && !isTurnedAway(err) && !errors.Is(err, metalog.ErrRootChanged) && !errors.Is(err, metalog.ErrNeedCheckpoint) {
			t.Errorf("at %d: %v", at, err)
		}
		if !slept && w.state(lost) != metalog.PackBarred {
			t.Error("this test needs a pack to bar")
		}
		w.wellRead()
	}
}

// TestFloorLandsLate: the machine sleeps for three days right before it sends the new log
// floor. The 48 hours are over then, but others have to hear of it first, for two hours.
func TestFloorLandsLate(t *testing.T) {
	w, m, _ := daily(t, 143, 16)
	o := m.options(w.b)
	o.Store.Backend = &hooked{Backend: w.b, before: func(key string) error {
		if key == metalog.RootKey(testSpace) && w.storedRoot().GC != nil { // it has the lease
			w.ahead += 3 * day
		}
		return nil
	}}
	run(t, open(t, o), Order{Act: true})
	w.seeFloor()
	root, first := w.storedRoot(), w.first()
	if at := time.UnixMilli(root.LogFloorAt); root.LogFloor <= first || w.now().Sub(at) < 3*day {
		t.Fatalf("this tests nothing: floor %d, raised at %v", root.LogFloor, at)
	}
	o.Store.Backend = &actor{reader: &reader{w: w}}
	w.ahead += 110 * time.Minute
	run(t, open(t, o), Order{Act: true})
	if got := w.first(); got != first {
		t.Errorf("segments are gone up to %d", got)
	}
	w.ahead += 12 * time.Minute
	run(t, open(t, o), Order{Act: true})
	if got := w.first(); got != root.LogFloor {
		t.Errorf("the first segment is %d, not %d", got, root.LogFloor)
	}
	w.wellRead()
}

// TestManyRootsWhileAsleep: the machine sleeps before it changes ROOT, and others change it
// so often that ROOT does not say any more whether that change was among them.
func TestManyRootsWhileAsleep(t *testing.T) {
	puts := 0
	for at := 1; at <= max(puts, 1); at++ {
		w, m, _ := daily(t, 119, 16)
		o := m.options(w.b)
		puts = 0
		o.Store.Backend = &hooked{Backend: w.b, before: func(key string) error {
			if key != metalog.RootKey(testSpace) {
				return nil
			}
			if puts++; puts == at {
				for range 25 {
					must[*metalog.StoredRoot](t)(metalog.UpdateRoot(ctx, w.b, testSpace, w.storedRoot(), func(*metalog.Root) error { return nil }))
				}
			}
			return nil
		}}
		run(t, open(t, o), Order{Act: true})
		if root := w.storedRoot(); root.GC == nil || root.LogFloor == 1 {
			t.Errorf("at %d: %+v", at, root.Root)
		}
	}
	if puts < 2 {
		t.Errorf("only %d changes of ROOT", puts)
	}
}

// ready to delete segments: the floor was raised two days ago.
func raised(t *testing.T, seed uint64) (w *world, m *machine, o Options) {
	w, m, _ = daily(t, seed, 16)
	o = m.options(w.b)
	run(t, open(t, o), Order{Act: true})
	if w.storedRoot().LogFloor < 6 {
		t.Fatalf("the floor is %d", w.storedRoot().LogFloor)
	}
	w.seeFloor()
	w.ahead += 2*day + time.Minute
	return w, m, o
}

// TestTruncateStops: an alarm, the lease of another machine and a new drive with the
// same name stop the deletion at the next look at ROOT.
func TestTruncateStops(t *testing.T) {
	for name, do := range map[string]func(w *world){
		"alarm": func(w *world) {
			w.setLease(metalog.Lease{Owner: alarmOwner, Epoch: 9, Expires: w.now().UnixMilli() + alarmFor})
		},
		"lease": func(w *world) {
			w.setLease(metalog.Lease{Owner: metalog.NewID(), Epoch: 9, Expires: w.now().Add(day).UnixMilli()})
		},
		"no lease": func(w *world) { w.setLease(metalog.Lease{Owner: metalog.NewID(), Epoch: 9, Expires: 1}) },
		"new drive": func(w *world) {
			check(w.t, w.b.Delete(ctx, metalog.RootKey(testSpace)))
			must[*metalog.StoredRoot](w.t)(metalog.CreateRoot(ctx, w.b, testSpace))
		},
	} {
		for _, at := range []int{1, 3} { // the DELETE before which it happens
			w, _, o := raised(t, 112)
			b, n := &deletes{Backend: w.b}, 0
			b.do = func(int) error {
				if !strings.HasPrefix(b.key, metalog.LogPrefix(testSpace)) {
					return nil
				}
				if n++; n == at {
					do(w)
					w.ahead += permitFor + time.Second
				}
				return nil
			}
			o.Store.Backend = b
			rep, err := open(t, o).Run(ctx, Order{Act: true})
			if err == nil || rep.Segments != at || n != at {
				t.Errorf("%s at %d: %d deleted with %d requests, %v", name, at, rep.Segments, n, err)
			}
		}
	}

	// It happens before the floor is raised.
	w, m, _ := daily(t, 113, 20)
	o := m.options(w.b)
	o.Store.Backend = &onPages{Backend: w.b, do: func() {
		if w.storedRoot().GC != nil { // it takes the lease after the sweep
			w.setLease(metalog.Lease{Owner: alarmOwner, Epoch: 9, Expires: w.now().UnixMilli() + alarmFor})
		}
	}}
	var alarm *AlarmError
	if _, err := open(t, o).Run(ctx, Order{Act: true}); !errors.As(err, &alarm) || w.storedRoot().LogFloor != 1 {
		t.Errorf("%v, floor %d", err, w.storedRoot().LogFloor)
	}
}

// onPages calls do before each GET of something in a pack.
type onPages struct {
	store.Backend
	do func()
}

func (p *onPages) GetWithInfo(ctx context.Context, key string, off, n int64) (io.ReadCloser, store.ObjectInfo, error) {
	if key != metalog.RootKey(testSpace) {
		p.do()
	}
	return p.Backend.GetWithInfo(ctx, key, off, n)
}

func (p *onPages) Get(ctx context.Context, key string, off, n int64) (io.ReadCloser, error) {
	p.do()
	return p.Backend.Get(ctx, key, off, n)
}

// dying fails all requests from the nth on. With late, that one arrives all the same.
type dying struct {
	store.Backend
	n    int
	late bool
	hit  bool
}

func (d *dying) dead() (now, dead bool) {
	d.n--
	d.hit = d.hit || d.n <= 0
	return d.n == 0, d.n <= 0
}

func (d *dying) GetWithInfo(ctx context.Context, key string, off, n int64) (io.ReadCloser, store.ObjectInfo, error) {
	if _, dead := d.dead(); dead {
		return nil, store.ObjectInfo{}, errCrash
	}
	return d.Backend.GetWithInfo(ctx, key, off, n)
}

func (d *dying) Get(ctx context.Context, key string, off, n int64) (io.ReadCloser, error) {
	r, _, err := d.GetWithInfo(ctx, key, off, n)
	return r, err
}

func (d *dying) ListAfter(ctx context.Context, prefix, after string, n int) ([]store.ObjectInfo, error) {
	if _, dead := d.dead(); dead {
		return nil, errCrash
	}
	return d.Backend.ListAfter(ctx, prefix, after, n)
}

func (d *dying) PutIfMatch(ctx context.Context, key string, data []byte, tag string) (string, error) {
	now, dead := d.dead()
	if dead && !(now && d.late) {
		return "", errCrash
	}
	tag, err := d.Backend.PutIfMatch(ctx, key, data, tag)
	if dead {
		return "", errCrash
	}
	return tag, err
}

func (d *dying) Delete(ctx context.Context, key string) error {
	now, dead := d.dead()
	if dead && !(now && d.late) {
		return errCrash
	}
	err := d.Backend.Delete(ctx, key)
	if dead {
		return errCrash
	}
	return err
}

// TestKilledAtEachRequest: the machine dies at any request of a run that deletes segments
// and raises the floor. The drive is whole after it, and the next runs, of this machine or
// of another one, bring it to an end.
func TestKilledAtEachRequest(t *testing.T) {
	runs := 0
	for at := 1; ; at++ {
		w, _, o := raised(t, 114)
		m := w.machines[at%2]
		m.catchUp()
		o2 := m.options(w.b)
		d := &dying{Backend: w.b, n: at, late: at%4 < 2}
		x := o
		x.Store.Backend = d
		floor := w.storedRoot().LogFloor
		_, err := open(t, x).Run(ctx, Order{Act: true})
		w.wellRead()
		if !d.hit {
			check(t, err)
			break
		}
		runs++
		for range 4 {
			_, err := open(t, o2).Run(ctx, Order{Act: true, TakeLease: true})
			check(t, err)
			w.wellRead()
			w.ahead += day + time.Minute
		}
		if f := w.first(); f < floor {
			t.Fatalf("killed at %d: segment %d is still there, the floor was %d", at, f, floor)
		}
	}
	if runs < 20 {
		t.Errorf("only %d requests", runs)
	}
}

// TestLeftoverAtTheOldEnd: the segment at which the last sweep of a machine has ended is
// truncated, and one of a sleeper lands in its place. Nothing is lost, so nobody is told
// so, but the waits begin again.
func TestLeftoverAtTheOldEnd(t *testing.T) {
	w, m, _ := daily(t, 121, 3)
	i, ids := m.file("removed", 1)
	m.remove(i)
	w.write()
	o := m.options(w.b)
	run(t, open(t, o), Order{})
	end := open(t, o).known().Memory.End
	b := w.machines[1]
	for range 25 {
		b.file("x", 1)
		w.write()
		w.ahead += day + time.Minute
		tr := &checkpoint.Truncator{Store: w.store(), Delete: true, Clock: w.now}
		must[checkpoint.TruncatePlan](t)(tr.Run(ctx))
	}
	if w.first() <= end || !w.exists(ids[0]) {
		t.Fatalf("this test needs a truncated end: %d, %d", w.first(), end)
	}
	seg := *w.h.segs[end-1]
	seg.Nonce = metalog.NewID()
	data := must[[]byte](t)(seg.Encode())
	check(t, w.b.Put(ctx, metalog.SegmentKey(testSpace, end), bytes.NewReader(data), int64(len(data))))
	m.catchUp()
	o.Log = m.log
	c := open(t, o)
	expect(t, "after 25 days", run(t, c, Order{}).Plan.of(ids[0]), Unused, Keep)
	if news := c.Status().News; len(news) != 0 {
		t.Errorf("news: %+v", news)
	}
}

// refusing never deletes these segments.
type refusing struct {
	store.Backend
	keys []string
}

func (r *refusing) Delete(ctx context.Context, key string) error {
	if slices.Contains(r.keys, key) {
		return errWrite
	}
	return r.Backend.Delete(ctx, key)
}

// TestStuckSegments: some segments can't be deleted for ever. All others are, also those
// that come later, and each run says what is wrong.
func TestStuckSegments(t *testing.T) {
	w, m, _ := daily(t, 118, 5)
	b := &refusing{w.b, []string{metalog.SegmentKey(testSpace, 1), metalog.SegmentKey(testSpace, 4), metalog.SegmentKey(testSpace, 5)}}
	o := m.options(b)
	said := 0
	for range 40 {
		m.file("b", 1)
		w.write()
		if _, err := open(t, o).Run(ctx, Order{Act: true}); errors.Is(err, errWrite) {
			said++
		} else {
			check(t, err)
		}
		w.wellRead()
		w.ahead += day + time.Minute
	}
	objs := must[[]store.ObjectInfo](t)(w.b.List(ctx, metalog.LogPrefix(testSpace)))
	if objs[0].Key != b.keys[0] || objs[1].Key != b.keys[1] || objs[2].Key != b.keys[2] || w.now().Sub(objs[3].ModTime) > 19*day || said < 10 {
		t.Errorf("%d segments, the 4th is %v old, %d errors", len(objs), w.now().Sub(objs[3].ModTime), said)
	}
}

// afterFailed fails the DELETEs of some segments, and reports one that was sent without a
// new look at ROOT after that.
type afterFailed struct {
	store.Backend
	t       *testing.T
	looked  bool
	n, fail int
	do      func() // after the second one that failed
}

func (a *afterFailed) GetWithInfo(ctx context.Context, key string, off, n int64) (io.ReadCloser, store.ObjectInfo, error) {
	a.looked = a.looked || key == metalog.RootKey(testSpace)
	return a.Backend.GetWithInfo(ctx, key, off, n)
}

func (a *afterFailed) Delete(ctx context.Context, key string) error {
	if !strings.HasPrefix(key, metalog.LogPrefix(testSpace)) {
		return a.Backend.Delete(ctx, key)
	}
	if !a.looked {
		a.t.Errorf("DELETE %s by an old ROOT", key)
	}
	a.n++
	if !strings.HasSuffix(key, "1") && !strings.HasSuffix(key, "3") {
		return a.Backend.Delete(ctx, key)
	}
	a.looked = false
	if a.fail++; a.fail == 2 {
		a.do()
	}
	return errWrite
}

// TestRootAfterFailedDelete: a DELETE that failed may have taken days. So ROOT is read
// before the next one, and an alarm or a new space ends it.
func TestRootAfterFailedDelete(t *testing.T) {
	for name, do := range map[string]func(w *world){
		"nothing": func(*world) {},
		"alarm": func(w *world) {
			w.setLease(metalog.Lease{Owner: alarmOwner, Epoch: 9, Expires: w.now().UnixMilli() + alarmFor})
		},
		"new space": func(w *world) {
			check(w.t, w.b.Delete(ctx, metalog.RootKey(testSpace)))
			must[*metalog.StoredRoot](w.t)(metalog.CreateRoot(ctx, w.b, testSpace))
		},
	} {
		w, _, o := raised(t, 141)
		x := &afterFailed{Backend: w.b, t: t, do: func() { do(w) }}
		o.Store.Backend = x
		if _, err := open(t, o).Run(ctx, Order{Act: true}); err == nil || (x.n > 3) != (name == "nothing") {
			t.Errorf("%s: %d requests, %v", name, x.n, err)
		}
	}
}

// TestTwoTruncate: while one machine deletes segments another one takes the lease and
// does the same, sweeps and all.
func TestTwoTruncate(t *testing.T) {
	for at := 1; at < 8; at += 2 {
		w, _, o := raised(t, 115)
		w.machines[1].catchUp()
		other := w.machines[1].options(w.b)
		b, n := &deletes{Backend: w.b}, 0
		b.do = func(int) error {
			if !strings.HasPrefix(b.key, metalog.LogPrefix(testSpace)) {
				return nil
			}
			if n++; n == at {
				rep := run(t, open(t, other), Order{Act: true, TakeLease: true})
				if rep.Segments == 0 {
					t.Error("the other one has deleted nothing")
				}
			}
			return nil
		}
		o.Store.Backend = b
		if _, err := open(t, o).Run(ctx, Order{Act: true}); err != nil && !isTurnedAway(err) && !errors.Is(err, metalog.ErrRootChanged) {
			t.Errorf("at %d: %v", at, err)
		}
		w.wellRead()
		if f := w.first(); f > w.storedRoot().LogFloor {
			t.Errorf("at %d: the first is %d, the floor %d", at, f, w.storedRoot().LogFloor)
		}
	}
}
