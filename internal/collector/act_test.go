package collector

import (
	"bytes"
	"context"
	"errors"
	"io"
	"strings"
	"testing"
	"time"

	"github.com/tejaswankalluri/open-spacefs/internal/checkpoint"
	"github.com/tejaswankalluri/open-spacefs/internal/metalog"
	"github.com/tejaswankalluri/open-spacefs/internal/pack"
	"github.com/tejaswankalluri/open-spacefs/internal/store"
)

// deletes calls do before each DELETE, with its number from 1 on, and counts how often
// ROOT is read.
type deletes struct {
	store.Backend
	n, roots int
	key      string // the last one
	do       func(n int) error
}

func (d *deletes) Delete(ctx context.Context, key string) error {
	d.n++
	d.key = key
	if d.do != nil {
		if err := d.do(d.n); err != nil {
			return err
		}
	}
	return d.Backend.Delete(ctx, key)
}

func (d *deletes) GetWithInfo(ctx context.Context, key string, off, length int64) (io.ReadCloser, store.ObjectInfo, error) {
	if key == metalog.RootKey(testSpace) {
		d.roots++
	}
	return d.Backend.GetWithInfo(ctx, key, off, length)
}

func (w *world) left(ids []pack.ID) (n int) {
	for _, id := range ids {
		if w.exists(id) {
			n++
		}
	}
	return n
}

// givenUp is a world with n packs that are given up in the log. They are not in the
// checkpoint yet.
func givenUp(t *testing.T, seed uint64, n int) (*world, *machine, []pack.ID) {
	w := newWorld(t, seed, 2)
	m := w.machines[0]
	m.file("keep", 1)
	var ids []pack.ID
	for range n {
		i, x := m.file("a", 1)
		m.remove(i)
		ids = append(ids, x...)
	}
	w.write()
	for _, id := range ids {
		must[metalog.Result](t)(m.commit(&metalog.SetPackState{Pack: id, State: metalog.PackRetiring}))
		must[metalog.Result](t)(m.commit(&metalog.SetPackState{Pack: id, State: metalog.PackDeleted}))
	}
	return w, m, ids
}

// TestDeleteGivenUp: only what is given up in the checkpoint that ROOT names goes, and
// only with the switch on.
func TestDeleteGivenUp(t *testing.T) {
	w, m, ids := givenUp(t, 50, 3)
	b := &deletes{Backend: w.b}
	o := m.options(b)
	write, asked, fail := o.Checkpoint, 0, true
	o.Checkpoint = func(ctx context.Context) error {
		if asked++; fail {
			return errWrite
		}
		return write(ctx)
	}
	c := open(t, o)
	for range 2 {
		run(t, c, Order{})
		if b.n != 0 || asked != 0 {
			t.Fatalf("%d deletions and %d checkpoints although it may only look", b.n, asked)
		}
	}
	// A checkpoint that fails is no error of the run: it is asked for again.
	run(t, c, Order{Act: true})
	if b.n != 0 || asked != 1 {
		t.Fatalf("%d deletions before the checkpoint, asked %d times", b.n, asked)
	}
	fail = false
	run(t, c, Order{Act: true})
	if b.n != 0 || asked != 2 {
		t.Fatalf("%d deletions in the run of the checkpoint, asked %d times", b.n, asked)
	}
	b.roots = 0
	rep := run(t, c, Order{Act: true})
	if rep.Deleted != 3 || rep.Freed <= 0 || w.left(ids) != 0 || c.Status().Freed != rep.Freed {
		t.Errorf("%+v, %d left, status %+v", rep, w.left(ids), c.Status())
	}
	if b.n != 3 || b.roots == 0 || b.roots > 6 {
		t.Errorf("%d deletions, ROOT was read %d times", b.n, b.roots)
	}
	last := c.Status().Last
	rep = run(t, open(t, o), Order{Act: true})
	if now := rep.Plan.Summary(); now.Total != last.Total || now.Waiting != last.Waiting || now.Wait != 14*day {
		t.Errorf("after the deletion %+v, but there is %+v", last, now)
	}
	if rep.Deleted != 0 || b.n != 3 || asked != 2 || open(t, o).Status().Freed == 0 {
		t.Errorf("once more: %+v", rep)
	}

	// An upload of the same pack arrives now. It goes again, and nothing else does.
	check(t, w.b.Put(ctx, pack.Key(testSpace, ids[0]), strings.NewReader("late"), 4))
	if rep = run(t, open(t, o), Order{Act: true}); rep.Deleted != 1 || w.exists(ids[0]) {
		t.Errorf("after a late upload: %+v", rep)
	}
	if n := rep.Plan.Sums()[Used].Packs; n == 0 || w.left(rep.Plan.ids(Used)) != n {
		t.Error("something in use is gone")
	}
}

func (p *Plan) ids(r Reason) (ids []pack.ID) {
	for _, x := range p.Packs {
		if x.Reason == r {
			ids = append(ids, x.ID)
		}
	}
	return ids
}

// TestStopInTheMiddle: something happens before the second of five deletions.
func TestStopInTheMiddle(t *testing.T) {
	var alarm *AlarmError
	var lease *LeaseError
	for name, x := range map[string]struct {
		do   func(w *world, c *Collector) error
		want func(error) bool
		n    int // deletions that were sent
	}{
		"alarm": {func(w *world, _ *Collector) error {
			r := w.storedRoot()
			w.setLease(metalog.Lease{Owner: alarmOwner, Epoch: r.GC.Epoch + 1, Expires: w.now().UnixMilli() + alarmFor})
			w.ahead += permitFor + time.Second
			return nil
		}, func(err error) bool { return errors.As(err, &alarm) }, 2},
		"another has the lease": {func(w *world, _ *Collector) error {
			w.setLease(metalog.Lease{Owner: metalog.NewID(), Epoch: 9, Expires: w.now().Add(day).UnixMilli()})
			w.ahead += permitFor + time.Second
			return nil
		}, func(err error) bool { return errors.As(err, &lease) }, 2},
		"it slept until the lease had ended": {func(w *world, _ *Collector) error {
			w.ahead += 8 * day
			return nil
		}, func(err error) bool { return errors.Is(err, metalog.ErrRootChanged) }, 2},
		"the clock is wrong": {func(w *world, c *Collector) error {
			c.o.Clock = func() time.Time { return w.now().Add(-day) }
			return nil
		}, func(err error) bool { return errors.Is(err, metalog.ErrClock) }, 2},
		"another drive in its place": {func(w *world, _ *Collector) error {
			r := w.storedRoot().Root
			r.LogID = metalog.NewID()
			data := must[[]byte](w.t)(metalog.EncodeRoot(&r))
			w.ahead += permitFor + time.Second
			return w.b.Put(ctx, metalog.RootKey(testSpace), bytes.NewReader(data), int64(len(data)))
		}, func(err error) bool { return errors.Is(err, metalog.ErrRootChanged) }, 2},
		"one refuses": {func(*world, *Collector) error { return errWrite },
			func(err error) bool { return errors.Is(err, errWrite) }, 5},
		"it is gone": {func(*world, *Collector) error { return store.ErrNotFound },
			func(err error) bool { return err == nil }, 5},
		"all is well": {func(w *world, _ *Collector) error {
			w.ahead += permitFor + time.Second
			return nil
		}, func(err error) bool { return err == nil }, 5},
	} {
		t.Run(name, func(t *testing.T) {
			w, m, ids := givenUp(t, 51, 5)
			w.write()
			b := &deletes{Backend: w.b}
			c := open(t, m.options(b))
			b.do = func(n int) error {
				if n == 2 {
					return x.do(w, c)
				}
				return nil
			}
			rep, err := c.Run(ctx, Order{Act: true})
			if !x.want(err) || b.n != x.n {
				t.Fatalf("%v after %d deletions", err, b.n)
			}
			if gone := len(ids) - w.left(ids); rep.Deleted != gone && name != "it is gone" || rep.Freed == 0 || c.Status().Freed != rep.Freed {
				t.Errorf("%d are gone, report %+v, status %+v", gone, rep, c.Status())
			}
			if len(c.known().Memory.Packs) == 0 {
				t.Error("the memory was not saved before")
			}
		})
	}

	w, m, ids := givenUp(t, 52, 5)
	w.write()
	stop, cancel := context.WithCancel(ctx)
	b := &deletes{Backend: w.b, do: func(int) error { cancel(); return nil }}
	if _, err := open(t, m.options(b)).Run(stop, Order{Act: true}); !errors.Is(err, context.Canceled) || b.n != 1 || w.left(ids) < 4 {
		t.Errorf("%v after %d deletions", err, b.n)
	}
}

// TestNothingCanBeDeleted: it stops after a few, and also before it changes the log.
func TestNothingCanBeDeleted(t *testing.T) {
	w, m, _ := givenUp(t, 54, 8)
	i, more := m.file("b", 1)
	m.remove(i)
	w.write()
	b := &deletes{Backend: w.b, do: func(int) error { return errWrite }}
	o := m.options(b)
	c := open(t, o)
	for n := range 2 {
		rep, err := c.Run(ctx, Order{Act: true})
		if !errors.Is(err, errWrite) || b.n != (n+1)*maxFailed || rep.Retired != 0 {
			t.Errorf("%+v, %v after %d deletions", rep, err, b.n)
		}
		w.ahead += day
	}
	b.do = func(n int) error { // each second one
		if n%2 == 0 {
			return errWrite
		}
		return nil
	}
	rep, err := c.Run(ctx, Order{Act: true})
	if !errors.Is(err, errWrite) || rep.Deleted != 4 || rep.Retired != 1 || w.state(more[0]) != metalog.PackRetiring {
		t.Errorf("%+v, %v", rep, err)
	}
}

// TestInterrupted: the drive is closed right after the last DELETE. The run is not
// complete, so the next one comes soon.
func TestInterrupted(t *testing.T) {
	w, m, ids := givenUp(t, 57, 1)
	w.write()
	stop, cancel := context.WithCancel(ctx)
	b := &deletes{Backend: w.b, do: func(int) error { return nil }}
	o := m.options(b)
	b.do = func(int) error { cancel(); return nil }
	c := open(t, o)
	if _, err := c.Run(stop, Order{Act: true}); !errors.Is(err, context.Canceled) || w.left(ids) != 0 {
		t.Errorf("%v, %d left", err, w.left(ids))
	}
	if next := time.UnixMilli(c.known().Next).Sub(w.now()); next > retryFirst {
		t.Errorf("the next one comes in %v", next)
	}
}

// TestOneStuckObject: one object can never be deleted. All later files are.
func TestOneStuckObject(t *testing.T) {
	w, m, ids := givenUp(t, 56, 1)
	w.write()
	b := &deletes{Backend: w.b}
	o := m.options(b)
	b.do = func(int) error {
		if b.key == pack.Key(testSpace, ids[0]) {
			return errWrite
		}
		return nil
	}
	i, later := m.file("b", 1)
	m.remove(i)
	for range 20 {
		if _, err := open(t, o).Run(ctx, Order{Act: true}); err == nil {
			t.Fatal("no error")
		}
		w.ahead += day
	}
	if !w.exists(ids[0]) || w.exists(later[0]) {
		t.Errorf("stuck one there: %v, later one there: %v", w.exists(ids[0]), w.exists(later[0]))
	}
}

// setLease changes ROOT as another machine does.
func (w *world) setLease(l metalog.Lease) {
	w.t.Helper()
	must[*metalog.StoredRoot](w.t)(metalog.UpdateRoot(ctx, w.b, testSpace, w.storedRoot(), func(r *metalog.Root) error {
		r.GC = &l
		return nil
	}))
}

// TestSlowRoot: a permit counts from before ROOT was asked for, as the answer may be as
// old as that.
func TestSlowRoot(t *testing.T) {
	w, m, _ := givenUp(t, 55, 1)
	b := &afterRoot{Backend: w.b, n: 1 << 30}
	c := open(t, m.options(b))
	run(t, c, Order{Act: true})
	b.n, b.do = 1, func() { w.ahead += 40 * time.Second }
	p := &permit{c: c, log: w.storedRoot().LogID}
	check(t, p.check(ctx))
	w.ahead += 30 * time.Second
	b.n = 5
	if check(t, p.check(ctx)); b.n != 4 {
		t.Error("ROOT was not read again")
	}
}

// TestOver: a permit ends by any of the two clocks.
func TestOver(t *testing.T) {
	now := time.Now()
	wall := now.Round(0)
	for _, x := range []struct {
		start, now time.Time
		want       bool
	}{
		{now, now.Add(time.Minute), false},
		{now, now.Add(time.Minute + 1), true},
		{wall, wall.Add(time.Minute + 1), true}, // as after a sleep: only the wall clock went on
		{wall, wall.Add(-1), true},              // set back
	} {
		if got := over(x.start, x.now, time.Minute); got != x.want {
			t.Errorf("from %v to %v: %v", x.start, x.now, got)
		}
	}
}

// TestDeleteDropped: the packs of a replaced checkpoint go 48 hours later, and a reader
// that began before that gets to its end.
func TestDeleteDropped(t *testing.T) {
	w := newWorld(t, 53, 2)
	m := w.machines[0]
	m.file("a", 1)
	w.write()
	b := &deletes{Backend: w.b}
	o := m.options(b)
	c := open(t, o)
	old := run(t, c, Order{Act: true}).Plan.ids(Own)
	reader := must[*checkpoint.Reader](t)(checkpoint.OpenReader(ctx, w.store(), w.storedRoot(), 0))
	m.file("b", 1)
	w.write()
	run(t, c, Order{Act: true})
	w.ahead += droppedWait - time.Minute
	rep := run(t, c, Order{Act: true})
	if b.n != 0 || w.left(old) != len(old) {
		t.Fatalf("%d deletions before the wait is over", b.n)
	}
	check(t, reader.Verify(ctx))
	dropped := rep.Plan.ids(Dropped)
	w.ahead += time.Minute + time.Second
	rep = run(t, c, Order{Act: true})
	if len(dropped) == 0 || rep.Deleted != len(dropped) || w.left(dropped) != 0 || rep.Freed == 0 {
		t.Errorf("%d dropped, %+v", len(dropped), rep)
	}
	if own := rep.Plan.ids(Own); len(own) == 0 || w.left(own) != len(own) {
		t.Error("the checkpoint has lost packs")
	}
	lists := must[*checkpoint.Lists](t)(must[*checkpoint.Reader](t)(checkpoint.OpenReader(ctx, w.store(), w.storedRoot(), 0)).Lists(ctx))
	for _, own := range lists.Own {
		for _, x := range rep.Plan.Packs {
			if x.ID == own.ID && (x.Live != own.Live || x.Size != own.Size || x.Live == 0) {
				t.Errorf("%+v in the plan, %+v in the checkpoint", x, own)
			}
		}
	}
	check(t, must[*checkpoint.Reader](t)(checkpoint.OpenReader(ctx, w.store(), w.storedRoot(), 0)).Verify(ctx))

	// The next checkpoint can be made, and is whole.
	m.file("c", 1)
	w.write()
	check(t, must[*checkpoint.Reader](t)(checkpoint.OpenReader(ctx, w.store(), w.storedRoot(), 0)).Verify(ctx))
	if rep = run(t, open(t, o), Order{Act: true}); rep.Deleted != 0 {
		t.Errorf("deleted at once: %+v", rep)
	}
}
