package collector

import (
	"context"
	"errors"
	"io"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/tejaswankalluri/open-spacefs/internal/metalog"
	"github.com/tejaswankalluri/open-spacefs/internal/pack"
	"github.com/tejaswankalluri/open-spacefs/internal/store"
)

func (w *world) state(id pack.ID) metalog.PackState {
	w.h.catchUp(w.t, w.b, w.now())
	return w.h.states[id]
}

// TestDeletedFile is what a person sees: a file is deleted, nothing else happens on the
// drive, and 16 days later its space is free: a day until there is a checkpoint, as the
// drive has too few changes for one by itself, a day between the two looks, 14 days, and
// some hours.
func TestDeletedFile(t *testing.T) {
	w := newWorld(t, 70, 1)
	m := w.machines[0]
	i, ids := m.file("a", 1)
	_, keep := m.file("b", 1)
	w.write()
	o := m.options(w.b)
	run(t, open(t, o), Order{Act: true})
	m.remove(i)
	removed := w.now()
	var retired time.Time
	sweeps := 0
	for hour := 0; ; hour++ {
		w.ahead += time.Hour
		c := open(t, o)
		if !c.Due() {
			continue
		}
		run(t, c, Order{Act: true})
		sweeps++
		if retired.IsZero() && w.state(ids[0]) == metalog.PackRetiring {
			retired = w.now()
		}
		if !w.exists(ids[0]) {
			break
		}
		if hour > 21*24 {
			t.Fatalf("still there, state %d", w.state(ids[0]))
		}
	}
	if d := w.now().Sub(removed); retired.IsZero() || w.now().Sub(retired) < 14*day || d < 16*day || d > 16*day+6*time.Hour || sweeps > 24 {
		t.Errorf("gone after %v and %d sweeps, %v after it was retired", d, sweeps, w.now().Sub(retired))
	}
	if !w.exists(keep[0]) || w.state(keep[0]) != metalog.PackLive {
		t.Error("the other file is hurt")
	}
}

// ready is a world with n packs that nobody uses, and a Collector for which their next
// step is do.
func ready(t *testing.T, seed uint64, n int, do Action) (*world, *machine, Options, []pack.ID, []metalog.Inode) {
	w := newWorld(t, seed, 2)
	m := w.machines[0]
	m.file("keep", 1)
	var ids []pack.ID
	var files []metalog.Inode
	for range n {
		i, x := m.file("a", 1)
		m.remove(i)
		ids, files = append(ids, x...), append(files, i)
	}
	w.write()
	o := m.options(w.b)
	run(t, open(t, o), Order{Act: true})
	w.ahead += day
	if do == GiveUp {
		if rep := run(t, open(t, o), Order{Act: true}); rep.Retired != n || rep.GivenUp != 0 {
			t.Fatalf("%+v", rep)
		}
		w.ahead += time.Minute
		run(t, open(t, o), Order{Act: true}) // now the wait begins
		w.ahead += 14 * day
	}
	return w, m, o, ids, files
}

// TestUsedAfterSweep: a pack comes into use between the sweep and the step. Then it
// stays live, in whatever way it is used.
func TestUsedAfterSweep(t *testing.T) {
	w, m, o, ids, files := ready(t, 71, 3, Retire)
	o.planned = func(*Plan) {
		i := files[0]
		i.Ino, i.Name, i.Ver = metalog.NewIno(), "again", metalog.NewVersion()
		m.create(i)
		_, x := m.file("moved", 1)
		must[metalog.Result](t)(m.commit(&metalog.SetPackState{Pack: x[0], State: metalog.PackRetiring}))
		to, _ := files[1].Content.Chunks[0].Ref()
		must[metalog.Result](t)(m.commit(&metalog.RemapChunk{From: x[0], To: to}))
	}
	rep := run(t, open(t, o), Order{Act: true})
	if rep.Retired != 1 || w.state(ids[0]) != metalog.PackLive || w.state(ids[1]) != metalog.PackLive || w.state(ids[2]) != metalog.PackRetiring {
		t.Errorf("%+v, states %d %d %d", rep, w.state(ids[0]), w.state(ids[1]), w.state(ids[2]))
	}
}

// TestTruncatedAfterSweep: the machine sleeps after the sweep, and the log goes on and is
// truncated. That is no damage.
func TestTruncatedAfterSweep(t *testing.T) {
	w, m, o, ids, _ := ready(t, 78, 1, Retire)
	o.planned = func(*Plan) {
		m.file("b", 2)
		w.write()
		root := w.storedRoot()
		must[*metalog.StoredRoot](t)(metalog.UpdateRoot(ctx, w.b, testSpace, root, func(r *metalog.Root) error {
			r.LogFloor, r.LogFloorAt = root.Checkpoint.Seq, root.At.UnixMilli()
			return nil
		}))
		for n := uint64(1); n < root.Checkpoint.Seq; n++ {
			check(t, w.b.Delete(ctx, metalog.SegmentKey(testSpace, n)))
		}
		o.planned = nil
	}
	if _, err := open(t, o).Run(ctx, Order{Act: true}); !errors.Is(err, metalog.ErrRootChanged) || w.state(ids[0]) != metalog.PackLive {
		t.Errorf("%v, state %d", err, w.state(ids[0]))
	}
}

// TestAnotherWasFaster: what the log refuses is left out, and the rest goes on, also if
// it is more than fits in one transaction.
func TestAnotherWasFaster(t *testing.T) {
	w, m, o, ids, _ := ready(t, 72, 2, Retire)
	var ops []metalog.Op
	for range opsAtOnce + 50 {
		id := metalog.NewID()
		ids = append(ids, pack.ID(id))
		ops = append(ops, &metalog.AddPack{Pack: pack.ID(id), Size: 5, Kind: pack.KindData}) // it never arrived
	}
	must[metalog.Result](t)(m.commit(ops...))
	run(t, open(t, o), Order{Act: true}) // retires the first two
	w.ahead += day
	faster := []pack.ID{ids[5], ids[6], ids[77], ids[len(ids)-1]}
	o.planned = func(*Plan) {
		for _, id := range faster {
			must[metalog.Result](t)(w.machines[1].commit(&metalog.SetPackState{Pack: id, State: metalog.PackRetiring}))
		}
	}
	rep := run(t, open(t, o), Order{Act: true})
	if want := opsAtOnce + 50 - len(faster); rep.Retired != want {
		t.Errorf("%d retired, want %d", rep.Retired, want)
	}
	for _, id := range ids {
		if w.state(id) != metalog.PackRetiring {
			t.Fatalf("pack %s has state %d", id, w.state(id))
		}
	}
}

// brokenLog loses the answer of a commit, which may have landed.
type brokenLog struct {
	*metalog.Log
	lands bool

	last    metalog.TxnID
	settled bool // the last one
}

func (b *brokenLog) Commit(ctx context.Context, r metalog.Request) (metalog.Result, error) {
	if b.lands {
		_, _ = b.Log.Commit(ctx, r)
	}
	b.last = r.ID
	return metalog.Result{}, errWrite
}

func (b *brokenLog) Settled(stream metalog.ID, n uint64) {
	b.settled = b.last.Stream == stream && b.last.N+1 == n
	b.Log.Settled(stream, n)
}

// TestStepWithoutAnswer: the next sweep sees what has happened and goes on from there.
func TestStepWithoutAnswer(t *testing.T) {
	for _, lands := range []bool{false, true} {
		w, m, o, ids, _ := ready(t, 73, 1, GiveUp)
		x := o
		log := &brokenLog{Log: m.log, lands: lands}
		x.Log = log
		rep, err := open(t, x).Run(ctx, Order{Act: true})
		if !errors.Is(err, errWrite) || rep.GivenUp != 0 || !w.exists(ids[0]) || !log.settled {
			t.Fatalf("%+v, %v, settled %v", rep, err, log.settled)
		}
		for n := 0; w.exists(ids[0]); n++ {
			if n == 3 {
				t.Fatalf("lands %v: still there", lands)
			}
			run(t, open(t, o), Order{Act: true})
		}
	}
}

// afterRoot calls do after ROOT was read n times.
type afterRoot struct {
	store.Backend
	n  int
	do func()
}

func (a *afterRoot) GetWithInfo(ctx context.Context, key string, off, length int64) (io.ReadCloser, store.ObjectInfo, error) {
	r, info, err := a.Backend.GetWithInfo(ctx, key, off, length)
	if key == metalog.RootKey(testSpace) {
		if a.n--; a.n == 0 {
			a.do()
		}
	}
	return r, info, err
}

// TestNoStepWithoutLease: the lease is lost, or there is an alarm, just before the
// step.
func TestNoStepWithoutLease(t *testing.T) {
	for _, do := range []Action{Retire, GiveUp} {
		for name, l := range map[string]metalog.Lease{
			"lease": {Owner: metalog.NewID(), Epoch: 90, Expires: 1 << 60},
			"alarm": {Owner: alarmOwner, Epoch: 90, Expires: alarmFor * 2},
		} {
			w, _, o, ids, _ := ready(t, 74, 1, do)
			before := w.state(ids[0])
			// ROOT is read when the run begins, at both ends of the sweep, and for the lease.
			b := &afterRoot{Backend: w.b, n: 4, do: func() { w.setLease(l) }}
			o.Store.Backend = b
			rep, err := open(t, o).Run(ctx, Order{Act: true})
			if b.n >= 0 {
				t.Errorf("ROOT was not read again, %d", b.n)
			}
			if err == nil || rep.Retired+rep.GivenUp != 0 || w.state(ids[0]) != before {
				t.Errorf("%s, %s: %+v, %v", do, name, rep, err)
			}
		}
	}
}

// TestOneRound: without AtOnce there is one sweep in a run, as each may cost a lot.
func TestOneRound(t *testing.T) {
	w, _, o, ids, _ := ready(t, 76, 1, GiveUp)
	sweeps := 0
	o.planned = func(*Plan) { sweeps++ }
	if rep := run(t, open(t, o), Order{Act: true}); rep.GivenUp != 1 || rep.Deleted != 0 || sweeps != 1 || !w.exists(ids[0]) {
		t.Errorf("%+v, %d sweeps", rep, sweeps)
	}
}

// TestOneMore: after a run that got something done there is another one soon, but never
// two of them, however much there is to do.
func TestOneMore(t *testing.T) {
	w := newWorld(t, 77, 1)
	m := w.machines[0]
	m.file("keep", 1)
	w.write()
	o := m.options(w.b)
	var gaps []time.Duration
	last := time.Time{}
	for hour := range 24 * 40 {
		if hour%12 == 0 { // something becomes garbage all the time
			i, _ := m.file("a", 1)
			m.remove(i)
			w.write()
		}
		if c := open(t, o); c.Due() {
			run(t, c, Order{Act: true})
			if !last.IsZero() {
				gaps = append(gaps, w.now().Sub(last).Round(time.Hour))
			}
			last = w.now()
		}
		w.ahead += time.Hour
	}
	short := 0
	for n, g := range gaps {
		switch {
		case g == moreAfter && (n == 0 || gaps[n-1] != moreAfter):
			short++
		case g < sweepEvery || g > sweepEvery+time.Hour:
			t.Errorf("sweep %d came %v after the one before", n, g)
		}
	}
	if short < 10 {
		t.Errorf("only %d of %d came soon", short, len(gaps))
	}
	c0 := open(t, o)
	check(t, c0.finish(ctx, &Report{}, nil))
	for n := range 5 { // each one has got something done
		check(t, c0.finish(ctx, &Report{more: true}, nil))
		if soon := time.UnixMilli(c0.known().Next).Sub(w.now()) < 2*time.Hour; soon != (n%2 == 0) {
			t.Errorf("run %d: soon %v", n, soon)
		}
	}
	check(t, c0.finish(ctx, &Report{}, nil))
	_ = c0.finish(ctx, &Report{more: true}, errWrite)
	if c0.known().Extra {
		t.Error("an extra sweep after an error")
	}
	// Who only looks gets nothing done.
	m2 := w.join("looks")
	c := open(t, m2.options(w.b))
	run(t, c, Order{})
	if w.ahead += 2 * time.Hour; c.Due() {
		t.Error("again although it only looks")
	}
}

// TestAtOnce: only the wait is shorter. All else that a pack has to pass stays.
func TestAtOnce(t *testing.T) {
	now := Order{Act: true, AtOnce: true}
	w := newWorld(t, 75, 1)
	m := w.machines[0]
	m.file("keep", 1)
	i, ids := m.file("a", 1)
	m.remove(i)
	unnamed := pack.ID(metalog.NewID())
	check(t, w.b.Put(ctx, pack.Key(testSpace, unnamed), strings.NewReader("lost"), 4))
	w.write()
	o := m.options(w.b)

	// It was only seen once.
	if rep := run(t, open(t, o), now); rep.Retired+rep.GivenUp+rep.Deleted != 0 {
		t.Fatalf("at the first look %+v", rep)
	}
	w.ahead += apart - time.Minute
	if rep := run(t, open(t, o), now); rep.Retired != 0 {
		t.Fatalf("on the same day %+v", rep)
	}
	w.ahead += 2 * time.Minute
	sweeps := 0
	o.planned = func(*Plan) { sweeps++ }
	if rep := run(t, open(t, o), now); rep.Retired != 1 || rep.GivenUp != 0 || sweeps != 1 {
		t.Fatalf("on the next day %+v, %d sweeps", rep, sweeps)
	}
	run(t, open(t, o), now) // the wait begins
	w.ahead += MinWait - time.Minute
	if rep := run(t, open(t, o), now); rep.GivenUp+rep.Deleted != 0 && slices.Contains(rep.Plan.ids(GivenUp), ids[0]) {
		t.Fatalf("before 48 hours %+v", rep)
	}
	w.ahead += 2 * time.Minute
	if rep := run(t, open(t, o), Order{AtOnce: true}); rep.Plan.of(ids[0]).next != GiveUp || w.state(ids[0]) != metalog.PackRetiring {
		t.Fatalf("only to look: %+v", rep.Plan.of(ids[0]))
	}
	// Without the command it waits on.
	if rep := run(t, open(t, o), Order{Act: true}); rep.GivenUp != 0 || !w.exists(ids[0]) {
		t.Fatalf("without the command %+v", rep)
	}
	sweeps = 0
	rep := run(t, open(t, o), now)
	if rep.GivenUp != 1 || w.exists(ids[0]) || rep.Freed == 0 || sweeps != 2 {
		t.Errorf("after 48 hours %+v, %d sweeps", rep, sweeps)
	}
	if !w.exists(unnamed) || rep.Plan.of(unnamed).next != Keep {
		t.Error("what nobody names has to wait for 14 days")
	}
}
