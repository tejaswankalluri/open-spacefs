package collector

import (
	"bytes"
	"context"
	"crypto/sha256"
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

// lost puts a pack in the bucket that nothing names.
func (w *world) lost(k pack.Kind) pack.ID {
	w.t.Helper()
	b := w.builder[k]
	must[pack.Ref](w.t)(b.Add([]byte("chunk of " + metalog.NewID().String())))
	id, body := b.ID(), slices.Clone(must[[]byte](w.t)(b.Seal()))
	b.Reset()
	check(w.t, w.b.Put(ctx, pack.Key(testSpace, id), bytes.NewReader(body), int64(len(body))))
	return id
}

// unnamed is a world with these packs, which have waited for long enough.
func unnamed(t *testing.T, seed uint64, kinds ...pack.Kind) (*world, *machine, Options, []pack.ID) {
	w := newWorld(t, seed, 2)
	m := w.machines[0]
	m.file("keep", 1)
	w.write()
	var ids []pack.ID
	for _, k := range kinds {
		ids = append(ids, w.lost(k))
	}
	o := m.options(w.b)
	run(t, open(t, o), Order{Act: true})
	w.ahead += unnamedWait - time.Minute
	if rep := run(t, open(t, o), Order{Act: true, AtOnce: true}); rep.Barred != 0 || w.left(ids) != len(ids) {
		t.Fatalf("before 14 days: %+v", rep)
	}
	w.ahead += 2 * time.Minute
	return w, m, o, ids
}

// TestUnnamed: a pack that was never named is entered in the log and then deleted. Its
// owner, if there is one after all, is told.
func TestUnnamed(t *testing.T) {
	w, m, o, ids := unnamed(t, 80, pack.KindData, pack.KindMeta)
	junk := pack.ID(metalog.NewID())
	check(t, w.b.Put(ctx, pack.Key(testSpace, junk), strings.NewReader("junk"), 4))
	rep := run(t, open(t, o), Order{Act: true})
	if rep.Barred != 2 || rep.Deleted != 0 || w.left(ids) != 2 {
		t.Fatalf("%+v", rep)
	}
	for n, k := range []pack.Kind{pack.KindData, pack.KindMeta} {
		check(t, m.log.CatchUp(ctx))
		check(t, m.st.View(ctx, func(v metalog.View) error {
			p, err := v.Pack(ids[n])
			if err == nil && (p == nil || p.Kind != k || p.State != metalog.PackBarred) {
				t.Errorf("the log has %+v, want kind %v", p, k)
			}
			return err
		}))
	}
	if _, err := w.machines[1].commit(&metalog.AddPack{Pack: ids[0], Size: 9, Kind: pack.KindData}); !errors.Is(err, metalog.ErrPackExists) {
		t.Errorf("a late owner: %v", err)
	}
	if rep = run(t, open(t, o), Order{Act: true}); rep.Deleted != 2 || w.left(ids) != 0 {
		t.Errorf("%+v", rep)
	}
	// What is no pack at all goes the same way.
	w.ahead += unnamedWait
	run(t, open(t, o), Order{Act: true})
	run(t, open(t, o), Order{Act: true})
	if w.exists(junk) {
		t.Error("the junk is still there")
	}
}

// TestOwnerWasFirst: the log gets the pack after the sweep. That one stays, and the
// others don't.
func TestOwnerWasFirst(t *testing.T) {
	kinds := make([]pack.Kind, opsAtOnce/4+5)
	for i := range kinds {
		kinds[i] = pack.KindData
	}
	w, _, o, ids := unnamed(t, 81, kinds...)
	first := []pack.ID{ids[3], ids[20], ids[len(ids)-1]}
	o.planned = func(*Plan) {
		for _, id := range first {
			must[metalog.Result](t)(w.machines[1].commit(&metalog.AddPack{Pack: id, Size: 9, Kind: pack.KindData}))
		}
	}
	rep := run(t, open(t, o), Order{Act: true})
	if rep.Barred != len(ids)-len(first) {
		t.Errorf("%d barred of %d", rep.Barred, len(ids))
	}
	for _, id := range ids {
		if want := slices.Contains(first, id); want != (w.state(id) == metalog.PackLive) || !want && w.state(id) != metalog.PackBarred {
			t.Errorf("pack %s has state %d, its owner was first: %v", id, w.state(id), want)
		}
	}
}

// traced notes the order of requests.
type traced struct {
	store.Backend
	keys []string
	bad  func(id pack.ID) io.Reader
}

func (x *traced) PutIfMatch(ctx context.Context, key string, data []byte, tag string) (string, error) {
	x.keys = append(x.keys, "PUT "+key)
	return x.Backend.PutIfMatch(ctx, key, data, tag)
}

func (x *traced) Get(ctx context.Context, key string, off, n int64) (io.ReadCloser, error) {
	x.keys = append(x.keys, "GET "+key)
	if id, err := pack.ParseID(strings.TrimPrefix(key, pack.KeyPrefix(testSpace))); err == nil && x.bad != nil {
		if r := x.bad(id); r != nil {
			return io.NopCloser(r), nil
		}
	}
	return x.Backend.Get(ctx, key, off, n)
}

func (x *traced) GetWithInfo(ctx context.Context, key string, off, n int64) (io.ReadCloser, store.ObjectInfo, error) {
	x.keys = append(x.keys, "GET "+key)
	return x.Backend.GetWithInfo(ctx, key, off, n)
}

// TestNamedByCheckpoint: ROOT is changed, and after that the lists of its checkpoint are
// read. What they name is left alone.
func TestNamedByCheckpoint(t *testing.T) {
	w, m, o, ids := unnamed(t, 82, pack.KindMeta)
	b := &traced{Backend: w.b}
	o.Store.Backend = b
	c := open(t, o)
	plan := run(t, c, Order{}).Plan
	m.file("more", 1)
	w.write()
	root := w.storedRoot()
	steps := []Step{{plan.of(ids[0]), Bar}}
	for n, id := range must[map[pack.ID]bool](t)(c.named(ctx, root)) {
		if !id {
			t.Fatal(n)
		}
		steps = append(steps, Step{Pack{ID: n, Size: 100}, Bar})
	}
	reasons := map[Reason]bool{}
	for _, x := range run(t, open(t, m.options(w.b)), Order{}).Plan.Packs {
		if x.Reason == Own || x.Reason == Dropped || x.Reason == Used {
			reasons[x.Reason] = true
			if !slices.ContainsFunc(steps, func(s Step) bool { return s.ID == x.ID }) {
				t.Errorf("a pack that is %s is not named", x.Reason)
			}
		}
	}
	if len(reasons) != 3 {
		t.Fatalf("this test needs all three: %v", reasons)
	}
	b.keys = nil
	c.o.Store.Backend = &hooked{Backend: b, before: func(string) error {
		if w.storedRoot().Checkpoint.Seq == root.Checkpoint.Seq { // another one lands just before
			m.file("late", 1)
			w.write()
		}
		return nil
	}}
	rep := &Report{}
	check(t, c.bar(ctx, &permit{c: c, log: plan.LogID}, plan, steps, rep))
	if rep.Barred != 1 || w.state(ids[0]) != metalog.PackBarred {
		t.Errorf("%+v", rep)
	}
	root = w.storedRoot()
	put := slices.Index(b.keys, "PUT "+metalog.RootKey(testSpace))
	last := -1
	for i, k := range b.keys {
		if k == "GET "+pack.Key(testSpace, root.Checkpoint.Root.Pack) {
			last = i
		}
	}
	if put < 0 || last < put {
		t.Errorf("ROOT was changed at %d, the checkpoint read at %d", put, last)
	}
}

// newer makes the pack one that a newer build has written: its trailer has another
// version, and the checksum fits.
func (w *world) newer(id pack.ID) {
	w.t.Helper()
	r := must[io.ReadCloser](w.t)(w.b.Get(ctx, pack.Key(testSpace, id), 0, 0))
	b := must[[]byte](w.t)(io.ReadAll(r))
	idx := must[*pack.Index](w.t)(pack.ParseTail(id, int64(len(b)), b))
	const trailer = 48
	foot := 24 + 48*idx.Count()
	tail := b[len(b)-trailer-foot:]
	tail[len(tail)-trailer+32+4] = 2
	h := sha256.New()
	h.Write(tail[:foot])
	h.Write(tail[foot+32:])
	h.Sum(tail[foot:foot])
	if _, err := pack.ParseTail(id, int64(len(b)), b); !errors.Is(err, pack.ErrUnsupported) {
		w.t.Fatalf("this test needs a pack of a newer build: %v", err)
	}
	check(w.t, w.b.Put(ctx, pack.Key(testSpace, id), bytes.NewReader(b), int64(len(b))))
}

// TestNotReadable: a pack that a newer build has made stays for good, one that can't be
// read stays until it can, and neither stops the others.
func TestNotReadable(t *testing.T) {
	w, _, o, ids := unnamed(t, 83, pack.KindData, pack.KindData, pack.KindData, pack.KindData)
	w.newer(ids[0])
	b := &traced{Backend: w.b, bad: func(id pack.ID) io.Reader {
		if id == ids[1] {
			return strings.NewReader("cut")
		}
		return nil
	}}
	x := o
	x.Store.Backend = b
	x.planned = func(*Plan) { check(t, w.b.Delete(ctx, pack.Key(testSpace, ids[2]))) } // somebody was faster
	rep, err := open(t, x).Run(ctx, Order{Act: true})
	if !errors.Is(err, io.ErrUnexpectedEOF) || rep.Barred != 1 || w.state(ids[3]) != metalog.PackBarred {
		t.Errorf("%+v, %v", rep, err)
	}
	for _, id := range ids[:3] {
		if w.state(id) != 0 {
			t.Errorf("pack %s has state %d", id, w.state(id))
		}
	}
	b.bad = nil
	x.planned = nil
	if rep := run(t, open(t, x), Order{Act: true}); rep.Barred != 1 || w.state(ids[1]) != metalog.PackBarred || w.state(ids[0]) != 0 {
		t.Errorf("when it can be read: %+v", rep)
	}

	// More than a few of them can't be read, but not in a row. An empty one is no matter.
	kinds := make([]pack.Kind, 9)
	for i := range kinds {
		kinds[i] = pack.KindData
	}
	w3, _, o, ids := unnamed(t, 85, kinds...)
	check(t, w3.b.Put(ctx, pack.Key(testSpace, pack.ID(metalog.NewID())), strings.NewReader(""), 0))
	slices.SortFunc(ids, func(a, b pack.ID) int { return bytes.Compare(a[:], b[:]) })
	o.Store.Backend = &traced{Backend: w3.b, bad: func(id pack.ID) io.Reader {
		if slices.Index(ids, id)%3 == 0 {
			return strings.NewReader("cut")
		}
		return nil
	}}
	if rep, err := open(t, o).Run(ctx, Order{Act: true}); !errors.Is(err, io.ErrUnexpectedEOF) || rep.Barred != 6 {
		t.Errorf("%+v, %v", rep, err)
	}

	// Another machine has taken the lease after the sweep.
	w2, _, o, ids := unnamed(t, 84, pack.KindData)
	o.Store.Backend = &afterRoot{Backend: w2.b, n: 4, do: func() { w2.setLease(metalog.Lease{Owner: metalog.NewID(), Epoch: 9, Expires: 1 << 60}) }}
	var lease *LeaseError
	if rep, err := open(t, o).Run(ctx, Order{Act: true}); !errors.As(err, &lease) || rep.Barred != 0 || w2.state(ids[0]) != 0 {
		t.Errorf("without the lease: %+v, %v", rep, err)
	}
}

// TestBarAfterWeeks: before each request of a run with packs to bar the machine sleeps for
// weeks. Another one
// replaces the checkpoint and deletes the old pages, the owners of two packs come after all, and
// the lease is free again when the machine wakes up.
func TestBarAfterWeeks(t *testing.T) {
	barredLate, gone := 0, 0
	for at, slept := 0, true; slept; at++ {
		w, _, o, ids := unnamed(t, 150, pack.KindData, pack.KindData, pack.KindMeta, pack.KindData)
		slept = false
		var entered []pack.ID
		o.Store.Backend = &actor{reader: &reader{w: w, at: at, do: func() {
			slept = true
			other := w.machines[1]
			other.catchUp()
			for _, id := range []pack.ID{ids[1], ids[2]} {
				if s := w.state(id); s == 0 {
					must[metalog.Result](t)(other.commit(&metalog.AddPack{Pack: id, Size: 9, Kind: pack.KindData}))
					entered = append(entered, id)
				}
			}
			old := w.storedRoot().Checkpoint
			for n := range 40 {
				if n >= 6 && !w.exists(old.Root.Pack) {
					gone++
					break
				}
				w.ahead += day + time.Minute
				for range 12 {
					other.file("b", 1)
				}
				w.write()
				oo := other.options(w.b)
				run(t, open(t, oo), Order{Act: true, TakeLease: true})
			}
			w.ahead += 9 * day
		}}}
		o.Checkpoint = w.machines[0].options(w.b).Checkpoint
		rep, err := open(t, o).Run(ctx, Order{Act: true})
		if errors.Is(err, checkpoint.ErrGone) || err != nil && !isTurnedAway(err) && !errors.Is(err, metalog.ErrRootChanged) && !errors.Is(err, metalog.ErrNeedCheckpoint) {
			t.Errorf("at %d: %v", at, err)
		}
		if slept && rep.Barred > 0 {
			barredLate++
		}
		// A pack whose owner has entered it must not be barred.
		for _, id := range []pack.ID{ids[1], ids[2]} {
			if slices.Contains(entered, id) && w.state(id) == metalog.PackBarred {
				t.Errorf("at %d: barred, though its owner was first", at)
			}
		}
		w.wellRead()
	}
	if barredLate == 0 || gone == 0 {
		t.Errorf("barred after the sleep %d times, old checkpoint gone %d times: this tests nothing", barredLate, gone)
	}
}
