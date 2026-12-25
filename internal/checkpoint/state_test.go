package checkpoint

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"math/rand/v2"
	"reflect"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/tejaswankalluri/open-spacefs/internal/metalog"
	"github.com/tejaswankalluri/open-spacefs/internal/nsdb"
	"github.com/tejaswankalluri/open-spacefs/internal/pack"
	"github.com/tejaswankalluri/open-spacefs/internal/scaletest"
	"github.com/tejaswankalluri/open-spacefs/internal/store"
)

func writeCheckpoint(t testing.TB, w *world) *metalog.StoredRoot {
	t.Helper()
	root, _, err := Write(ctx, Store{w.b, testSpace}, WriteOptions{})
	check(t, err)
	return root
}

// pass lets time go by for the server. It is ahead of the clock of this machine
// after that, so a Truncator needs serverClock.
func pass(t testing.TB, b *store.Memory, d time.Duration) {
	t.Helper()
	ahead := time.Until(loadRoot(t, b).At) + d
	b.SetClock(func() time.Time { return time.Now().Add(ahead) })
}

func serverClock(t testing.TB, b *store.Memory) func() time.Time {
	return func() time.Time { return loadRoot(t, b).At }
}

// truncate raises the floor to the checkpoint and deletes all below it, as after
// four days.
func truncate(t testing.TB, b *store.Memory) {
	t.Helper()
	tr := &Truncator{Store: Store{b, testSpace}, Delete: true, Clock: serverClock(t, b)}
	for range 4 {
		pass(t, b, metalog.TruncateGrace+time.Minute)
		must[TruncatePlan](t)(tr.Run(ctx))
	}
	root := loadRoot(t, b)
	objs := must[[]store.ObjectInfo](t)(b.ListAfter(ctx, metalog.LogPrefix(testSpace), "", 1))
	if root.LogFloor != root.Checkpoint.Seq || len(objs) > 0 && objs[0].Key < metalog.SegmentKey(testSpace, root.LogFloor) {
		t.Fatalf("not truncated: %+v", root.Root)
	}
}

// same fails if a state, after loading everything, is not what the log says.
func same(t testing.TB, s *State, dir string, want *metalog.MemState) {
	t.Helper()
	loadSome(t, rand.New(rand.NewPCG(1, 1)), s, -1)
	check(t, s.Check(ctx))
	if dbDigest(t, s.DB, dir) != want.Digest() {
		t.Fatal("the state differs from the log")
	}
}

func catchUp(t testing.TB, s *State, b store.Backend) {
	t.Helper()
	l := must[*metalog.Log](t)(metalog.Open(ctx, metalog.Config{Backend: b, Space: testSpace, Host: "h", State: s}))
	check(t, l.CatchUp(ctx))
	check(t, l.Close(ctx))
}

func TestOpenAgain(t *testing.T) {
	tiny(t)
	w := newWorld(t, 21, metalog.NewMemState())
	mem := w.actors[0].st.(*metalog.MemState)
	w.run(80)
	dir := t.TempDir()
	open := func() *State { return must[*State](t)(Open(ctx, Config{Store: Store{w.b, testSpace}, Dir: dir})) }

	// Without a checkpoint all comes from the log.
	s := open()
	catchUp(t, s, w.b)
	same(t, s, dir, mem)
	if s.source() != nil {
		t.Error("there is a checkpoint")
	}
	check(t, s.Close())

	// A state that is a bit older applies the log, and keeps what it had loaded.
	w.run(20)
	writeCheckpoint(t, w)
	w.run(20)
	s = open()
	if pos := must[metalog.Position](t)(s.Position(ctx)); pos.Seq != loadRoot(t, w.b).Checkpoint.Seq {
		t.Errorf("at %d after Open", pos.Seq)
	}
	if _, err := s.DB.ReadDir(ctx, metalog.RootIno, "", 1); err != nil {
		t.Errorf("a folder was unloaded: %v", err)
	}
	catchUp(t, s, w.b)
	same(t, s, dir, mem)
	check(t, s.Close())

	// One that is behind the truncated log starts from the checkpoint.
	w.run(40)
	writeCheckpoint(t, w)
	truncate(t, w.b)
	s = open()
	if pos := must[metalog.Position](t)(s.Position(ctx)); pos.Seq != loadRoot(t, w.b).Checkpoint.Seq {
		t.Errorf("at %d after Open", pos.Seq)
	}
	w.run(10)
	catchUp(t, s, w.b)
	same(t, s, dir, mem)
	check(t, s.Close())

	// And one that belongs to another space is refused, and not replaced.
	other := newWorld(t, 22, metalog.NewMemState())
	other.run(10)
	writeCheckpoint(t, other)
	_, err := Open(ctx, Config{Store: Store{other.b, testSpace}, Dir: dir})
	wantErr(t, err, metalog.ErrForked)
	s = open()
	same(t, s, dir, mem)
	check(t, s.Close())
}

// TestReload: a machine sleeps while the log is truncated. It loads the
// checkpoint, and a transaction whose outcome it does not know is found there.
func TestReload(t *testing.T) {
	tiny(t)
	w := newWorld(t, 23, metalog.NewMemState())
	w.run(60)
	writeCheckpoint(t, w)
	dir := t.TempDir()
	s := openState(t, w.b, dir)

	// It sends two transactions. One lands, but it does not hear of it.
	sleeper := &flaky{Backend: w.b}
	cfg := metalog.Config{Backend: sleeper, Space: testSpace, Host: "s", State: s}
	l := must[*metalog.Log](t)(metalog.Open(ctx, cfg))
	check(t, l.CatchUp(ctx))
	stream := metalog.NewID()
	mkdir := func(n uint64) metalog.Request {
		return metalog.Request{ID: metalog.TxnID{Stream: stream, N: n}, Ops: []metalog.Op{&metalog.Create{
			Inode: metalog.Inode{Ino: 1000 + n, Parent: metalog.RootIno, Name: fmt.Sprintf("upload-%d", n), Type: metalog.TypeDir},
		}}}
	}
	landed, open := mkdir(1), mkdir(2)
	check(t, l.Close(ctx))
	_, err := w.actors[0].l.Commit(ctx, landed) // the same request, as the store saw it
	check(t, err)

	w.run(60)
	writeCheckpoint(t, w)
	truncate(t, w.b)
	w.run(10)

	l, err = metalog.Open(ctx, cfg)
	if err == nil {
		err = l.CatchUp(ctx)
		check(t, l.Close(ctx))
	}
	wantErr(t, err, metalog.ErrNeedCheckpoint)
	if Recovery(err) != Reload {
		t.Fatal("no reload")
	}
	check(t, s.Reload(ctx))
	l = must[*metalog.Log](t)(metalog.Open(ctx, cfg))
	defer l.Close(ctx)
	for _, r := range []metalog.Request{landed, open} {
		r.Resubmit = true
		res := must[metalog.Result](t)(l.Commit(ctx, r))
		if res.Duplicate != (r.ID.N == 1) {
			t.Errorf("transaction %d: %+v", r.ID.N, res)
		}
	}
	for n := range 2 {
		if e := must[nsdb.Entry](t)(s.Lookup(ctx, metalog.RootIno, fmt.Sprintf("upload-%d", n+1))); e.Ino != uint64(1001+n) {
			t.Errorf("entry is %+v", e)
		}
	}
	w.run(0)
	same(t, s, dir, w.actors[0].st.(*metalog.MemState))
}

// TestRebuild: a damaged database is replaced from the checkpoint and the log.
func TestRebuild(t *testing.T) {
	tiny(t)
	w := memWorld(t, 24)
	dir := t.TempDir()
	cfg := Config{Store: Store{w.b, testSpace}, Dir: dir}
	s := must[*State](t)(Open(ctx, cfg))
	catchUp(t, s, w.b)
	loadSome(t, w.r, s, 5)
	check(t, s.Condemn(ErrMismatch))
	_, err := s.Checkpoint(ctx, nil)
	if Recovery(err) != Rebuild {
		t.Fatalf("no rebuild after %v", err)
	}
	check(t, s.Close())
	s = openState(t, w.b, dir)
	if a := s.MovedAside(); a == nil {
		t.Error("the old database was not moved aside")
	}
	catchUp(t, s, w.b)
	same(t, s, dir, w.actors[0].st.(*metalog.MemState))
}

// TestBadSegment: an intact segment that breaks the state stops everything. It is
// never skipped, neither by a mount nor by a checkpoint.
func TestBadSegment(t *testing.T) {
	w := memWorld(t, 25)
	pos := must[metalog.Position](t)(w.actors[0].l.Position(ctx))
	bad := &metalog.Segment{
		Header: metalog.Header{Seq: pos.Seq + 1, Nonce: metalog.NewID(), Prev: pos.Nonce, Writer: metalog.NewID()},
		Txns: []metalog.Txn{{ID: metalog.TxnID{Stream: metalog.NewID(), N: 1}, Records: []metalog.Record{
			&metalog.RemoveRecord{Ino: 12345, At: metalog.Place{Parent: 1, Name: "never"}},
		}}},
	}
	body := must[[]byte](t)(bad.Encode())
	old := rootBytes(t, w.b)
	check(t, w.b.Put(ctx, metalog.SegmentKey(testSpace, bad.Seq), bytes.NewReader(body), int64(len(body))))

	_, _, err := Write(ctx, Store{w.b, testSpace}, WriteOptions{})
	wantErr(t, err, metalog.ErrDiverged)
	if rootBytes(t, w.b) != old {
		t.Error("ROOT was changed")
	}
	dir := t.TempDir()
	run := func() error {
		s, l, err := Mount(ctx, Config{Store: Store{w.b, testSpace}, Dir: dir})
		if err != nil {
			return err
		}
		return errors.Join(l.Close(ctx), s.Close())
	}
	// A machine that has not loaded the folder in question may go on for now: for
	// all it knows the file was there.
	err = run()
	for range 3 {
		if Recovery(err) != Rebuild {
			break
		}
		err = run()
	}
	if err != nil && Recovery(err) != Stop {
		t.Errorf("mount says %v", err)
	}
}

// TestOldPacksGone: the pages of the checkpoint in use are deleted.
func TestOldPacksGone(t *testing.T) {
	tiny(t)
	w := memWorld(t, 26)
	mem := w.actors[0].st.(*metalog.MemState)
	dir := t.TempDir()
	s := openState(t, w.b, dir)
	s.c.most = 0 // nothing stays in memory
	old := s.source()
	slackBytes = 0
	var gone []string
	for round := 0; round < size(12, 6) || len(gone) == 0; round++ {
		if round == 40 {
			t.Fatal("no pack was dropped")
		}
		w.run(30)
		writeCheckpoint(t, w)
		in := packsOf(openReader(t, w.b))
		gone = slices.DeleteFunc(packsOf(old), func(k string) bool { return slices.Contains(in, k) })
	}
	for _, k := range gone {
		check(t, w.b.Delete(ctx, k))
	}
	// It is too old to load from the new one.
	var err error
	for _, dir := range w.inos {
		if err = s.Load(ctx, []*metalog.NotLoadedError{{Ino: dir}}); err != nil {
			break
		}
	}
	wantErr(t, err, ErrBehind)
	if Recovery(err) != Retry {
		t.Error("that passes")
	}
	catchUp(t, s, w.b)
	same(t, s, dir, mem) // finds the new one by itself
	if s.source() == old {
		t.Error("still on the old one")
	}
	// If the current one lacks a pack, that is damage.
	check(t, w.b.Delete(ctx, pack.Key(testSpace, s.source().at.Root.Pack)))
	_, err = Open(ctx, Config{Store: Store{w.b, testSpace}, Dir: t.TempDir()})
	wantErr(t, err, ErrGone)
	if Recovery(err) != Stop {
		t.Error("there is nothing to wait for")
	}
}

// TestBusyMount: everything at once: readers, checkpoints, newer checkpoints and
// commits of others.
func TestBusyMount(t *testing.T) {
	tiny(t)
	w := newWorld(t, 27, metalog.NewMemState())
	w.run(150)
	writeCheckpoint(t, w)
	dir := t.TempDir()
	s, l, err := Mount(ctx, Config{Store: Store{w.b, testSpace}, Dir: dir, Host: "h"})
	check(t, err)
	inos := append([]uint64(nil), w.inos...)
	var wg sync.WaitGroup
	stop := make(chan struct{})
	run := func(fn func(r *rand.Rand) error) {
		wg.Go(func() {
			r := rand.New(rand.NewPCG(27, rand.Uint64()))
			for {
				select {
				case <-stop:
					return
				default:
				}
				if err := fn(r); err != nil {
					t.Error(err)
					return
				}
			}
		})
	}
	for range 4 {
		run(func(r *rand.Rand) error {
			_, err := s.ReadDir(ctx, inos[r.IntN(len(inos))], "", 100)
			if errors.Is(err, fs.ErrNotExist) || errors.Is(err, nsdb.ErrNotDir) {
				err = nil
			}
			return err
		})
		run(func(r *rand.Rand) error {
			_, err := s.Stat(ctx, inos[r.IntN(len(inos))])
			if errors.Is(err, fs.ErrNotExist) {
				err = nil
			}
			return err
		})
		run(func(r *rand.Rand) error { // someone who gives up
			ctx, cancel := context.WithTimeout(ctx, time.Duration(r.IntN(300))*time.Microsecond)
			defer cancel()
			_, _ = s.ReadDir(ctx, inos[r.IntN(len(inos))], "", 100)
			return nil
		})
	}
	run(func(*rand.Rand) error { return l.CatchUp(ctx) })
	run(func(*rand.Rand) error { _, err := s.Advance(ctx); return err })
	run(func(*rand.Rand) error {
		_, err := s.Checkpoint(ctx, nil)
		if errors.Is(err, ErrSuperseded) || errors.Is(err, ErrNothingNew) {
			err = nil
		}
		return err
	})
	for range size(12, 5) {
		w.run(10)
		if _, _, err := Write(ctx, Store{w.b, testSpace}, WriteOptions{}); err != nil && !errors.Is(err, ErrSuperseded) && !errors.Is(err, ErrNothingNew) {
			t.Error(err)
		}
	}
	close(stop)
	wg.Wait()
	check(t, l.CatchUp(ctx))
	same(t, s, dir, w.actors[0].st.(*metalog.MemState))
	check(t, l.Close(ctx))
	check(t, s.Close())
}

// TestMountRequests: a mount uses each thing it has fetched, and loads no more
// than the top folder.
func TestMountRequests(t *testing.T) {
	w := memWorld(t, 28)
	b := scaletest.Wrap(w.b)
	n := int64(loadEnd(t, w.b) - loadRoot(t, w.b).Checkpoint.Seq)
	s, l, err := Mount(ctx, Config{Store: Store{b, testSpace}, Dir: t.TempDir(), Host: "h"})
	check(t, err)
	t.Logf("%d segments after the checkpoint: %s", n, b.Snapshot())
	if got := b.Snapshot().Requests(); got > n+8 {
		t.Errorf("%d requests", got)
	}
	if got := s.Status(); got.Position-got.Checkpoint != uint64(n) || got.Records == 0 || got.LastWriter.IsZero() {
		t.Errorf("status is %+v", got)
	}
	// Without the pages there is no mount, though this process has seen them all.
	f := b.Inject(&scaletest.Fault{Op: scaletest.OpGet, Match: b.IsMetaPack})
	if _, _, err := Mount(ctx, Config{Store: Store{b, testSpace}, Dir: t.TempDir()}); err == nil || f.Fired() == 0 {
		t.Errorf("mounted without pages: %v", err)
	}
	b.ClearFaults()
	// Close stops what is read ahead.
	b.SetAllLatency(time.Hour)
	s.c = newClient(b, testSpace, 0)
	s.source().c = s.c
	s.mu.Lock()
	s.ahead = false
	s.mu.Unlock()
	s.readAhead([]nsdb.Entry{{Ino: metalog.RootIno, Type: metalog.TypeDir}})
	b.SetAllLatency(0)
	check(t, l.Close(ctx))
	check(t, s.Close())
}

func TestPolicy(t *testing.T) {
	now := time.Unix(1e9, 0)
	p := DefaultPolicy
	for _, c := range []struct {
		name string
		s    Status
		want bool
	}{
		{"nothing", Status{Position: 5, Checkpoint: 5}, false},
		{"first", Status{Position: 256}, true},
		{"not yet", Status{Position: 255, LastCommit: now}, false},
		{"busy, but soon after the last", Status{Position: 1000, Checkpoint: 10, CheckpointAt: now.Add(-time.Minute), LastCommit: now}, false},
		{"busy", Status{Position: 1000, Checkpoint: 10, CheckpointAt: now.Add(-p.MinAge), LastCommit: now}, true},
		{"busy, soon after the last, but a mount gets slow", Status{Position: 10 + p.Backlog, Checkpoint: 10, CheckpointAt: now, LastCommit: now}, true},
		{"busy and large", Status{Position: 1000, Checkpoint: 10, CheckpointAt: now.Add(-p.MinAge), LastCommit: now, Files: p.LargeFiles + 1}, false},
		{"busy and large, later", Status{Position: 1000, Checkpoint: 10, CheckpointAt: now.Add(-p.LargeMinAge), LastCommit: now, Files: p.LargeFiles + 1}, true},
		{"made in ten minutes", Status{Position: 1000, Checkpoint: 10, CheckpointAt: now.Add(10 * time.Minute), LastCommit: now}, false},
		{"made next year", Status{Position: 1000, Checkpoint: 10, CheckpointAt: now.Add(9000 * time.Hour), LastCommit: now}, true},
		{"import", Status{Position: 20, Checkpoint: 10, CheckpointAt: now, LastCommit: now, Records: p.Records}, true},
		{"quiet", Status{Position: 42, Checkpoint: 10, CheckpointAt: now.Add(-time.Hour), LastCommit: now.Add(-p.Quiet)}, true},
		{"not quiet", Status{Position: 42, Checkpoint: 10, CheckpointAt: now.Add(-time.Hour), LastCommit: now.Add(-time.Second)}, false},
		{"quiet with little", Status{Position: 41, Checkpoint: 10, CheckpointAt: now.Add(-time.Hour), LastCommit: now.Add(-time.Hour)}, false},
	} {
		due, wait := p.Due(c.s, now, true)
		if due != c.want || wait != 0 {
			t.Errorf("%s: %v, %v", c.name, due, wait)
		}
		if due, wait = p.Due(c.s, now, false); due && (wait < p.Spread || wait > 2*p.Spread) {
			t.Errorf("%s: another machine waits %v", c.name, wait)
		}
	}
}

func TestPlanTruncate(t *testing.T) {
	now := time.UnixMilli(1766620800000)
	root := func(ck, floor uint64, ago time.Duration) *metalog.StoredRoot {
		r := &metalog.StoredRoot{Root: metalog.Root{LogFloor: floor}, At: now, Written: now.Add(-ago)}
		if ck > 0 {
			r.Checkpoint = &metalog.Checkpoint{Seq: ck}
		}
		if floor > 1 {
			r.LogFloorAt = now.Add(-ago).UnixMilli()
		}
		return r
	}
	updated := func(r *metalog.StoredRoot) *metalog.StoredRoot { r.Written = now; return r }
	const h = time.Hour
	for _, c := range []struct {
		name    string
		root    *metalog.StoredRoot
		earlier *metalog.StoredRoot
		stale   bool
		off     time.Duration // the local clock
		want    TruncatePlan
		err     error
	}{
		{"no checkpoint", root(0, 1, 0), nil, false, 0, TruncatePlan{}, nil},
		{"first", root(9, 1, 0), nil, false, 0, TruncatePlan{RaiseTo: 9}, nil},
		{"checkpoint of the first segment", root(1, 1, 0), nil, false, 0, TruncatePlan{}, nil},
		{"too early", root(9, 5, 46*h), nil, true, 0, TruncatePlan{Wait: 2 * h}, nil},
		{"too early to raise again", root(9, 5, 46*h), nil, false, 0, TruncatePlan{Wait: 2 * h}, nil},
		{"floor from the future", root(9, 5, -time.Second), nil, true, 0, TruncatePlan{Wait: 48*h + time.Second}, nil},
		{"delete", root(9, 5, 48*h), nil, true, 0, TruncatePlan{DeleteBelow: 5}, nil},
		{"raise again", root(9, 5, 48*h), nil, false, 0, TruncatePlan{RaiseTo: 9}, nil},
		{"nothing new", root(9, 9, 48*h), nil, false, 0, TruncatePlan{}, nil},
		{"ROOT changed just now", updated(root(9, 5, 48*h)), nil, true, 0, TruncatePlan{Wait: h}, nil},
		{"but was seen before", updated(root(9, 5, 48*h)), root(8, 5, 47*h), true, 0, TruncatePlan{DeleteBelow: 5}, nil},
		{"with another floor", updated(root(9, 5, 48*h)), root(8, 4, 47*h), true, 0, TruncatePlan{Wait: h}, nil},
		{"local clock is wrong", root(9, 5, 48*h), nil, true, h, TruncatePlan{}, metalog.ErrClock},
	} {
		got, err := planTruncate(c.root, c.earlier, c.stale, now.Add(c.off))
		if got != c.want || !errors.Is(err, c.err) {
			t.Errorf("%s: %+v, %v, want %+v, %v", c.name, got, err, c.want, c.err)
		}
	}
}

func TestTruncate(t *testing.T) {
	tiny(t)
	w := memWorld(t, 29)
	st := Store{w.b, testSpace}
	before := loadEnd(t, w.b)
	if _, err := (&Truncator{Store: st}).Run(ctx); !errors.Is(err, ErrDeletionOff) {
		t.Fatal(err)
	}
	tr := &Truncator{Store: st, Delete: true, Clock: serverClock(t, w.b)}
	refused := func(want error) {
		t.Helper()
		old := rootBytes(t, w.b)
		_, err := tr.Run(ctx)
		wantErr(t, err, want)
		if rootBytes(t, w.b) != old || loadEnd(t, w.b) != before {
			t.Fatal("something was changed")
		}
	}

	// A checkpoint that is damaged must not replace the log, wherever the damage is.
	r := openReader(t, w.b)
	run := r.tables[tInos].runs[runBase]
	ref := run[len(run)-1].ref
	key := pack.Key(testSpace, ref.Pack)
	c := newClient(w.b, testSpace, 0)
	body, _, err := c.read(ctx, key, 0, 0)
	check(t, err)
	bad := bytes.Clone(body)
	bad[ref.Off] ^= 1
	check(t, w.b.Put(ctx, key, bytes.NewReader(bad), int64(len(bad))))
	refused(ErrCorrupt)
	check(t, w.b.Put(ctx, key, bytes.NewReader(body), int64(len(body))))
	// Nor does one without a clock that can be trusted.
	tr.Clock = func() time.Time { return loadRoot(t, w.b).At.Add(time.Hour) }
	refused(metalog.ErrClock)
	tr.Clock = serverClock(t, w.b)
	// Or if there is another one after the check.
	f := &flaky{Backend: w.b}
	var other atomic.Bool
	f.before = func(_ int64, _, key string) error {
		if strings.Contains(key, "/packs/") && !other.Swap(true) {
			writeCheckpoint(t, w)
		}
		return nil
	}
	tr.Store.Backend = f
	_, err = tr.Run(ctx)
	wantErr(t, err, metalog.ErrRootChanged)

	// The check of the next one takes an hour. The wait begins after it.
	var slow atomic.Bool
	start := loadRoot(t, w.b).At
	f.before = func(_ int64, _, key string) error {
		if strings.Contains(key, "/packs/") && !slow.Swap(true) {
			pass(t, w.b, time.Hour)
		}
		return nil
	}
	ck := loadRoot(t, w.b).Checkpoint.Seq
	step := func(want TruncatePlan, left uint64) {
		t.Helper()
		got := must[TruncatePlan](t)(tr.Run(ctx))
		if (got.Wait > 0) != (want.Wait > 0) || got.RaiseTo != want.RaiseTo || got.DeleteBelow != want.DeleteBelow {
			t.Errorf("did %+v, want %+v", got, want)
		}
		if n := loadEnd(t, w.b); n != left {
			t.Errorf("%d segments left, not %d", n, left)
		}
	}
	step(TruncatePlan{RaiseTo: ck}, before)
	if at := time.UnixMilli(loadRoot(t, w.b).LogFloorAt); at.Before(start.Add(59 * time.Minute)) {
		t.Errorf("the wait began at %v, the check at %v", at, start)
	}
	// ROOT changes every hour, as with a busy lease. Another machine takes a look
	// once, long before it could do something.
	second := &Truncator{Store: st, Clock: tr.Clock}
	_, _, err = second.Plan(ctx)
	check(t, err)
	for range 47 {
		pass(t, w.b, time.Hour)
		must[*metalog.StoredRoot](t)(metalog.UpdateRoot(ctx, w.b, testSpace, loadRoot(t, w.b), func(*metalog.Root) error { return nil }))
	}
	step(TruncatePlan{Wait: 1}, before)
	pass(t, w.b, time.Hour+time.Minute)
	// One that starts now cannot know how old the floor is. This one does.
	if _, plan, err := (&Truncator{Store: st, Clock: tr.Clock}).Plan(ctx); err != nil || plan.Wait == 0 {
		t.Errorf("%+v, %v", plan, err)
	}
	if _, plan, err := second.Plan(ctx); err != nil || plan.DeleteBelow != ck {
		t.Errorf("%+v, %v", plan, err)
	}
	step(TruncatePlan{DeleteBelow: ck}, before-ck+1)
	step(TruncatePlan{}, before-ck+1)

	// The rest is enough for everybody.
	mem := w.actors[0].st.(*metalog.MemState)
	dir := t.TempDir()
	s := openState(t, w.b, dir)
	catchUp(t, s, w.b)
	same(t, s, dir, mem)
	w.run(20)
	writeCheckpoint(t, w)
	check(t, openReader(t, w.b).Verify(ctx))
}

// TestKeep: the floor is only raised to where the segments are old enough, and never
// above the checkpoint.
func TestKeep(t *testing.T) {
	w := memWorld(t, 32)
	const day = 24 * time.Hour
	old := loadRoot(t, w.b).Checkpoint.Seq
	tr := &Truncator{Store: Store{w.b, testSpace}, Delete: true, Clock: serverClock(t, w.b), Keep: 14 * day}
	plan := func() uint64 {
		t.Helper()
		_, p, err := tr.Plan(ctx)
		check(t, err)
		return p.RaiseTo
	}
	pass(t, w.b, 12*day-time.Hour)
	if to := plan(); to != 0 {
		t.Errorf("raise to %d, but nothing is old", to)
	}
	next := loadEnd(t, w.b) + 1
	w.run(20)
	pass(t, w.b, 2*time.Hour)
	if to := plan(); to != old {
		t.Errorf("raise to %d, the checkpoint is %d", to, old)
	}
	writeCheckpoint(t, w)
	if to := plan(); to != next {
		t.Errorf("raise to %d, but %d is the first that is new", to, next)
	}
	// A listing lacks some at the border, or all.
	lacks := &lacking{Backend: w.b}
	tr.Store.Backend = lacks
	for _, x := range []struct{ from, to, want uint64 }{{next, next + 2, next}, {next - 2, next + 2, next - 2}, {3, 5, next}, {1, 1 << 40, 0}} {
		lacks.from, lacks.to = metalog.SegmentKey(testSpace, x.from), metalog.SegmentKey(testSpace, x.to)
		if to := plan(); to != x.want {
			t.Errorf("raise to %d, not %d, by a listing without %d to %d", to, x.want, x.from, x.to)
		}
	}
}

// TestKeepPages: the listing has more than one page, and one segment without a time.
func TestKeepPages(t *testing.T) {
	w := memWorld(t, 33)
	const day = 24 * time.Hour
	pass(t, w.b, 13*day)
	next := loadEnd(t, w.b) + 1
	w.run(20)
	writeCheckpoint(t, w)
	for _, n := range []int{1, 3, 7} {
		p := &paged{w.b, n, ""}
		tr := &Truncator{Store: Store{p, testSpace}, Delete: true, Clock: serverClock(t, w.b), Keep: 14 * day}
		for _, want := range []uint64{next, 3} {
			if _, plan, err := tr.Plan(ctx); err != nil || plan.RaiseTo != want {
				t.Errorf("pages of %d: %+v, want %d; %v", n, plan, want, err)
			}
			p.noTime = metalog.SegmentKey(testSpace, 3)
		}
	}
}

type paged struct {
	store.Backend
	n      int
	noTime string
}

func (p *paged) ListAfter(ctx context.Context, prefix, after string, n int) ([]store.ObjectInfo, error) {
	objs, err := p.Backend.ListAfter(ctx, prefix, after, min(n, p.n))
	for i := range objs {
		if objs[i].Key == p.noTime {
			objs[i].ModTime = time.Time{}
		}
	}
	return objs, err
}

// lacking leaves out the keys from from to to in a listing.
type lacking struct {
	store.Backend
	from, to string
}

func (l *lacking) ListAfter(ctx context.Context, prefix, after string, n int) ([]store.ObjectInfo, error) {
	objs, err := l.Backend.ListAfter(ctx, prefix, after, n)
	return slices.DeleteFunc(objs, func(x store.ObjectInfo) bool { return x.Key >= l.from && x.Key < l.to }), err
}

// TestPackOfCheckpointGone: a pack of the present checkpoint is missing. That is damage,
// and the log stays.
func TestPackOfCheckpointGone(t *testing.T) {
	w := memWorld(t, 36)
	root := loadRoot(t, w.b)
	check(t, w.b.Delete(ctx, pack.Key(testSpace, root.Checkpoint.Root.Pack)))
	tr := &Truncator{Store: Store{w.b, testSpace}, Delete: true, Clock: serverClock(t, w.b)}
	if _, err := tr.Run(ctx); !errors.Is(err, ErrGone) || errors.Is(err, metalog.ErrRootChanged) || loadRoot(t, w.b).LogFloor != root.LogFloor {
		t.Errorf("%v, floor %d", err, loadRoot(t, w.b).LogFloor)
	}
}

// TestNothingCanBeDeleted: then it soon gives up, and the floor stays.
func TestNothingCanBeDeleted(t *testing.T) {
	w := memWorld(t, 35)
	n := 0
	f := &flaky{Backend: w.b, before: func(_ int64, op, _ string) error {
		if op == "delete" {
			n++
			return errRefused
		}
		return nil
	}}
	tr := &Truncator{Store: Store{f, testSpace}, Delete: true, Clock: serverClock(t, w.b)}
	must[TruncatePlan](t)(tr.Run(ctx))
	w.run(20)
	writeCheckpoint(t, w)
	pass(t, w.b, metalog.TruncateGrace+time.Minute)
	floor := loadRoot(t, w.b).LogFloor
	if floor <= 2*maxFailed+2 {
		t.Fatalf("the floor is %d, this test needs more", floor)
	}
	did, err := tr.Run(ctx)
	if wantErr(t, err, errRefused); n != maxFailed || did.Deleted > 0 || did.RaiseTo > 0 || loadRoot(t, w.b).LogFloor != floor {
		t.Errorf("%d requests, %+v", n, did)
	}

	// Every second one can: more fail than that in all, but never in a row.
	n = 0
	f.before = func(_ int64, op, _ string) error {
		if op == "delete" {
			if n++; n%2 == 0 {
				return errRefused
			}
		}
		return nil
	}
	did, err = tr.Run(ctx)
	if wantErr(t, err, errRefused); did.Deleted != int(floor)/2 || n != int(floor-1) {
		t.Errorf("%d requests, %+v, the floor was %d", n, did, floor)
	}

	// Now all can, and it says how much that was.
	w.run(20)
	writeCheckpoint(t, w)
	pass(t, w.b, metalog.TruncateGrace+time.Minute)
	left := loadEnd(t, w.b)
	size := func() (n int64) {
		for _, x := range must[[]store.ObjectInfo](t)(w.b.List(ctx, metalog.LogPrefix(testSpace))) {
			n += x.Size
		}
		return n
	}
	tr.Store.Backend = w.b
	before := size()
	did = must[TruncatePlan](t)(tr.Run(ctx))
	if did.Deleted == 0 || did.Deleted != int(left-loadEnd(t, w.b)) || did.Bytes != before-size() {
		t.Errorf("%+v, but %d bytes are gone", did, before-size())
	}
}

var errRefused = errors.New("test: access denied")

// TestTruncateNewSpace: the space is deleted and made again while the segments of
// the old one are being deleted.
func TestTruncateNewSpace(t *testing.T) {
	w := memWorld(t, 30)
	f := &flaky{Backend: w.b}
	tr := &Truncator{Store: Store{f, testSpace}, Delete: true, Clock: serverClock(t, w.b)}
	must[TruncatePlan](t)(tr.Run(ctx))
	pass(t, w.b, metalog.TruncateGrace+time.Minute)
	other := newWorld(t, 31, metalog.NewMemState())
	other.run(20)
	lists := 0
	f.after = func(_ int64, op, _ string) error {
		if op == "list" {
			if lists++; lists == 1 { // that of Plan
				become(t, w.b, other.b)
			}
		}
		return nil
	}
	n := loadEnd(t, other.b)
	_, err := tr.Run(ctx)
	wantErr(t, err, metalog.ErrForked)
	if got := loadEnd(t, w.b); got != n {
		t.Errorf("%d of %d segments of the new space are left", got, n)
	}
}

// TestNewSpaceBetweenDeletes: the same after the first DELETE of a batch. If the
// machine sleeps between two of them its own clocks show it, if they go on. If they
// do not, or it sleeps while one is on its way, the server's time in the answer does,
// and that one is the last.
func TestNewSpaceBetweenDeletes(t *testing.T) {
	other := newWorld(t, 31, metalog.NewMemState())
	other.run(20)
	n := loadEnd(t, other.b)
	for _, onItsWay := range []bool{false, true} {
		w := memWorld(t, 30)
		f := &flaky{Backend: w.b}
		tr := &Truncator{Store: Store{f, testSpace}, Delete: true, Clock: serverClock(t, w.b)}
		must[TruncatePlan](t)(tr.Run(ctx))
		pass(t, w.b, metalog.TruncateGrace+time.Minute)
		renew := func() {
			pass(t, w.b, 24*time.Hour)
			become(t, w.b, other.b)
		}
		deletes, want := 0, n
		if onItsWay {
			still := loadRoot(t, w.b).At
			tr.Clock = func() time.Time { return still }
			want--
		}
		f.before = func(_ int64, op, _ string) error {
			if op == "delete" {
				if deletes++; onItsWay && deletes == 2 {
					renew()
				}
			}
			return nil
		}
		slept := false
		f.after = func(_ int64, op, _ string) error {
			if op == "delete" && !onItsWay && !slept {
				slept = true
				// The answer arrives, and then the machine sleeps.
				clock := tr.Clock
				tr.Clock = func() time.Time {
					if tr.Clock = clock; true {
						renew()
					}
					return clock()
				}
			}
			return nil
		}
		_, err := tr.Run(ctx)
		wantErr(t, err, metalog.ErrForked)
		if got := loadEnd(t, w.b); got != want {
			t.Errorf("on its way %v: %d of %d segments of the new space are left", onItsWay, got, n)
		}
	}
}

// TestDeleteWithOldRoot: if ROOT is always too old when it arrives, Run does not go
// on for ever. If the server stops telling its time, ROOT is read for each DELETE.
func TestDeleteWithOldRoot(t *testing.T) {
	w := memWorld(t, 30)
	tr := &Truncator{Store: Store{w.b, testSpace}, Delete: true, Clock: serverClock(t, w.b)}
	must[TruncatePlan](t)(tr.Run(ctx))
	root, before := loadRoot(t, w.b), loadEnd(t, w.b)
	now := time.Now()
	tr.Clock = func() time.Time { now = now.Add(2 * time.Minute); return now }
	if err := tr.deleteBelow(ctx, root, root.LogFloor, &TruncatePlan{}); err == nil || loadEnd(t, w.b) != before {
		t.Errorf("%v, %d of %d segments left", err, loadEnd(t, w.b), before)
	}
	roots, deletes := 0, 0
	tr.Clock = nil
	tr.Store.Backend = &noTime{&flaky{Backend: w.b, before: func(_ int64, op, key string) error {
		if op == "delete" {
			deletes++
		} else if key == metalog.RootKey(testSpace) {
			roots++
		}
		return nil
	}}}
	check(t, tr.deleteBelow(ctx, root, root.LogFloor, &TruncatePlan{}))
	if deletes != int(root.LogFloor-1) || roots < deletes {
		t.Errorf("%d DELETEs, ROOT read %d times", deletes, roots)
	}
}

// noTime takes the server's time out of the answers to GET and DELETE.
type noTime struct{ store.Backend }

func (n *noTime) GetWithInfo(ctx context.Context, key string, off, size int64) (io.ReadCloser, store.ObjectInfo, error) {
	var at store.ServerTime
	return n.Backend.GetWithInfo(store.WithServerTime(ctx, &at), key, off, size)
}

func (n *noTime) Delete(ctx context.Context, key string) error {
	var at store.ServerTime
	return n.Backend.Delete(store.WithServerTime(ctx, &at), key)
}

// TestMovedIntoFolder: files that were moved while a machine had neither them nor
// the folder loaded are there when it opens the folder.
func TestMovedIntoFolder(t *testing.T) {
	w := newWorld(t, 33, metalog.NewMemState())
	a := w.actors[0]
	mkdir := func(ino, parent uint64, name string) {
		must[metalog.Result](t)(a.commit(&metalog.Create{Inode: metalog.Inode{Ino: ino, Parent: parent, Name: name, Type: metalog.TypeDir}, ParentName: "p"}))
	}
	mkdir(10, 1, "from")
	mkdir(20, 1, "to")
	for i := range uint64(20) {
		mkdir(100+i, 10, fmt.Sprintf("d%d", i))
	}
	mkdir(200, 100, "below")
	writeCheckpoint(t, w)
	dir := t.TempDir()
	s := openState(t, w.b, dir)
	for i := range uint64(20) {
		must[metalog.Result](t)(a.commit(&metalog.Rename{Ino: 100 + i, Parent: 20, Name: fmt.Sprintf("moved%02d", i), ParentName: "to"}))
	}
	catchUp(t, s, w.b)
	part := nsdb.Part{Folders: []uint64{20}}
	if missing, err := s.DB.Fill(ctx, s.source().at.Seq, part); err != nil || len(missing) != 20 {
		t.Fatalf("%d missing, %v; the test is for 20", len(missing), err)
	}
	check(t, s.loadFolder(ctx, 20))
	if es := must[[]nsdb.Entry](t)(s.DB.ReadDir(ctx, 20, "", 100)); len(es) != 20 {
		t.Errorf("%d entries", len(es))
	}
	if e := must[nsdb.Entry](t)(s.Resolve(ctx, "to/moved00/below")); e.Ino != 200 {
		t.Errorf("found %+v", e)
	}
	if es := must[[]nsdb.Entry](t)(s.ReadDir(ctx, 10, "", 100)); len(es) != 0 {
		t.Errorf("%d entries where they were", len(es))
	}
	same(t, s, dir, a.st.(*metalog.MemState))
}

// TestForkAtTheSameSegment: a bucket that was restored from a copy has the same
// log id and the same numbers, but other segments.
func TestForkAtTheSameSegment(t *testing.T) {
	w := memWorld(t, 34)
	base := loadEnd(t, w.b)
	other := store.NewMemory()
	for _, o := range must[[]store.ObjectInfo](t)(w.b.List(ctx, "")) {
		body, _, err := newClient(w.b, testSpace, 0).read(ctx, o.Key, 0, 0)
		check(t, err)
		check(t, other.Put(ctx, o.Key, bytes.NewReader(body), int64(len(body))))
	}
	for _, b := range []*store.Memory{w.b, other} {
		m := replayTo(t, b, base)
		l := must[*metalog.Log](t)(metalog.Open(ctx, metalog.Config{Backend: b, Space: testSpace, Host: "x", State: m}))
		_, err := l.Commit(ctx, metalog.Request{ID: metalog.TxnID{Stream: metalog.NewID(), N: 1}, Ops: []metalog.Op{&metalog.Create{
			Inode: metalog.Inode{Ino: metalog.NewIno(), Parent: 1, Name: "x" + metalog.NewID().String(), Type: metalog.TypeDir},
		}}})
		check(t, err)
		check(t, l.Close(ctx))
	}
	_, _, err := Write(ctx, Store{other, testSpace}, WriteOptions{})
	check(t, err)
	dir := t.TempDir()
	s := openState(t, w.b, dir)
	catchUp(t, s, w.b)
	check(t, s.Close())
	_, err = Open(ctx, Config{Store: Store{other, testSpace}, Dir: dir})
	wantErr(t, err, metalog.ErrForked)
}

// TestDamagedDB: a row that is damaged, but that the new segments do not touch,
// stops the checkpoint, because the machine cannot be trusted.
func TestDamagedDB(t *testing.T) {
	w := memWorld(t, 35)
	dir := t.TempDir()
	s := openState(t, w.b, dir)
	catchUp(t, s, w.b)
	loadSome(t, w.r, s, -1)
	var still uint64 // an inode that did not change
	was, now := replayTo(t, w.b, loadRoot(t, w.b).Checkpoint.Seq), w.actors[0].st.(*metalog.MemState)
	for _, ino := range w.inos[1:] {
		var a, b *metalog.Inode
		check(t, was.View(ctx, func(v metalog.View) (err error) { a, err = v.Inode(ino); return err }))
		check(t, now.View(ctx, func(v metalog.View) (err error) { b, err = v.Inode(ino); return err }))
		if a != nil && reflect.DeepEqual(a, b) {
			still = ino
		}
	}
	if n := damageRows(t, dir, "UPDATE entries SET v = zeroblob(length(v)) WHERE ino = ?", int64(still)); n != 1 {
		t.Fatalf("%d rows changed", n)
	}
	check(t, s.Close())
	old := rootBytes(t, w.b)
	s = openState(t, w.b, dir)
	_, err := s.Checkpoint(ctx, nil)
	wantErr(t, err, nsdb.ErrDamaged)
	rowDamage(t, err)
	if rootBytes(t, w.b) != old {
		t.Error("ROOT was changed")
	}
}
