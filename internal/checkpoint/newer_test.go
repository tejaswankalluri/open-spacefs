package checkpoint

import (
	"crypto/sha256"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/tejaswankalluri/open-spacefs/internal/metalog"
	"github.com/tejaswankalluri/open-spacefs/internal/nsdb"
	"github.com/tejaswankalluri/open-spacefs/internal/store"
)

// freeze plays the first step of a repair by a later build (T6-D7): it raises the
// format of ROOT and waits. The tests of metalog do the same to a Log alone, with
// all kinds of clocks. Here no clock of this machine moves, only the server's.
type freeze struct {
	t       testing.TB
	b       *store.Memory
	off     atomic.Int64 // of the server's clock
	old     string       // ROOT before
	stone   string       // ROOT after, "" if it was not raised yet
	raised  time.Time
	objects map[string]string // when it was raised
}

// repairWait is after which time the repair reads the log.
const repairWait = 2 * metalog.RootMaxAge

func newFreeze(t testing.TB, b *store.Memory) *freeze {
	z := &freeze{t: t, b: b}
	b.SetClock(z.now)
	return z
}

func (z *freeze) now() time.Time       { return time.Now().Add(time.Duration(z.off.Load())) }
func (z *freeze) pass(d time.Duration) { z.off.Add(int64(d)) }

func (z *freeze) raise() {
	if z.stone != "" {
		return
	}
	const body = `{"freeze":{}}`
	z.old = rootBytes(z.t, z.b)
	z.stone = fmt.Sprintf(`{"magic":"open-spacefs root","format":2,"sha256":"%x","body":%s}`, sha256.Sum256([]byte("2\n"+body)), body)
	z.put(z.stone)
	z.raised, z.objects = z.now(), etags(z.t, z.b)
}

func (z *freeze) put(root string) {
	z.t.Helper()
	check(z.t, z.b.Put(ctx, metalog.RootKey(testSpace), strings.NewReader(root), int64(len(root))))
}

// kept fails if anything that was there when ROOT was raised is not the same now,
// ROOT included. New packs harm nobody. gone may allow for segments that are missing.
func (z *freeze) kept(gone func(key string) bool, segments int) {
	z.t.Helper()
	now := etags(z.t, z.b)
	for key, tag := range z.objects {
		if now[key] != tag && !(now[key] == "" && gone != nil && gone(key)) {
			z.t.Errorf("%s was changed or deleted", key)
		}
	}
	n := 0
	for key := range now {
		if z.objects[key] == "" && strings.HasPrefix(key, metalog.LogPrefix(testSpace)) {
			n++
		}
	}
	if n > segments {
		z.t.Errorf("%d new segments, want at most %d", n, segments)
	}
}

func etags(t testing.TB, b store.Backend) map[string]string {
	t.Helper()
	out := map[string]string{}
	for _, o := range must[[]store.ObjectInfo](t)(b.List(ctx, "")) {
		out[o.Key] = o.ETag
	}
	return out
}

// some is the step from one case to the next: 1 with -worlds.
func some(normal, race int) int64 {
	if *worlds > 1 {
		return 1
	}
	return int64(size(normal, race))
}

func mkdirOp(name string) *metalog.Create {
	return &metalog.Create{Inode: metalog.Inode{
		Ino: metalog.NewIno(), Parent: metalog.RootIno, Name: name, Type: metalog.TypeDir, Mode: 0o755, Mtime: 1,
	}}
}

// TestNewerRootWrite: ROOT is raised before any request of a writer. The checkpoint
// is not published then, and the later build finds its ROOT as it was.
func TestNewerRootWrite(t *testing.T) {
	tiny(t)
	w := memWorld(t, 41)
	count := &flaky{Backend: copyStore(t, w.b)}
	_, _, err := Write(ctx, Store{count, testSpace}, WriteOptions{})
	check(t, err)
	total := count.n.Load()
	refused := 0
	for n := int64(1); n <= total; n += some(3, 7) {
		b := copyStore(t, w.b)
		z := newFreeze(t, b)
		f := &flaky{Backend: b, before: func(i int64, _, _ string) error {
			if i == n {
				z.raise()
			}
			return nil
		}}
		_, _, err := Write(ctx, Store{f, testSpace}, WriteOptions{})
		if err != nil {
			wantErr(t, err, metalog.ErrUnsupported)
			if a := Recovery(err); a != Stop {
				t.Errorf("request %d: action %d after %v", n, a, err)
			}
			refused++
		} else if z.stone != "" {
			t.Errorf("request %d: published on a newer ROOT", n)
		}
		z.raise() // if the requests came in another order
		z.kept(nil, 0)
	}
	if refused == 0 {
		t.Error("no writer was stopped")
	}
}

// TestNewerRootTruncate: ROOT is raised at any request of the machine that raises
// the floor or deletes old segments, and that may fall asleep at the same moment.
// Its clock does not notice. Then no more than the DELETE that was under way comes
// after a minute, and none of a segment that the log still needs.
func TestNewerRootTruncate(t *testing.T) {
	tiny(t)
	w := memWorld(t, 42)
	sleeps := []time.Duration{0, repairWait}
	if *worlds > 1 {
		sleeps = append(sleeps, 61*time.Second, 72*time.Hour)
	}
	for _, deletes := range []bool{false, true} {
		for _, sleep := range sleeps {
			for _, after := range []bool{false, true} {
				for n := int64(1); n < 12; n += some(2, 4) {
					name := fmt.Sprintf("deletes %v, asleep for %v, request %d, after %v", deletes, sleep, n, after)
					b := copyStore(t, w.b)
					z := newFreeze(t, b)
					f := &flaky{Backend: b}
					still := time.Duration(0) // what the clock of the machine has missed
					tr := &Truncator{Store: Store{f, testSpace}, Delete: true, clock: func() time.Time { return z.now().Add(-still) }}
					if deletes {
						if plan := must[TruncatePlan](t)(tr.Run(ctx)); plan.RaiseTo == 0 {
							t.Fatalf("%+v", plan)
						}
						z.pass(metalog.TruncateGrace + time.Minute)
					}
					floor := loadRoot(t, b).LogFloor
					late, from := 0, f.n.Load()
					hook := func(i int64) error {
						if i == from+n {
							z.raise()
							still += sleep
							z.pass(sleep)
						}
						return nil
					}
					f.before = func(i int64, op, _ string) error {
						if !after {
							_ = hook(i)
						}
						if op == "delete" && z.stone != "" && z.now().Sub(z.raised) > time.Minute {
							late++
						}
						return nil
					}
					if after {
						f.after = func(i int64, _, _ string) error { return hook(i) }
					}
					_, err := tr.Run(ctx)
					if err != nil && !errors.Is(err, metalog.ErrUnsupported) && !errors.Is(err, metalog.ErrClock) {
						t.Errorf("%s: %v", name, err)
					}
					if err == nil && sleep > 0 && z.stone != "" && deletes && !slices.Contains([]int64{1, 2, 3}, n) {
						t.Errorf("%s: went on to the end", name)
					}
					z.raise() // if there were fewer requests
					if late > 1 {
						t.Errorf("%s: %d segments were deleted late", name, late)
					}
					below := func(key string) bool {
						return strings.HasPrefix(key, metalog.LogPrefix(testSpace)) && key < metalog.SegmentKey(testSpace, floor)
					}
					z.kept(below, 0)
					// Later, and awake, it does nothing at all.
					f.before, f.after = nil, nil
					still = 0
					z.pass(metalog.TruncateGrace)
					left := etags(t, b)
					_, err = tr.Run(ctx)
					wantErr(t, err, metalog.ErrUnsupported)
					if len(etags(t, b)) != len(left) {
						t.Errorf("%s: went on deleting", name)
					}
				}
			}
		}
	}
}

// TestNewerRootState: a machine with a partly loaded state meets a newer ROOT, in
// each of the positions where it can be in the log. It stops, still shows what is
// there, does not give its database up, and goes on when the drive is as before.
func TestNewerRootState(t *testing.T) {
	tiny(t)
	stop := func(t *testing.T, err error) {
		t.Helper()
		wantErr(t, err, metalog.ErrUnsupported)
		if a := Recovery(err); a != Stop {
			t.Errorf("action %d after %v", a, err)
		}
	}
	for name, c := range map[string]struct {
		// before happens after the mount, with another machine at hand.
		before func(t *testing.T, b *store.Memory, s *State, l *metalog.Log, other *actor)
		hurt   bool
	}{
		"up to date": {},
		"behind": {before: func(t *testing.T, _ *store.Memory, _ *State, _ *metalog.Log, other *actor) {
			must[metalog.Result](t)(other.commit(mkdirOp("new")))
		}},
		"behind a checkpoint": {before: func(t *testing.T, b *store.Memory, _ *State, _ *metalog.Log, other *actor) {
			must[metalog.Result](t)(other.commit(mkdirOp("new")))
			_, _, err := Write(ctx, Store{b, testSpace}, WriteOptions{})
			check(t, err)
		}},
		"ahead": {hurt: true, before: func(t *testing.T, b *store.Memory, _ *State, l *metalog.Log, _ *actor) {
			at := must[metalog.Position](t)(l.Position(ctx)).Seq
			for i := range 3 {
				must[metalog.Result](t)(l.Commit(ctx, metalog.Request{ID: metalog.TxnID{Stream: metalog.NewID(), N: 1}, Ops: []metalog.Op{mkdirOp(fmt.Sprint("lost", i))}}))
			}
			for n := at + 1; n <= at+3; n++ {
				check(t, b.Delete(ctx, metalog.SegmentKey(testSpace, n)))
			}
		}},
		"before a hole": {hurt: true, before: func(t *testing.T, b *store.Memory, _ *State, _ *metalog.Log, other *actor) {
			at := loadEnd(t, b)
			for i := range 4 {
				must[metalog.Result](t)(other.commit(mkdirOp(fmt.Sprint("new", i))))
			}
			check(t, b.Delete(ctx, metalog.SegmentKey(testSpace, at+1)))
			check(t, b.Delete(ctx, metalog.SegmentKey(testSpace, at+2)))
		}},
		// It names a folder that this machine has not loaded, so it cannot see that it
		// is wrong.
		"past a bad segment": {hurt: true, before: func(t *testing.T, b *store.Memory, s *State, l *metalog.Log, other *actor) {
			at := must[metalog.Position](t)(l.Position(ctx))
			n := mkdirOp("under").Inode
			n.Parent = unloaded(t, s, other)
			seg := &metalog.Segment{
				Header: metalog.Header{Seq: at.Seq + 1, Created: 1, Writer: metalog.NewID(), Nonce: metalog.NewID(), Prev: at.Nonce},
				Txns: []metalog.Txn{{ID: metalog.TxnID{Stream: metalog.NewID(), N: 1}, Records: []metalog.Record{
					&metalog.RemoveRecord{Ino: metalog.NewIno(), At: metalog.Place{Parent: n.Parent, Name: "never"}},
				}}},
			}
			body := must[[]byte](t)(seg.Encode())
			must[string](t)(b.PutIfAbsent(ctx, metalog.SegmentKey(testSpace, seg.Seq), body))
			check(t, l.CatchUp(ctx))
			if err := other.l.CatchUp(ctx); !errors.Is(err, metalog.ErrDiverged) {
				t.Fatalf("a full state takes the segment: %v", err)
			}
		}},
	} {
		t.Run(name, func(t *testing.T) {
			w := memWorld(t, 43)
			b := w.b
			z := newFreeze(t, b)
			dir := t.TempDir()
			cfg := Config{Store: Store{b, testSpace}, Dir: dir, Host: "s"}
			s, l, err := Mount(ctx, cfg)
			check(t, err)
			defer func() { l.Close(ctx); s.Close() }()
			if c.before != nil {
				c.before(t, b, s, l, w.actors[0])
			}
			known := must[[]nsdb.Entry](t)(s.ReadDir(ctx, metalog.RootIno, "", 1000))

			// Everything it saves goes into its write log. What is reported as done has to be
			// in the listing of the repair.
			stream := metalog.NewID()
			var wal []metalog.Request
			var done []metalog.TxnID
			n := 0
			save := func() error {
				n++
				wal = append(wal, metalog.Request{ID: metalog.TxnID{Stream: stream, N: uint64(n)}, Ops: []metalog.Op{mkdirOp(fmt.Sprint("mine", n))}})
				for len(wal) > 0 {
					if _, err := l.Commit(ctx, wal[0]); err != nil {
						wal[0].Resubmit = wal[0].Resubmit || errors.Is(err, metalog.ErrOutcomeUnknown)
						return err
					}
					done = append(done, wal[0].ID)
					wal = wal[1:]
				}
				return nil
			}
			z.raise()
			for range 3 {
				z.pass(3 * time.Minute)
				_ = save()
				_, err := s.Advance(ctx)
				stop(t, err) // it always reads ROOT
			}
			if len(done) == 0 && !c.hurt {
				t.Error("it stopped although nobody could know")
			}
			z.pass(time.Minute)
			stop(t, save())
			z.pass(repairWait - metalog.RootMaxAge)
			var found []metalog.TxnID
			for key := range etags(t, b) {
				var seq uint64
				if _, err := fmt.Sscanf(strings.TrimPrefix(key, metalog.LogPrefix(testSpace)), "%x", &seq); err == nil && strings.HasPrefix(key, metalog.LogPrefix(testSpace)) {
					for _, x := range readSegment(t, b, seq).Txns {
						found = append(found, x.ID)
					}
				}
			}
			for _, id := range done {
				if !slices.Contains(found, id) {
					t.Errorf("%d was reported as done, but the listing does not have it", id.N)
				}
			}

			z.objects = etags(t, b)
			for range 2 {
				z.pass(48 * time.Hour)
				_, err := l.HasNew(ctx)
				stop(t, err)
				stop(t, l.CatchUp(ctx))
				stop(t, save())
				_, err = s.Checkpoint(ctx, nil)
				stop(t, err)
				stop(t, s.Reload(ctx))
				if a, err := s.Examine(ctx, err); a != Stop {
					t.Errorf("Examine says %d, %v", a, err)
				}
			}
			// All can still be read, also what was not loaded.
			if again := must[[]nsdb.Entry](t)(s.ReadDir(ctx, metalog.RootIno, "", 1000)); len(again) < len(known) {
				t.Errorf("%d entries, there were %d", len(again), len(known))
			}
			if !c.hurt {
				check(t, readTree(s))
			}
			at := must[metalog.Position](t)(s.Position(ctx))
			check(t, l.Close(ctx))
			check(t, s.Close())
			for range 2 { // a new process gets nowhere, and leaves the database alone
				_, _, err := Mount(ctx, cfg)
				stop(t, err)
				_, err = Open(ctx, cfg)
				stop(t, err)
			}
			z.kept(nil, 0)
			db := must[*nsdb.DB](t)(nsdb.Open(dir))
			if now := must[metalog.Position](t)(db.Position(ctx)); now != at || db.MovedAside() != nil {
				t.Errorf("the database was at %d and is at %d, moved aside: %+v", at.Seq, now.Seq, db.MovedAside())
			}
			check(t, db.Close())
			if c.hurt {
				return
			}

			// The repair was called off.
			z.put(z.old)
			z.pass(time.Hour)
			s, l, err = Mount(ctx, cfg)
			check(t, err)
			open := wal
			for i := range open {
				open[i].Resubmit = true
			}
			check(t, save())
			other := w.actors[0]
			check(t, other.l.CatchUp(ctx))
			for i := 1; i <= n; i++ {
				e := must[nsdb.Entry](t)(s.Lookup(ctx, metalog.RootIno, fmt.Sprint("mine", i)))
				if other.inode(e.Ino) == nil {
					t.Errorf("the other machine does not have mine%d", i)
				}
			}
			same(t, s, dir, replayTo(t, b, loadEnd(t, b)))
		})
	}
}

// unloaded returns a folder that is in the log but not loaded in s.
func unloaded(t testing.TB, s *State, full *actor) uint64 {
	t.Helper()
	for _, ino := range full.w.inos {
		n := full.inode(ino)
		if n == nil || n.Type != metalog.TypeDir || ino == metalog.RootIno {
			continue
		}
		var need *metalog.NotLoadedError
		err := s.DB.View(ctx, func(v metalog.View) error {
			_, err := v.Child(ino, "never")
			return err
		})
		if errors.As(err, &need) {
			return ino
		}
	}
	t.Fatal("everything is loaded")
	return 0
}

func readTree(s *State) error {
	dirs := []uint64{metalog.RootIno}
	for len(dirs) > 0 {
		es, err := s.ReadDir(ctx, dirs[0], "", 1000)
		if err != nil {
			return err
		}
		dirs = dirs[1:]
		for _, e := range es {
			if e.Type == metalog.TypeDir {
				dirs = append(dirs, e.Ino)
			}
		}
	}
	return nil
}
