package checkpoint

import (
	"context"
	"errors"
	"flag"
	"math/rand/v2"
	"testing"

	"github.com/tejaswankalluri/open-spacefs/internal/metalog"
	"github.com/tejaswankalluri/open-spacefs/internal/nsdb"
	"github.com/tejaswankalluri/open-spacefs/internal/pack"
)

// checkCheckpoint compares the checkpoint that ROOT names with the reference.
func checkCheckpoint(t testing.TB, w *world) *Reader {
	t.Helper()
	r := openReader(t, w.b)
	check(t, r.Verify(ctx))
	if readerDigest(t, r) != replayTo(t, w.b, r.at.Seq).Digest() {
		t.Fatalf("%s differs from the log", r)
	}
	return r
}

var worlds = flag.Int("worlds", 1, "factor for the number of random histories")

func wrapCommit(fn func([]metalog.Op) error) func(context.Context, []metalog.Op) error {
	if fn == nil {
		return nil
	}
	return func(_ context.Context, ops []metalog.Op) error { return fn(ops) }
}

func (a *actor) relocateOps(ops []metalog.Op) error {
	_, err := a.commit(ops...)
	return err
}

// TestRandomWorlds: several machines, full and partly loaded, work on a space, and
// any of them writes checkpoints. Each checkpoint is what the log says, and so is a
// machine that starts from it.
func TestRandomWorlds(t *testing.T) {
	tiny(t)
	var written, folded, unknown, compared, waited int
	for seed := range uint64(*worlds * size(2, 1)) {
		r := rand.New(rand.NewPCG(seed, 11))
		fullDir := t.TempDir()
		full := must[*nsdb.DB](t)(nsdb.Open(fullDir))
		mem := metalog.NewMemState()
		w := newWorld(t, seed, mem, full)
		dirs := map[*State]string{}
		join := func() *State {
			dir := t.TempDir()
			s := openState(t, w.b, dir)
			dirs[s] = dir
			w.join(s)
			return s
		}
		for round := range size(10, 6) {
			w.run(12)
			a := w.actors[r.IntN(len(w.actors))]
			if round%4 == 1 { // a new machine that has hardly loaded anything
				a = w.join(openState(t, w.b, t.TempDir()))
				check(t, a.l.CatchUp(ctx))
				w.actors = w.actors[:len(w.actors)-1]
			}
			var stats *Stats
			var err error
			commit := a.relocateOps
			if r.IntN(3) == 0 {
				commit = nil
			}
			switch st := a.st.(type) {
			case *State:
				stats, err = st.Checkpoint(ctx, wrapCommit(commit))
			case *nsdb.DB:
				_, stats, err = Write(ctx, Store{w.b, testSpace}, WriteOptions{DB: st, Commit: wrapCommit(commit)})
			default:
				_, stats, err = Write(ctx, Store{w.b, testSpace}, WriteOptions{})
			}
			if err != nil {
				t.Fatalf("seed %d round %d: %v", seed, round, err)
			}
			written++
			folded += stats.Folded
			unknown += stats.Unknown
			compared += stats.Inodes
			checkCheckpoint(t, w)
			if round%3 == 0 {
				join()
			}
			for _, a := range w.actors { // some go over to it, some later
				if s, ok := a.st.(*State); ok && r.IntN(2) == 0 {
					if done := must[bool](t)(s.Advance(ctx)); !done {
						waited++
					}
					loadSome(t, r, s, r.IntN(4))
				}
			}
		}
		w.run(20)
		want := mem.Digest()
		if dbDigest(t, full, fullDir) != want {
			t.Fatalf("seed %d: the full database differs", seed)
		}
		for s, dir := range dirs {
			loadSome(t, r, s, -1)
			check(t, s.Check(ctx))
			if dbDigest(t, s.DB, dir) != want {
				t.Fatalf("seed %d: a machine that started from a checkpoint differs", seed)
			}
		}
	}
	t.Logf("%d checkpoints, %d files folded, %d inodes compared, %d not loaded, %d waits", written, folded, compared, unknown, waited)
	if !raceOn && (folded == 0 || unknown == 0 || compared == 0) {
		t.Error("the test did not get to all it is for")
	}
}

// TestRandomFolds is the same without databases, so it gets much further. It also
// starts now and then from the log alone, and checks that all the ways to change a
// table are used.
func TestRandomFolds(t *testing.T) {
	tiny(t)
	var second, reused, moved, dropped, flushed int
	for seed := range uint64(*worlds * size(3, 2)) {
		r := rand.New(rand.NewPCG(seed, 12))
		states := []metalog.State{metalog.NewMemState()}
		if seed%4 == 0 { // writers who compete leave each other gaps, which takes time
			states = append(states, metalog.NewMemState())
		}
		w := newWorld(t, seed, states...)
		ref := metalog.NewMemState()
		check(t, ref.Init(ctx, loadRoot(t, w.b).LogID))
		at := uint64(0)
		var last *Reader
		for range size(12, 8) {
			w.run([]int{5, 40, 120}[r.IntN(3)])
			o := WriteOptions{}
			if r.IntN(2) == 0 {
				o.Commit = wrapCommit(w.actors[0].relocateOps)
			}
			root, stats, err := Write(ctx, Store{w.b, testSpace}, o)
			if errors.Is(err, ErrNothingNew) {
				continue
			}
			check(t, err)
			x := must[*Reader](t)(OpenReader(ctx, Store{w.b, testSpace}, root, 0))
			check(t, x.Verify(ctx))
			for ; at < x.at.Seq; at++ {
				check(t, ref.Apply(ctx, readSegment(t, w.b, at+1)))
			}
			if readerDigest(t, x) != ref.Digest() {
				t.Fatalf("seed %d: %s differs from the log", seed, x)
			}
			for id := tEntries; id <= lastTable; id++ {
				if len(x.tables[id].runs[runChanges]) > 0 {
					second++
				} else if last != nil && len(last.tables[id].runs[runChanges]) > 0 {
					flushed++
				}
				if last == nil {
					continue
				}
				old := map[pack.Ref]bool{}
				eachRef(last.top, last.tables, func(r pack.Ref) { old[r] = true })
				eachRef(x.top, x.tables, func(r pack.Ref) {
					if old[r] {
						reused++
					}
				})
			}
			if stats.Moved > 0 {
				moved++
			}
			dropped, last = dropped+len(x.top.dropped), x
		}
	}
	t.Logf("%d second runs, %d of them merged, %d pages used again, %d compactions, %d packs dropped", second, flushed, reused, moved, dropped)
	if !raceOn && (second == 0 || flushed == 0 || reused == 0 || moved == 0 || dropped == 0) {
		t.Error("the test did not get to all it is for")
	}
}
