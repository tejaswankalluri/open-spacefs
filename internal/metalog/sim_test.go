package metalog

import (
	"context"
	"flag"
	"fmt"
	"math/rand/v2"
	"slices"
	"sync"
	"testing"
	"time"
)

var long = flag.Bool("long", false, "run the long simulations")

// simJitter is how far latencies vary, in percent up and down.
var simJitter time.Duration = 25

type simResult struct {
	commits, ops  int
	elapsed       time.Duration
	wins          []int           // segments per writer
	maxWait, p50  time.Duration   // of one operation, scaled
	perWriterMax  []time.Duration // scaled
	puts, gets    int64
	lists, headed int64
}

// simulate runs writers with callers that each commit one small file after
// another. Latencies are those of the owner's bucket divided by scale; the
// results are scaled back. If slow is not 0, the first writer's requests take
// that many times longer.
func simulate(t testing.TB, writers, callers int, scale, dur, slow time.Duration) simResult {
	mem := newSpace(t)
	about := func(d time.Duration) func() time.Duration {
		return func() time.Duration { return (d*(100-simJitter)/100 + rand.N(d*2*simJitter/100+1)) / scale }
	}
	res := simResult{wins: make([]int, writers), perWriterMax: make([]time.Duration, writers)}
	ctx, cancel := context.WithTimeout(context.Background(), dur/scale)
	defer cancel()
	var mu sync.Mutex
	var waits []time.Duration
	var wg sync.WaitGroup
	backends := make([]*faulty, writers)
	ids := map[ID]int{}
	start := time.Now()
	for w := range writers {
		extra := time.Duration(1)
		if w == 0 && slow > 0 {
			extra = slow
		}
		// cond sleeps before and after the write: 1 s in all.
		backends[w] = &faulty{Backend: mem, putDelay: about(500 * time.Millisecond * extra), getDelay: about(450 * time.Millisecond * extra)}
		m := newMachine(t, backends[w], fmt.Sprintf("h%d", w), func(l *Log) { l.turns.limit = maxPause / scale })
		ids[m.l.writer] = w
		dir := newDir(RootIno, fmt.Sprintf("d%d", w))
		for c := range callers {
			stream := NewID()
			wg.Go(func() {
				for i := uint64(0); ctx.Err() == nil; i++ {
					ops := []Op{newFile(RootIno, fmt.Sprintf("w%d-%d-%d", w, c, i), "x")}
					if c == 0 && i == 0 {
						ops = append(ops, dir)
					}
					began := time.Now()
					_, err := m.l.Commit(ctx, Request{ID: TxnID{stream, i + 1}, Ops: ops})
					d := time.Since(began) * scale
					mu.Lock()
					if err == nil {
						res.ops++
						waits = append(waits, d)
					}
					res.perWriterMax[w] = max(res.perWriterMax[w], d) // an unfinished wait counts too
					mu.Unlock()
				}
			})
		}
	}
	wg.Wait()
	res.elapsed = time.Since(start) * scale
	for _, s := range readLog(t, mem) {
		res.commits++
		res.wins[ids[s.Writer]]++
	}
	slices.Sort(waits)
	if len(waits) > 0 {
		res.p50, res.maxWait = waits[len(waits)/2], slices.Max(res.perWriterMax)
	}
	for _, b := range backends {
		res.puts += b.puts.Load()
		res.gets += b.gets.Load()
		res.lists += b.lists.Load()
		res.headed += b.stats.Load()
	}
	return res
}

func (r simResult) String() string {
	s := r.elapsed.Seconds()
	n := float64(max(r.commits, 1))
	return fmt.Sprintf("%.2f commits/s, %.0f ops/s, wait p50 %.1fs max %.1fs, wins %v; per commit %.1f PUT %.1f GET %.1f LIST %.1f HEAD",
		float64(r.commits)/s, float64(r.ops)/s, r.p50.Seconds(), r.maxWait.Seconds(), r.wins,
		float64(r.puts)/n, float64(r.gets)/n, float64(r.lists)/n, float64(r.headed)/n)
}

func TestSimulate(t *testing.T) {
	if !*long {
		t.Skip("needs -long")
	}
	for _, tc := range []struct {
		writers, callers int
		scale, dur, slow time.Duration
	}{
		{1, 50, 25, 300 * time.Second, 0},
		{2, 50, 25, 300 * time.Second, 0},
		{10, 50, 25, 300 * time.Second, 0},
		{3, 50, 25, 300 * time.Second, 2},
		{10, 50, 25, 600 * time.Second, 2},
		{1, 5000, 10, 60 * time.Second, 0},
		{10, 500, 10, 100 * time.Second, 0},
	} {
		r := simulate(t, tc.writers, tc.callers, tc.scale, tc.dur, tc.slow)
		t.Logf("%2d writers with %d callers, first writer %dx slower: %s", tc.writers, tc.callers, max(tc.slow, 1), r)
	}
}

// TestNobodyStarves is the short form of TestSimulate. The bound is loose, as
// the machine may be busy.
func TestNobodyStarves(t *testing.T) {
	r := simulate(t, 4, 5, 50, 90*time.Second, 0)
	t.Log(r)
	for w, n := range r.wins {
		if n*20 < r.commits {
			t.Errorf("writer %d got %d of %d segments", w, n, r.commits)
		}
	}
}
