package chunkcache

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"
)

// All kinds at once on a full disk cache of the smallest size that takes unread
// chunks, with failing writes, removals and restarts.
func TestFourKinds(t *testing.T) {
	for _, budget := range []int64{64 << 20, 70 << 20, 100 << 20} {
		t.Run(fmt.Sprint(budget>>20), func(t *testing.T) {
			dir := t.TempDir()
			fs := &faultFS{}
			o := Options{Dir: dir, DiskBytes: budget, RAMBytes: 256 << 10, RAMMaxChunk: 4 << 10, fs: fs, backoff: time.Millisecond}
			size := func(i int) int {
				switch i % 10 {
				case 0:
					return 1<<20 + i*13%(1<<20)
				case 1, 2, 3:
					return 100<<10 + i*17%(150<<10)
				}
				return 1 + i*7919%(20<<10)
			}
			for round := range 3 {
				c := mustOpen(t, o)
				t.Logf("segment %d KiB, limit %d KiB", c.disk.segSize>>10, c.disk.limit>>10)
				var work, watch sync.WaitGroup
				stop := make(chan struct{})
				var peak int64
				watch.Go(func() {
					rng := rand.New(rand.NewPCG(uint64(round), 9))
					for {
						select {
						case <-stop:
							set(&fs.write, nil)
							set(&fs.remove, nil)
							return
						case <-time.After(5 * time.Millisecond):
						}
						peak = max(peak, dirSize(t, dir), c.Stats().DiskBytes)
						if round == 1 {
							set(&fs.write, nil)
							set(&fs.remove, nil)
							fs.partial.Store(rng.IntN(2) == 0)
							switch rng.IntN(8) {
							case 0:
								set(&fs.write, syscall.ENOSPC)
							case 1:
								set(&fs.write, syscall.EIO)
							case 2:
								set(&fs.remove, syscall.EIO)
							}
						}
					}
				})
				var hits, tried atomic.Int64
				for g := range 6 {
					work.Go(func() {
						rng := rand.New(rand.NewPCG(uint64(g), uint64(round)))
						for range 500 {
							at := rng.IntN(1500)
							if rng.IntN(2) == 0 {
								at = rng.IntN(60)
							}
							var batch []Chunk
							for j := at; j < at+1+rng.IntN(4); j++ {
								batch = append(batch, chunkOf(uint64(j), size(j)))
							}
							var err error
							switch g {
							case 0, 1:
								err = c.PutAhead(batch)
							case 2:
								err = c.PutSaved(batch)
							case 3:
								err = c.PutBatch(batch)
							default:
								ch := batch[0]
								off := rng.IntN(len(ch.Data))
								p := make([]byte, min(len(ch.Data)-off, 1+rng.IntN(200<<10)))
								tried.Add(1)
								if _, e := c.ReadAt(ch.Hash, p, int64(off)); e == nil {
									hits.Add(1)
									if !bytes.Equal(p, ch.Data[off:off+len(p)]) {
										t.Error("wrong bytes")
									}
								} else if !errors.Is(e, ErrNotCached) {
									t.Error(e)
								}
							}
							if err != nil {
								t.Error(err)
							}
						}
					})
				}
				work.Wait()
				close(stop)
				watch.Wait()
				st := c.Stats()
				t.Logf("round %d: peak %d of %d, %d/%d hits, held %v; %+v", round, peak, budget, hits.Load(), tried.Load(),
					[]int64{c.disk.held(0), c.disk.held(1), c.disk.held(2), c.disk.held(3)}, st)
				if peak > budget {
					t.Errorf("peak %d over %d", peak, budget)
				}
				if st.DiskEvictions == 0 {
					t.Error("no evictions")
				}
				time.Sleep(c.disk.failed + 20*time.Millisecond)
				// The cache works again: each kind can store.
				for i, put := range []func([]Chunk) error{c.PutAhead, c.PutSaved, c.PutBatch} {
					ch := chunkOf(uint64(900000+round*10+i), 200<<10)
					if err := put([]Chunk{ch}); err != nil || !c.Contains(ch.Hash) {
						t.Errorf("kind %d cannot store: %v", i, err)
					}
				}
				ch := chunkOf(3, size(3))
				if got, err := c.GetOrFill(context.Background(), ch.Hash, int64(len(ch.Data)), fillFrom(ch)); err != nil || !bytes.Equal(got, ch.Data) {
					t.Error("fill", err)
				}
				checkInvariants(t, c)
				c.Close()
			}
		})
	}
}

// TestAheadGoesFirst checks that a normal chunk pushes out what nobody has asked for,
// before anything else, and that a segment with many read ones becomes a normal one.
func TestAheadGoesFirst(t *testing.T) {
	c := mustOpen(t, Options{Dir: t.TempDir(), DiskBytes: 128 << 20, RAMBytes: -1})
	defer c.Close()
	d, n := c.disk, uint64(0)
	add := func(put func([]Chunk) error, segments int) (all []Chunk) {
		for i := int64(0); i < int64(segments)*d.segSize; i += 1 << 20 {
			ch := chunkOf(n, 1<<20)
			n++
			if err := put([]Chunk{ch}); err != nil {
				t.Fatal(err)
			}
			all = append(all, ch)
		}
		return all
	}
	normal := add(c.PutBatch, 3)
	ahead := add(c.PutAhead, 3)
	if len(d.sealed[kindAhead]) < 2 {
		t.Fatal("too few segments")
	}
	for _, ch := range ahead[:int(d.segSize>>20)-1] { // the first segment
		if _, err := c.ReadAt(ch.Hash, make([]byte, 1<<20), 0); err != nil {
			t.Fatal(err)
		}
	}
	first, second := d.sealed[kindAhead][0], d.sealed[kindAhead][1]
	d.evictOne(keepAll)
	if first.kind != kindProbation || first.dead {
		t.Error("the segment that was read is not a normal one")
	}
	d.evictOne(keepAll)
	if !second.dead {
		t.Error("the segment that nobody has read is still there")
	}
	for _, ch := range append(normal, ahead[:3]...) {
		if !c.Contains(ch.Hash) {
			t.Error("a normal chunk went first")
			break
		}
	}
}

// TestLittleAheadGoesFirst is the same for less than the share of unread chunks.
func TestLittleAheadGoesFirst(t *testing.T) {
	c := mustOpen(t, Options{Dir: t.TempDir(), DiskBytes: 128 << 20, RAMBytes: -1})
	defer c.Close()
	d := c.disk
	for i := uint64(0); int64(i)<<20 < 3*d.segSize; i++ {
		if err := c.PutBatch([]Chunk{chunkOf(i, 1<<20)}); err != nil {
			t.Fatal(err)
		}
	}
	for i := uint64(100); len(d.sealed[kindAhead]) == 0; i++ {
		if err := c.PutAhead([]Chunk{chunkOf(i, 1<<20)}); err != nil {
			t.Fatal(err)
		}
	}
	if d.held(kindAhead) >= unreadLimit(d.limit) {
		t.Fatal("too much")
	}
	ahead := d.sealed[kindAhead][0]
	if d.overShare(kindAhead) == kindAhead {
		t.Error("unread chunks push out their own kind below their share")
	}
	d.evictOne(keepAll)
	if !ahead.dead {
		t.Error("a normal chunk went before one that nobody has asked for")
	}
}

// TestManyStarts puts a little of each kind into the cache in each run.
func TestManyStarts(t *testing.T) {
	o := Options{Dir: t.TempDir(), DiskBytes: 256 << 20, RAMBytes: -1}
	var all []Chunk
	for run := range uint64(60) {
		c := mustOpen(t, o)
		for i, put := range []func([]Chunk) error{c.PutBatch, c.PutAhead, c.PutSaved} {
			ch := chunkOf(run*3+uint64(i), 10<<10)
			if err := put([]Chunk{ch}); err != nil {
				t.Fatal(err)
			}
			all = append(all, ch)
		}
		if n := len(*c.disk.segs.Load()); n > 4 {
			t.Fatalf("%d segments after %d starts", n, run+1)
		}
		checkInvariants(t, c)
		c.Close()
	}
	c := mustOpen(t, o)
	defer c.Close()
	mustServe(t, c, all)
}
