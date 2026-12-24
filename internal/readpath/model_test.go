package readpath

import (
	"bytes"
	"context"
	"errors"
	"io"
	"math/rand/v2"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/tejaswankalluri/open-spacefs/internal/chunkcache"
	"github.com/tejaswankalluri/open-spacefs/internal/metalog"
	"github.com/tejaswankalluri/open-spacefs/internal/pack"
	"github.com/tejaswankalluri/open-spacefs/internal/store"
)

type modelFile struct {
	data []byte
	c    metalog.Content
}

// modelWorld makes files from a common pool of chunks of all kinds. It returns
// the refs of each data pack for compaction.
func modelWorld(t *testing.T, rng *rand.Rand, b store.Backend) ([]modelFile, [][]pack.Ref) {
	type piece struct {
		data []byte
		c    metalog.Chunk
	}
	var pool []piece
	var packs [][]pack.Ref
	size := func() int {
		switch rng.IntN(4) {
		case 0:
			return 1 + rng.IntN(100)
		case 1, 2:
			return 40*kib + rng.IntN(40*kib)
		}
		return 1 + rng.IntN(10*kib)
	}
	for range 10 {
		var parts [][]byte
		for range 4 + rng.IntN(12) {
			parts = append(parts, randomBytes(rng, size()))
		}
		refs := putPack(t, b, pack.KindData, parts...)
		packs = append(packs, refs)
		for i, ref := range refs {
			pool = append(pool, piece{parts[i], metalog.PackedChunk(ref)})
		}
	}
	for range 6 {
		d := randomBytes(rng, size())
		pool = append(pool, piece{d, putLegacy(t, b, d)})
	}
	packedPool := len(pool)
	for range 6 {
		d := randomBytes(rng, 1+rng.IntN(3000))
		pool = append(pool, piece{d, metalog.InlineChunk(d)})
	}

	var files []modelFile
	for i := range 12 {
		var f modelFile
		var chunks []metalog.Chunk
		from := len(pool)
		if i%3 == 2 {
			from = packedPool // pages take no inline chunks
		}
		for range rng.IntN(60) {
			p := pool[rng.IntN(from)]
			for range 1 + rng.IntN(5)/4*3 { // some are repeated
				if len(f.data) < mib {
					f.data = append(f.data, p.data...)
					chunks = append(chunks, p.c)
				}
			}
		}
		f.c = metalog.NewContent(chunks...)
		if i%3 == 2 && len(chunks) > 0 {
			f.c = paged(t, b, f.c, 1+rng.IntN(5))
		}
		files = append(files, f)
	}
	big := randomBytes(rng, 4*mib+100*kib) // more than the cache takes in one piece
	return append(files, modelFile{big, metalog.NewContent(putLegacy(t, b, big))}), packs
}

// TestModel compares random reads with a plain byte slice while requests fail,
// bodies break off, bytes flip and packs are compacted away. The cache is so small
// that it evicts all the time.
func TestModel(t *testing.T) {
	for _, fatal := range []bool{false, true} {
		for seed := range uint64(3) {
			t.Run(map[bool]string{false: "survivable", true: "fatal"}[fatal], func(t *testing.T) {
				t.Parallel()
				model(t, seed, fatal)
			})
		}
	}
}

func model(t *testing.T, seed uint64, fatal bool) {
	rng := newRand(seed)
	log := newFakeLog()
	var ch *chaos
	disk := ""
	if seed%2 == 0 {
		disk = t.TempDir()
	}
	cache := must[*chunkcache.Cache](t)(chunkcache.Open(chunkcache.Options{Dir: disk, DiskBytes: mib, RAMBytes: 64 * kib}))
	s := newSetup(t, func(o *Options) {
		ch = &chaos{
			Backend: o.Backend, rng: newRand(seed + 100), rate: 0.25, fatal: fatal,
			spoilt: map[string]bool{}, counts: map[string]int{},
		}
		o.Backend, o.Locator, o.Cache = ch, log, cache
		o.Fetches, o.FetchBytes, o.Readahead, o.InsertQueue = 6, 2*mib, mib, mib
	})
	files, packs := modelWorld(t, rng, s.mem)

	stop := make(chan struct{})
	var gc sync.WaitGroup
	gc.Add(1)
	go func() {
		defer gc.Done()
		rng := newRand(seed + 200)
		moves := make([]int, len(packs))
		for {
			select {
			case <-stop:
				return
			case <-time.After(20 * time.Millisecond):
			}
			i := rng.IntN(len(packs))
			// On a busy machine a fetch may meet each move of its pack. It must
			// survive maxMoves of them.
			if moves[i]++; moves[i] > maxMoves {
				continue
			}
			to, err := log.move(s.mem, packs[i])
			if err != nil {
				t.Error(err)
				return
			}
			packs[i] = to
		}
	}()

	rounds := 25
	if raceEnabled { // each byte copied costs about 50 times as much
		rounds = 10
	}
	var readers sync.WaitGroup
	var failed, cancelled, good atomic.Int64
	for g := range 8 {
		readers.Add(1)
		go func() {
			defer readers.Done()
			rng := newRand(seed*1000 + uint64(g))
			for range rounds {
				mf := files[rng.IntN(len(files)-1)]
				if rng.IntN(50) == 0 {
					mf = files[len(files)-1]
				}
				f, err := s.Open(mf.c)
				if err != nil {
					t.Error(err)
					return
				}
				off, step := 0, 1+rng.IntN(60*kib)
				random := rng.IntN(2) == 0
				for range 20 {
					if random {
						off, step = rng.IntN(len(mf.data)+10), rng.IntN(100*kib)
					}
					ctx, cancel := context.WithCancel(context.Background())
					if rng.IntN(10) == 0 {
						ctx, cancel = context.WithTimeout(context.Background(), time.Duration(rng.IntN(2000))*time.Microsecond)
					}
					p := bytes.Repeat([]byte{0xAA}, step)
					n, err := f.ReadAt(ctx, p, int64(off))
					ended := ctx.Err() != nil
					cancel()
					want := mf.data[min(off, len(mf.data)):min(off+step, len(mf.data))]
					if n > len(want) || !bytes.Equal(p[:n], want[:n]) {
						t.Errorf("wrong bytes: read %d at %d of %d", step, off, len(mf.data))
						return
					}
					switch {
					case err == nil && n == step, err == io.EOF && n == len(want) && off+n == max(off, len(mf.data)):
						good.Add(1)
					case ended && errors.Is(err, context.DeadlineExceeded):
						cancelled.Add(1)
					case fatal && errors.Is(err, errChaos):
						failed.Add(1)
					default:
						t.Errorf("read %d at %d of %d: %d bytes, %v", step, off, len(mf.data), n, err)
						return
					}
					off += n
				}
				f.Close()
			}
		}()
	}
	readers.Wait()
	close(stop)
	gc.Wait()
	s.wantEmpty()

	st := s.Stats()
	t.Logf("seed %d: %d good, %d failed, %d cancelled; faults %v, %d catch-ups; %+v",
		seed, good.Load(), failed.Load(), cancelled.Load(), ch.counts, log.catchUps, st)
	if good.Load() == 0 || st.Resumed == 0 || st.Reread == 0 || st.Moved == 0 {
		t.Error("the run did not exercise resuming, reading again and moving")
	}
	if fatal && failed.Load() == 0 {
		t.Error("no read failed")
	}
}
