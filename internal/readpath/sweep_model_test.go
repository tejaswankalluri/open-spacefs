package readpath

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/tejaswankalluri/open-spacefs/internal/chunkcache"
	"github.com/tejaswankalluri/open-spacefs/internal/metalog"
	"github.com/tejaswankalluri/open-spacefs/internal/pack"
	"github.com/tejaswankalluri/open-spacefs/internal/scaletest"
	"github.com/tejaswankalluri/open-spacefs/internal/store"
)

// Many readers of small files with a cache smaller than the files, while requests
// fail, bytes flip, readers give up and packs move.
func TestSweepModel(t *testing.T) {
	for seed := range uint64(6) {
		t.Run(fmt.Sprint(seed), func(t *testing.T) {
			dir := ""
			if seed%2 == 0 {
				dir = t.TempDir()
			}
			log := newFakeLog()
			var ch *chaos
			s := newSetup(t, func(o *Options) {
				o.Cache = must[*chunkcache.Cache](t)(chunkcache.Open(chunkcache.Options{Dir: dir, DiskBytes: 64 * mib, RAMBytes: 64 * mib}))
				ch = &chaos{Backend: o.Backend, rng: newRand(seed), rate: 0.3, fatal: seed >= 4, spoilt: map[string]bool{}, counts: map[string]int{}}
				o.Backend, o.Locator, o.sweeps = ch, log, 1
				o.reuse = func(b []byte) { // who still uses it, or has kept a piece, gets this
					for i := range b {
						b[i] = 0xaa
					}
				}
			})
			const files, per = 1600, 80
			fs := putFiles(t, s.mem, files, 50*kib, per)
			s.b.SetLatency(scaletest.OpGet, time.Millisecond)
			stop := make(chan struct{})
			var gc, rd sync.WaitGroup
			// Uploads of other packs at the same time, into the same buffers.
			up := putFiles(t, s.mem, 800, 50*kib, per)
			gc.Go(func() {
				for i := 0; ; i = (i + per) % 800 {
					rc, _, err := s.mem.GetWithInfo(context.Background(), pack.Key(space, up.refs[i].Pack), 0, 0)
					if err != nil {
						t.Error(err)
						return
					}
					body, _ := io.ReadAll(rc)
					s.Keep(up.refs[i].Pack, body)
					clear(body)
					select {
					case <-stop:
						return
					case <-time.After(3 * time.Millisecond):
					}
				}
			})
			gc.Go(func() {
				rng := newRand(seed + 50)
				refs := append([]pack.Ref(nil), fs.refs...)
				for {
					select {
					case <-stop:
						return
					case <-time.After(15 * time.Millisecond):
					}
					i := rng.IntN(files/per) * per
					to, err := log.move(s.mem, refs[i:i+per])
					if err != nil {
						t.Error(err)
						return
					}
					copy(refs[i:], to)
				}
			})
			var good, bad, gone atomic.Int64
			for g := range 12 {
				rd.Go(func() {
					rng := newRand(seed*100 + uint64(g))
					for range 60 {
						at := rng.IntN(files - 12)
						for i := at; i < at+12; i++ {
							f, err := s.Open(fs.c[i])
							if err != nil {
								t.Error(err)
								return
							}
							ctx, cancel := context.WithCancel(context.Background())
							if rng.IntN(8) == 0 {
								ctx, cancel = context.WithTimeout(ctx, time.Duration(rng.IntN(3000))*time.Microsecond)
							}
							off := rng.IntN(50 * kib)
							p := make([]byte, 1+rng.IntN(50*kib-off))
							n, err := f.ReadAt(ctx, p, int64(off))
							ended := ctx.Err() != nil
							cancel()
							if !bytes.Equal(p[:n], fs.data[i][off:off+n]) {
								t.Error("wrong bytes")
							}
							switch {
							case err == nil && n == len(p):
								good.Add(1)
							case ended && errors.Is(err, context.DeadlineExceeded):
								gone.Add(1)
							case ch.fatal && errors.Is(err, errChaos):
								bad.Add(1)
							default:
								t.Errorf("%d of %d: %v", n, len(p), err)
							}
							f.Close()
						}
					}
				})
			}
			rd.Wait()
			close(stop)
			gc.Wait()
			s.wantEmpty()
			eventually(t, "Keep", func() bool { return len(s.keeps) == 0 })
			cached := 0
			for _, all := range []*smallFiles{fs, up} {
				for i, ref := range all.refs {
					p := make([]byte, 50*kib)
					if _, err := s.o.Cache.ReadAt(ref.Hash, p, 0); err == nil {
						cached++
						if !bytes.Equal(p, all.data[i]) {
							t.Error("wrong bytes in the cache")
						}
					}
				}
			}
			t.Logf("%d right chunks in the cache", cached)
			t.Logf("%d good, %d failed, %d gone; %v; %+v", good.Load(), bad.Load(), gone.Load(), ch.counts, s.Stats())
			if s.Stats().Sweeps < 5 {
				t.Error("few sweeps")
			}
		})
	}
}

// Close at any moment while sweeps run, uploads are kept and readers wait.
func TestCloseAnytime(t *testing.T) {
	mem := newSetup(t)
	fs := putFiles(t, mem.mem, 600, 20*kib, 100)
	var bodies [][]byte
	for i := 0; i < 600; i += 100 {
		bodies = append(bodies, must[[]byte](t)(io.ReadAll(must[io.ReadCloser](t)(mem.mem.Get(t.Context(), pack.Key(space, fs.refs[i].Pack), 0, 0)))))
	}
	sweeps := int64(0)
	for n := range 150 {
		cache := must[*chunkcache.Cache](t)(chunkcache.Open(chunkcache.Options{RAMBytes: 64 * mib}))
		b := scaletest.Wrap(mem.mem)
		b.SetLatency(scaletest.OpGet, time.Duration(n%5)*300*time.Microsecond)
		log := newFakeLog()
		r := must[*Fetcher](t)(New(Options{Space: space, Backend: b, Cache: cache, Locator: log, Outage: time.Minute}))
		if n%7 == 6 {
			b.Inject(&scaletest.Fault{Op: scaletest.OpGet, Err: scaletest.ErrInjectedTimeout})
		}
		var wg sync.WaitGroup
		var stopped atomic.Bool // what is cached can be read after Close
		for g := range 6 {
			wg.Go(func() {
				rng := newRand(uint64(n*10 + g))
				for !stopped.Load() {
					i := rng.IntN(600)
					f, err := r.Open(fs.c[i])
					if err != nil {
						return
					}
					p := make([]byte, 20*kib)
					_, err = f.ReadAt(context.Background(), p, 0)
					f.Close()
					if errors.Is(err, ErrClosed) {
						return
					}
					if err != nil || !bytes.Equal(p, fs.data[i]) {
						t.Errorf("%v", err)
						return
					}
				}
			})
		}
		wg.Go(func() {
			for i := range 6 {
				r.Keep(fs.refs[i*100].Pack, bodies[i])
			}
		})
		time.Sleep(time.Duration(newRand(uint64(n)).IntN(6000)) * time.Microsecond)
		done := make(chan struct{})
		closed := make(chan struct{})
		go func() { r.Close(); close(closed); stopped.Store(true); wg.Wait(); close(done) }()
		select {
		case <-done:
		case <-time.After(20 * time.Second):
			select {
			case <-closed:
				t.Error("Close had returned")
			default:
			}
			buf := make([]byte, 1<<18)
			t.Fatalf("Close or a reader hangs\n%s", buf[:runtime.Stack(buf, true)])
		}
		sweeps += r.Stats().Sweeps
		check(t, cache.Close())
	}
	t.Logf("%d sweeps", sweeps)
}

// A cache that hangs while a sweep stores its chunks holds up no reader.
func TestSweepWithHungCache(t *testing.T) {
	goOn := make(chan struct{})
	var hung atomic.Int64
	s := newSetup(t, func(o *Options) { o.beforeInsert = func() { hung.Add(1); <-goOn } })
	fs := putFiles(t, s.mem, 400, 20*kib, 100)
	start := time.Now()
	s.read(fs, upTo(400)...)
	t.Logf("%v, %d GETs, %d calls hang, %+v", time.Since(start), s.gets(), hung.Load(), s.Stats())
	if time.Since(start) > 5*time.Second {
		t.Error("readers were held up")
	}
	close(goOn)
	s.wantEmpty()
}

// Two scattered reads in each of many packs: sweeps must stop at the limit.
func TestSweepsStopWithoutUse(t *testing.T) {
	s := newSetup(t)
	fs := putFiles(t, s.mem, 2000, 50*kib, 50) // 40 packs of 2.5 MB
	s.sweeps.since, s.sweeps.bytes = time.Now(), sweepWaste-20*mib
	for i := 0; i < 2000; i += 50 {
		s.read(fs, i, i+30)
		s.settle()
	}
	t.Logf("%d sweeps, %d GETs, %d MB, used %d KB", s.Stats().Sweeps, s.gets(), s.b.Snapshot().BytesDown>>20, s.sweptUsed.Load()>>10)
	if n := s.Stats().Sweeps; n < 5 || n > 25 {
		t.Errorf("%d sweeps", n)
	}
}

// A line of about 200 KB/s: the sweep ends, and there is no other for a while.
func TestSweepOnSlowLine(t *testing.T) {
	var allowed atomic.Int64
	s := newSetup(t, slowSweeps(&allowed), func(o *Options) {
		b := o.Backend
		o.Backend = &hooked{b, func(ctx context.Context, key string, off, n int64) (io.ReadCloser, store.ObjectInfo, error) {
			return b.GetWithInfo(ctx, key, off, n)
		}}
	})
	stop := time.NewTicker(50 * time.Millisecond)
	defer stop.Stop()
	go func() {
		for range 200 {
			<-stop.C
			allowed.Add(10 * kib)
		}
	}()
	fs := putFiles(t, s.mem, 300, 50*kib, 150)
	start := time.Now()
	s.read(fs, 0, 9)
	t.Logf("the reader waited %v", time.Since(start))
	if d := time.Since(start); d > 4*time.Second {
		t.Error("too long")
	}
	s.settle()
	s.read(fs, 151, 200, 250)
	if s.Stats().Sweeps != 1 || !s.sweeps.pause.After(time.Now()) {
		t.Errorf("%d sweeps, pause until %v", s.Stats().Sweeps, s.sweeps.pause)
	}
}

// TestSameFilesAgain reads a few cached files many times. That is no reason to fetch
// more that nobody reads.
func TestSameFilesAgain(t *testing.T) {
	s := newSetup(t)
	fs := putFiles(t, s.mem, 100, 50*kib, 50)
	s.read(fs, 0, 1)
	s.settle()
	for range 200 {
		s.read(fs, 0, 1, 2)
	}
	if n := s.sweptUsed.Load(); n > 200*kib {
		t.Errorf("%d KiB count as used, of 150 KiB", n/kib)
	}
	s.sweeps.bytes = sweepWaste + sweepUse*200*kib
	s.read(fs, 50, 51, 52)
	if n := s.Stats().Sweeps; n != 1 {
		t.Errorf("%d sweeps, want no more after the first", n)
	}
}

// TestEndsOfPhotos reads the start and the end of 60 files of 3 MB, 5 in each pack, whose
// last chunk is short. That says nothing about the rest of the pack.
func TestEndsOfPhotos(t *testing.T) {
	s := newSetup(t)
	rng := newRand(1)
	for range 12 {
		var parts [][]byte
		for range 5 {
			for _, n := range []int{1000 * kib, 1100 * kib, 900 * kib, 60*kib + rng.IntN(100*kib)} {
				parts = append(parts, randomBytes(rng, n))
			}
		}
		refs := putPack(t, s.mem, pack.KindData, parts...)
		for i := 0; i < len(refs); i += 4 {
			var cs []metalog.Chunk
			for _, r := range refs[i : i+4] {
				cs = append(cs, metalog.PackedChunk(r))
			}
			f := must[*File](t)(s.Open(metalog.NewContent(cs...)))
			buf := make([]byte, 128*kib)
			must[int](t)(f.ReadAt(t.Context(), buf, 0))
			must[int](t)(f.ReadAt(t.Context(), buf[:4096], f.Size()-4096))
			f.Close()
		}
	}
	s.settle()
	got := s.b.Snapshot()
	t.Logf("%d MB with %d GETs, %d sweeps", got.BytesDown/mib, got.Of(scaletest.OpGet), s.Stats().Sweeps)
	if got.BytesDown > 80*mib {
		t.Errorf("downloaded %d MB, want at most 80", got.BytesDown/mib)
	}
}

// TestBufferInUse checks that a buffer is not used again while a reader copies from it.
func TestBufferInUse(t *testing.T) {
	for _, reading := range []int{0, 1} {
		var allowed, given atomic.Int64
		allowed.Store(10)
		s := newSetup(t, slowSweeps(&allowed), func(o *Options) { o.reuse = func([]byte) { given.Add(1) } })
		fs := putFiles(t, s.mem, 10, 10*kib, 10)
		s.read(fs, 0)
		done := make(chan struct{})
		go func() { defer close(done); s.read(fs, 1) }()
		eventually(t, "the sweep", func() bool {
			s.mu.Lock()
			defer s.mu.Unlock()
			for _, w := range s.sweeps.running {
				w.readers = reading // one that has just found the sweep, in swept
				return true
			}
			return false
		})
		allowed.Store(1 << 40)
		<-done
		s.settle()
		if int(given.Load()) != 1-reading {
			t.Errorf("%d readers, and the buffer was given back %d times", reading, given.Load())
		}
	}
}

// TestFailedSweepLetsGo checks that nothing is left of the chunks that waited for a
// sweep which failed.
func TestFailedSweepLetsGo(t *testing.T) {
	var allowed atomic.Int64
	allowed.Store(10)
	s := newSetup(t, slowSweeps(&allowed), func(o *Options) { o.stallTimeout = 100 * time.Millisecond })
	fs := putFiles(t, s.mem, 10, 10*kib, 10)
	s.read(fs, 0)
	cs := must[[]*chunk](t)(s.acquire(fs.refs[1:3], true, false, nil, nil))
	var waited *fetch
	eventually(t, "chunks that wait", func() bool {
		s.mu.Lock()
		defer s.mu.Unlock()
		for _, w := range s.sweeps.running {
			if len(w.waiting) == 2 {
				waited = cs[0].f
			}
		}
		return waited != nil
	})
	s.wantChunk(cs[0], fs.data[1])
	s.wantChunk(cs[1], fs.data[2])
	if waited.ctx.Err() == nil {
		t.Error("the fetch that waited for the sweep has not ended")
	}
	s.releaseAll(cs)
	s.wantEmpty()
}
