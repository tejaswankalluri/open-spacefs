package chunkcache

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// chunkOf returns a deterministic chunk for a seed.
func chunkOf(seed uint64, size int) Chunk {
	b := make([]byte, size)
	_, _ = rand.NewChaCha8([32]byte{byte(seed), byte(seed >> 8), byte(seed >> 16), byte(seed >> 24)}).Read(b)
	return Chunk{sha256.Sum256(b), b}
}

func mustOpen(t testing.TB, o Options) *Cache {
	t.Helper()
	c, err := Open(o)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { c.Close() })
	return c
}

// smallOpts is a tiny disk-only cache with 64 KiB segments.
func smallOpts(dir string) Options {
	return Options{Dir: dir, DiskBytes: 2 << 20, RAMBytes: -1, segmentBytes: 64 << 10}
}

// dirSize is what the directory really occupies: allocated blocks or length,
// whichever is larger.
func dirSize(t testing.TB, dir string) int64 {
	t.Helper()
	des, err := os.ReadDir(dir)
	if err != nil {
		t.Error(err)
		return 0
	}
	total := int64(blockSize)
	for _, de := range des {
		st, err := de.Info()
		if errors.Is(err, os.ErrNotExist) {
			continue
		}
		if err != nil {
			t.Error(err)
			return 0
		}
		total += max(st.Size(), allocated(st))
	}
	return total
}

func fillFrom(ch Chunk) FillFunc {
	return func(context.Context) ([]byte, error) { return ch.Data, nil }
}

func noFill(t testing.TB) FillFunc {
	return func(context.Context) ([]byte, error) {
		t.Error("unexpected fill")
		return nil, errors.New("unexpected fill")
	}
}

func readAll(c *Cache, ch Chunk) error {
	p := make([]byte, len(ch.Data))
	if _, err := c.ReadAt(ch.Hash, p, 0); err != nil {
		return err
	}
	if !bytes.Equal(p, ch.Data) {
		return errors.New("wrong bytes")
	}
	return nil
}

func TestReadAtSemantics(t *testing.T) {
	for name, o := range map[string]Options{
		"ram": {}, "disk": {Dir: t.TempDir(), RAMBytes: -1}, "both": {Dir: t.TempDir()},
	} {
		t.Run(name, func(t *testing.T) {
			c := mustOpen(t, o)
			ch := chunkOf(1, 10_000)
			if _, err := c.ReadAt(ch.Hash, make([]byte, 1), 0); err != ErrNotCached {
				t.Fatalf("absent: %v", err)
			}
			if err := c.Put(ch.Hash, ch.Data); err != nil {
				t.Fatal(err)
			}
			ref := bytes.NewReader(ch.Data)
			for _, r := range [][2]int{{0, 10_000}, {0, 1}, {9_999, 1}, {9_999, 2}, {10_000, 1}, {20_000, 5}, {5_000, 4_096}, {3, 0}, {0, 20_000}} {
				got, want := make([]byte, r[1]), make([]byte, r[1])
				wn, _ := ref.ReadAt(want, int64(r[0]))
				gn, err := c.ReadAt(ch.Hash, got, int64(r[0]))
				if gn != wn || !bytes.Equal(got, want) {
					t.Errorf("%v: n=%d want %d", r, gn, wn)
				}
				if (err == io.EOF) != (wn < r[1]) || (err != nil && err != io.EOF) {
					t.Errorf("%v: err=%v", r, err)
				}
				fn, ferr := c.ReadOrFill(context.Background(), ch.Hash, 10_000, got, int64(r[0]), noFill(t))
				if fn != wn || ferr != err {
					t.Errorf("ReadOrFill %v: %d %v", r, fn, ferr)
				}
			}
			if _, err := c.ReadAt(ch.Hash, make([]byte, 1), -1); err == nil {
				t.Error("negative offset accepted")
			}
		})
	}
}

func TestRejectsWrongBytes(t *testing.T) {
	c := mustOpen(t, Options{Dir: t.TempDir()})
	good, bad := chunkOf(1, 5000), chunkOf(2, 5000)
	var ie *IntegrityError
	if err := c.Put(good.Hash, bad.Data); !errors.As(err, &ie) || !errors.Is(err, ErrIntegrity) {
		t.Fatalf("Put: %v", err)
	}
	if _, err := c.GetOrFill(context.Background(), good.Hash, 5000, fillFrom(bad)); !errors.Is(err, ErrIntegrity) {
		t.Fatalf("GetOrFill: %v", err)
	}
	if _, err := c.GetOrFill(context.Background(), good.Hash, 4999, fillFrom(good)); !errors.Is(err, ErrIntegrity) {
		t.Fatalf("wrong size: %v", err)
	}
	if c.Contains(good.Hash) || c.Contains(bad.Hash) {
		t.Fatal("rejected chunk was cached")
	}
	err := c.PutBatch([]Chunk{good, {good.Hash, bad.Data}, {bad.Hash, nil}, bad})
	if !errors.Is(err, ErrIntegrity) || !errors.Is(err, ErrSize) {
		t.Fatalf("PutBatch: %v", err)
	}
	if !c.Contains(good.Hash) || !c.Contains(bad.Hash) {
		t.Fatal("good chunks of a batch were not cached")
	}
	// Cached under its true size, a wrong size must still not be served.
	if _, err := c.GetOrFill(context.Background(), good.Hash, 4999, fillFrom(good)); !errors.Is(err, ErrIntegrity) {
		t.Fatalf("cached, wrong size: %v", err)
	}
}

func TestMaxChunkDefaults(t *testing.T) {
	dir := t.TempDir()
	c := mustOpen(t, Options{Dir: dir})
	big, tiny := chunkOf(1, MaxChunkSize), chunkOf(2, 1)
	if err := c.PutBatch([]Chunk{big, tiny}); err != nil {
		t.Fatal(err)
	}
	c.Close()
	c = mustOpen(t, Options{Dir: dir})
	if err := errors.Join(readAll(c, big), readAll(c, tiny)); err != nil {
		t.Fatal(err)
	}
	over := chunkOf(3, MaxChunkSize+1)
	if err := c.Put(over.Hash, over.Data); !errors.Is(err, ErrSize) {
		t.Fatal(err)
	}
}

// TestModel runs random operations against the set of chunks ever inserted. The
// cache may forget chunks but must return the right bytes, stay in budget, and
// agree with itself.
func TestModel(t *testing.T) {
	for seed := range uint64(6) {
		t.Run(fmt.Sprint(seed), func(t *testing.T) {
			t.Parallel()
			rng := rand.New(rand.NewPCG(seed, 1))
			dir := t.TempDir()
			o := smallOpts(dir)
			if seed%2 == 0 {
				o.RAMBytes, o.RAMMaxChunk = 256<<10, 8<<10
			}
			var pool []Chunk
			for i := range 600 {
				size := 1 + rng.IntN(3000)
				if i%10 == 0 {
					size = 1 + rng.IntN(63<<10)
				}
				if i%50 == 0 {
					size = 1 + rng.IntN(300<<10) // larger than a segment
				}
				pool = append(pool, chunkOf(seed<<16|uint64(i), size))
			}
			known := map[Hash]bool{}
			c := mustOpen(t, o)
			hits := 0
			for op := range 3000 {
				ch := pool[int(float64(len(pool))*rng.Float64()*rng.Float64())]
				off := rng.IntN(len(ch.Data))
				p := make([]byte, 1+rng.IntN(len(ch.Data)))
				want := ch.Data[off:min(off+len(p), len(ch.Data))]
				switch k := rng.IntN(100); {
				case k < 10:
					if err := c.Put(ch.Hash, ch.Data); err != nil {
						t.Fatal(err)
					}
					known[ch.Hash] = true
				case k < 15:
					at := rng.IntN(len(pool) - 20)
					if err := c.PutBatch(pool[at : at+20]); err != nil {
						t.Fatal(err)
					}
					for _, b := range pool[at : at+20] {
						known[b.Hash] = true
					}
				case k < 55:
					n, err := c.ReadAt(ch.Hash, p, int64(off))
					if err == ErrNotCached {
						break
					}
					hits++
					if !known[ch.Hash] || !bytes.Equal(p[:n], want) || (err != nil && err != io.EOF) {
						t.Fatalf("op %d: bad read n=%d err=%v", op, n, err)
					}
				case k < 99:
					n, err := c.ReadOrFill(context.Background(), ch.Hash, int64(len(ch.Data)), p, int64(off), fillFrom(ch))
					if !bytes.Equal(p[:n], want) || (err != nil && err != io.EOF) {
						t.Fatalf("op %d: bad fill read n=%d err=%v", op, n, err)
					}
					known[ch.Hash] = true
				default:
					c.Close()
					c = mustOpen(t, o)
				}
				if op%20 == 0 {
					if got := dirSize(t, dir); got > o.DiskBytes || c.Stats().DiskBytes > o.DiskBytes {
						t.Fatalf("op %d: %d bytes on disk, budget %d", op, got, o.DiskBytes)
					}
					checkInvariants(t, c)
				}
			}
			if hits == 0 {
				t.Fatal("test never hit")
			}
		})
	}
}

// checkInvariants compares the index and accounting with the segments. The cache
// must be idle.
func checkInvariants(t testing.TB, c *Cache) {
	t.Helper()
	c.inserts.Wait()
	d := c.disk
	d.wmu.Lock()
	defer d.wmu.Unlock()
	table := *d.segs.Load()
	var charged int64
	for _, s := range table {
		charged += s.charge
		if size, err := s.f.Size(); err != nil || size > s.charge {
			t.Fatalf("segment %d: size %d over its charge %d (%v)", s.id, size, s.charge, err)
		}
	}
	for _, z := range append(d.unread, d.zombies...) {
		charged += z.charge
	}
	if charged != d.charged || charged > d.limit {
		t.Fatalf("charged %d, counter %d, limit %d", charged, d.charged, d.limit)
	}
	for i := range d.idx.shards {
		for _, e := range d.idx.shards[i].m {
			if table[e.seg] == nil {
				t.Fatalf("index points at missing segment %d", e.seg)
			}
		}
	}
	if c.ram != nil {
		for i := range c.ram.shards {
			s := &c.ram.shards[i]
			var sum int64
			for _, e := range s.entries {
				sum += e.cost()
			}
			if sum != s.probation.bytes+s.main.bytes || sum > s.budget {
				t.Fatalf("ram shard: %d bytes, queues %d+%d, budget %d", sum, s.probation.bytes, s.main.bytes, s.budget)
			}
		}
	}
}

func TestConcurrentLoadStaysInBudget(t *testing.T) {
	dir := t.TempDir()
	o := smallOpts(dir)
	o.RAMBytes, o.RAMMaxChunk = 128<<10, 2<<10
	c := mustOpen(t, o)
	var pool []Chunk
	for i := range 1500 {
		size := 1 + i*7%5000
		if i%20 == 0 {
			size = 40 << 10
		}
		pool = append(pool, chunkOf(uint64(i), size))
	}
	stop := make(chan struct{})
	var watch, work sync.WaitGroup
	var peak int64
	watch.Add(1)
	go func() {
		defer watch.Done()
		for {
			select {
			case <-stop:
				return
			default:
			}
			peak = max(peak, dirSize(t, dir), c.Stats().DiskBytes)
		}
	}()
	for g := range 8 {
		work.Add(1)
		go func() {
			defer work.Done()
			rng := rand.New(rand.NewPCG(uint64(g), 2))
			for range 3000 {
				// Half of the reads go to a small hot set, so entries get moved.
				ch := pool[rng.IntN(len(pool))]
				if rng.IntN(2) == 0 {
					ch = pool[rng.IntN(60)]
				}
				if g == 0 {
					at := rng.IntN(len(pool) - 10)
					if err := c.PutBatch(pool[at : at+10]); err != nil {
						t.Error(err)
					}
					continue
				}
				off := rng.IntN(len(ch.Data))
				p := make([]byte, min(4096, len(ch.Data)-off))
				if _, err := c.ReadOrFill(context.Background(), ch.Hash, int64(len(ch.Data)), p, int64(off), fillFrom(ch)); err != nil {
					t.Error(err)
				} else if !bytes.Equal(p, ch.Data[off:off+len(p)]) {
					t.Error("wrong bytes")
				}
			}
		}()
	}
	work.Wait()
	close(stop)
	watch.Wait()
	c.inserts.Wait()
	st := c.Stats()
	t.Logf("peak %d of %d; %+v", peak, o.DiskBytes, st)
	if peak > o.DiskBytes {
		t.Errorf("peak usage %d over budget %d", peak, o.DiskBytes)
	}
	if st.DiskEvictions == 0 || st.DiskRewritten == 0 || st.RAMEvictions == 0 || st.DiskHits == 0 {
		t.Error("load did not exercise eviction")
	}
	if st.DiskErrors != 0 || st.DiskCorrupt != 0 {
		t.Error("unexpected disk errors")
	}
	checkInvariants(t, c)
}

func TestCloseDuringLoad(t *testing.T) {
	c := mustOpen(t, smallOpts(t.TempDir()))
	var wg sync.WaitGroup
	for g := range 4 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := range 100_000 {
				ch := chunkOf(uint64(g*50+i%50), 3000)
				got, err := c.GetOrFill(context.Background(), ch.Hash, 3000, fillFrom(ch))
				if err == ErrClosed {
					return
				}
				if err != nil || !bytes.Equal(got, ch.Data) {
					t.Errorf("read: %v", err)
					return
				}
			}
		}()
	}
	time.Sleep(20 * time.Millisecond)
	c.Close()
	wg.Wait()
	ch := chunkOf(1, 10)
	if c.Put(ch.Hash, ch.Data) != ErrClosed || c.Contains(ch.Hash) || readAll(c, ch) != ErrClosed {
		t.Error("closed cache still answers")
	}
}

func TestDirectoryLock(t *testing.T) {
	dir := t.TempDir()
	c := mustOpen(t, smallOpts(dir))
	if _, err := Open(smallOpts(dir)); !errors.Is(err, ErrLocked) {
		t.Fatalf("second open: %v", err)
	}
	c.Close()
	mustOpen(t, smallOpts(dir))
}

func TestOpenErrors(t *testing.T) {
	blocked := filepath.Join(t.TempDir(), "file")
	if err := os.WriteFile(blocked, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := Open(Options{Dir: blocked}); err == nil {
		t.Error("opened a file as directory")
	}
	if _, err := Open(Options{Dir: t.TempDir(), DiskBytes: 1000}); err == nil {
		t.Error("accepted a tiny budget")
	}
}

// ---- single flight ----

func TestSingleFlight(t *testing.T) {
	c := mustOpen(t, Options{Dir: t.TempDir()})
	ch := chunkOf(1, 300<<10)
	var fills atomic.Int32
	release := make(chan struct{})
	var wg sync.WaitGroup
	for i := range 32 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			p := make([]byte, 4096)
			off := i * 4096
			_, err := c.ReadOrFill(context.Background(), ch.Hash, 300<<10, p, int64(off), func(context.Context) ([]byte, error) {
				fills.Add(1)
				<-release
				return ch.Data, nil
			})
			if err != nil || !bytes.Equal(p, ch.Data[off:off+4096]) {
				t.Errorf("reader %d: %v", i, err)
			}
		}()
	}
	waitFor(t, func() bool { return c.Stats().Shared == 31 })
	close(release)
	wg.Wait()
	if fills.Load() != 1 {
		t.Fatalf("%d fills", fills.Load())
	}
	c.inserts.Wait()
	if len(c.flights) != 0 || len(c.inserting) != 0 || !c.bigQueue.TryAcquire(bigQueueBytes) {
		t.Fatal("flight leaked")
	}
}

func waitFor(t *testing.T, cond func() bool) {
	t.Helper()
	for deadline := time.Now().Add(10 * time.Second); !cond(); time.Sleep(time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatal("timed out")
		}
	}
}

func TestCancelledCallerLeavesOthers(t *testing.T) {
	c := mustOpen(t, Options{})
	ch := chunkOf(1, 1000)
	release := make(chan struct{})
	fill := func(ctx context.Context) ([]byte, error) {
		select {
		case <-release:
			return ch.Data, nil
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	first, cancel := context.WithCancel(context.Background())
	firstErr, second := make(chan error, 1), make(chan error, 1)
	go func() { _, err := c.GetOrFill(first, ch.Hash, 1000, fill); firstErr <- err }()
	waitFor(t, func() bool { return c.Stats().Fills == 1 })
	go func() { _, err := c.GetOrFill(context.Background(), ch.Hash, 1000, noFill(t)); second <- err }()
	waitFor(t, func() bool { return c.Stats().Shared == 1 })
	cancel()
	if err := <-firstErr; err != context.Canceled {
		t.Fatalf("cancelled caller: %v", err)
	}
	close(release)
	if err := <-second; err != nil {
		t.Fatalf("other caller: %v", err)
	}
}

func TestFillCancelledWhenNobodyWaits(t *testing.T) {
	c := mustOpen(t, Options{})
	ch := chunkOf(1, 1000)
	ctx, cancel := context.WithCancel(context.Background())
	stopped, hold := make(chan struct{}), make(chan struct{})
	got := make(chan error, 1)
	go func() {
		_, err := c.GetOrFill(ctx, ch.Hash, 1000, func(ctx context.Context) ([]byte, error) {
			<-ctx.Done()
			close(stopped)
			<-hold // slow to give up
			return nil, ctx.Err()
		})
		got <- err
	}()
	waitFor(t, func() bool { return c.Stats().Fills == 1 })
	cancel()
	<-got
	<-stopped
	// A new caller must start over, not inherit the cancelled fill.
	if _, err := c.GetOrFill(context.Background(), ch.Hash, 1000, fillFrom(ch)); err != nil {
		t.Fatal(err)
	}
	close(hold)
	waitFor(t, func() bool { return c.Stats().FillErrors == 1 })
	if !c.Contains(ch.Hash) {
		t.Fatal("late failure disturbed the cache")
	}
}

func TestFailedFillNotCached(t *testing.T) {
	c := mustOpen(t, Options{})
	ch := chunkOf(1, 1000)
	boom := errors.New("boom")
	for name, fill := range map[string]FillFunc{
		"error": func(context.Context) ([]byte, error) { return ch.Data, boom },
		"panic": func(context.Context) ([]byte, error) { panic("boom") },
	} {
		_, err := c.GetOrFill(context.Background(), ch.Hash, 1000, fill)
		if err == nil || (name == "error" && err != boom) {
			t.Fatalf("%s: %v", name, err)
		}
		if c.Contains(ch.Hash) {
			t.Fatalf("%s: cached", name)
		}
	}
	if _, err := c.GetOrFill(context.Background(), ch.Hash, 1000, fillFrom(ch)); err != nil {
		t.Fatal(err)
	}
}
