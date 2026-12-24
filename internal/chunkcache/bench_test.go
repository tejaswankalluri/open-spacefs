package chunkcache

import (
	"context"
	"fmt"
	"math/rand/v2"
	"os"
	"runtime"
	"testing"
	"time"
)

// benchRead reads random aligned pieces. shift moves them off the 4 KiB grid, as
// chunk boundaries in the middle of a file do.
func benchRead(b *testing.B, ramBytes int64, chunks, chunkSize, readSize, shift int) {
	dir := b.TempDir()
	c := mustOpen(b, Options{Dir: dir, DiskBytes: 1 << 30, RAMBytes: ramBytes})
	set := make([]Chunk, chunks)
	for i := range set {
		set[i] = chunkOf(uint64(i), chunkSize)
	}
	if err := c.PutBatch(set); err != nil {
		b.Fatal(err)
	}
	read := func(p []byte, rng *rand.Rand) {
		h := set[rng.IntN(chunks)].Hash
		off := rng.IntN((chunkSize-shift)/readSize)*readSize + shift
		if n, err := c.ReadAt(h, p, int64(off)); n != readSize || err != nil {
			b.Error(n, err)
		}
	}
	b.Run("serial", func(b *testing.B) {
		b.SetBytes(int64(readSize))
		b.ReportAllocs()
		p, rng := make([]byte, readSize), rand.New(rand.NewPCG(1, 1))
		for b.Loop() {
			read(p, rng)
		}
	})
	b.Run("parallel", func(b *testing.B) {
		b.SetBytes(int64(readSize))
		b.ReportAllocs()
		b.RunParallel(func(pb *testing.PB) {
			p, rng := make([]byte, readSize), rand.New(rand.NewPCG(rand.Uint64(), 1))
			for pb.Next() {
				read(p, rng)
			}
		})
	})
}

func BenchmarkRAMHit4K(b *testing.B)    { benchRead(b, 128<<20, 2000, 16<<10, 4<<10, 0) }
func BenchmarkDiskHit4K(b *testing.B)   { benchRead(b, -1, 100, 1<<20, 4<<10, 0) }
func BenchmarkDiskHit128K(b *testing.B) { benchRead(b, -1, 100, 1<<20, 128<<10, 0) }

func BenchmarkDiskHit4KUnaligned(b *testing.B)   { benchRead(b, -1, 100, 1<<20, 4<<10, 1234) }
func BenchmarkDiskHit128KUnaligned(b *testing.B) { benchRead(b, -1, 100, 1<<20, 128<<10, 1234) }

func BenchmarkFill1M(b *testing.B) {
	c := mustOpen(b, Options{Dir: b.TempDir(), DiskBytes: 256 << 20, RAMBytes: -1})
	set := make([]Chunk, 512) // twice the budget: every fill misses and evicts
	for i := range set {
		set[i] = chunkOf(uint64(i), 1<<20)
	}
	b.SetBytes(1 << 20)
	p, i := make([]byte, 128<<10), 0
	for b.Loop() {
		ch := set[i%len(set)]
		i++
		if _, err := c.ReadOrFill(context.Background(), ch.Hash, 1<<20, p, 0, fillFrom(ch)); err != nil {
			b.Fatal(err)
		}
	}
}

// TestMillionEntries measures memory per entry and restart time. Run it with
// CHUNKCACHE_MILLION=1; it writes about 200 MB to the temp directory.
func TestMillionEntries(t *testing.T) {
	if os.Getenv("CHUNKCACHE_MILLION") == "" {
		t.Skip("set CHUNKCACHE_MILLION=1 to run")
	}
	const n = 1_000_000
	heap := func() uint64 {
		runtime.GC()
		var m runtime.MemStats
		runtime.ReadMemStats(&m)
		return m.HeapAlloc
	}
	dir := t.TempDir()
	base := heap()
	c := mustOpen(t, Options{Dir: dir, RAMBytes: -1})
	start := time.Now()
	batch := make([]Chunk, 0, 1000)
	for i := range n {
		if batch = append(batch, chunkOf(uint64(i), 100)); len(batch) == cap(batch) {
			if err := c.PutBatch(batch); err != nil {
				t.Fatal(err)
			}
			batch = batch[:0]
		}
	}
	t.Logf("filled in %v", time.Since(start))
	report := func(what string) {
		used := heap() - base
		t.Logf("%s: %.1f MB heap, %.0f bytes/entry", what, float64(used)/1e6, float64(used)/n)
	}
	report("live")
	crashed := crashCopy(t, dir)
	c.Close()
	for name, dir := range map[string]string{"clean": dir, "crash": crashed} {
		c = nil
		base = heap()
		start = time.Now()
		c = mustOpen(t, Options{Dir: dir, RAMBytes: -1})
		t.Logf("%s restart: %v", name, time.Since(start))
		report(fmt.Sprintf("after %s restart", name))
		if got := c.Stats().DiskEntries; got != n {
			t.Errorf("%d entries", got)
		}
		c.Close()
	}
}
