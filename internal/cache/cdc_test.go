package cache

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"math/rand"
	"os"
	"sort"
	"sync"
	"testing"
	"time"
)

// --- variable-geometry BlockSource ---

type varChunk struct{ off, length int64 }

type varSrc struct {
	mu      sync.Mutex
	data    []byte
	chunks  []varChunk // sorted, contiguous, cover [0,size)
	fetches map[int64]int
	scale   int64 // manifest scale (BlockSize): target for CDC
}

func newVarSrc(scale int64, lens ...int64) *varSrc {
	var data []byte
	var chunks []varChunk
	var off int64
	for _, ln := range lens {
		chunk := make([]byte, ln)
		for i := range chunk {
			chunk[i] = byte((off + int64(i)) / 256)
		}
		chunks = append(chunks, varChunk{off: off, length: ln})
		data = append(data, chunk...)
		off += ln
	}
	return &varSrc{data: data, chunks: chunks, fetches: map[int64]int{}, scale: scale}
}

func (s *varSrc) Size() int64 { return int64(len(s.data)) }

func (s *varSrc) BlockSize() int64 { return s.scale }

func (s *varSrc) ChunkAt(off int64) (idx, coff, clen int64, ok bool) {
	if off < 0 || off >= int64(len(s.data)) || len(s.chunks) == 0 {
		return 0, 0, 0, false
	}
	i := sort.Search(len(s.chunks), func(i int) bool {
		return s.chunks[i].off+s.chunks[i].length > off
	})
	if i >= len(s.chunks) || off < s.chunks[i].off {
		return 0, 0, 0, false
	}
	return int64(i), s.chunks[i].off, s.chunks[i].length, true
}

func (s *varSrc) ReadBlock(_ context.Context, idx int64) ([]byte, error) {
	s.mu.Lock()
	s.fetches[idx]++
	s.mu.Unlock()
	if idx < 0 || idx >= int64(len(s.chunks)) {
		return nil, fmt.Errorf("out of range")
	}
	c := s.chunks[idx]
	out := make([]byte, c.length)
	copy(out, s.data[c.off:c.off+c.length])
	return out, nil
}

func (s *varSrc) fetchCount(idx int64) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.fetches[idx]
}

func newVarReader(c *Cache, src BlockSource, uuid string) *CachedReader {
	r, err := NewCachedReader(c, src, "sp", uuid, 1, ReaderOpts{MaxReadahead: 4})
	if err != nil {
		panic(err)
	}
	return r
}

// coldRead drains [0,size) through the reader to fill every chunk.
func coldRead(t testing.TB, r *CachedReader, size int64) {
	t.Helper()
	buf := make([]byte, 256<<10)
	for off := int64(0); off < size; {
		n, err := r.ReadAt(buf, off)
		off += int64(n)
		if err == io.EOF {
			break
		}
		if err != nil {
			t.Fatalf("cold read: %v", err)
		}
	}
}

func TestVariableChunkReadAtExact(t *testing.T) {
	c, db := openTestCache(t, 64<<20, 4)
	// Non-uniform CDC-style chunks around a 1 MiB scale.
	src := newVarSrc(1<<20, 768<<10, 1536<<10, 512<<10, 1280<<10, 300<<10)
	r := newVarReader(c, src, "uuid-var")
	defer r.Close()

	// Cold sub-chunk read inside chunk 1 (miss → one fetch of chunk 1).
	buf := make([]byte, 100)
	off := int64(768<<10 + 123)
	if _, err := r.ReadAt(buf, off); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(buf, src.data[off:off+100]) {
		t.Fatal("sub-chunk range mismatch")
	}
	if got := src.fetchCount(1); got != 1 {
		t.Fatalf("chunk 1 fetches = %d, want 1", got)
	}

	// Window spanning every CDC boundary to EOF in one ReadAt.
	off = int64(768<<10 - 50)
	big := make([]byte, src.Size()-off)
	if _, err := r.ReadAt(big, off); err != nil && err != io.EOF {
		t.Fatal(err)
	}
	if !bytes.Equal(big, src.data[off:]) {
		t.Fatal("cross-chunk range mismatch")
	}

	// Presence rows carry chunk offsets, not idx*size.
	for i, ch := range src.chunks {
		rows, err := db.SQL().Query(`SELECT off, len FROM blocks_cached WHERE file_uuid='uuid-var' AND idx=?`, i)
		if err != nil {
			t.Fatal(err)
		}
		if !rows.Next() {
			rows.Close()
			t.Fatalf("chunk %d has no presence row", i)
		}
		var gotOff, gotLen int64
		if err := rows.Scan(&gotOff, &gotLen); err != nil {
			rows.Close()
			t.Fatal(err)
		}
		rows.Close()
		if gotOff != ch.off || gotLen != ch.length {
			t.Errorf("chunk %d row = (off %d, len %d), want (%d, %d)", i, gotOff, gotLen, ch.off, ch.length)
		}
	}
}

func TestVariableChunkSubBlockNoRefetch(t *testing.T) {
	c, _ := openTestCache(t, 64<<20, 4)
	src := newVarSrc(1<<20, 768<<10, 1536<<10, 512<<10)
	r := newVarReader(c, src, "uuid-prefill")
	defer r.Close()

	coldRead(t, r, src.Size())
	src.mu.Lock()
	src.fetches = map[int64]int{}
	src.mu.Unlock()

	// Small reads everywhere, incl. across boundaries: zero network.
	for _, off := range []int64{0, 100, 768<<10 - 1, 768 << 10, 2000 << 10} {
		buf := make([]byte, 64)
		n, err := r.ReadAt(buf, off)
		if err != nil || n != 64 {
			t.Fatalf("off %d: n=%d err=%v", off, n, err)
		}
		if !bytes.Equal(buf, src.data[off:off+64]) {
			t.Fatalf("off %d content mismatch", off)
		}
	}
	// Tail short read clamps with io.EOF.
	tail := make([]byte, 64)
	n, err := r.ReadAt(tail, src.Size()-7)
	if n != 7 || err != io.EOF {
		t.Fatalf("tail: n=%d err=%v", n, err)
	}
	if !bytes.Equal(tail[:n], src.data[src.Size()-7:]) {
		t.Fatal("tail content mismatch")
	}
	src.mu.Lock()
	defer src.mu.Unlock()
	if len(src.fetches) != 0 {
		t.Errorf("warm reads fetched: %v", src.fetches)
	}
}

func TestVariableChunkEvictionPunchesByOff(t *testing.T) {
	// Budget fits ~2 chunks; three variable chunks force one eviction.
	// Fill under a roomy budget (background kicks no-op), then tighten it
	// so the direct evictToTarget below is fully deterministic.
	lens := []int64{1 << 20, 2 << 20, 1 << 20}
	c, db := openTestCache(t, 64<<20, 0)
	src := newVarSrc(1<<20, lens...)
	r := newVarReader(c, src, "uuid-evict")
	defer r.Close()

	coldRead(t, r, src.Size())
	// The live reader pins its file: release the pin (reader stays usable)
	// so eviction can actually consider these rows.
	if err := r.Release(); err != nil {
		t.Fatal(err)
	}
	// Budget for chunks 1+2 plus slack: eviction must drop exactly the two
	// oldest (0, then 1). Deterministic ages defeat same-second ties.
	old := time.Now().Add(-time.Hour)
	for i, age := range []time.Time{old, old.Add(time.Minute), old.Add(2 * time.Minute)} {
		if _, err := db.SQL().Exec(`UPDATE blocks_cached SET last_access=? WHERE file_uuid='uuid-evict' AND idx=?`, age.Unix(), i); err != nil {
			t.Fatal(err)
		}
	}
	// The background evictor reads the budget under evictMu; tighten it only
	// after the ages are set so either sweep picks the same victims.
	c.evictMu.Lock()
	c.opts.BudgetBytes = (3 << 20) + 100
	c.evictMu.Unlock()
	c.evictToTarget()

	for _, idx := range []int64{0, 1} {
		if ok, _ := db.IsBlockCached("sp", "uuid-evict", idx, 1); ok {
			t.Fatalf("chunk %d survived eviction", idx)
		}
	}
	if ok, _ := db.IsBlockCached("sp", "uuid-evict", 2, 1); !ok {
		t.Fatal("newest chunk wrongly evicted")
	}
	// The survivor stays byte-exact at its chunk offset (placement by off,
	// not idx*size — misplacement would surface here), adjacent to punched
	// holes.
	f, err := os.Open(c.FilePath("sp", "uuid-evict"))
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	ch := src.chunks[2]
	got := make([]byte, ch.length)
	if _, err := f.ReadAt(got, ch.off); err != nil && err != io.EOF {
		t.Fatalf("survivor unreadable: %v", err)
	}
	if !bytes.Equal(got, src.data[ch.off:ch.off+ch.length]) {
		t.Fatal("survivor bytes misplaced")
	}
	// Evicted chunk re-serves on demand (miss → refetch).
	buf := make([]byte, 64)
	if _, err := r.ReadAt(buf, 10); err != nil {
		t.Fatalf("evicted chunk re-read: %v", err)
	}
	if !bytes.Equal(buf, src.data[10:74]) {
		t.Fatal("evicted chunk re-read mismatch")
	}
	if got := src.fetchCount(0); got < 2 {
		t.Errorf("evicted chunk fetches = %d, want ≥2 (fill + refill)", got)
	}
}

func TestVariableChunkStaleness(t *testing.T) {
	c, _ := openTestCache(t, 64<<20, 0)
	src := newVarSrc(1<<20, 768<<10, 1536<<10)
	r := newVarReader(c, src, "uuid-stale")
	defer r.Close()

	coldRead(t, r, src.Size())
	if _, err := c.ReadBlock("sp", "uuid-stale", 1, src.chunks[1].off, src.chunks[1].length, 1); err != nil {
		t.Fatalf("warm chunk unreadable: %v", err)
	}
	// A manifest version bump invalidates every chunk row of the file.
	if _, err := c.ReadBlock("sp", "uuid-stale", 1, src.chunks[1].off, src.chunks[1].length, 2); err == nil {
		t.Fatal("stale version served")
	} else if err != ErrNotCached {
		t.Fatalf("stale version err = %v, want ErrNotCached", err)
	}
}

func TestReadaheadVariableChunks(t *testing.T) {
	c, _ := openTestCache(t, 64<<20, 4)
	// Twelve ~1 MiB uneven chunks.
	src := newVarSrc(1<<20,
		900<<10, 1100<<10, 700<<10, 1300<<10, 1024<<10, 800<<10,
		1200<<10, 950<<10, 1050<<10, 850<<10, 1150<<10, 1000<<10)
	r := newVarReader(c, src, "uuid-ra")
	defer r.Close()

	// Contiguous sequential walk across chunk boundaries: each read starts
	// where the last ended, growing the adaptive window and prefetching
	// ahead in bytes.
	buf := make([]byte, 512<<10)
	for i := 0; i < 6; i++ {
		if _, err := r.ReadAt(buf, int64(i)*int64(len(buf))); err != nil {
			t.Fatal(err)
		}
		time.Sleep(50 * time.Millisecond) // let prefetch goroutines land
	}
	prefetched := 0
	for idx := range src.chunks {
		if ok, _ := c.db.IsBlockCached("sp", "uuid-ra", int64(idx), 1); ok {
			prefetched++
		}
	}
	if prefetched < 5 {
		t.Errorf("readahead did not populate ahead of cursor: cached=%d/12", prefetched)
	}
	// Content stays exact through prefetched chunks.
	big := make([]byte, src.Size())
	if _, err := r.ReadAt(big, 0); err != nil && err != io.EOF {
		t.Fatal(err)
	}
	if !bytes.Equal(big, src.data) {
		t.Error("full-file content mismatch after prefetch")
	}
}

func TestUniformChunkAtMatchesDivision(t *testing.T) {
	src := newFakeSrc(10 * bs)
	for _, off := range []int64{0, 1, bs - 1, bs, 3*bs + 7, 10*bs - 1} {
		idx, coff, clen, ok := src.ChunkAt(off)
		if off >= 10*bs {
			continue
		}
		if !ok || idx != off/bs || coff != idx*bs {
			t.Errorf("off %d -> (%d,%d,%v)", off, idx, coff, ok)
		}
		if clen <= 0 {
			t.Errorf("off %d: non-positive clen %d", off, clen)
		}
	}
	if _, _, _, ok := src.ChunkAt(10 * bs); ok {
		t.Error("ChunkAt(size) should fail")
	}
	if _, _, _, ok := src.ChunkAt(-1); ok {
		t.Error("ChunkAt(-1) should fail")
	}
}

// BenchmarkWarmSubBlock measures warm 32 KiB positioned-read throughput over
// uniform 4 MiB chunks (production default geometry). M2 baseline (2026-08-25,
// macOS/Intel i3, 320 MiB file, loopback NFS+fio end-to-end): warm replay hit
// 100% with rand-1M p95 = 110 ms; the in-process
// BenchmarkWarmSubBlock then ran 2.0 ms/op. Compare runs on equal footing:
// same op size here, smaller warm set (64 MiB) to keep `go test -bench`
// fast; numbers below are recorded per run in CI logs, not asserted.
func BenchmarkWarmSubBlock(b *testing.B) {
	c, _ := openTestCache(b, 128<<20, 4)
	const scale = 4 << 20
	var lens []int64
	for i := 0; i < 16; i++ {
		lens = append(lens, scale)
	}
	src := newVarSrc(scale, lens...)
	r := newVarReader(c, src, "uuid-bench")
	defer r.Close()
	coldRead(b, r, src.Size())
	src.mu.Lock()
	src.fetches = map[int64]int{}
	src.mu.Unlock()

	const opSize = 32 << 10
	buf := make([]byte, opSize)
	rng := rand.New(rand.NewSource(1))
	size := src.Size()
	b.ResetTimer()
	b.SetBytes(opSize)
	for i := 0; i < b.N; i++ {
		off := rng.Int63n(size - opSize)
		if _, err := r.ReadAt(buf, off); err != nil {
			b.Fatal(err)
		}
	}
	b.StopTimer()
	src.mu.Lock()
	defer src.mu.Unlock()
	if len(src.fetches) != 0 {
		b.Fatalf("warm benchmark fetched from source: %v", src.fetches)
	}
}

// BenchmarkWarmSubBlockVariable is the CDC-geometry twin: uneven chunks
// averaging the same 4 MiB scale. A large delta vs BenchmarkWarmSubBlock
// would implicate offset math (binary search, sparse placement) rather than
// disk I/O, since both benchmarks are 100% warm.
func BenchmarkWarmSubBlockVariable(b *testing.B) {
	c, _ := openTestCache(b, 128<<20, 4)
	src := newVarSrc(4<<20,
		3<<20, 5<<20, 2<<20, 6<<20, 4<<20, 3909098, 4516702, 3<<20,
		5<<20, 2<<20, 4<<20, 6<<20, 3<<20, 2<<20, 4<<20, 3909098)
	r := newVarReader(c, src, "uuid-bench-var")
	defer r.Close()
	coldRead(b, r, src.Size())
	src.mu.Lock()
	src.fetches = map[int64]int{}
	src.mu.Unlock()

	const opSize = 32 << 10
	buf := make([]byte, opSize)
	rng := rand.New(rand.NewSource(2))
	size := src.Size()
	b.ResetTimer()
	b.SetBytes(opSize)
	for i := 0; i < b.N; i++ {
		off := rng.Int63n(size - opSize)
		if _, err := r.ReadAt(buf, off); err != nil {
			b.Fatal(err)
		}
	}
	b.StopTimer()
	src.mu.Lock()
	defer src.mu.Unlock()
	if len(src.fetches) != 0 {
		b.Fatalf("warm benchmark fetched from source: %v", src.fetches)
	}
}
