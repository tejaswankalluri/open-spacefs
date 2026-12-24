package cache

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/tejaswankalluri/open-spacefs/internal/meta"
)

const bs = int64(4096) // small blocks keep tests fast

// --- fake BlockSource ---

type fakeSrc struct {
	mu      sync.Mutex
	data    []byte
	fetches map[int64]int
	size    int64
	delay   time.Duration
}

func newFakeSrc(size int64) *fakeSrc {
	f := &fakeSrc{data: make([]byte, size), fetches: map[int64]int{}, size: size}
	for i := range f.data {
		f.data[i] = byte(i / 256)
	}
	return f
}

func (f *fakeSrc) Size() int64 { return f.size }

func (f *fakeSrc) BlockSize() int64 { return bs }

func (f *fakeSrc) ChunkAt(off int64) (idx, coff, clen int64, ok bool) {
	if off < 0 || off >= f.size {
		return 0, 0, 0, false
	}
	idx = off / bs
	coff = idx * bs
	clen = bs
	if coff+clen > f.size {
		clen = f.size - coff
	}
	return idx, coff, clen, true
}

func (f *fakeSrc) ReadBlock(_ context.Context, idx int64) ([]byte, error) {
	f.mu.Lock()
	f.fetches[idx]++
	d := f.delay
	f.mu.Unlock()
	if d > 0 {
		time.Sleep(d)
	}
	start := idx * bs
	end := start + bs
	if end > int64(len(f.data)) {
		end = int64(len(f.data))
	}
	if start >= end {
		return nil, fmt.Errorf("out of range")
	}
	out := make([]byte, end-start)
	copy(out, f.data[start:end])
	return out, nil
}

func (f *fakeSrc) fetchCount(idx int64) int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.fetches[idx]
}

// --- helpers ---

func openTestCache(t testing.TB, budget int64, maxReadahead int) (*Cache, *meta.DB) {
	t.Helper()
	dir := filepath.Join(t.TempDir(), "cache")
	db, err := meta.Open(filepath.Join(t.TempDir(), "meta.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	c, err := Open(Options{Dir: dir, BudgetBytes: budget, MaxReadahead: maxReadahead}, db)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { c.Close() })
	return c, db
}

func newReader(c *Cache, src BlockSource) *CachedReader {
	r, err := NewCachedReader(c, src, "sp", "uuid-1", 1, ReaderOpts{MaxReadahead: 4})
	if err != nil {
		panic(err)
	}
	return r
}

// --- engine tests ---

func TestWriteReadBlockRoundTrip(t *testing.T) {
	c, _ := openTestCache(t, 1<<20, 0)
	want := bytes.Repeat([]byte{0xAB}, int(bs))
	if err := c.WriteBlock("sp", "u1", 0, 0, bs, want, 1); err != nil {
		t.Fatal(err)
	}
	got, err := c.ReadBlock("sp", "u1", 0, 0, bs, 1)
	if err != nil {
		t.Fatalf("read back failed: %v", err)
	}
	if !bytes.Equal(got, want) {
		t.Fatal("round trip mismatch")
	}
	if used, _ := c.db.CacheBytesUsed(); used != bs {
		t.Errorf("accounting = %d, want %d", used, bs)
	}
	if s := c.Stats(); s.Hits != 1 || s.Misses != 0 {
		t.Errorf("stats = %+v", s)
	}
}

// T2-D1: sub-block reads must be served from the disk cache without
// materializing whole blocks and without any network fetch.
func TestSubBlockCachedReadsServeExactRanges(t *testing.T) {
	c, _ := openTestCache(t, 8<<20, 4)
	src := newFakeSrc(3 * bs) // three full blocks of patterned data

	// Pre-fill every block so the reader never needs the network.
	for idx := int64(0); idx < 3; idx++ {
		b, err := src.ReadBlock(context.Background(), idx)
		if err != nil {
			t.Fatal(err)
		}
		if err := c.WriteBlock("sp", "uuid-1", idx, idx*bs, bs, b, 1); err != nil {
			t.Fatal(err)
		}
	}

	r := newReader(c, src)
	src.mu.Lock()
	src.fetches = map[int64]int{} // discount pre-fill; assert zero from here
	src.mu.Unlock()
	buf := make([]byte, 100)

	// Odd-offset window inside one block.
	off := bs + 123
	if _, err := r.ReadAt(buf, off); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(buf, src.data[off:off+int64(len(buf))]) {
		t.Fatal("intra-block range mismatch")
	}

	// Window crossing a block boundary in a single ReadAt.
	off = 2*bs - 60
	if _, err := r.ReadAt(buf, off); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(buf, src.data[off:off+int64(len(buf))]) {
		t.Fatal("cross-block range mismatch")
	}

	// Short tail: read past EOF clamps to file size with io.EOF.
	tail := make([]byte, 2*bs)
	n, err := r.ReadAt(tail, 3*bs-bs/2) // 1.5 blocks from end of a 3-block file
	if n != int(bs/2) || err != io.EOF {
		t.Fatalf("tail: got n=%d err=%v, want n=%d io.EOF", n, err, bs/2)
	}
	if !bytes.Equal(tail[:n], src.data[3*bs-bs/2:]) {
		t.Fatal("tail content mismatch")
	}

	// The entire test must have been served from cache only.
	if len(src.fetches) != 0 {
		t.Errorf("unexpected network fetches: %v", src.fetches)
	}
}

func TestStaleVersionInvalidates(t *testing.T) {
	c, _ := openTestCache(t, 1<<20, 0)
	if err := c.WriteBlock("sp", "u1", 0, 0, bs, []byte("v1-data"), 1); err != nil {
		t.Fatal(err)
	}
	if _, err := c.ReadBlock("sp", "u1", 0, 0, bs, 1); err != nil {
		t.Fatal(err)
	}
	if _, err := c.ReadBlock("sp", "u1", 0, 0, bs, 2); !errors.Is(err, ErrNotCached) {
		t.Fatalf("stale version served: %v", err)
	}
	// Refill at v2 works and is visible.
	if err := c.WriteBlock("sp", "u1", 0, 0, bs, []byte("v2-data"), 2); err != nil {
		t.Fatal(err)
	}
	got, err := c.ReadBlock("sp", "u1", 0, 0, bs, 2)
	if err != nil || string(got[:8]) != "v2-data:" && !bytes.HasPrefix(got, []byte("v2-data")) {
		t.Fatalf("v2 refill = %q err=%v", got, err)
	}
}

func TestEvictionHonorsLRUAndPins(t *testing.T) {
	budget := bs * 4
	c, db := openTestCache(t, budget, 0)

	c.Pin("pinned-uuid")
	defer c.Unpin("pinned-uuid")

	// oldest: pinned → must survive; next: evictable; then fill beyond budget.
	write := func(uuid string, idx int64, age time.Time) error {
		if err := c.WriteBlock("sp", uuid, idx, idx*bs, bs, bytes.Repeat([]byte{byte(idx)}, int(bs)), 1); err != nil {
			return err
		}
		_, err := db.SQL().Exec(`UPDATE blocks_cached SET last_access=? WHERE file_uuid=? AND idx=?`,
			age.Unix(), uuid, idx)
		return err
	}
	old := time.Now().Add(-time.Hour)
	if err := write("pinned-uuid", 0, old); err != nil {
		t.Fatal(err)
	}
	if err := write("evict-me", 0, old.Add(time.Minute)); err != nil {
		t.Fatal(err)
	}
	if err := write("fresh-uuid", 0, time.Now()); err != nil {
		t.Fatal(err)
	}
	// Force over budget by writing one more fresh block.
	if err := write("fresh-uuid", 1, time.Now()); err != nil {
		t.Fatal(err)
	}
	c.evictToTarget()

	var nPinned, nEvict, nFresh int
	rows, err := db.SQL().Query(`SELECT file_uuid FROM blocks_cached`)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	for rows.Next() {
		var u string
		if err := rows.Scan(&u); err != nil {
			t.Fatal(err)
		}
		switch u {
		case "pinned-uuid":
			nPinned++
		case "evict-me":
			nEvict++
		case "fresh-uuid":
			nFresh++
		}
	}
	if nPinned != 1 {
		t.Errorf("pinned block was evicted")
	}
	if nEvict != 0 {
		t.Errorf("oldest unpinned block survived eviction")
	}
	if nFresh != 2 {
		t.Errorf("fresh blocks should remain, got %d", nFresh)
	}
	if c.evictions.Load() == 0 {
		t.Errorf("eviction counter not bumped")
	}
}

func TestBudgetAccountingOnEvict(t *testing.T) {
	c, _ := openTestCache(t, bs*2, 0)
	for i := int64(0); i < 5; i++ {
		if err := c.WriteBlock("sp", "u", i, i*bs, bs, bytes.Repeat([]byte{byte(i)}, int(bs)), 1); err != nil {
			t.Fatal(err)
		}
		// age each older than the next so eviction order is deterministic
		if _, err := c.db.SQL().Exec(`UPDATE blocks_cached SET last_access=? WHERE idx=?`,
			time.Now().Add(-time.Duration(100-i)*time.Second).Unix(), i); err != nil {
			t.Fatal(err)
		}
	}
	c.evictToTarget()
	if used := c.used.Load(); used > bs*2 {
		t.Errorf("used=%d exceeds budget*1 after eviction", used)
	}
}

// --- reader tests ---

func TestCachedReaderHitMissAndDedupe(t *testing.T) {
	c, _ := openTestCache(t, 8*bs, 0)
	src := newFakeSrc(bs * 3)
	cr := newReader(c, src)
	defer cr.Close()

	buf := make([]byte, bs)
	// First read of block 0: miss → fetch (count=1).
	if _, err := cr.ReadAt(buf, 0); err != nil {
		t.Fatal(err)
	}
	if got := src.fetchCount(0); got != 1 {
		t.Fatalf("fetch count = %d, want 1", got)
	}
	// Second read same block: served from disk cache, still count=1.
	if _, err := cr.ReadAt(buf, 0); err != nil {
		t.Fatal(err)
	}
	if got := src.fetchCount(0); got != 1 {
		t.Fatalf("cache hit refetched: %d", got)
	}
	// Concurrent readers of an uncached block dedupe to one fetch.
	var wg sync.WaitGroup
	src.delay = 50 * time.Millisecond
	for i := 0; i < 6; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			// Concurrent ReadAt callers must not share a destination buffer.
			local := make([]byte, bs-20)
			// Tail read near EOF legitimately returns io.EOF.
			if _, err := cr.ReadAt(local, int64(2*bs)+10); err != nil && !errors.Is(err, io.EOF) {
				t.Error(err)
			}
		}()
	}
	wg.Wait()
	if got := src.fetchCount(2); got != 1 {
		t.Fatalf("singleflight dedupe failed: %d fetches", got)
	}
	s := c.Stats()
	if s.Hits < 1 || s.Misses == 0 {
		t.Errorf("stats = %+v", s)
	}
}

func TestCachedReaderEOFAndBounds(t *testing.T) {
	c, _ := openTestCache(t, 8*bs, 0)
	src := newFakeSrc(bs + 100)
	cr := newReader(c, src)
	defer cr.Close()

	if _, err := cr.ReadAt(make([]byte, 4), src.Size()+1); !errors.Is(err, io.EOF) {
		t.Errorf("past EOF: %v", err)
	}
	n, err := cr.ReadAt(make([]byte, 64), src.Size()-10)
	if n != 10 || !errors.Is(err, io.EOF) {
		t.Errorf("straddle EOF n=%d err=%v", n, err)
	}
	if _, err := cr.ReadAt(make([]byte, 4), -1); err == nil {
		t.Error("negative offset accepted")
	}
}

func TestReadaheadSequentialGrowsWindowAndPrefetches(t *testing.T) {
	c, _ := openTestCache(t, 16*bs, 4)
	src := newFakeSrc(bs * 12)
	cr := newReader(c, src)
	defer cr.Close()

	buf := make([]byte, bs)
	// Sequential walk: reads of blocks 0..N; each pass should trigger
	// background prefetch of upcoming blocks.
	for i := int64(0); i < 4; i++ {
		if _, err := cr.ReadAt(buf, i*bs); err != nil {
			t.Fatal(err)
		}
		time.Sleep(30 * time.Millisecond) // let prefetch goroutines land
	}
	prefetched := 0
	for idx := int64(0); idx < 12; idx++ {
		ok, _ := c.db.IsBlockCached("sp", "uuid-1", idx, 1)
		if ok {
			prefetched++
		}
	}
	if prefetched <= 4 {
		t.Errorf("readahead did not populate ahead of cursor: cached=%d", prefetched)
	}

	// A random jump resets the window (no burst of prefetches afterwards).
	before := atomicTotalFetches(src)
	if _, err := cr.ReadAt(buf, 11*bs/2); err != nil {
		t.Fatal(err)
	}
	time.Sleep(20 * time.Millisecond)
	after := atomicTotalFetches(src)
	if after-before > 2 {
		t.Errorf("random jump over-prefetched: +%d", after-before)
	}
}

func atomicTotalFetches(f *fakeSrc) int {
	f.mu.Lock()
	defer f.mu.Unlock()
	total := 0
	for _, v := range f.fetches {
		total += v
	}
	return total
}

func TestCloseUnpinsAndRejectsReads(t *testing.T) {
	c, _ := openTestCache(t, 4*bs, 0)
	src := newFakeSrc(bs)
	cr := newReader(c, src)
	cr.Close()
	if _, err := cr.ReadAt(make([]byte, 8), 0); err == nil {
		t.Error("read after close accepted")
	}
	c.pinMu.Lock()
	n := len(c.pins)
	c.pinMu.Unlock()
	if n != 0 {
		t.Error("pin leaked after close")
	}
}
