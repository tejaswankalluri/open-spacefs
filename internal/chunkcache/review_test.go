package chunkcache

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"sync/atomic"
	"syscall"
	"testing"
	"time"
)

func entryOf(t testing.TB, c *Cache, ch Chunk) *entry {
	t.Helper()
	e, ok := c.disk.idx.get(&ch.Hash)
	if !ok {
		t.Fatal("chunk not on disk")
	}
	return &e
}

func setFreq(c *Cache, ch Chunk, f uint8) {
	e, _ := c.disk.idx.get(&ch.Hash)
	c.disk.idx.update(&ch.Hash, e.location, func(e *entry) {
		u := e.usage()
		u.freq = f
		e.setUsage(u)
	})
}

// damage overwrites part of a chunk's payload behind the cache's back.
func damage(t testing.TB, c *Cache, ch Chunk, off int) {
	t.Helper()
	e := entryOf(t, c, ch)
	b := []byte{^ch.Data[off]}
	if _, err := (*c.disk.segs.Load())[e.seg].f.WriteAt(b, int64(e.off)+int64(off)); err != nil {
		t.Fatal(err)
	}
}

// ---- damage while running ----

func TestDamageWhileRunning(t *testing.T) {
	for _, ram := range []int64{-1, 1 << 20} {
		for _, reopened := range []bool{false, true} {
			o := Options{Dir: t.TempDir(), RAMBytes: ram, DiskBytes: 256 << 20}
			c := mustOpen(t, o)
			chunks := []Chunk{chunkOf(1, 100), chunkOf(2, 4096), chunkOf(3, 20_000), chunkOf(4, 1<<20), chunkOf(5, 1<<20+77)}
			if err := c.PutBatch(chunks); err != nil {
				t.Fatal(err)
			}
			if reopened {
				c.Close()
				c = mustOpen(t, o)
				for _, ch := range chunks { // passes the first-read check
					if err := readAll(c, ch); err != nil {
						t.Fatal(err)
					}
				}
			}
			if c.ram != nil {
				c.ram = newRAMTier(ram) // forget the good copies
			}
			for i, ch := range chunks {
				size := len(ch.Data)
				damage(t, c, ch, size-1)
				p := make([]byte, min(size, 50))
				// Undamaged blocks may still be served; the damaged one must not.
				n, err := c.ReadAt(ch.Hash, p, int64(size-len(p)))
				if err != ErrNotCached || n != 0 {
					t.Errorf("chunk %d: n=%d err=%v", i, n, err)
				}
				if c.Contains(ch.Hash) {
					t.Errorf("chunk %d still cached", i)
				}
				got, err := c.GetOrFill(context.Background(), ch.Hash, int64(size), fillFrom(ch))
				if err != nil || !bytes.Equal(got, ch.Data) {
					t.Errorf("chunk %d: refill: %v", i, err)
				}
			}
			c.inserts.Wait()
			if n := c.Stats().DiskCorrupt; n != int64(len(chunks)) {
				t.Errorf("%d corrupt chunks counted", n)
			}
		}
	}
}

// Promotion reads the rest of a chunk from disk; damage there must not reach RAM.
func TestDamageNotPromoted(t *testing.T) {
	c := mustOpen(t, Options{Dir: t.TempDir(), DiskBytes: 64 << 20})
	ch := chunkOf(1, 50_000)
	if err := c.Put(ch.Hash, ch.Data); err != nil {
		t.Fatal(err)
	}
	c.ram = newRAMTier(1 << 20)
	damage(t, c, ch, 49_000)
	p := make([]byte, 4096)
	if _, err := c.ReadAt(ch.Hash, p, 0); err != nil || !bytes.Equal(p, ch.Data[:4096]) {
		t.Fatalf("good block: %v", err)
	}
	if c.ram.contains(&ch.Hash) {
		t.Fatal("damaged chunk promoted to RAM")
	}
}

// Every alignment of a read against the checksum blocks takes the right path.
func TestReadAlignments(t *testing.T) {
	c := mustOpen(t, Options{Dir: t.TempDir(), DiskBytes: 64 << 20, RAMBytes: -1})
	ch := chunkOf(1, 300_001)
	if err := c.Put(ch.Hash, ch.Data); err != nil {
		t.Fatal(err)
	}
	edges := []int{0, 1, 4095, 4096, 4097, 8192, 65_536, 65_537, 131_072, 200_000, 299_008, 299_009, 300_000, 300_001}
	for _, from := range edges {
		for _, to := range edges {
			if from > to {
				continue
			}
			p := make([]byte, to-from)
			if n, err := c.ReadAt(ch.Hash, p, int64(from)); n != len(p) || err != nil || !bytes.Equal(p, ch.Data[from:to]) {
				t.Errorf("[%d,%d): n=%d err=%v", from, to, n, err)
			}
		}
	}
}

// ---- eviction ----

// A damaged chunk must not be copied to the main queue, where fresh checksums
// would make it look good.
func TestSurvivorsAreChecked(t *testing.T) {
	c := mustOpen(t, smallOpts(t.TempDir()))
	chunks := fillSmall(t, c, 60)
	d := c.disk
	victim := d.sealed[kindProbation][0].id
	var bad, good []Chunk
	for _, ch := range chunks {
		if entryOf(t, c, ch).seg != victim || len(ch.Data) > 6000 {
			continue
		}
		if len(good) == 0 {
			good = append(good, ch)
		} else if len(bad) == 0 {
			bad = append(bad, ch)
			damage(t, c, ch, 0)
		} else {
			break
		}
		setFreq(c, ch, 2)
	}
	d.wmu.Lock()
	d.evictOne(keepHalf)
	d.wmu.Unlock()
	if len(bad) == 0 || c.Contains(bad[0].Hash) || c.Stats().DiskCorrupt != 1 {
		t.Errorf("damaged chunk survived; %d corrupt", c.Stats().DiskCorrupt)
	}
	// The other survivor must be readable from its new place.
	if err := readAll(c, good[0]); err != nil {
		t.Errorf("survivor: %v", err)
	}
	if s := (*d.segs.Load())[entryOf(t, c, good[0]).seg]; s.kind != kindMain {
		t.Error("survivor not in main queue")
	}
}

// Hot chunks spread thinly over the segments need copying, and the copies need
// new main segments: the budget held back for that must be enough.
func TestThinlySpreadHotChunksSurvive(t *testing.T) {
	c := mustOpen(t, smallOpts(t.TempDir()))
	var hot []Chunk
	for i := range 1600 { // 6.4 MB through a 2 MiB cache
		ch := chunkOf(uint64(i), 4000)
		mustServe(t, c, []Chunk{ch})
		if i%5 == 0 && len(hot) < 80 {
			hot = append(hot, ch)
			mustServe(t, c, []Chunk{ch, ch})
		}
		if d := c.disk; d.charged+d.segCost() > d.limit {
			t.Fatalf("chunk %d: no room held back for eviction", i)
		}
	}
	kept := 0
	for _, ch := range hot {
		if c.Contains(ch.Hash) {
			kept++
		}
	}
	if kept < 78 {
		t.Errorf("%d of %d hot chunks kept", kept, len(hot))
	}
	if c.Stats().DiskRewritten == 0 {
		t.Error("nothing was copied")
	}
	checkInvariants(t, c)
}

func TestReturningChunkGoesToMain(t *testing.T) {
	c := mustOpen(t, smallOpts(t.TempDir()))
	read, unread := chunkOf(1, 4000), chunkOf(2, 4000)
	mustServe(t, c, []Chunk{read})
	if err := c.Put(unread.Hash, unread.Data); err != nil {
		t.Fatal(err)
	}
	for i := 0; c.Contains(read.Hash) || c.Contains(unread.Hash); i++ {
		ch := chunkOf(uint64(100+i), 4000)
		if err := c.Put(ch.Hash, ch.Data); err != nil {
			t.Fatal(err)
		}
	}
	mustServe(t, c, []Chunk{read, unread})
	for want, ch := range map[segKind]Chunk{kindMain: read, kindProbation: unread} {
		if s := (*c.disk.segs.Load())[entryOf(t, c, ch).seg]; s.kind != want {
			t.Errorf("chunk in queue %d, want %d", s.kind, want)
		}
	}
}

// With everything hot, one insert may requeue only so many segments.
func TestRequeueBound(t *testing.T) {
	c := mustOpen(t, smallOpts(t.TempDir()))
	var chunks []Chunk
	for i := 0; c.Stats().DiskEvictions == 0; i++ {
		ch := chunkOf(uint64(i), 4000)
		if err := c.Put(ch.Hash, ch.Data); err != nil {
			t.Fatal(err)
		}
		chunks = append(chunks, ch)
	}
	before := map[Hash]uint32{}
	for _, ch := range chunks {
		if e, ok := c.disk.idx.get(&ch.Hash); ok {
			setFreq(c, ch, maxFreq)
			before[ch.Hash] = e.seg
		}
	}
	evictions := c.Stats().DiskEvictions
	for i := 0; c.Stats().DiskEvictions == evictions; i++ {
		ch := chunkOf(uint64(100_000+i), 4000)
		if err := c.Put(ch.Hash, ch.Data); err != nil {
			t.Fatal(err)
		}
	}
	requeued := map[uint32]bool{}
	for h, seg := range before {
		if e, ok := c.disk.idx.get(&h); ok && e.seg == seg && e.usage().freq < maxFreq {
			requeued[seg] = true
		}
	}
	if n := len(requeued); n == 0 || n > 16 {
		t.Errorf("%d segments requeued by one insert", n)
	}
}

// In big segments the copy limit is far below half the segment. Exceeding it
// must requeue the segment, not drop the rest.
func TestCopyLimitRequeues(t *testing.T) {
	c := mustOpen(t, smallOpts(t.TempDir()))
	c.disk.maxCopy = 8 << 10
	chunks := make([]Chunk, 30)
	for i := range chunks {
		chunks[i] = chunkOf(uint64(i), 4000)
	}
	if err := c.PutBatch(chunks); err != nil {
		t.Fatal(err)
	}
	for _, ch := range chunks[:4] { // twice the limit, a quarter of the segment
		setFreq(c, ch, 1)
	}
	c.disk.wmu.Lock()
	c.disk.evictOne(keepAll)
	c.disk.wmu.Unlock()
	for i, ch := range chunks[:4] {
		if err := readAll(c, ch); err != nil {
			t.Errorf("chunk %d: %v", i, err)
		}
	}
}

func TestRAMHitsReachDiskPolicy(t *testing.T) {
	o := smallOpts(t.TempDir())
	o.RAMBytes = 1 << 20
	c := mustOpen(t, o)
	ch := chunkOf(1, 4000)
	if err := c.Put(ch.Hash, ch.Data); err != nil {
		t.Fatal(err)
	}
	for i := range 3 {
		if err := readAll(c, ch); err != nil {
			t.Fatal(err)
		}
		if u := entryOf(t, c, ch).usage(); !u.wasRead() || int(u.freq) != i {
			t.Errorf("after %d reads: %+v", i+1, u)
		}
	}
	if c.Stats().RAMHits != 3 {
		t.Error("reads did not hit RAM")
	}
}

// A hot page inside a big chunk counts as re-use in the disk tier too.
func TestHotPageInBigChunk(t *testing.T) {
	c := mustOpen(t, Options{Dir: t.TempDir(), DiskBytes: 256 << 20})
	ch := chunkOf(1, 1<<20)
	if err := c.Put(ch.Hash, ch.Data); err != nil {
		t.Fatal(err)
	}
	p := make([]byte, 4096)
	for range 3 {
		if _, err := c.ReadAt(ch.Hash, p, 1<<20-4096); err != nil {
			t.Fatal(err)
		}
	}
	if u := entryOf(t, c, ch).usage(); u.freq != 2 {
		t.Errorf("%+v", u)
	}
}

// ---- RAM tier ----

func TestPutCopiesData(t *testing.T) {
	c := mustOpen(t, Options{})
	ch := chunkOf(1, 4000)
	mine := bytes.Clone(ch.Data)
	if err := c.Put(ch.Hash, mine); err != nil {
		t.Fatal(err)
	}
	clear(mine)
	if err := readAll(c, ch); err != nil {
		t.Fatal(err)
	}
}

func TestRAMBudgetCoversHeap(t *testing.T) {
	const budget = 16 << 20
	for _, size := range []int{100, 2100, 9300, 33 << 10} { // just above size classes
		runtime.GC()
		var before, after runtime.MemStats
		runtime.ReadMemStats(&before)
		c := mustOpen(t, Options{RAMBytes: budget})
		buf := make([]byte, size)
		for i := range 3 * budget / (size + ramEntryOverhead) {
			binary.LittleEndian.PutUint64(buf, uint64(i))
			h := Hash{byte(i), byte(i >> 8), byte(i >> 16), byte(i >> 24)}
			c.ram.put(&h, buf)
		}
		runtime.GC()
		runtime.ReadMemStats(&after)
		used := int64(after.HeapAlloc) - int64(before.HeapAlloc)
		if used > budget+budget/50 {
			t.Errorf("chunks of %d: %d bytes of heap for a budget of %d", size, used, budget)
		}
		if got := c.Stats().RAMBytes; got < budget*9/10 {
			t.Errorf("chunks of %d: only %d bytes used", size, got)
		}
		runtime.KeepAlive(c)
	}
}

// ---- startup ----

func TestUnreadableSegmentsAreKept(t *testing.T) {
	for name, point := range map[string]func(*faultFS) *atomic.Pointer[error]{
		"open": func(fs *faultFS) *atomic.Pointer[error] { return &fs.open },
		"read": func(fs *faultFS) *atomic.Pointer[error] { return &fs.read },
	} {
		t.Run(name, func(t *testing.T) {
			o, fs := faultOpts(t)
			c := mustOpen(t, o)
			var chunks []Chunk // those cached when the budget is used up
			for _, ch := range fillSmall(t, c, 500) {
				if c.Contains(ch.Hash) {
					chunks = append(chunks, ch)
				}
			}
			c.Close()
			files := func() int {
				m, _ := filepath.Glob(filepath.Join(o.Dir, segPrefix+"*"))
				return len(m)
			}
			n := files()

			for _, errno := range []error{syscall.EMFILE, syscall.ENFILE} {
				set(point(fs), errno)
				if _, err := Open(o); !errors.Is(err, errno) {
					t.Fatalf("Open with %v: %v", errno, err)
				}
			}
			set(point(fs), syscall.EIO)
			c = mustOpen(t, o)
			checkInvariants(t, c)
			set(point(fs), nil)
			if files() != n || len(c.disk.unread) != n {
				t.Fatalf("%d of %d files left, %d charged", files(), n, len(c.disk.unread))
			}
			c.Close()

			c = mustOpen(t, o)
			for i, ch := range chunks {
				if err := readAll(c, ch); err != nil {
					t.Fatalf("chunk %d: %v", i, err)
				}
			}
			c.Close()

			// When space is needed they go before any readable segment does.
			set(point(fs), syscall.EACCES)
			c = mustOpen(t, o)
			set(point(fs), nil)
			for i := 0; len(c.disk.unread) > 0; i++ {
				if i == 2000 {
					t.Fatal("unreadable files block the cache")
				}
				mustServe(t, c, []Chunk{chunkOf(uint64(5000+i), 4000)})
			}
			if n := c.Stats().DiskEvictions; n != 0 {
				t.Errorf("%d live chunks evicted first", n)
			}
			checkInvariants(t, c)
		})
	}
}

// Damage inside a footer must be noticed, not believed: the records themselves
// are fine and can be walked.
func TestDamagedFooterIsNotTrusted(t *testing.T) {
	dir := t.TempDir()
	c := mustOpen(t, smallOpts(dir))
	chunks := fillSmall(t, c, 30)
	c.Close()
	files, _ := filepath.Glob(filepath.Join(dir, segPrefix+"*"))
	for _, path := range files {
		b, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		b[len(b)-footTailSize-footEntrySize] ^= 1 // a hash in the last entry
		if err := os.WriteFile(path, b, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	c = mustOpen(t, smallOpts(dir))
	for i, ch := range chunks {
		if err := readAll(c, ch); err != nil {
			t.Errorf("chunk %d: %v", i, err)
		}
	}
}

func TestResumeCutsOffFooter(t *testing.T) {
	dir := t.TempDir()
	c := mustOpen(t, smallOpts(dir))
	fillSmall(t, c, 5)
	c.Close()
	c = mustOpen(t, smallOpts(dir))
	s := c.disk.active[kindProbation]
	if s == nil {
		t.Fatal("not resumed")
	}
	if size, err := s.f.Size(); err != nil || size != s.end {
		t.Errorf("file has %d bytes, records end at %d (%v)", size, s.end, err)
	}
}

// ---- flights ----

// A miss that raced with an earlier fill finds its result instead of fetching.
func TestFlightChecksCacheFirst(t *testing.T) {
	c := mustOpen(t, smallOpts(t.TempDir()))
	ch := chunkOf(1, 4000)
	if err := c.Put(ch.Hash, ch.Data); err != nil {
		t.Fatal(err)
	}
	f, err := c.fly(context.Background(), flightKey{ch.Hash, 4000}, noFill(t))
	if err != nil || !bytes.Equal(f.data, ch.Data) {
		t.Fatal(err)
	}
}

func TestReadersDoNotWaitForDisk(t *testing.T) {
	o, fs := faultOpts(t)
	o.segmentBytes, o.DiskBytes = 0, 1<<30
	c := mustOpen(t, o)
	gate := make(chan struct{})
	fs.gate.Store(&gate)

	c.queueWait = time.Hour

	// All of these finish although nothing can reach the disk.
	const size = 1 << 20
	n := bigQueueBytes / (size + flightOverhead)
	var chunks []Chunk
	for i := range n + 1 {
		chunks = append(chunks, chunkOf(uint64(i), size))
	}
	p := make([]byte, 4096)
	for _, ch := range chunks[:n] {
		for range 3 {
			if _, err := c.ReadOrFill(context.Background(), ch.Hash, size, p, 8192, fillFrom(ch)); err != nil {
				t.Fatal(err)
			}
		}
		if err := readAll(c, ch); err != nil || !c.Contains(ch.Hash) {
			t.Fatalf("queued chunk not served: %v", err)
		}
	}
	if got := c.Stats().Fills; got != int64(n) {
		t.Errorf("%d fills for %d chunks", got, n)
	}

	// The queue is full: the next reader waits.
	last := make(chan error, 1)
	go func() {
		_, err := c.GetOrFill(context.Background(), chunks[n].Hash, size, fillFrom(chunks[n]))
		last <- err
	}()
	select {
	case <-last:
		t.Error("queue has no bound")
	case <-time.After(50 * time.Millisecond):
	}

	// Small chunks still have room.
	small := chunkOf(1000, 4000)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if _, err := c.GetOrFill(ctx, small.Hash, 4000, fillFrom(small)); err != nil {
		t.Fatal(err)
	}

	// Nothing queued is lost when the cache is closed.
	closed := make(chan struct{})
	go func() { c.Close(); close(closed) }()
	close(gate)
	<-closed
	if err := <-last; err != nil {
		t.Error(err)
	}
	fs.gate.Store(nil)
	c = mustOpen(t, o)
	for i, ch := range append(chunks[:n:n], small) {
		if err := readAll(c, ch); err != nil {
			t.Fatalf("chunk %d: %v", i, err)
		}
	}
}

func TestCloseWaitsForInserts(t *testing.T) {
	c := mustOpen(t, smallOpts(t.TempDir()))
	c.inserts.Add(1)
	closed := make(chan struct{})
	go func() { c.Close(); close(closed) }()
	select {
	case <-closed:
		t.Error("closed with an insert pending")
	case <-time.After(50 * time.Millisecond):
	}
	c.inserts.Done()
	<-closed
}

// A fill may take its buffer back as soon as the read returns. If it does so even
// earlier, the read fails and nothing is cached.
func TestFillReusesBuffer(t *testing.T) {
	o, fs := faultOpts(t)
	o.RAMBytes = 1 << 20
	c := mustOpen(t, o)
	gate := make(chan struct{})
	fs.gate.Store(&gate)
	var chunks []Chunk
	pool := make([]byte, 1<<20) // the chunks are pieces of one big buffer
	for i := range 6 {
		ch := chunkOf(uint64(i), 9000*(1+i))
		chunks = append(chunks, ch)
		_, err := c.GetOrFill(context.Background(), ch.Hash, int64(len(ch.Data)), func(context.Context) ([]byte, error) {
			return pool[:copy(pool, ch.Data)], nil
		})
		if err != nil {
			t.Fatal(err)
		}
		clear(pool)
		if err := readAll(c, ch); err != nil {
			t.Errorf("chunk %d while queued: %v", i, err)
		}
	}
	close(gate)
	c.inserts.Wait()
	for i, ch := range chunks {
		if err := readAll(c, ch); err != nil {
			t.Errorf("chunk %d from RAM or disk: %v", i, err)
		}
	}
	if n := c.Stats().DiskCorrupt; n != 0 {
		t.Errorf("%d corrupt", n)
	}

	early := chunkOf(100, 5000)
	_, err := c.GetOrFill(context.Background(), early.Hash, 5000, func(context.Context) ([]byte, error) {
		defer clear(pool)
		return pool[:copy(pool, early.Data)], nil
	})
	if !errors.Is(err, ErrIntegrity) || c.Contains(early.Hash) {
		t.Errorf("buffer reused too early: %v", err)
	}
}

// With a disk that hangs, reads get their data and abandoned ones leave nothing
// behind but the bounded queue.
func TestHangingDisk(t *testing.T) {
	const size = 4 << 20
	o, fs := faultOpts(t)
	o.segmentBytes, o.DiskBytes = 0, 1<<30
	c := mustOpen(t, o)
	gate := make(chan struct{})
	fs.gate.Store(&gate)
	defer close(gate)
	base := runtime.NumGoroutine()

	ch := chunkOf(1, size)
	read := func(ctx context.Context, i int) error {
		b := bytes.Clone(ch.Data)
		b[0], b[1] = byte(i), byte(i>>8)
		_, err := c.ReadOrFill(ctx, sha256.Sum256(b), size, make([]byte, 4096), 0, func(context.Context) ([]byte, error) { return b, nil })
		return err
	}
	inQueue := bigQueueBytes / (size + flightOverhead)
	for i := range inQueue {
		if err := read(context.Background(), i); err != nil {
			t.Fatal(err)
		}
	}
	c.queueWait = time.Hour
	for i := range 20 {
		ctx, cancel := context.WithCancel(context.Background())
		got := make(chan error, 1)
		fills := c.Stats().Fills
		go func() { got <- read(ctx, 100+i) }()
		waitFor(t, func() bool { return c.Stats().Fills > fills })
		cancel()
		if err := <-got; err != context.Canceled {
			t.Fatalf("read with full queue: %v", err)
		}
	}
	waitFor(t, func() bool { return runtime.NumGoroutine() <= base+inQueue })
	// The abandoned flights are done with c.queueWait once they are all counted.
	waitFor(t, func() bool { return c.Stats().DiskSkipped == 20 })

	// Patient readers get through as well, and only the first one waits.
	c.queueWait = 20 * time.Millisecond
	if err := read(context.Background(), 200); err != nil {
		t.Fatal(err)
	}
	c.queueWait = time.Hour
	for i := range 5 {
		if err := read(context.Background(), 201+i); err != nil {
			t.Fatal(err)
		}
	}
	if n := c.Stats().DiskSkipped; n != 26 {
		t.Errorf("%d chunks skipped", n)
	}
}

// An insert that completes between a reader's look at the tiers and at the queue
// must not turn a cached chunk into a miss.
func TestLookupDuringInsertCompletion(t *testing.T) {
	o, fs := faultOpts(t)
	c := mustOpen(t, o)
	gate := make(chan struct{})
	fs.gate.Store(&gate)
	ch := chunkOf(1, 4000)
	if _, err := c.GetOrFill(context.Background(), ch.Hash, 4000, fillFrom(ch)); err != nil {
		t.Fatal(err)
	}
	c.flightMu.Lock() // readers get past the tiers and stop at the queue
	read, contains := make(chan error, 1), make(chan bool, 1)
	go func() { read <- readAll(c, ch) }()
	go func() { contains <- c.Contains(ch.Hash) }()
	time.Sleep(50 * time.Millisecond)
	close(gate)
	waitFor(t, func() bool { _, ok := c.disk.idx.get(&ch.Hash); return ok })
	delete(c.inserting, ch.Hash) // what the insert is about to do
	c.flightMu.Unlock()
	if err := <-read; err != nil {
		t.Errorf("ReadAt: %v", err)
	}
	if !<-contains {
		t.Error("Contains: false")
	}
}

func TestFullDiskGivesBackSpace(t *testing.T) {
	for _, errno := range []error{syscall.ENOSPC, syscall.EIO} {
		o, fs := faultOpts(t)
		c := mustOpen(t, o)
		fillSmall(t, c, 200)
		before := c.Stats()
		set(&fs.write, errno)
		ch := chunkOf(9999, 100)
		if err := c.Put(ch.Hash, ch.Data); err != nil {
			t.Fatal(err)
		}
		after := c.Stats()
		if shrunk := after.DiskEvictions > 0 && after.DiskBytes < before.DiskBytes; shrunk != (errno == syscall.ENOSPC) {
			t.Errorf("%v: %d -> %d bytes, %d evictions", errno, before.DiskBytes, after.DiskBytes, after.DiskEvictions)
		}
	}
}

// Reads served while the insert is queued count for eviction afterwards.
func TestQueuedReadsAreRecorded(t *testing.T) {
	o, fs := faultOpts(t)
	o.RAMBytes = 1 << 20
	c := mustOpen(t, o)
	gate := make(chan struct{})
	fs.gate.Store(&gate)
	ch := chunkOf(1, 4000)
	for range 3 {
		if _, err := c.GetOrFill(context.Background(), ch.Hash, 4000, fillFrom(ch)); err != nil {
			t.Fatal(err)
		}
	}
	close(gate)
	c.inserts.Wait()
	if u := entryOf(t, c, ch).usage(); u.freq != 2 {
		t.Errorf("disk: %+v", u)
	}
	if e := c.ram.shard(&ch.Hash).entries[ch.Hash]; e == nil {
		t.Error("not in RAM")
	} else if e.freq != 2 {
		t.Errorf("ram: %+v", e.usage)
	}
}

// ---- kill -9 ----

const crashDirEnv = "CHUNKCACHE_CRASH_DIR"

func crashChunk(i int) Chunk { return chunkOf(uint64(i), 1+i*7919%30_000) }

func crashOpts(dir string) Options {
	o := smallOpts(dir)
	o.RAMBytes = 64 << 10
	return o
}

// TestCrashChild is the process TestKill9 kills.
func TestCrashChild(t *testing.T) {
	dir := os.Getenv(crashDirEnv)
	if dir == "" {
		t.Skip("helper for TestKill9")
	}
	c := mustOpen(t, crashOpts(dir))
	fmt.Println("ready")
	for worker := range 4 {
		go func() {
			for rng := rand.New(rand.NewPCG(rand.Uint64(), 1)); ; {
				mustServe(t, c, []Chunk{crashChunk(rng.IntN(20 + 280*(worker%2)))})
			}
		}()
	}
	time.Sleep(time.Minute) // the parent kills us long before
}

func TestKill9(t *testing.T) {
	dir := t.TempDir()
	rng := rand.New(rand.NewPCG(9, 9))
	survived := 0
	for round := range 8 {
		cmd := exec.Command(os.Args[0], "-test.run=^TestCrashChild$")
		cmd.Env = append(os.Environ(), crashDirEnv+"="+dir)
		out, err := cmd.StdoutPipe()
		if err != nil {
			t.Fatal(err)
		}
		if err := cmd.Start(); err != nil {
			t.Fatal(err)
		}
		if _, err := io.ReadFull(out, make([]byte, len("ready"))); err != nil {
			t.Fatal(err)
		}
		time.Sleep(time.Duration(20+rng.IntN(150)) * time.Millisecond)
		_ = cmd.Process.Kill()
		_ = cmd.Wait()

		o := crashOpts(dir)
		if got := dirSize(t, dir); got > o.DiskBytes {
			t.Fatalf("round %d: %d bytes after the kill", round, got)
		}
		c := mustOpen(t, o)
		checkInvariants(t, c)
		for i := range 300 {
			if err := readAll(c, crashChunk(i)); err == nil {
				survived++
			} else if err != ErrNotCached {
				t.Fatalf("round %d chunk %d: %v", round, i, err)
			}
		}
		// Only the process died, not the machine, so nothing indexed is torn.
		if n := c.Stats().DiskCorrupt; n != 0 {
			t.Errorf("round %d: %d corrupt chunks", round, n)
		}
		if round%2 == 0 {
			c.Close()
		} else { // leave the files as the kill did
			dir = crashCopy(t, dir)
		}
	}
	if survived == 0 {
		t.Error("nothing survived a kill")
	}
}
