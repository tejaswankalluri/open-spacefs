package chunkcache

import (
	"bytes"
	"container/list"
	"context"
	"errors"
	"io"
	"math/rand/v2"
	"os"
	"path/filepath"
	"sync/atomic"
	"syscall"
	"testing"
	"time"
)

// crashCopy copies a live cache's files as a crash would leave them.
func crashCopy(t testing.TB, dir string) string {
	t.Helper()
	out := t.TempDir()
	files, err := filepath.Glob(filepath.Join(dir, segPrefix+"*"))
	if err != nil || len(files) == 0 {
		t.Fatalf("no segments: %v", err)
	}
	for _, f := range files {
		b, err := os.ReadFile(f)
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(out, filepath.Base(f)), b, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	return out
}

func fillSmall(t testing.TB, c *Cache, n int) []Chunk {
	t.Helper()
	var chunks []Chunk
	for i := range n {
		size := 1 + i*37%6000
		if i%25 == 0 {
			size = 45 << 10
		}
		chunks = append(chunks, chunkOf(uint64(i), size))
	}
	if err := c.PutBatch(chunks); err != nil {
		t.Fatal(err)
	}
	return chunks
}

func TestRestart(t *testing.T) {
	for _, crash := range []bool{false, true} {
		dir := t.TempDir()
		c := mustOpen(t, smallOpts(dir))
		chunks := fillSmall(t, c, 200)
		if crash {
			dir = crashCopy(t, dir)
		} else {
			c.Close()
		}
		before := dirSize(t, dir)
		for round := range 20 { // restarts must not pile up files
			c = mustOpen(t, smallOpts(dir))
			for i, ch := range chunks {
				if err := readAll(c, ch); err != nil {
					t.Fatalf("crash=%v round %d chunk %d: %v", crash, round, i, err)
				}
			}
			checkInvariants(t, c)
			extra := chunkOf(uint64(1000+round), 100)
			if err := c.Put(extra.Hash, extra.Data); err != nil {
				t.Fatal(err)
			}
			chunks = append(chunks, extra)
			c.Close()
		}
		if after := dirSize(t, dir); after > before+64<<10 {
			t.Errorf("crash=%v: grew from %d to %d over restarts", crash, before, after)
		}
	}
}

func TestReopenWithSmallerBudget(t *testing.T) {
	dir := t.TempDir()
	c := mustOpen(t, smallOpts(dir))
	chunks := fillSmall(t, c, 300)
	dir = crashCopy(t, dir)
	o := smallOpts(dir)
	o.DiskBytes = MinDiskBytes
	o.segmentBytes = 32 << 10
	c = mustOpen(t, o)
	checkInvariants(t, c)
	if got := dirSize(t, dir); got > o.DiskBytes {
		t.Fatalf("%d bytes over new budget", got)
	}
	kept := 0
	for _, ch := range chunks {
		if err := readAll(c, ch); err == nil {
			kept++
		} else if err != ErrNotCached {
			t.Fatal(err)
		}
	}
	if kept == 0 {
		t.Fatal("everything was dropped")
	}
}

// TestDamagedSegments damages files between runs. Every chunk must read back
// correctly or be a miss, and a fill must repair it.
func TestDamagedSegments(t *testing.T) {
	rng := rand.New(rand.NewPCG(1, 1))
	src := t.TempDir()
	c := mustOpen(t, smallOpts(src))
	chunks := fillSmall(t, c, 150)
	open := crashCopy(t, src)
	c.Close()
	lost, corrupt := 0, int64(0)
	for round := range 60 {
		from := src
		if round%2 == 1 {
			from = open // no footer on the active segment
		}
		dir := crashCopy(t, from)
		files, _ := filepath.Glob(filepath.Join(dir, segPrefix+"*"))
		for _, path := range files {
			b, err := os.ReadFile(path)
			if err != nil {
				t.Fatal(err)
			}
			switch rng.IntN(5) {
			case 0:
				b = b[:rng.IntN(len(b)+1)]
			case 1: // one bit
				b[rng.IntN(len(b))] ^= 1 << rng.IntN(8)
			case 2: // a hole, as after power loss
				at := rng.IntN(len(b))
				clear(b[at:min(at+8192, len(b))])
			case 3: // damage in the footer
				b[len(b)-1-rng.IntN(min(len(b), 2000))] ^= 0x40
			case 4: // garbage at the end
				b = append(b, bytes.Repeat([]byte{0xa5}, rng.IntN(5000))...)
			}
			if err := os.WriteFile(path, b, 0o600); err != nil {
				t.Fatal(err)
			}
		}
		c := mustOpen(t, smallOpts(dir))
		for i, ch := range chunks {
			// Read a piece first: it must be checked just like a full read.
			p := make([]byte, 1+len(ch.Data)/3)
			if _, err := c.ReadAt(ch.Hash, p, 0); err == ErrNotCached {
				lost++
			} else if err != nil || !bytes.Equal(p, ch.Data[:len(p)]) {
				t.Fatalf("round %d chunk %d: served wrong bytes (err=%v)", round, i, err)
			}
			got, err := c.GetOrFill(context.Background(), ch.Hash, int64(len(ch.Data)), fillFrom(ch))
			if err != nil || !bytes.Equal(got, ch.Data) {
				t.Fatalf("round %d chunk %d: refill: %v", round, i, err)
			}
			if err := readAll(c, ch); err != nil {
				t.Fatalf("round %d chunk %d: after refill: %v", round, i, err)
			}
		}
		checkInvariants(t, c)
		corrupt += c.Stats().DiskCorrupt
		c.Close()
	}
	t.Logf("%d misses, %d caught by hash", lost, corrupt)
	if lost == 0 || corrupt == 0 {
		t.Error("damage had no effect; test is not testing anything")
	}
}

// ---- fault injection ----

type faultFS struct {
	osFS
	write, read, create, remove atomic.Pointer[error]
	partial                     atomic.Bool // failing writes first write half
	writes                      atomic.Int64
}

func set(p *atomic.Pointer[error], err error) {
	if err == nil {
		p.Store(nil)
	} else {
		p.Store(&err)
	}
}

func get(p *atomic.Pointer[error]) error {
	if e := p.Load(); e != nil {
		return *e
	}
	return nil
}

func (fs *faultFS) Create(path string) (file, error) {
	if err := get(&fs.create); err != nil {
		return nil, err
	}
	f, err := fs.osFS.Create(path)
	return &faultFile{f, fs}, err
}

func (fs *faultFS) Open(path string) (file, error) {
	f, err := fs.osFS.Open(path)
	return &faultFile{f, fs}, err
}

func (fs *faultFS) Remove(path string) error {
	if err := get(&fs.remove); err != nil {
		return err
	}
	return fs.osFS.Remove(path)
}

type faultFile struct {
	file
	fs *faultFS
}

func (f *faultFile) WriteAt(p []byte, off int64) (int, error) {
	f.fs.writes.Add(1)
	if err := get(&f.fs.write); err != nil {
		n := 0
		if f.fs.partial.Load() {
			n, _ = f.file.WriteAt(p[:len(p)/2], off)
		}
		return n, err
	}
	return f.file.WriteAt(p, off)
}

func (f *faultFile) ReadAt(p []byte, off int64) (int, error) {
	if err := get(&f.fs.read); err != nil {
		return 0, err
	}
	return f.file.ReadAt(p, off)
}

func faultOpts(t testing.TB) (Options, *faultFS) {
	fs := &faultFS{}
	o := smallOpts(t.TempDir())
	o.fs, o.backoff = fs, time.Nanosecond
	return o, fs
}

func mustServe(t testing.TB, c *Cache, chunks []Chunk) {
	t.Helper()
	for i, ch := range chunks {
		got, err := c.GetOrFill(context.Background(), ch.Hash, int64(len(ch.Data)), fillFrom(ch))
		if err != nil || !bytes.Equal(got, ch.Data) {
			t.Fatalf("chunk %d: %v", i, err)
		}
	}
}

func TestDiskFaultsPassThrough(t *testing.T) {
	var chunks []Chunk
	for i := range 700 {
		chunks = append(chunks, chunkOf(uint64(i), 1+i*97%9000))
	}
	for name, point := range map[string]func(*faultFS) *atomic.Pointer[error]{
		"write":  func(fs *faultFS) *atomic.Pointer[error] { return &fs.write },
		"read":   func(fs *faultFS) *atomic.Pointer[error] { return &fs.read },
		"create": func(fs *faultFS) *atomic.Pointer[error] { return &fs.create },
		"remove": func(fs *faultFS) *atomic.Pointer[error] { return &fs.remove },
	} {
		for _, errno := range []error{syscall.ENOSPC, syscall.EIO} {
			t.Run(name+"/"+errno.Error(), func(t *testing.T) {
				o, fs := faultOpts(t)
				fs.partial.Store(true)
				c := mustOpen(t, o)
				mustServe(t, c, chunks[:300])
				set(point(fs), errno)
				mustServe(t, c, chunks)
				if got := dirSize(t, o.Dir); got > o.DiskBytes {
					t.Fatalf("%d bytes on disk", got)
				}
				checkInvariants(t, c)
				if c.Stats().DiskErrors == 0 {
					t.Error("fault not hit")
				}
				set(point(fs), nil)
				c.disk.retryAt.Store(0) // end the pause
				mustServe(t, c, chunks)
				checkInvariants(t, c)
				if err := readAll(c, chunks[len(chunks)-1]); err != nil {
					t.Errorf("caching did not resume: %v", err)
				}
				c.Close()
				c = mustOpen(t, o)
				mustServe(t, c, chunks)
				checkInvariants(t, c)
				if n := c.Stats().DiskCorrupt; n != 0 {
					t.Errorf("%d corrupt chunks after restart", n)
				}
			})
		}
	}
}

func TestWriteErrorBacksOff(t *testing.T) {
	o, fs := faultOpts(t)
	o.backoff = time.Hour
	o.RAMBytes = 64 << 20
	c := mustOpen(t, o)
	set(&fs.write, syscall.EIO)
	big := chunkOf(1, 50<<10)
	mustServe(t, c, []Chunk{big})
	n := fs.writes.Load()
	for i := range 50 {
		mustServe(t, c, []Chunk{chunkOf(uint64(10+i), 100)})
	}
	if fs.writes.Load() != n {
		t.Error("kept writing to a failing disk")
	}
	if !c.Stats().DiskPaused {
		t.Error("pause not reported")
	}
}

// Without disk, big chunks must stay in RAM or each 128 KiB read refetches 4 MiB.
func TestBigChunkKeptInRAMWhenDiskFails(t *testing.T) {
	o, fs := faultOpts(t)
	o.segmentBytes, o.DiskBytes, o.RAMBytes = 0, 1<<30, 0
	c := mustOpen(t, o)
	set(&fs.create, syscall.ENOSPC)
	big := chunkOf(1, MaxChunkSize)
	p := make([]byte, 128<<10)
	for off := 0; off < MaxChunkSize; off += len(p) {
		if _, err := c.ReadOrFill(context.Background(), big.Hash, MaxChunkSize, p, int64(off), fillFrom(big)); err != nil {
			t.Fatal(err)
		}
	}
	if n := c.Stats().Fills; n != 1 {
		t.Errorf("%d fills", n)
	}
}

func TestSegmentTruncatedWhileOpen(t *testing.T) {
	o := smallOpts(t.TempDir())
	c := mustOpen(t, o)
	chunks := fillSmall(t, c, 100)
	files, _ := filepath.Glob(filepath.Join(o.Dir, segPrefix+"*"))
	for _, f := range files {
		if err := os.Truncate(f, 1000); err != nil {
			t.Fatal(err)
		}
	}
	for _, ch := range chunks {
		if err := readAll(c, ch); err != nil && err != ErrNotCached {
			t.Fatal(err)
		}
	}
	mustServe(t, c, chunks)
}

// ---- policy ----

func TestReadParts(t *testing.T) {
	rng := rand.New(rand.NewPCG(3, 3))
	for range 2000 {
		size := 1 + rng.Int64N(MaxChunkSize)
		if rng.IntN(2) == 0 {
			size = 1 + rng.Int64N(20_000)
		}
		// Cut the chunk into pieces and read them in random order: no re-use.
		var cuts [][2]int64
		for off := int64(0); off < size; {
			n := 1 + rng.Int64N(max(size/10, 1)+4096)
			cuts = append(cuts, [2]int64{off, n})
			off += n
		}
		rng.Shuffle(len(cuts), func(i, j int) { cuts[i], cuts[j] = cuts[j], cuts[i] })
		var seen uint32
		pass := func() (reused int) {
			for _, c := range cuts {
				if noteRead(&seen, readParts(size, c[0], c[1])) {
					reused++
				}
			}
			return reused
		}
		if n := pass(); n != 0 {
			t.Fatalf("size %d: one pass counted %d re-uses", size, n)
		}
		if seen == 0 {
			t.Fatalf("size %d: pass left no trace", size)
		}
		if n := pass(); n != 1 {
			t.Fatalf("size %d: second pass counted %d re-uses", size, n)
		}
	}
}

func TestGhost(t *testing.T) {
	g := newGhost(1000)
	var hs []Hash
	for i := range 5000 {
		hs = append(hs, chunkOf(uint64(i), 8).Hash)
		g.add(&hs[i])
	}
	recent, old := 0, 0
	for i := range hs {
		if g.take(&hs[i]) {
			if i >= 4500 {
				recent++
			} else if i < 3900 {
				old++
			}
		}
	}
	if recent < 450 || old != 0 {
		t.Errorf("remembered %d/500 recent and %d expired", recent, old)
	}
	if g.take(&hs[4999]) {
		t.Error("take did not forget")
	}
}

type lru struct {
	budget, used int64
	order        list.List
	at           map[Hash]*list.Element
}

func (l *lru) read(ch Chunk) {
	if e := l.at[ch.Hash]; e != nil {
		l.order.MoveToFront(e)
		return
	}
	l.at[ch.Hash] = l.order.PushFront(ch)
	l.used += int64(len(ch.Data))
	for l.used > l.budget {
		e := l.order.Back()
		old := l.order.Remove(e).(Chunk)
		delete(l.at, old.Hash)
		l.used -= int64(len(old.Data))
	}
}

// TestScanResistance reads a hot set of small files a few times, then one file
// ten times the cache's size in kernel-sized pieces, and counts the survivors.
func TestScanResistance(t *testing.T) {
	const budget = 4 << 20
	for name, o := range map[string]Options{
		"disk": {Dir: t.TempDir(), DiskBytes: budget, RAMBytes: -1, segmentBytes: 128 << 10},
		"ram":  {RAMBytes: budget},
	} {
		t.Run(name, func(t *testing.T) {
			c := mustOpen(t, o)
			ref := &lru{budget: budget, at: map[Hash]*list.Element{}}
			read := func(ch Chunk) {
				for off := 0; off < len(ch.Data); off += 8 << 10 {
					p := make([]byte, 8<<10)
					_, err := c.ReadOrFill(context.Background(), ch.Hash, int64(len(ch.Data)), p, int64(off), fillFrom(ch))
					if err != nil && err != io.EOF {
						t.Fatal(err)
					}
				}
				ref.read(ch)
			}
			var hot []Chunk
			for i := range 300 {
				hot = append(hot, chunkOf(uint64(i), 4000))
			}
			for range 3 {
				for _, ch := range hot {
					read(ch)
				}
			}
			for i := range 10 * budget / (64 << 10) {
				read(chunkOf(uint64(10_000+i), 64<<10))
			}
			kept, keptLRU := 0, 0
			for _, ch := range hot {
				if c.Contains(ch.Hash) {
					kept++
				}
				if ref.at[ch.Hash] != nil {
					keptLRU++
				}
			}
			t.Logf("hot files kept: %d/300, plain LRU %d/300", kept, keptLRU)
			if kept < 285 || keptLRU != 0 {
				t.Errorf("kept %d, LRU %d", kept, keptLRU)
			}
		})
	}
}

// A working set that repeats must win its way in even though the cache starts
// full of cold data.
func TestAdaptsToNewWorkingSet(t *testing.T) {
	o := smallOpts(t.TempDir())
	c := mustOpen(t, o)
	for i := range 2000 {
		mustServe(t, c, []Chunk{chunkOf(uint64(i), 4000)})
	}
	var set []Chunk
	for i := range 200 { // 40% of the budget
		set = append(set, chunkOf(uint64(5000+i), 4000))
	}
	for i := range 4 {
		mustServe(t, c, set)
		for j := range 200 {
			mustServe(t, c, []Chunk{chunkOf(uint64(10_000+i*200+j), 4000)})
		}
	}
	before := c.Stats().Fills
	mustServe(t, c, set)
	if n := c.Stats().Fills - before; n > 20 {
		t.Errorf("%d of 200 working-set chunks missing", n)
	}
}

func TestEvictionWithUnreadableFooter(t *testing.T) {
	o, fs := faultOpts(t)
	c := mustOpen(t, o)
	mustServe(t, c, fillSmall(t, c, 300))
	set(&fs.read, errors.New("bad sector"))
	c.disk.wmu.Lock()
	for c.disk.evictOne(keepAll) {
	}
	c.disk.wmu.Unlock()
	set(&fs.read, nil)
	checkInvariants(t, c)
}

// A segment full of re-used chunks changes queue in place and stays there after
// a crash.
func TestRequeue(t *testing.T) {
	o := smallOpts(t.TempDir())
	c := mustOpen(t, o)
	chunks := fillSmall(t, c, 60)
	for range 3 {
		for _, ch := range chunks {
			if err := readAll(c, ch); err != nil {
				t.Fatal(err)
			}
		}
	}
	d := c.disk
	d.wmu.Lock()
	first := d.sealed[kindProbation][0]
	d.evictOne(keepAll)
	d.wmu.Unlock()
	if n := c.Stats().DiskEvictions + c.Stats().DiskRewritten; n != 0 {
		t.Errorf("evicted or copied %d", n)
	}
	o.Dir = crashCopy(t, o.Dir)
	c = mustOpen(t, o)
	if s := (*c.disk.segs.Load())[first.id]; s == nil || s.kind != kindMain {
		t.Errorf("segment after restart: %+v", s)
	}
	for _, ch := range chunks {
		if err := readAll(c, ch); err != nil {
			t.Fatal(err)
		}
	}
}
