package chunkcache

import (
	"bytes"
	"container/list"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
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
	open                        atomic.Pointer[error]
	gate                        atomic.Pointer[chan struct{}] // writes wait for it to close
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
	if err := get(&fs.open); err != nil {
		return nil, err
	}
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
	if g := f.fs.gate.Load(); g != nil {
		<-*g
	}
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
	c.inserts.Wait()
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
				// The inserts above may overtake each other, and those stored after the
				// last chunk can push it out again. So ask for it once more, alone.
				mustServe(t, c, chunks[len(chunks)-1:])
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

func TestUsage(t *testing.T) {
	rng := rand.New(rand.NewPCG(3, 3))
	for round := range 3000 {
		size := 1 + rng.Int64N(MaxChunkSize)
		if rng.IntN(2) == 0 {
			size = 1 + rng.Int64N(20_000)
		}
		// Cut the chunk into pieces, as one pass over it might read them.
		piece := []int64{1000, 4096, 5000, 128 << 10, size}[rng.IntN(5)]
		var cuts [][2]int64
		for off := int64(0); off < size; {
			n := piece
			if round%2 == 0 {
				n = 1 + rng.Int64N(2*piece)
			}
			cuts = append(cuts, [2]int64{off, n})
			off += n
		}
		// Readahead swaps neighbouring reads.
		for i := 0; i+4 <= len(cuts); i += 4 {
			rng.Shuffle(4, func(a, b int) { cuts[i+a], cuts[i+b] = cuts[i+b], cuts[i+a] })
		}
		var u usage
		pass := func() (reused int) {
			for _, c := range cuts {
				if u.note(size, c[0], c[1]) {
					reused++
				}
			}
			return reused
		}
		if n := pass(); n != 0 {
			t.Fatalf("size %d piece %d: one pass counted %d re-uses", size, piece, n)
		}
		if !u.wasRead() {
			t.Fatalf("size %d: pass left no trace", size)
		}
		// Swapped reads at the start of a pass may add one.
		if n := pass(); n != 1 && n != 2 {
			t.Fatalf("size %d piece %d: second pass counted %d re-uses", size, piece, n)
		}
	}
	for _, off := range []int64{4096, 1<<20 - 4096, 1<<20 - 100, 500_000} {
		var u usage
		for range 3 {
			u.note(1<<20, off, 4096)
		}
		if u.freq != 2 {
			t.Errorf("hot read at %d counted %d times, want 2", off, u.freq)
		}
	}
	// Reads split between a flight and the tiers add up to the same.
	var u usage
	u.note(1000, 0, 1000)
	u.absorb(usage{seen: 1, freq: 1})
	if u.freq != 2 {
		t.Errorf("absorbed freq %d", u.freq)
	}
}

func TestGhost(t *testing.T) {
	for _, size := range []int64{100, 4 << 10, 64 << 10} {
		const window = 900
		g := newGhost(1000 * size)
		slack := 1 + 4096/int(size) // the clock is this coarse
		var hs []Hash
		for i := range 5000 {
			hs = append(hs, chunkOf(uint64(i), 8).Hash)
			g.drop(&hs[i], size, i%2 == 0)
		}
		if n := len(g.gens[0]) + len(g.gens[1]) + len(g.gens[2]); n > window*3/4+slack {
			t.Errorf("size %d: %d chunks held", size, n)
		}
		for i := range hs {
			age := len(hs) - 1 - i
			got := g.take(&hs[i])
			if i%2 == 1 && got || age > window+slack && got {
				t.Fatalf("size %d: chunk of age %d remembered", size, age)
			}
			if i%2 == 0 && age < window-slack && !got {
				t.Fatalf("size %d: chunk of age %d forgotten", size, age)
			}
		}
		if g.take(&hs[4998]) {
			t.Error("take did not forget")
		}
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

// TestScanResistance reads a hot set of small files a few times, then passes
// three times over data three times the cache's size in kernel-sized pieces, and
// counts the survivors after each pass.
func TestScanResistance(t *testing.T) {
	const budget = 16 << 20
	for name, tc := range map[string]struct {
		o     Options
		chunk int
	}{
		"disk": {Options{Dir: t.TempDir(), DiskBytes: budget, RAMBytes: -1, segmentBytes: 512 << 10}, 256 << 10},
		"ram":  {Options{RAMBytes: budget}, 128 << 10},
	} {
		t.Run(name, func(t *testing.T) {
			c := mustOpen(t, tc.o)
			ref := &lru{budget: budget, at: map[Hash]*list.Element{}}
			p := make([]byte, 64<<10)
			read := func(ch Chunk) {
				for off := 0; off < len(ch.Data); off += len(p) {
					_, err := c.ReadOrFill(context.Background(), ch.Hash, int64(len(ch.Data)), p, int64(off), fillFrom(ch))
					if err != nil && err != io.EOF {
						t.Fatal(err)
					}
				}
				c.inserts.Wait()
				ref.read(ch)
			}
			var hot, scan []Chunk
			for i := range 500 {
				hot = append(hot, chunkOf(uint64(i), 8000))
			}
			for i := range 3 * budget / tc.chunk {
				scan = append(scan, chunkOf(uint64(10_000+i), tc.chunk))
			}
			for range 3 {
				for _, ch := range hot {
					read(ch)
				}
			}
			for pass := range 3 {
				for _, ch := range scan {
					read(ch)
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
				t.Logf("pass %d: hot files kept %d/500, plain LRU %d/500", pass+1, kept, keptLRU)
				if kept < 490 || keptLRU != 0 {
					t.Errorf("pass %d: kept %d, LRU %d", pass+1, kept, keptLRU)
				}
			}
		})
	}
}

// TestAdaptsToNewWorkingSet makes one set of small files hot, abandons it, and
// then reads another over and over. The dead set must give way.
func TestAdaptsToNewWorkingSet(t *testing.T) {
	const budget = 64 << 20
	for _, size := range []int{4 << 10, 8 << 10} {
		c := mustOpen(t, Options{Dir: t.TempDir(), DiskBytes: budget, RAMBytes: -1})
		set := func(seed, bytes int) (chunks []Chunk) {
			for i := range bytes / size {
				chunks = append(chunks, chunkOf(uint64(seed+i), size))
			}
			return chunks
		}
		old, fresh := set(0, budget*6/10), set(1<<20, budget/2)
		p := make([]byte, size)
		pass := func(chunks []Chunk) int {
			before := c.Stats().Fills
			for _, ch := range chunks {
				if _, err := c.ReadOrFill(context.Background(), ch.Hash, int64(size), p, 0, fillFrom(ch)); err != nil {
					t.Fatal(err)
				}
			}
			c.inserts.Wait()
			return int(c.Stats().Fills-before) * 100 / len(chunks)
		}
		for range 3 {
			pass(old)
		}
		var misses []int
		for range 4 {
			misses = append(misses, pass(fresh))
		}
		t.Logf("%d-byte files: %d%% misses by pass", size, misses)
		if misses[0] != 100 || misses[3] > 1 {
			t.Errorf("%d-byte files: %d%% misses by pass", size, misses)
		}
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
	for _, r := range chunks {
		if e, _ := d.idx.get(&r.Hash); e.seg == first.id && e.usage().freq != 1 {
			t.Errorf("requeued entry has freq %d, want 2-1", e.usage().freq)
		}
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

// TestUnread fills the cache and checks what unread chunks may push out, and that
// those that were read stay.
func TestUnread(t *testing.T) {
	const size, budget = 100 << 10, 128 << 20
	for _, disk := range []bool{true, false} {
		for name, put := range map[string]func(*Cache, []Chunk) error{"ahead": (*Cache).PutAhead, "saved": (*Cache).PutSaved} {
			t.Run(fmt.Sprintf("disk=%v %s", disk, name), func(t *testing.T) {
				o := Options{RAMBytes: budget}
				if disk {
					o = Options{Dir: t.TempDir(), DiskBytes: budget, RAMBytes: -1}
				}
				c, err := Open(o)
				if err != nil {
					t.Fatal(err)
				}
				defer func() { c.Close() }()
				n := uint64(0)
				add := func(put func(*Cache, []Chunk) error, count int) []Hash {
					var hashes []Hash
					for range count {
						b := make([]byte, size)
						binary.LittleEndian.PutUint64(b, n)
						n++
						h := Hash(sha256.Sum256(b))
						if err := put(c, []Chunk{{h, b}}); err != nil {
							t.Fatal(err)
						}
						hashes = append(hashes, h)
					}
					return hashes
				}
				kept := func(hashes []Hash) (n int) {
					for _, h := range hashes {
						if c.Contains(h) {
							n++
						}
					}
					return n
				}
				p := make([]byte, size)
				normal := add((*Cache).PutBatch, 2000)
				full := kept(normal)
				unread := add(put, 2000)
				if got := kept(normal); got < full*3/5 {
					t.Errorf("unread chunks have left %d of %d", got, full)
				}
				some := kept(unread)
				if some < 100 || some > 400 {
					t.Errorf("%d unread chunks are cached", some)
				}
				read := unread[len(unread)-20:]
				for _, h := range read {
					if _, err := c.ReadAt(h, p, 0); err != nil {
						t.Fatal(err)
					}
				}
				add(put, 1000)
				if got := kept(read); got != len(read) {
					t.Errorf("%d of %d chunks that were read are left", got, len(read))
				}
				if s := c.Stats(); s.DiskBytes > budget || s.RAMBytes > budget {
					t.Errorf("over the budget: %+v", s)
				}
				if !disk {
					return
				}
				// A restart knows them as normal ones, and goes on.
				c.Close()
				if c, err = Open(o); err != nil {
					t.Fatal(err)
				}
				if got := kept(read); got != len(read) {
					t.Errorf("%d of %d after a restart", got, len(read))
				}
				add(put, 100)
				add((*Cache).PutBatch, 100)
			})
		}
	}
	c, err := Open(Options{RAMBytes: minUnread - 1})
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	h := Hash(sha256.Sum256([]byte("x")))
	if err := c.PutAhead([]Chunk{{h, []byte("x")}}); err != nil || c.Contains(h) || c.TakesUnread() {
		t.Error("a small cache took an unread chunk")
	}
}
