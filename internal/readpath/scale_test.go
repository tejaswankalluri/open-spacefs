package readpath

import (
	"bytes"
	"context"
	"encoding/binary"
	"fmt"
	"io"
	"os"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/tejaswankalluri/open-spacefs/internal/cache"
	"github.com/tejaswankalluri/open-spacefs/internal/chunkcache"
	"github.com/tejaswankalluri/open-spacefs/internal/fscore"
	"github.com/tejaswankalluri/open-spacefs/internal/meta"
	"github.com/tejaswankalluri/open-spacefs/internal/metalog"
	"github.com/tejaswankalluri/open-spacefs/internal/pack"
	"github.com/tejaswankalluri/open-spacefs/internal/scaletest"
	"github.com/tejaswankalluri/open-spacefs/internal/store"
	"github.com/tejaswankalluri/open-spacefs/proto"
)

// fullRun selects the sizes of the task description where they take long.
var fullRun = os.Getenv("READPATH_FULL") != ""

// bigFile is a file of 1 MiB chunks that is made up while it is read. Only the
// first bytes of a chunk differ, so it costs no memory and little time.
type bigFile struct {
	store.Backend // for everything but GETs
	chunk         []byte
	seed          uint64
	n             int
	perPack       int
	perSecond     int64 // bandwidth shared by all GETs, 0 for no limit

	mu   sync.Mutex
	next time.Time // when the link is free again
}

func newBigFile(seed uint64, n int) *bigFile {
	return &bigFile{Backend: store.NewMemory(), chunk: randomBytes(newRand(seed), mib), seed: seed, n: n, perPack: 15}
}

func (g *bigFile) data(i int, p []byte) {
	copy(p, g.chunk)
	binary.LittleEndian.PutUint64(p, uint64(i))
}

// expect fills p with the bytes of the file from off.
func (g *bigFile) expect(p []byte, off int64) {
	buf := make([]byte, mib)
	for len(p) > 0 {
		g.data(int(off/mib), buf)
		n := copy(p, buf[off%mib:])
		p, off = p[n:], off+int64(n)
	}
}

func packID(i int) (id pack.ID) {
	binary.BigEndian.PutUint64(id[8:], uint64(i+1))
	return id
}

// hashes keeps those of the chunks of each seed, since they take a second per GiB.
var hashes struct {
	sync.Mutex
	of map[uint64][]pack.Hash
}

func (g *bigFile) content() metalog.Content {
	hashes.Lock()
	defer hashes.Unlock()
	if hashes.of == nil {
		hashes.of = map[uint64][]pack.Hash{}
	}
	known := hashes.of[g.seed]
	for buf := make([]byte, mib); len(known) < g.n; {
		g.data(len(known), buf)
		known = append(known, pack.Sum(buf))
	}
	hashes.of[g.seed] = known
	chunks := make([]metalog.Chunk, g.n)
	for i := range chunks {
		chunks[i] = metalog.PackedChunk(pack.Ref{
			Hash: known[i], Pack: packID(i / g.perPack),
			Off: pack.HeaderSize + int64(i%g.perPack)*mib, StoredLen: mib, Len: mib,
		})
	}
	return metalog.NewContent(chunks...)
}

func (g *bigFile) manifest(blockSize int64) *proto.Manifest {
	m := &proto.Manifest{Version: 1, FileUUID: "u", Space: space, Path: "f", Size: int64(g.n) * mib, BlockSize: blockSize}
	for off := int64(0); off < m.Size; off += blockSize {
		n := min(blockSize, m.Size-off)
		m.Blocks = append(m.Blocks, proto.Block{Idx: off / blockSize, Off: off, Len: n, Key: fmt.Sprintf("%064x", off)})
	}
	return m
}

func (g *bigFile) GetWithInfo(_ context.Context, key string, off, n int64) (io.ReadCloser, store.ObjectInfo, error) {
	base, size := int64(0), int64(16*mib)
	var number int64
	if k, ok := bytes.CutPrefix([]byte(key), []byte(pack.KeyPrefix(space))); ok {
		fmt.Sscanf(string(k), "%x", &number)
		base = (number-1)*int64(g.perPack)*mib - pack.HeaderSize
	} else { // a v1 block of the same file, named by its offset
		fmt.Sscanf(key[len("spaces/sp/blocks/"):], "%x", &base)
		size = off + n
	}
	return &bigBody{g: g, link: g, off: base + off, left: n}, store.ObjectInfo{Key: key, Size: size}, nil
}

func (g *bigFile) Get(ctx context.Context, key string, off, n int64) (io.ReadCloser, error) {
	rc, _, err := g.GetWithInfo(ctx, key, off, n)
	return rc, err
}

type bigBody struct {
	g         *bigFile
	link      *bigFile // whose bandwidth it uses
	off, left int64
}

func (b *bigBody) Read(p []byte) (int, error) {
	if b.left == 0 {
		return 0, io.EOF
	}
	in := b.off % mib
	n := min(int64(len(p)), b.left, mib-in, 64*kib)
	copy(p[:n], b.g.chunk[in:])
	if in < 8 {
		var number [8]byte
		binary.LittleEndian.PutUint64(number[:], uint64(b.off/mib))
		copy(p[:n], number[in:])
	}
	b.off += n
	b.left -= n
	if b.link.perSecond > 0 {
		b.link.mu.Lock()
		now := time.Now()
		if b.link.next.Before(now) {
			b.link.next = now
		}
		b.link.next = b.link.next.Add(time.Duration(n * int64(time.Second) / b.link.perSecond))
		wait := b.link.next.Sub(now)
		b.link.mu.Unlock()
		time.Sleep(wait)
	}
	return int(n), nil
}

func (b *bigBody) Close() error { return nil }

// scan reads f from start to end in pieces like the kernel's and checks them.
func scan(t testing.TB, g *bigFile, f io.ReaderAt, piece int) {
	t.Helper()
	p, want := make([]byte, piece), make([]byte, mib)
	for off, size := int64(0), int64(g.n)*mib; off < size; off += int64(piece) {
		n, err := f.ReadAt(p, off)
		if n != piece || err != nil && err != io.EOF {
			t.Errorf("read at %d: %d, %v", off, n, err)
			return
		}
		if off%mib == 0 {
			g.data(int(off/mib), want)
		}
		if !bytes.Equal(p, want[off%mib:off%mib+int64(piece)]) {
			t.Errorf("wrong bytes at %d", off)
			return
		}
	}
}

type plainReader struct{ f *File }

func (r plainReader) ReadAt(p []byte, off int64) (int, error) {
	return r.f.ReadAt(context.Background(), p, off)
}

// TestSequentialRequests reads a file cold, 1 GiB in a full run. That is 69 packs
// of 15 MiB. The size of the GETs depends on the speed of the reader, so the clock is
// not the real one: a computer under load would be a slow reader.
//
// For a fast one the window moves on in steps of up to 8 MiB, which the ends of packs
// cut further, so 2 or 3 GETs per pack are expected. A slower one has a window for
// half a second, which moves on when half of it is used. That makes 6 MiB and steps
// of 3 or 4 at 12 MB/s, a common speed for an internet connection.
func TestSequentialRequests(t *testing.T) {
	n := 256
	if fullRun {
		n = 1024
	}
	if raceEnabled {
		n = 128
	}
	g := newBigFile(1, n)
	c := g.content()
	const piece = 128 * kib
	for _, k := range []struct {
		name    string
		each    time.Duration // that the reader takes for a piece
		perPack int64
	}{{"fast", 0, 3}, {"12 MB/s", piece * time.Second / 12e6, 6}} {
		var now atomic.Int64
		s := newSetup(t, func(o *Options) {
			o.Backend = scaletest.Wrap(g)
			o.Cache = smallCache(t)
			o.now = func() time.Time { return time.Unix(0, now.Load()) }
		})
		b := s.o.Backend.(*scaletest.Instrumented)
		b.SetLatency(scaletest.OpGet, time.Millisecond)
		f := s.open(c)
		scan(t, g, tickingReader{plainReader{f}, &now, k.each}, piece)
		f.Close()
		s.wantEmpty()
		snap := b.Snapshot()
		packs := int64((n + g.perPack - 1) / g.perPack)
		t.Logf("%s, %d MiB in %d packs: %s", k.name, n, packs, snap)
		scaletest.AssertBudget(t, k.name, snap, scaletest.Budget{Requests: k.perPack*packs + 5, BytesDown: int64(n) * mib})
	}
}

// tickingReader lets each read take the same time on a clock of the test.
type tickingReader struct {
	r    io.ReaderAt
	now  *atomic.Int64
	each time.Duration
}

func (r tickingReader) ReadAt(p []byte, off int64) (int, error) {
	r.now.Add(int64(r.each))
	return r.r.ReadAt(p, off)
}

// TestWarmReread expects no request at all for what was read before.
func TestWarmReread(t *testing.T) {
	g := newBigFile(1, 64)
	c := g.content()
	s := newSetup(t, func(o *Options) {
		o.Backend = scaletest.Wrap(g)
		o.Cache = must[*chunkcache.Cache](t)(chunkcache.Open(chunkcache.Options{Dir: t.TempDir(), DiskBytes: 256 * mib, RAMBytes: 4 * mib}))
	})
	b := s.o.Backend.(*scaletest.Instrumented)
	scan(t, g, plainReader{s.open(c)}, 128*kib)
	s.settle()
	b.Reset()
	scan(t, g, plainReader{s.open(c)}, 128*kib)
	scaletest.AssertOps(t, "warm", b.Snapshot(), nil)
}

// TestRandomRequests expects one GET for each distinct chunk and no readahead.
func TestRandomRequests(t *testing.T) {
	size, reads := 64, 300
	if fullRun {
		size, reads = 1024, 1000
	}
	g := newBigFile(1, size)
	c := g.content()
	s := newSetup(t, func(o *Options) {
		o.Backend = scaletest.Wrap(g)
		o.InsertQueue = 1 << 30 // the reads outrun a busy disk, and then chunks are dropped
		if !raceEnabled {
			o.Cache = must[*chunkcache.Cache](t)(chunkcache.Open(chunkcache.Options{Dir: t.TempDir(), DiskBytes: 2048 * mib, RAMBytes: 4 * mib}))
		}
	})
	b := s.o.Backend.(*scaletest.Instrumented)
	f := s.open(c)
	rng := newRand(5)
	chunks := map[int64]bool{}
	p, want := make([]byte, 4*kib), make([]byte, 4*kib)
	for range reads {
		off := rng.Int64N(int64(size)*mib/4096) * 4096
		chunks[off/mib] = true
		must[int](t)(f.ReadAt(t.Context(), p, off))
		g.expect(want, off)
		if !bytes.Equal(p, want) {
			t.Fatalf("wrong bytes at %d", off)
		}
	}
	t.Logf("%d reads in %d chunks: %s; %+v", reads, len(chunks), b.Snapshot(), s.Stats())
	scaletest.AssertOps(t, "random", b.Snapshot(), map[scaletest.Op]int64{scaletest.OpGet: int64(len(chunks))})
}

// TestSmallFileRequests reads a folder of 1,000 files of 5 KiB, 5 MB in one pack:
// one GET with WarmUp, two without: for the first file, and for the pack.
func TestSmallFileRequests(t *testing.T) {
	set := scaletest.FileSet{Seed: 1, Count: 1000, Size: 5 * kib}
	mem := store.NewMemory()
	var parts [][]byte
	for i := range set.Count {
		parts = append(parts, set.Data(i))
	}
	var files []metalog.Content
	for _, ref := range putPack(t, mem, pack.KindData, parts...) {
		files = append(files, metalog.NewContent(metalog.PackedChunk(ref)))
	}
	for _, warm := range []bool{false, true} {
		s := newSetup(t, func(o *Options) { o.Backend = scaletest.Wrap(mem) })
		b := s.o.Backend.(*scaletest.Instrumented)
		want := int64(2)
		if warm {
			want = 1
			check(t, s.WarmUp(t.Context(), files))
			check(t, s.WarmUp(t.Context(), files)) // does nothing
		}
		for i, c := range files {
			wantRead(t, s.open(c), parts[i], 0, set.Size)
		}
		s.settle()
		scaletest.AssertOps(t, fmt.Sprintf("warm %v", warm), b.Snapshot(), map[scaletest.Op]int64{scaletest.OpGet: want})
		b.Reset()
		for i, c := range files {
			wantRead(t, s.open(c), parts[i], 0, set.Size)
		}
		scaletest.AssertOps(t, "again", b.Snapshot(), nil)
	}
}

// oldPath is the read path of v1 and v2 for the same bytes.
func oldPath(t testing.TB, g *bigFile, b store.Backend, blockSize int64) io.ReaderAt {
	db := must[*meta.DB](t)(meta.Open(t.TempDir() + "/meta.db"))
	t.Cleanup(func() { db.Close() })
	c := must[*cache.Cache](t)(cache.Open(cache.Options{Dir: t.TempDir(), BudgetBytes: 4 << 30, MaxReadahead: 3}, db))
	t.Cleanup(func() { c.Close() })
	src := &manifestSource{b: b, m: g.manifest(blockSize)}
	r := must[*cache.CachedReader](t)(cache.NewCachedReader(c, src, space, "u", 1, cache.ReaderOpts{MaxReadahead: 3}))
	t.Cleanup(func() { r.Close() })
	return r
}

// manifestSource does what fscore.FileReader does, which can only be opened from
// a stored manifest.
type manifestSource struct {
	b store.Backend
	m *proto.Manifest
}

var _ cache.BlockSource = (*fscore.FileReader)(nil)

func (s *manifestSource) Size() int64      { return s.m.Size }
func (s *manifestSource) BlockSize() int64 { return s.m.BlockSize }
func (s *manifestSource) ChunkAt(off int64) (idx, coff, clen int64, ok bool) {
	i := off / s.m.BlockSize
	if off < 0 || off >= s.m.Size {
		return 0, 0, 0, false
	}
	return i, s.m.Blocks[i].Off, s.m.Blocks[i].Len, true
}

func (s *manifestSource) ReadBlock(ctx context.Context, idx int64) ([]byte, error) {
	bl := s.m.Blocks[idx]
	rc, err := s.b.Get(ctx, proto.BlockKey(space, bl.Key), 0, bl.Len)
	if err != nil {
		return nil, err
	}
	defer rc.Close()
	buf := make([]byte, bl.Len)
	_, err = io.ReadFull(rc, buf)
	return buf, err
}

// TestThroughput compares both paths. READPATH_FULL=1 runs all cases, in
// some minutes; otherwise it is a quick check that the new path is faster.
func TestThroughput(t *testing.T) {
	type link struct {
		latency   time.Duration
		perSecond int64
	}
	links := []link{{20 * time.Millisecond, 0}}
	streams := []int{1}
	sizes := []int{64}
	if fullRun {
		links = []link{{450 * time.Millisecond, 0}, {20 * time.Millisecond, 0}, {450 * time.Millisecond, 50 * mib}, {20 * time.Millisecond, 50 * mib}, {450 * time.Millisecond, 4 * mib}}
		streams = []int{1, 4}
		sizes = []int{256}
	} else if raceEnabled {
		t.Skip("a time measurement")
	}
	run := func(t *testing.T, l link, streams, size int, old bool) (perSecond float64, first time.Duration) {
		var gs []*bigFile
		shared := &bigFile{Backend: store.NewMemory(), perSecond: l.perSecond}
		for i := range streams {
			g := newBigFile(uint64(i+1), size)
			gs = append(gs, g)
		}
		b := scaletest.Wrap(&manyFiles{Backend: shared.Backend, files: gs, link: shared})
		b.SetLatency(scaletest.OpGet, l.latency)
		var readers []io.ReaderAt
		if old {
			for i, g := range gs {
				readers = append(readers, oldPath(t, g, manyPrefix{b, i}, 4*mib))
			}
		} else {
			s := newSetup(t, func(o *Options) {
				o.Backend = b
				o.Cache = must[*chunkcache.Cache](t)(chunkcache.Open(chunkcache.Options{Dir: t.TempDir()}))
			})
			for i, g := range gs {
				c := g.content()
				for j := range c.Chunks {
					c.Chunks[j].Pack[0] = byte(i)
				}
				readers = append(readers, plainReader{s.open(c)})
			}
		}
		// The clock includes the first byte: the old path loads 4 MiB with it.
		start := time.Now()
		must[int](t)(readers[0].ReadAt(make([]byte, 4*kib), 0))
		first = time.Since(start)
		var wg sync.WaitGroup
		for i, g := range gs {
			wg.Add(1)
			go func() {
				defer wg.Done()
				scan(t, g, readers[i], 128*kib)
			}()
		}
		wg.Wait()
		return float64(streams*size) / time.Since(start).Seconds(), first
	}
	for _, l := range links {
		for i, size := range sizes {
			for _, n := range streams {
				if l.perSecond == 4*mib {
					size = 32 / n
				}
				_ = i
				t.Run(fmt.Sprintf("%v-%dMiBps-%dstreams", l.latency, l.perSecond/mib, n), func(t *testing.T) {
					// Other programs may slow down one of the runs, but hardly the same
					// one each time.
					for try := 1; ; try++ {
						was, wasFirst := run(t, l, n, size, true)
						is, isFirst := run(t, l, n, size, false)
						t.Logf("%d x %d MiB: today %.1f MiB/s, first byte %v; new %.1f MiB/s, first byte %v",
							n, size, was, wasFirst.Round(time.Millisecond), is, isFirst.Round(time.Millisecond))
						if is >= 0.9*was { // equal where the link is the limit
							break
						}
						if try == 3 {
							t.Error("slower than today")
							break
						}
					}
				})
			}
		}
	}
}

// manyFiles serves several bigFiles over one link. The first byte of a pack ID or
// a v1 key tells which.
type manyFiles struct {
	store.Backend
	files []*bigFile
	link  *bigFile
}

func (m *manyFiles) GetWithInfo(ctx context.Context, key string, off, n int64) (io.ReadCloser, store.ObjectInfo, error) {
	at := bytes.LastIndexByte([]byte(key), '/') + 1
	var i int
	fmt.Sscanf(key[at:at+2], "%x", &i)
	rc, info, err := m.files[i].GetWithInfo(ctx, key[:at]+"00"+key[at+2:], off, n)
	rc.(*bigBody).link = m.link
	return rc, info, err
}

func (m *manyFiles) Get(ctx context.Context, key string, off, n int64) (io.ReadCloser, error) {
	rc, _, err := m.GetWithInfo(ctx, key, off, n)
	return rc, err
}

// manyPrefix marks v1 keys with the number of their file.
type manyPrefix struct {
	store.Backend
	i int
}

func (m manyPrefix) Get(ctx context.Context, key string, off, n int64) (io.ReadCloser, error) {
	at := bytes.LastIndexByte([]byte(key), '/') + 1
	return m.Backend.Get(ctx, fmt.Sprintf("%s%02x%s", key[:at], m.i, key[at+2:]), off, n)
}

// TestHungBackend opens 1,000 files on a store that never answers.
func TestHungBackend(t *testing.T) {
	g := newBigFile(1, 64)
	c := g.content()
	s := newSetup(t, func(o *Options) { o.Backend, _ = blocked(g) })
	before := runtime.NumGoroutine()
	var mem0, mem1 runtime.MemStats
	runtime.GC()
	runtime.ReadMemStats(&mem0)
	ctx, cancel := context.WithCancel(t.Context())
	var wg sync.WaitGroup
	const files = 1000
	var open []*File
	for i := range files {
		wg.Add(1)
		f := s.open(c)
		open = append(open, f)
		go func() {
			defer wg.Done()
			// All chunks differ for the table, so that nothing is shared.
			_, err := f.ReadAt(ctx, make([]byte, 128*kib), int64(i%64)*mib)
			if ctx.Err() == nil {
				t.Errorf("read ended with %v", err)
			}
		}()
	}
	eventually(t, "the queue", func() bool { st := s.Stats(); return st.Fetching == DefaultFetches && st.Queued >= 64-DefaultFetches })
	time.Sleep(50 * time.Millisecond)
	runtime.ReadMemStats(&mem1)
	extra := runtime.NumGoroutine() - before - files
	t.Logf("%d goroutines besides the readers, %d MiB of memory", extra, (int64(mem1.HeapAlloc)-int64(mem0.HeapAlloc))/mib)
	if extra > 2*DefaultFetches {
		t.Errorf("%d goroutines", extra)
	}
	if used := int64(mem1.HeapAlloc) - int64(mem0.HeapAlloc) - files*128*kib; used > 32*mib {
		t.Errorf("%d MiB used while nothing arrived", used/mib)
	}
	cancel()
	wg.Wait()
	for _, f := range open {
		f.Close()
	}
	s.wantEmpty()
}

// TestManyOpenFiles reads the start of 1,000 large files in sequence and leaves
// them open. Readahead must stay in its budget and still help the last one.
func TestManyOpenFiles(t *testing.T) {
	const budget = 32 * mib
	g := newBigFile(1, 1024)
	c := g.content()
	s := newSetup(t, func(o *Options) {
		o.Backend = g
		o.Cache = smallCache(t)
		o.Readahead = budget
		o.InsertQueue = 8 * mib
		o.idleAfter = time.Millisecond
	})
	n := 300
	if fullRun {
		n = 1000
	}
	p := make([]byte, 128*kib)
	var last *File
	for i := range n {
		f := s.open(metalog.NewContent(c.Chunks[i%512 : i%512+512]...))
		for j := range 10 {
			must[int](t)(f.ReadAt(t.Context(), p, int64(j*len(p))))
		}
		if ahead := s.Stats().AheadBytes; ahead > budget {
			t.Fatalf("%d bytes read ahead, budget %d", ahead, budget)
		}
		last = f
	}
	s.settle()
	s.mu.Lock()
	helped := last.run.bytes > 0
	s.mu.Unlock()
	if !helped {
		t.Error("files that nobody reads keep the memory for readahead")
	}
	if n := runtime.NumGoroutine(); n > 200 {
		t.Errorf("%d goroutines with nothing going on", n)
	}
	runtime.GC()
	var m runtime.MemStats
	runtime.ReadMemStats(&m)
	t.Logf("%d files open: %d MiB heap", n, m.HeapAlloc/mib)
	if m.HeapAlloc > 128*mib {
		t.Errorf("heap of %d MiB", m.HeapAlloc/mib)
	}
}
