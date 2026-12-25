package readpath

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"runtime"
	"runtime/debug"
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

func noSweeps(o *Options) { o.sweeps = -1 }

type smallFiles struct {
	data [][]byte
	c    []metalog.Content
	refs []pack.Ref
}

// putFiles stores n files of size bytes, perPack of them in each pack.
func putFiles(t testing.TB, b store.Backend, n, size, perPack int) *smallFiles {
	t.Helper()
	fs, rng := &smallFiles{}, newRand(uint64(n))
	for range n {
		fs.data = append(fs.data, randomBytes(rng, size))
	}
	for i := 0; i < n; i += perPack {
		for _, ref := range putPack(t, b, pack.KindData, fs.data[i:min(i+perPack, n)]...) {
			fs.refs = append(fs.refs, ref)
			fs.c = append(fs.c, metalog.NewContent(metalog.PackedChunk(ref)))
		}
	}
	return fs
}

func (s *setup) read(fs *smallFiles, files ...int) {
	s.t.Helper()
	for _, i := range files {
		f := must[*File](s.t)(s.Open(fs.c[i]))
		wantRead(s.t, f, fs.data[i], 0, len(fs.data[i]))
		check(s.t, f.Close())
	}
}

func upTo(n int) []int {
	out := make([]int, n)
	for i := range out {
		out[i] = i
	}
	return out
}

// TestFolderOfSmallFiles is an empty computer that reads 1,000 files of 4 KiB one
// after the other, with 450 ms for each GET.
func TestFolderOfSmallFiles(t *testing.T) {
	t.Parallel()
	s := newSetup(t, func(o *Options) {
		o.Cache = must[*chunkcache.Cache](t)(chunkcache.Open(chunkcache.Options{Dir: t.TempDir(), DiskBytes: 1 << 30}))
	})
	fs := putFiles(t, s.mem, 1000, 4*kib, 200)
	s.b.SetLatency(scaletest.OpGet, 450*time.Millisecond)
	start := time.Now()
	s.read(fs, upTo(1000)...)
	d := time.Since(start)
	s.settle()
	t.Logf("%v with %d GETs", d, s.gets())
	if s.gets() != 10 || d > 8*time.Second {
		t.Errorf("%d GETs in %v, want 2 for each of 5 packs", s.gets(), d)
	}
	s.b.Reset()
	s.read(fs, upTo(1000)...)
	scaletest.AssertOps(t, "again", s.b.Snapshot(), nil)
	if n := s.sweptUsed.Load(); n < 1000*4*kib*9/10 || n > 1000*4*kib*11/10 {
		t.Errorf("%d bytes counted as used, want each once", n)
	}
}

// TestFullCache reads a folder of 1,000 small files with a cache that is full of
// others. The ones that are read often must survive, also a large upload.
func TestFullCache(t *testing.T) {
	const hot, old, up = 300, 2250, 4650 // files before that are of a kind
	for _, disk := range []bool{true, false} {
		t.Run(fmt.Sprint("disk=", disk), func(t *testing.T) {
			o := chunkcache.Options{RAMBytes: 128 * mib}
			if disk {
				o = chunkcache.Options{Dir: t.TempDir(), DiskBytes: 128 * mib, RAMBytes: mib}
			}
			cache := must[*chunkcache.Cache](t)(chunkcache.Open(o))
			// 30 MB that are read often, 200 MB that are read once, 240 MB to upload.
			g := newMadeUp(t, up, 100*kib, 150)
			s := newSetup(t, func(o *Options) { o.Backend, o.Cache = g, cache })
			for i := range hot {
				g.read(t, s.Fetcher, i)
			}
			for i := hot; i < old; i++ {
				g.read(t, s.Fetcher, i)
				g.read(t, s.Fetcher, i%hot)
			}
			s.settle()
			if st := cache.Stats(); st.RAMEvictions+st.DiskEvictions == 0 {
				t.Fatal("the cache is not full")
			}
			kept := func(from, to int) (n int) {
				for _, ref := range g.refs[from:to] {
					if cache.Contains(ref.Hash) {
						n++
					}
				}
				return n
			}
			wantHot := func(when string) {
				t.Helper()
				t.Logf("%s: cached are %d hot, %d old, %d uploaded files", when, kept(0, hot), kept(hot, old), kept(old, up))
				if n := kept(0, hot); n < hot-5 {
					t.Errorf("%s: only %d of %d files that are read often are cached", when, n, hot)
				}
			}
			wantHot("full")

			// Another Fetcher with the same cache.
			s2 := &setup{t: t, mem: store.NewMemory()}
			s2.b = scaletest.Wrap(s2.mem)
			s2.Fetcher = must[*Fetcher](t)(New(Options{Space: space, Backend: s2.b, Cache: cache}))
			defer s2.Close()
			fs := putFiles(t, s2.mem, 1000, 4*kib, 200)
			s2.read(fs, upTo(1000)...)
			s2.settle()
			if s2.gets() > 20 {
				t.Errorf("%d GETs for 1000 files", s2.gets())
			}
			wantHot(fmt.Sprintf("after a folder with %d GETs", s2.gets()))

			for i := old; i < up; i += 150 {
				p := g.packs[pack.Key(space, g.refs[i].Pack)]
				s.Keep(g.refs[i].Pack, must[[]byte](t)(io.ReadAll(io.NewSectionReader(p, 0, p.size))))
			}
			eventually(t, "the uploaded chunks", func() bool { return len(s.keeps) == 0 })
			wantHot("after an upload")
			if n := kept(old, up); n < 100 || n > 400 {
				t.Errorf("%d uploaded files are cached, want about a tenth of the cache", n)
			}
		})
	}
}

// TestSingleMiss checks that nothing but the wanted bytes is fetched for one file,
// for files far apart in time, and for chunks of large files.
func TestSingleMiss(t *testing.T) {
	s := newSetup(t)
	fs := putFiles(t, s.mem, 100, 100*kib, 100)
	s.read(fs, 50)
	s.settle()
	if got := s.b.Snapshot(); got.Of(scaletest.OpGet) != 1 || got.BytesDown > 200*kib {
		t.Errorf("one file took %s", got)
	}
	s.misses.Add(sectionOf(fs.refs[50]), time.Now().Add(-missWindow-time.Second))
	s.read(fs, 70)
	s.settle()
	if s.gets() != 2 || s.Stats().Sweeps != 0 {
		t.Errorf("%d GETs, %d sweeps after a long pause", s.gets(), s.Stats().Sweeps)
	}
	big := putFiles(t, s.mem, 10, smallChunk+1, 10)
	s.read(big, 0, 5, 9, 2)
	if n := s.Stats().Sweeps; n != 0 {
		t.Errorf("%d sweeps for large chunks", n)
	}
}

// slowBody hands out up to allowed bytes of the body and then waits for more.
type slowBody struct {
	ctx     context.Context
	r       io.Reader
	at      int64
	allowed *atomic.Int64
}

func (b *slowBody) Read(p []byte) (int, error) {
	for b.at >= b.allowed.Load() {
		select {
		case <-b.ctx.Done():
			return 0, b.ctx.Err()
		case <-time.After(time.Millisecond):
		}
	}
	n, err := b.r.Read(p[:min(int64(len(p)), b.allowed.Load()-b.at)])
	b.at += int64(n)
	return n, err
}

// slowSweeps limits how much of each whole pack arrives.
func slowSweeps(allowed *atomic.Int64) tune {
	return func(o *Options) {
		b := o.Backend
		o.Backend = &hooked{b, func(ctx context.Context, key string, off, n int64) (io.ReadCloser, store.ObjectInfo, error) {
			rc, info, err := b.GetWithInfo(ctx, key, off, n)
			if err != nil || n < sweepBytes {
				return rc, info, err
			}
			return struct {
				io.Reader
				io.Closer
			}{&slowBody{ctx: ctx, r: rc, allowed: allowed}, rc}, info, nil
		}}
	}
}

// TestReadersOfASweep checks who waits for a sweep: who is behind it or a little
// ahead is served while it goes on, the others send a GET.
func TestReadersOfASweep(t *testing.T) {
	var allowed atomic.Int64
	allowed.Store(320 * kib)
	s := newSetup(t, slowSweeps(&allowed))
	fs := putFiles(t, s.mem, 140, 100*kib, 140) // 14 MB
	s.read(fs, 0, 1)
	eventually(t, "the first bytes", func() bool {
		s.mu.Lock()
		defer s.mu.Unlock()
		for _, w := range s.sweeps.running {
			return w.got == 320*kib
		}
		return false
	})
	if s.gets() != 2 {
		t.Fatalf("%d GETs, want 2", s.gets())
	}
	s.read(fs, 2) // is there
	if s.gets() != 2 {
		t.Errorf("%d GETs for a file that had come", s.gets())
	}
	s.read(fs, 139, 100) // far away
	if s.gets() != 4 {
		t.Errorf("%d GETs, want one more for each of two", s.gets())
	}
	near := make(chan struct{})
	go func() { defer close(near); s.read(fs, 5) }()
	eventually(t, "a reader that waits", func() bool {
		s.mu.Lock()
		defer s.mu.Unlock()
		for _, w := range s.sweeps.running {
			return len(w.waiting) == 1
		}
		return false
	})
	// Another one that waits and is interrupted.
	ctx, cancel := context.WithCancel(t.Context())
	gone := make(chan error)
	go func() {
		_, err := s.open(fs.c[6]).ReadAt(ctx, make([]byte, 10), 0)
		gone <- err
	}()
	time.Sleep(10 * time.Millisecond)
	cancel()
	wantErr(t, <-gone, context.Canceled)
	allowed.Store(mib)
	<-near
	if s.gets() != 4 || s.Stats().Fetching != 1 {
		t.Errorf("%d GETs, %d running, want 4 and the sweep", s.gets(), s.Stats().Fetching)
	}
	allowed.Store(1 << 40)
	s.settle()
	s.read(fs, upTo(140)...)
	if s.gets() != 4 {
		t.Errorf("%d GETs, want no more", s.gets())
	}
	s.wantEmpty()
}

// TestSweepOfMovedPack lets garbage collection take the pack away before the sweep
// and in the middle of it.
func TestSweepOfMovedPack(t *testing.T) {
	for _, during := range []bool{false, true} {
		t.Run(fmt.Sprint("during=", during), func(t *testing.T) {
			log := newFakeLog()
			var fs *smallFiles
			var once sync.Once
			var mem store.Backend
			s := newSetup(t, func(o *Options) {
				o.Locator = log
				b := o.Backend
				move := func() { once.Do(func() { must[[]pack.Ref](t)(log.move(mem, fs.refs)) }) }
				o.Backend = &hooked{b, func(ctx context.Context, key string, off, n int64) (io.ReadCloser, store.ObjectInfo, error) {
					if n < sweepBytes {
						return b.GetWithInfo(ctx, key, off, n)
					}
					if !during {
						move()
						return b.GetWithInfo(ctx, key, off, n)
					}
					rc, info, err := b.GetWithInfo(ctx, key, off, n)
					if err != nil || key != pack.Key(space, fs.refs[0].Pack) {
						return rc, info, err
					}
					return struct {
						io.Reader
						io.Closer
					}{&endsWith{io.LimitReader(rc, 60*kib), errors.New("cut")}, rc}, info, err
				}}
				if during {
					o.beforeInsert = move
				}
			})
			mem = s.mem
			fs = putFiles(t, s.mem, 200, 10*kib, 200)
			s.read(fs, 0, 1)
			if during {
				once.Do(func() { must[[]pack.Ref](t)(log.move(mem, fs.refs)) })
			}
			s.read(fs, upTo(200)...)
			s.settle()
			if s.gets() > 10 {
				t.Errorf("%d GETs", s.gets())
			}
			s.wantEmpty()
		})
	}
}

// TestSweepOfDamagedPack checks that only damaged chunks fail, and that nothing is
// lost if the footer is damaged.
func TestSweepOfDamagedPack(t *testing.T) {
	s := newSetup(t)
	fs := putFiles(t, s.mem, 100, 10*kib, 100)
	damage(t, s.mem, pack.Key(space, fs.refs[0].Pack), func(b []byte) []byte {
		b[fs.refs[2].Off+77] ^= 1
		b[fs.refs[60].Off+77] ^= 1
		return b
	})
	bad := func(i int) {
		t.Helper()
		_, err := s.open(fs.c[i]).ReadAt(t.Context(), make([]byte, 10), 0)
		wantErr(t, err, pack.ErrCorrupt)
	}
	s.read(fs, 0)
	bad(2) // waits for the sweep
	s.settle()
	bad(60)
	for i := range 100 {
		if i != 2 && i != 60 {
			s.read(fs, i)
		}
	}
	if s.gets() > 10 || s.Stats().Sweeps != 1 {
		t.Errorf("%d GETs, %d sweeps", s.gets(), s.Stats().Sweeps)
	}

	fs = putFiles(t, s.mem, 50, 10*kib, 50)
	damage(t, s.mem, pack.Key(space, fs.refs[0].Pack), func(b []byte) []byte { b[len(b)-100] ^= 1; return b })
	s.b.Reset()
	s.read(fs, upTo(50)...)
	s.settle()
	if s.gets() > 51 || s.Stats().Sweeps != 2 {
		t.Errorf("%d GETs, %d sweeps for a damaged footer", s.gets(), s.Stats().Sweeps)
	}
	s.wantEmpty()
}

// TestSweepFails covers a store that breaks off or says nothing.
func TestSweepFails(t *testing.T) {
	for name, body := range map[string]func(context.Context, io.Reader) io.Reader{
		"error":  func(_ context.Context, r io.Reader) io.Reader { return &endsWith{io.LimitReader(r, 5000), errChaos} },
		"short":  func(_ context.Context, r io.Reader) io.Reader { return io.LimitReader(r, 5000) },
		"silent": func(ctx context.Context, r io.Reader) io.Reader { return silent{ctx, io.LimitReader(r, 5000)} },
		"panic": func(_ context.Context, r io.Reader) io.Reader {
			return &stepBody{r: r, size: 5000, gate: func(at int) {
				if at > 0 {
					panic("read")
				}
			}}
		},
	} {
		t.Run(name, func(t *testing.T) {
			s := newSetup(t, func(o *Options) {
				o.stallTimeout = 50 * time.Millisecond
				b := o.Backend
				o.Backend = &hooked{b, func(ctx context.Context, key string, off, n int64) (io.ReadCloser, store.ObjectInfo, error) {
					rc, info, err := b.GetWithInfo(ctx, key, off, n)
					if err != nil || n < sweepBytes {
						return rc, info, err
					}
					return struct {
						io.Reader
						io.Closer
					}{body(ctx, rc), rc}, info, err
				}}
			})
			fs := putFiles(t, s.mem, 20, 10*kib, 20)
			s.read(fs, upTo(20)...)
			s.settle()
			if s.gets() != 21 || s.Stats().Sweeps != 1 {
				t.Errorf("%d GETs, %d sweeps, want 21 and 1", s.gets(), s.Stats().Sweeps)
			}
			s.wantEmpty()
		})
	}
}

// TestNoSweep covers the limits.
func TestNoSweep(t *testing.T) {
	cache := func(o chunkcache.Options) tune {
		return func(r *Options) { r.Cache = must[*chunkcache.Cache](t)(chunkcache.Open(o)) }
	}
	for name, c := range map[string]struct {
		tune   tune
		before func(s *setup)
	}{
		"small cache": {tune: cache(chunkcache.Options{RAMBytes: 60 * mib})},
		"small disk":  {tune: func(o *Options) { cache(chunkcache.Options{Dir: t.TempDir(), DiskBytes: 60 * mib})(o) }},
		"little use":  {before: func(s *setup) { s.sweeps.since, s.sweeps.bytes = time.Now(), sweepWaste+1 }},
		"slow line":   {before: func(s *setup) { s.sweeps.pause = time.Now().Add(time.Minute) }},
		"few bytes":   {tune: func(o *Options) { o.FetchBytes = 20 * mib }},
	} {
		t.Run(name, func(t *testing.T) {
			if c.tune == nil {
				c.tune = func(*Options) {}
			}
			s := newSetup(t, c.tune)
			if c.before != nil {
				c.before(s)
			}
			fs := putFiles(t, s.mem, 10, 10*kib, 10)
			s.read(fs, upTo(10)...)
			if s.gets() != 10 || s.Stats().Sweeps != 0 {
				t.Errorf("%d GETs, %d sweeps", s.gets(), s.Stats().Sweeps)
			}
		})
	}
	s := newSetup(t, func(o *Options) {
		o.Cache = must[*chunkcache.Cache](t)(chunkcache.Open(chunkcache.Options{RAMBytes: 64 * mib}))
	})
	fs := putFiles(t, s.mem, 10, 10*kib, 10)
	s.read(fs, upTo(10)...)
	if s.gets() != 2 {
		t.Errorf("%d GETs with a cache that is just large enough, want 2", s.gets())
	}
}

// frame returns what is before and after the chunks of a pack. It can be larger than
// any that a Builder makes.
func frame(t testing.TB, id pack.ID, refs []pack.Ref) (head, tail []byte) {
	bl := must[*pack.Builder](t)(pack.NewBuilder(pack.KindData))
	must[pack.Ref](t)(bl.Add([]byte("x")))
	small, le := must[[]byte](t)(bl.Seal()), binary.LittleEndian
	head = bytes.Clone(small[:pack.HeaderSize])
	tail = append(tail, small[pack.HeaderSize+1], 0, 0, 0)
	tail = le.AppendUint32(tail, uint32(len(refs)))
	tail = append(tail, id[:]...)
	for _, r := range refs {
		tail = append(tail, r.Hash[:]...)
		tail = le.AppendUint32(tail, uint32(r.Off))
		tail = le.AppendUint32(tail, uint32(r.StoredLen))
		tail = le.AppendUint32(tail, uint32(r.Len))
		tail = append(tail, 0, 0, 0, 0)
	}
	rest := bytes.Clone(small[len(small)-pack.MinTail+sha256.Size:])
	le.PutUint32(rest, uint32(len(tail)))
	h := sha256.New()
	h.Write(tail)
	h.Write(rest)
	return head, append(h.Sum(tail), rest...)
}

// madeUp is a store of small files in packs that takes hardly any memory: the bytes
// are made when they are read.
type madeUp struct {
	store.Backend // for everything but GETs
	base          []byte
	perPack       int
	refs          []pack.Ref
	c             []metalog.Content
	packs         map[string]*madeUpPack
	bufs          sync.Pool
}

type madeUpPack struct {
	g          *madeUp
	from       int // first file
	head, tail []byte
	size       int64
}

func newMadeUp(t testing.TB, files, size, perPack int) *madeUp {
	g := &madeUp{Backend: store.NewMemory(), base: randomBytes(newRand(9), size), perPack: perPack, packs: map[string]*madeUpPack{}}
	g.bufs.New = func() any { return &[2][]byte{make([]byte, size), make([]byte, size)} }
	buf := make([]byte, size)
	for i := 0; i < files; i += perPack {
		id, off := pack.NewID(), int64(pack.HeaderSize)
		for j := range perPack {
			g.data(i+j, buf)
			ref := pack.Ref{Hash: pack.Sum(buf), Pack: id, Off: off, StoredLen: int64(size), Len: int64(size)}
			off += int64(size)
			g.refs, g.c = append(g.refs, ref), append(g.c, metalog.NewContent(metalog.PackedChunk(ref)))
		}
		p := &madeUpPack{g: g, from: i}
		p.head, p.tail = frame(t, id, g.refs[i:])
		p.size = off + int64(len(p.tail))
		g.packs[pack.Key(space, id)] = p
	}
	return g
}

func (g *madeUp) data(i int, p []byte) {
	copy(p, g.base)
	binary.LittleEndian.PutUint64(p, uint64(i))
}

func (p *madeUpPack) ReadAt(b []byte, off int64) (n int, err error) {
	bufs := p.g.bufs.Get().(*[2][]byte)
	defer p.g.bufs.Put(bufs)
	buf := bufs[0]
	for n < len(b) && off < p.size {
		var m int
		size, at := int64(len(buf)), off-int64(len(p.head))
		switch i := at / size; {
		case at < 0:
			m = copy(b[n:], p.head[off:])
		case i < int64(p.g.perPack):
			p.g.data(p.from+int(i), buf)
			m = copy(b[n:], buf[at%size:])
		default:
			m = copy(b[n:], p.tail[at-size*int64(p.g.perPack):])
		}
		n, off = n+m, off+int64(m)
	}
	if n < len(b) {
		err = io.EOF
	}
	return n, err
}

func (g *madeUp) GetWithInfo(_ context.Context, key string, off, n int64) (io.ReadCloser, store.ObjectInfo, error) {
	p := g.packs[key]
	return io.NopCloser(io.NewSectionReader(p, off, min(n, p.size-off))), store.ObjectInfo{Key: key, Size: p.size}, nil
}

// read reads file i whole and checks it.
func (g *madeUp) read(t testing.TB, r *Fetcher, i int) {
	bufs := g.bufs.Get().(*[2][]byte) // not garbage, see TestSweepMemory
	defer g.bufs.Put(bufs)
	want, got := bufs[0], bufs[1]
	g.data(i, want)
	clear(got)
	f := must[*File](t)(r.Open(g.c[i]))
	defer f.Close()
	if _, err := f.ReadAt(context.Background(), got, 0); err != nil || !bytes.Equal(got, want) {
		t.Errorf("file %d: wrong bytes, or %v", i, err)
	}
}

// largePack stores a pack larger than a Builder makes.
func largePack(t testing.TB, b store.Backend, n, size int) *smallFiles {
	id := pack.NewID()
	fs, rng, off := &smallFiles{}, newRand(3), int64(pack.HeaderSize)
	for range n {
		d := randomBytes(rng, size)
		ref := pack.Ref{Hash: pack.Sum(d), Pack: id, Off: off, StoredLen: int64(size), Len: int64(size)}
		off += int64(size)
		fs.data, fs.refs = append(fs.data, d), append(fs.refs, ref)
		fs.c = append(fs.c, metalog.NewContent(metalog.PackedChunk(ref)))
	}
	head, tail := frame(t, id, fs.refs)
	obj := append(append(head, bytes.Join(fs.data, nil)...), tail...)
	must[*pack.Index](t)(pack.Verify(id, obj))
	check(t, b.Put(context.Background(), pack.Key(space, id), bytes.NewReader(obj), int64(len(obj))))
	return fs
}

// TestSweepMemory has 16 readers in 50 packs of 16 MiB, while packs are uploaded, with
// the limits of a daemon.
func TestSweepMemory(t *testing.T) {
	if raceEnabled {
		t.Skip("the race detector needs memory of its own")
	}
	const files, perPack = 50 * 160, 160
	g := newMadeUp(t, files, 100*kib, perPack)
	cache := must[*chunkcache.Cache](t)(chunkcache.Open(chunkcache.Options{Dir: t.TempDir(), DiskBytes: 1 << 30}))
	b := scaletest.Wrap(g)
	b.SetLatency(scaletest.OpGet, 20*time.Millisecond)
	s := newSetup(t, func(o *Options) { o.Backend, o.Cache = b, cache })
	up := must[[]byte](t)(io.ReadAll(io.NewSectionReader(g.packs[pack.Key(space, g.refs[0].Pack)], 0, 1<<30)))

	defer debug.SetGCPercent(debug.SetGCPercent(50)) // as ospacefsd
	debug.FreeOSMemory()
	inUse := func() int64 {
		var m runtime.MemStats
		runtime.ReadMemStats(&m)
		return int64(m.Sys - m.HeapReleased)
	}
	before, peak, stop := inUse(), int64(0), make(chan struct{})
	var watch, readers sync.WaitGroup
	watch.Go(func() {
		for {
			select {
			case <-stop:
				return
			case <-time.After(5 * time.Millisecond):
				peak = max(peak, inUse())
				s.Keep(g.refs[0].Pack, up)
			}
		}
	})
	order := newRand(5).Perm(files)
	for i := range 16 {
		readers.Go(func() {
			for j := i; j < files; j += 16 {
				g.read(t, s.Fetcher, order[j])
			}
		})
	}
	readers.Wait()
	close(stop)
	watch.Wait()
	t.Logf("%d MiB before, %d MiB at most; %d GETs, %d sweeps", before/mib, peak/mib, b.Snapshot().Of(scaletest.OpGet), s.Stats().Sweeps)
	// Mostly 270: the cache has 64 and the packs 49, and as much again is garbage.
	if peak-before > 330*mib {
		t.Errorf("%d MiB more than before, want at most 330", (peak-before)/mib)
	}
	if s.Stats().Sweeps < 40 {
		t.Errorf("%d sweeps of 50 packs", s.Stats().Sweeps)
	}
}

func TestSweepInSections(t *testing.T) {
	s := newSetup(t)
	fs := largePack(t, s.mem, 400, 100*kib) // 40 MB, 3 sections
	s.read(fs, 164, 165)
	s.settle()
	if got := s.b.Snapshot(); got.Of(scaletest.OpGet) != 3 || got.BytesDown > 18*mib {
		t.Errorf("the second section took %s, want 3 GETs", got)
	}
	s.read(fs, upTo(400)...)
	s.settle()
	// The first and the last one, whose footer comes along.
	if s.Stats().Sweeps != 3 || s.gets() > 12 {
		t.Errorf("%d sweeps, %d GETs", s.Stats().Sweeps, s.gets())
	}
	s.wantEmpty()
}

func TestCloseDuringSweep(t *testing.T) {
	var allowed atomic.Int64
	allowed.Store(10)
	s := newSetup(t, slowSweeps(&allowed))
	fs := putFiles(t, s.mem, 10, 10*kib, 10)
	s.read(fs, 0)
	f, done := s.open(fs.c[1]), make(chan error)
	go func() {
		_, err := f.ReadAt(context.Background(), make([]byte, 10), 0)
		done <- err
	}()
	eventually(t, "the sweep", func() bool { return s.Stats().Sweeps == 1 && s.Stats().BytesWanted > 0 })
	time.Sleep(5 * time.Millisecond)
	start := time.Now()
	check(t, s.Close())
	wantErr(t, <-done, ErrClosed)
	if d := time.Since(start); d > time.Second {
		t.Errorf("Close took %v", d)
	}
}

// TestSweepsInParallel has many readers of the same packs.
func TestSweepsInParallel(t *testing.T) {
	s := newSetup(t)
	fs := putFiles(t, s.mem, 2000, 5*kib, 500)
	s.b.SetLatency(scaletest.OpGet, 5*time.Millisecond)
	var wg sync.WaitGroup
	for i := range 8 {
		wg.Go(func() {
			rng := newRand(uint64(i))
			for _, j := range rng.Perm(2000) {
				s.read(fs, j)
			}
		})
	}
	wg.Wait()
	s.settle()
	if s.Stats().Sweeps != 4 || s.gets() > 200 {
		t.Errorf("%d sweeps, %d GETs", s.Stats().Sweeps, s.gets())
	}
	s.wantEmpty()
}

// TestKeep reads what was uploaded here without a store.
func TestKeep(t *testing.T) {
	s := newSetup(t)
	fs := putFiles(t, s.mem, 100, 10*kib, 100)
	key := pack.Key(space, fs.refs[0].Pack)
	rc := must[io.ReadCloser](t)(s.mem.Get(t.Context(), key, 0, 0))
	body := must[[]byte](t)(io.ReadAll(rc))
	s.Keep(fs.refs[0].Pack, body)
	clear(body) // the buffer is used again
	eventually(t, "the cache", func() bool { return s.o.Cache.Contains(fs.refs[99].Hash) })
	check(t, s.mem.Delete(t.Context(), key))
	s.read(fs, upTo(100)...)
	if s.gets() != 0 {
		t.Errorf("%d GETs", s.gets())
	}
}

// TestKeepWithSlowCache checks that a cache that hangs holds up nobody for long.
func TestKeepWithSlowCache(t *testing.T) {
	s := newSetup(t)
	for range maxKeeps {
		s.keeps <- struct{}{}
	}
	fs := putFiles(t, s.mem, 1, 10, 1)
	body := must[[]byte](t)(io.ReadAll(must[io.ReadCloser](t)(s.mem.Get(t.Context(), pack.Key(space, fs.refs[0].Pack), 0, 0))))
	keep := func() time.Duration {
		start := time.Now()
		s.Keep(fs.refs[0].Pack, body)
		return time.Since(start)
	}
	if d := keep(); d < keepWait || d > 2*keepWait {
		t.Errorf("Keep took %v", d)
	}
	for range 20 { // only the first one waits
		if d := keep(); d > keepWait/2 {
			t.Fatalf("Keep took %v again", d)
		}
	}
	if s.o.Cache.Contains(fs.refs[0].Hash) {
		t.Error("a pack that was left out is cached")
	}
	for range maxKeeps {
		<-s.keeps
	}
	keep()
	eventually(t, "the cache", func() bool { return s.o.Cache.Contains(fs.refs[0].Hash) && len(s.keeps) == 0 })
	if s.keepStuck.Load() {
		t.Error("the cache works again, and Keep does not know")
	}
}

// TestKeepAfterClose offers a pack to a closed Fetcher.
func TestKeepAfterClose(t *testing.T) {
	s := newSetup(t)
	fs := putFiles(t, s.mem, 1, 10, 1)
	body := must[[]byte](t)(io.ReadAll(must[io.ReadCloser](t)(s.mem.Get(t.Context(), pack.Key(space, fs.refs[0].Pack), 0, 0))))
	check(t, s.Close())
	s.Keep(fs.refs[0].Pack, body)
	if len(s.keeps) != 0 || s.o.Cache.Contains(fs.refs[0].Hash) {
		t.Error("a closed Fetcher took a pack")
	}
}

// TestOutage reads while the store cannot be reached.
func TestOutage(t *testing.T) {
	down := func(s *setup) *scaletest.Fault {
		f := &scaletest.Fault{Op: scaletest.OpGet, Err: scaletest.ErrInjectedTimeout}
		s.b.Inject(f)
		return f
	}
	s := newSetup(t, func(o *Options) { o.Outage = time.Minute })
	fs := putFiles(t, s.mem, 10, 10*kib, 10)
	f := down(s)
	done := make(chan struct{})
	go func() { defer close(done); s.read(fs, 0) }()
	eventually(t, "a second attempt", func() bool { return f.Fired() > 1 })
	s.b.ClearFaults()
	<-done

	// Readahead is not repeated.
	f = down(s)
	cs := must[[]*chunk](t)(s.acquire(fs.refs[5:6], false, false, nil, nil))
	if _, err := s.wait(t.Context(), cs[0]); !errors.Is(err, scaletest.ErrInjected) || f.Fired() != 1 {
		t.Errorf("%d attempts in the background: %v", f.Fired(), err)
	}
	s.releaseAll(cs)
	s.b.ClearFaults()

	down(s)
	ctx, cancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
	defer cancel()
	start := time.Now()
	_, err := s.open(fs.c[9]).ReadAt(ctx, make([]byte, 10), 0)
	wantErr(t, err, context.DeadlineExceeded)
	if d := time.Since(start); d > time.Second {
		t.Errorf("the read ended after %v", d)
	}
	s.wantEmpty()

	s = newSetup(t, func(o *Options) { o.Outage = 700 * time.Millisecond })
	fs = putFiles(t, s.mem, 1, 10*kib, 1)
	down(s)
	_, err = s.open(fs.c[0]).ReadAt(t.Context(), make([]byte, 10), 0)
	wantErr(t, err, scaletest.ErrInjected)
	if s.gets() != 3 {
		t.Errorf("%d GETs, want 3", s.gets())
	}
}
