package readpath

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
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
	if s.sweptUsed.Load() < 2*1000*4*kib*9/10 {
		t.Errorf("%d bytes counted as used", s.sweptUsed.Load())
	}
}

// TestFullCache reads the same folder with a cache that is full of other files. The
// ones that are read often must survive, also a large upload.
func TestFullCache(t *testing.T) {
	for _, disk := range []bool{true, false} {
		t.Run(fmt.Sprint("disk=", disk), func(t *testing.T) {
			o := chunkcache.Options{RAMBytes: 128 * mib}
			if disk {
				o = chunkcache.Options{Dir: t.TempDir(), DiskBytes: 128 * mib, RAMBytes: mib}
			}
			cache := must[*chunkcache.Cache](t)(chunkcache.Open(o))
			s := newSetup(t, func(o *Options) { o.Cache = cache })
			// 30 MB that are read often, and 200 MB that were read once.
			hot, old := putFiles(t, s.mem, 300, 100*kib, 150), putFiles(t, s.mem, 2000, 100*kib, 150)
			s.read(hot, upTo(300)...)
			for i := range 2000 {
				s.read(old, i)
				s.read(hot, i%300)
			}
			s.settle()
			evicted := func() int64 { st := cache.Stats(); return st.RAMEvictions + st.DiskEvictions }
			if evicted() == 0 {
				t.Fatal("the cache is not full")
			}
			kept := func(fs *smallFiles) (n int) {
				for _, ref := range fs.refs {
					if cache.Contains(ref.Hash) {
						n++
					}
				}
				return n
			}
			if n := kept(hot); n < 295 {
				t.Fatalf("%d of 300 files that are read often are cached", n)
			}

			fs := putFiles(t, s.mem, 1000, 4*kib, 200)
			s.b.Reset()
			s.read(fs, upTo(1000)...)
			s.settle()
			t.Logf("%d GETs; cached: %d of 300 hot and %d of 2000 old files; %+v", s.gets(), kept(hot), kept(old), cache.Stats())
			if s.gets() > 20 {
				t.Errorf("%d GETs for 1000 files", s.gets())
			}
			if n := kept(hot); n < 295 {
				t.Errorf("only %d of 300 files that are read often are left", n)
			}

			up := putFiles(t, s.mem, 2400, 100*kib, 150) // 240 MB
			for i := 0; i < 2400; i += 150 {
				rc := must[io.ReadCloser](t)(s.mem.Get(t.Context(), pack.Key(space, up.refs[i].Pack), 0, 0))
				s.Keep(up.refs[i].Pack, must[[]byte](t)(io.ReadAll(rc)))
			}
			eventually(t, "the uploaded chunks", func() bool { return len(s.keeps) == 0 })
			t.Logf("after the upload: %d hot, %d old, %d uploaded files", kept(hot), kept(old), kept(up))
			if n := kept(hot); n < 295 {
				t.Errorf("only %d of 300 files that are read often are left after an upload", n)
			}
			if n := kept(up); n < 100 || n > 400 {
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

// largePack stores a pack larger than a Builder makes.
func largePack(t testing.TB, b store.Backend, n, size int) *smallFiles {
	bl := must[*pack.Builder](t)(pack.NewBuilder(pack.KindData))
	must[pack.Ref](t)(bl.Add([]byte("x")))
	id := bl.ID()
	frame := bytes.Clone(must[[]byte](t)(bl.Seal()))
	obj := bytes.Clone(frame[:pack.HeaderSize])
	fs, rng, le := &smallFiles{}, newRand(3), binary.LittleEndian
	for range n {
		d := randomBytes(rng, size)
		ref := pack.Ref{Hash: pack.Sum(d), Pack: id, Off: int64(len(obj)), StoredLen: int64(size), Len: int64(size)}
		fs.data, fs.refs = append(fs.data, d), append(fs.refs, ref)
		fs.c = append(fs.c, metalog.NewContent(metalog.PackedChunk(ref)))
		obj = append(obj, d...)
	}
	foot := []byte{frame[pack.HeaderSize+1], 0, 0, 0}
	foot = le.AppendUint32(foot, uint32(n))
	foot = append(foot, id[:]...)
	for _, r := range fs.refs {
		foot = append(foot, r.Hash[:]...)
		foot = le.AppendUint32(foot, uint32(r.Off))
		foot = le.AppendUint32(foot, uint32(r.StoredLen))
		foot = le.AppendUint32(foot, uint32(r.Len))
		foot = append(foot, 0, 0, 0, 0)
	}
	rest := bytes.Clone(frame[len(frame)-pack.MinTail+sha256.Size:])
	le.PutUint32(rest, uint32(len(foot)))
	h := sha256.New()
	h.Write(foot)
	h.Write(rest)
	obj = append(append(h.Sum(append(obj, foot...)), rest...), []byte(nil)...)
	must[*pack.Index](t)(pack.Verify(id, obj))
	check(t, b.Put(context.Background(), pack.Key(space, id), bytes.NewReader(obj), int64(len(obj))))
	return fs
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
	start := time.Now()
	s.Keep(fs.refs[0].Pack, body)
	if d := time.Since(start); d < keepWait || d > 2*keepWait {
		t.Errorf("Keep took %v", d)
	}
	for range maxKeeps {
		<-s.keeps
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
