package readpath

import (
	"bytes"
	"context"
	"io"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/tejaswankalluri/open-spacefs/internal/chunkcache"
	"github.com/tejaswankalluri/open-spacefs/internal/scaletest"
	"github.com/tejaswankalluri/open-spacefs/internal/store"
)

func readPieces(t testing.TB, f *File, from, to int) {
	t.Helper()
	p := make([]byte, 128*kib)
	for off := from; off < to; off += len(p) {
		if n, err := f.ReadAt(t.Context(), p, int64(off)); n != len(p) {
			t.Fatalf("read at %d: %d, %v", off, n, err)
		}
	}
}

// steady begins a sequential read of f whose speed is never measured, so that a
// busy machine does not make the window smaller.
func steady(t testing.TB, f *File) {
	readPieces(t, f, 0, 128*kib)
	f.run.markAt = time.Now().Add(time.Hour)
}

// TestReadaheadIsNotEvicted reads with a cache that keeps nothing. Each byte must
// still arrive only once.
func TestReadaheadIsNotEvicted(t *testing.T) {
	g := newBigFile(1, 100)
	b := scaletest.Wrap(g)
	s := newSetup(t, func(o *Options) {
		o.Backend, o.Cache = b, smallCache(t)
		o.StreamReadahead = 8 * mib
		o.InsertQueue = 1 // a queue that gives up everything at once
	})
	b.SetLatency(scaletest.OpGet, time.Millisecond)
	f := s.open(g.content())
	for at := 0; at < 100*mib; at += mib {
		readPieces(t, f, at, at+mib)
		// Ahead of the reader, behind it, and the chunks at both ends.
		if held := s.Stats().AheadBytes; held > 8*mib+reorder+2*mib {
			t.Fatalf("%d MiB held at %d MiB", held/mib, at/mib)
		}
	}
	if down := b.Snapshot().BytesDown; down != 100*mib {
		t.Errorf("%d MiB read for a file of 100", down/mib)
	}
	f.Close()
	s.wantEmpty()
}

// TestChunkInUseIsKept reads one chunk in pieces while the cache keeps nothing.
func TestChunkInUseIsKept(t *testing.T) {
	b := scaletest.Wrap(newBigFile(1, 1))
	s := newSetup(t, func(o *Options) { o.Backend, o.Cache = b, smallCache(t) })
	f := s.open(newBigFile(1, 1).content())
	for off := 0; off < mib; off += 128 * kib {
		readPieces(t, f, off, off+128*kib)
		s.settle()
	}
	if got := b.Snapshot().Of(scaletest.OpGet); got != 1 {
		t.Errorf("%d GETs for one chunk", got)
	}
}

// TestFailedReadahead checks that a chunk that could not be read ahead is fetched
// again when the reader comes to it.
func TestFailedReadahead(t *testing.T) {
	b := scaletest.Wrap(newBigFile(1, 20))
	s := newSetup(t, func(o *Options) { o.Backend = b })
	f := s.open(newBigFile(1, 20).content())
	steady(t, f)
	at := 2 * mib
	readPieces(t, f, 0, at)
	s.settle()
	fault := b.Inject(&scaletest.Fault{Op: scaletest.OpGet})
	for ; fault.Fired() == 0; at += 128 * kib { // the window has what is read here
		readPieces(t, f, at, at+128*kib)
		s.settle()
	}
	b.ClearFaults()
	readPieces(t, f, at, 20*mib)
}

// TestReorderedReads sends pieces the way the kernel does: several at once.
func TestReorderedReads(t *testing.T) {
	g := newBigFile(1, 64)
	b := scaletest.Wrap(g)
	s := newSetup(t, func(o *Options) { o.Backend = b })
	b.SetLatency(scaletest.OpGet, time.Millisecond)
	f := s.open(g.content())
	var wg sync.WaitGroup
	next := make(chan int64)
	for range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			p, want := make([]byte, 128*kib), make([]byte, 128*kib)
			for off := range next {
				if _, err := f.ReadAt(context.Background(), p, off); err != nil {
					t.Error(err)
				}
				if g.expect(want, off); !bytes.Equal(p, want) {
					t.Errorf("wrong bytes at %d", off)
				}
			}
		}()
	}
	for off := int64(0); off < 64*mib; off += 128 * kib {
		next <- off
	}
	close(next)
	wg.Wait()
	// Goroutines that sleep for long may miss the window, so this is not exact.
	snap := b.Snapshot()
	if snap.BytesDown > 80*mib || snap.Of(scaletest.OpGet) > 40 {
		t.Errorf("out of order reads are not seen as sequential: %s", snap)
	}
}

// gateAfter lets GETs through until shut is called.
type gateAfter struct {
	store.Backend
	mu   sync.Mutex
	shut chan struct{} // nil while open
}

func (g *gateAfter) GetWithInfo(ctx context.Context, key string, off, n int64) (io.ReadCloser, store.ObjectInfo, error) {
	g.mu.Lock()
	shut := g.shut
	g.mu.Unlock()
	if shut != nil {
		select {
		case <-shut:
		case <-ctx.Done():
			return nil, store.ObjectInfo{}, ctx.Err()
		}
	}
	return g.Backend.GetWithInfo(ctx, key, off, n)
}

func (g *gateAfter) close() (open func()) {
	g.mu.Lock()
	defer g.mu.Unlock()
	shut := make(chan struct{})
	g.shut = shut
	return func() {
		g.mu.Lock()
		defer g.mu.Unlock()
		g.shut = nil
		close(shut)
	}
}

// aheadSetup returns a file with readahead that is stuck on its way.
func aheadSetup(t *testing.T) (*setup, *bigFile, *File, func()) {
	g := newBigFile(1, 200)
	gate := &gateAfter{Backend: g}
	s := newSetup(t, func(o *Options) { o.Backend = gate; o.Cache = smallCache(t) })
	f := s.open(g.content())
	readPieces(t, f, 0, 4*mib)
	s.settle()
	open := gate.close()
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	p := make([]byte, 128*kib)
	for off := int64(4 * mib); s.Stats().Fetching == 0; off += int64(len(p)) { // only readahead can start one
		ctx, stop := context.WithTimeout(ctx, 100*time.Millisecond)
		_, _ = f.ReadAt(ctx, p, off)
		stop()
	}
	if s.Stats().AheadBytes == 0 {
		t.Fatal("nothing is read ahead")
	}
	return s, g, f, open
}

// TestStrayRead checks that one late read does not cost the window, and that a
// reader who really goes back gets a new one.
func TestStrayRead(t *testing.T) {
	s := newSetup(t, func(o *Options) { o.Backend = newBigFile(1, 100) })
	f := s.open(newBigFile(1, 100).content())
	steady(t, f)
	readPieces(t, f, 0, 30*mib)
	rn := f.run
	readPieces(t, f, 20*mib, 20*mib+256*kib)
	readPieces(t, f, 30*mib, 31*mib)
	if f.run != rn || s.Stats().AheadBytes == 0 {
		t.Error("late reads cost the window")
	}
	readPieces(t, f, 10*mib, 12*mib)
	if f.run == rn || f.run.head != 12*mib {
		t.Error("the window did not follow the reader back")
	}
}

func TestSeekAndCloseCancelReadahead(t *testing.T) {
	t.Run("close", func(t *testing.T) {
		s, _, f, _ := aheadSetup(t)
		f.Close()
		s.wantEmpty()
	})
	t.Run("seek", func(t *testing.T) {
		s, _, f, _ := aheadSetup(t)
		ctx, cancel := context.WithTimeout(t.Context(), 10*time.Millisecond)
		defer cancel()
		_, err := f.ReadAt(ctx, make([]byte, 10), 150*mib)
		wantErr(t, err, context.DeadlineExceeded)
		s.wantEmpty() // the read itself was interrupted too
	})
}

// TestSmallReadsPassReadahead checks that a reader neither queues behind the
// readahead of others, nor behind the rest of the queue for a chunk in it.
func TestSmallReadsPassReadahead(t *testing.T) {
	g := newBigFile(1, 200)
	b := scaletest.Wrap(g)
	gate := &gateAfter{Backend: b}
	s := newSetup(t, func(o *Options) { o.Backend = gate; o.Fetches = 8; o.InsertQueue = 512 * mib; o.Cache = smallCache(t) })
	c := g.content()
	gate.close()
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	go s.WarmUp(ctx, sliceOf(c, 0, 190)) // each a file of one chunk, in many packs
	eventually(t, "background fetches", func() bool { return s.Stats().Queued > 0 })
	busy := s.Stats().Fetching
	if busy != 6 {
		t.Fatalf("%d of 8 GETs are in the background, 2 must stay free", busy)
	}
	// Reads of something else, and of the last chunk in the queue.
	s.mu.Lock()
	queued := s.background.Back().Value.(*fetch).chunks[0].ref
	s.mu.Unlock()
	at := int64(0)
	for i := range c.Chunks {
		if ref, _ := c.Chunks[i].Ref(); ref == queued {
			at = int64(i) * mib
		}
	}
	for _, off := range []int64{195 * mib, at} {
		f := s.open(c)
		go f.ReadAt(ctx, make([]byte, 10), off)
		busy++
		eventually(t, "the reader's GET", func() bool { return s.Stats().Fetching == busy })
	}
}

// TestWindowFitsTheLink reads over a slow link. The window has to stay near the
// 4 * 1 MiB that arrive during one GET, not grow to the maximum.
func TestWindowFitsTheLink(t *testing.T) {
	if !fullRun || raceEnabled {
		t.Skip("a time measurement, see also TestResize")
	}
	for _, c := range []struct {
		perSecond int64
		ok        func(window int64) bool
	}{
		{20 * mib, func(w int64) bool { return w < 48*mib }},
		{0, func(w int64) bool { return w >= 32*mib }},
	} {
		g := newBigFile(1, 200)
		g.perSecond = c.perSecond
		b := scaletest.Wrap(g)
		b.SetLatency(scaletest.OpGet, 50*time.Millisecond)
		s := newSetup(t, func(o *Options) { o.Backend = b })
		f := s.open(g.content())
		readPieces(t, f, 0, 40*mib)
		if c.perSecond == 0 {
			readPieces(t, f, 40*mib, 180*mib)
		}
		f.mu.Lock()
		window := f.run.window
		f.mu.Unlock()
		t.Logf("%d MiB/s: window %d MiB", c.perSecond/mib, window/mib)
		if !c.ok(window) {
			t.Errorf("window of %d MiB at %d MiB/s", window/mib, c.perSecond/mib)
		}
	}
}

// aheadCase returns a file of n MiB and its backend. The cache keeps nothing.
func aheadCase(t *testing.T, n int, tunes ...tune) (*setup, *File, *scaletest.Instrumented) {
	b := scaletest.Wrap(newBigFile(1, n))
	s := newSetup(t, append([]tune{func(o *Options) { o.Backend, o.Cache = b, smallCache(t) }}, tunes...)...)
	return s, s.open(newBigFile(1, n).content()), b
}

func wantDown(t *testing.T, b *scaletest.Instrumented, gets, mibs int64) {
	t.Helper()
	b.Snapshot()
	if got := b.Snapshot(); got.Of(scaletest.OpGet) > gets || got.BytesDown > mibs*mib {
		t.Errorf("want at most %d GETs and %d MiB: %s", gets, mibs, got)
	}
}

// TestInterleavedStreams reads four places of one file in turn, so that every read
// is a seek. Only the chunks that are read may be fetched.
func TestInterleavedStreams(t *testing.T) {
	for _, piece := range []int{128 * kib, mib} {
		_, f, b := aheadCase(t, 400, func(o *Options) { o.Cache = nil })
		for i := range 8 * mib / piece {
			for stream := range 4 {
				off := stream*100*mib + i*piece
				must[int](t)(f.ReadAt(t.Context(), make([]byte, piece), int64(off)))
			}
		}
		wantDown(t, b, 4*8, 4*8)
	}
}

// TestRandomLargeReads reads 1 MiB at random places, whole and in the pieces that
// the kernel makes of it.
func TestRandomLargeReads(t *testing.T) {
	for _, piece := range []int{128 * kib, mib} {
		_, f, b := aheadCase(t, 1000, func(o *Options) { o.Cache = nil })
		rng := newRand(1)
		for range 40 {
			off := (1 + rng.IntN(990)) * mib
			for at := off; at < off+mib; at += piece {
				must[int](t)(f.ReadAt(t.Context(), make([]byte, piece), int64(at)))
			}
		}
		wantDown(t, b, 40, 40)
	}
}

// TestSparseReads skips most of the file.
func TestSparseReads(t *testing.T) {
	_, f, b := aheadCase(t, 300)
	for off := int64(0); off < 300*mib; off += 3 * mib {
		must[int](t)(f.ReadAt(t.Context(), make([]byte, 128*kib), off))
	}
	wantDown(t, b, 100, 100)
}

// TestWholeSmallFiles reads files of the size of a photo, which should not take
// one GET for each step of a growing window.
func TestWholeSmallFiles(t *testing.T) {
	for size, gets := range map[int]int64{1: 1, 2: 2, 4: 2, 8: 2, 14: 3} {
		s, f, b := aheadCase(t, size)
		b.SetLatency(scaletest.OpGet, time.Millisecond)
		readPieces(t, f, 0, size*mib)
		if got := s.Stats(); got.AheadBytes != 0 {
			t.Errorf("%d bytes kept at the end of the file", got.AheadBytes)
		}
		wantDown(t, b, gets, int64(size))
	}
	// Who only looks at the start does not get much more: of any file with one
	// read, and of a large one with several.
	s, f, b := aheadCase(t, 14)
	readPieces(t, f, 0, 128*kib)
	s.settle()
	wantDown(t, b, 1, 1)
	s, f, b = aheadCase(t, 200)
	readPieces(t, f, 0, mib)
	s.settle()
	wantDown(t, b, 1, 1)
}

// TestTightBudget has too little memory for the window. Nothing may be fetched
// twice or in single chunks because of that.
func TestTightBudget(t *testing.T) {
	s, f, b := aheadCase(t, 64, func(o *Options) { o.Readahead = 8 * mib; o.InsertQueue = 1 })
	for off := 0; off < 64*mib; off += 128 * kib {
		readPieces(t, f, off, off+128*kib)
		s.settle() // so that only the window still has the chunk
	}
	wantDown(t, b, 40, 64)
}

// TestWindowTakenAway empties the window of a reader, as others may do while it
// is idle, and expects a new one.
func TestWindowTakenAway(t *testing.T) {
	s, f, b := aheadCase(t, 128, func(o *Options) { o.InsertQueue = 1 })
	steady(t, f)
	readPieces(t, f, 0, 30*mib)
	s.settle()
	s.mu.Lock()
	s.empty(f.run)
	s.mu.Unlock()
	b.Reset()
	readPieces(t, f, 30*mib, 30*mib+128*kib)
	s.settle()
	ref, _ := f.c.Chunks[30].Ref()
	s.mu.Lock()
	if s.table[ref] == nil {
		t.Error("the chunk being read is not kept")
	}
	s.mu.Unlock()
	readPieces(t, f, 30*mib+128*kib, 60*mib)
	s.settle()
	if s.Stats().AheadBytes == 0 {
		t.Error("no window")
	}
	wantDown(t, b, 20, 98) // the rest of the file
}

// TestJumpInsideWindow skips more than was read, like in a video. That costs
// neither the window nor the readahead after it.
func TestJumpInsideWindow(t *testing.T) {
	s, f, b := aheadCase(t, 300)
	steady(t, f)
	readPieces(t, f, 0, 24*mib)
	s.settle()
	rn := *f.run
	if rn.ahead < 75*mib {
		t.Fatalf("the window ends at %d MiB", rn.ahead/mib)
	}
	b.Reset()
	now := f.run
	readPieces(t, f, 74*mib, 74*mib+128*kib)
	if f.run != now {
		t.Error("a jump inside the window cost the window")
	}
	if used := now.head - now.markPos; used > rn.head-rn.markPos+128*kib {
		t.Errorf("the speed of the reader includes the jump: %d MiB", used/mib)
	}
	readPieces(t, f, 74*mib+128*kib, 94*mib) // less than was skipped
	s.settle()
	if now.ahead < 102*mib || s.Stats().AheadBytes < 8*mib {
		t.Errorf("little is read ahead after the jump: up to %d MiB", now.ahead/mib)
	}
	wantDown(t, b, 20, 300)
}

// TestMostlyRead skips a quarter of the file, which is no reason not to read ahead.
func TestMostlyRead(t *testing.T) {
	_, f, b := aheadCase(t, 100)
	steady(t, f)
	for off := 0; off < 100*mib; off += 4 * mib {
		readPieces(t, f, off, off+2*mib+512*kib)
	}
	wantDown(t, b, 40, 100)
}

// metaBeside serves made up data and real chunk lists.
type metaBeside struct {
	*bigFile
	meta store.Backend
}

func (m *metaBeside) GetWithInfo(ctx context.Context, key string, off, n int64) (io.ReadCloser, store.ObjectInfo, error) {
	if rc, info, err := m.meta.GetWithInfo(ctx, key, off, n); err == nil {
		return rc, info, nil
	}
	return m.bigFile.GetWithInfo(ctx, key, off, n)
}

// TestPageIsReadAhead checks that a window goes on in the next page of the chunk
// list before the reader is there.
func TestPageIsReadAhead(t *testing.T) {
	g := newBigFile(1, 100)
	c := paged(t, g.Backend, g.content(), 50)
	b := scaletest.Wrap(&metaBeside{g, g.Backend})
	s := newSetup(t, func(o *Options) { o.Backend = b })
	f := s.open(c)
	steady(t, f)
	for off := 0; off < 40*mib; off += mib {
		readPieces(t, f, off, off+mib)
		s.settle()
	}
	if s.pages.get(c.Pages[1]) == nil || f.run.ahead <= 50*mib {
		t.Errorf("the window ends at %d MiB, with the page", f.run.ahead/mib)
	}
	readPieces(t, f, 40*mib, 100*mib)
	wantDown(t, b, 25, 101)
}

// TestShares checks what two files get, and that memory is only taken from files
// that nobody reads.
func TestShares(t *testing.T) {
	s, f, _ := aheadCase(t, 200, func(o *Options) { o.Readahead = 32 * mib; o.idleAfter = time.Hour })
	g := s.open(newBigFile(1, 200).content())
	steady(t, f)
	readPieces(t, f, 0, 20*mib)
	readPieces(t, g, 100*mib, 120*mib)
	readPieces(t, f, 20*mib, 40*mib)
	s.mu.Lock()
	defer s.mu.Unlock()
	if f.run.bytes > 16*mib+reorder+mib {
		t.Errorf("%d of 32 MiB for one of two files", f.run.bytes/mib)
	}
	held := f.run.bytes
	if s.makeRoom(g.run, 32*mib-g.run.bytes) || f.run.bytes != held {
		t.Error("the window of a file in use was taken")
	}
	s.o.idleAfter = time.Nanosecond
	if !s.makeRoom(g.run, 32*mib-g.run.bytes) || f.run.bytes != 0 {
		t.Error("the window of an idle file was not taken")
	}
}

// TestReadaheadAfterClose lets a read go on after its file was closed.
func TestReadaheadAfterClose(t *testing.T) {
	s, f, _ := aheadCase(t, 100)
	readPieces(t, f, 0, 4*mib)
	rn := f.run
	f.Close()
	ref, _ := f.c.Chunks[50].Ref()
	ahead := []aheadChunk{{ref, 50 * mib, 51 * mib}}
	must[[]*chunk](t)(s.acquire(nil, true, false, rn, ahead)) // began before Close
	if got, out := f.advance(4*mib, 5*mib, ahead[0]); got != nil || out != nil || f.run != nil {
		t.Error("readahead for a closed file")
	}
	s.wantEmpty()
}

func TestResize(t *testing.T) {
	now := time.Now()
	rn := &run{probing: true, markAt: now}
	step := func(bytes int64, took time.Duration, want float64) {
		t.Helper()
		now = now.Add(took)
		rn.head += bytes
		rn.resize(now, 250*time.Millisecond, 1000*mib, 64*mib)
		if float64(rn.window) != want*mib {
			t.Errorf("window of %d MiB, want %v", rn.window/mib, want)
		}
	}
	step(mib, 900*time.Millisecond, 64)    // too early to tell
	step(39*mib, 100*time.Millisecond, 64) // fast enough
	step(20*mib, 2*time.Second, 10)        // 10 MiB in the second of four GETs
	step(30*mib, time.Second, 30)          // faster again
	step(mib, 900*time.Millisecond, 30)    // too early
	step(0, 100*time.Millisecond, 15)      // half at most
	step(0, time.Second, 7.5)
	step(0, time.Second, 4)         // never less
	step(1000*mib, time.Second, 64) // never more
}

// TestLoadAhead reads a file in order that an earlier run has left in the cache. The
// chunks have to be on their way into memory before the reader needs them, and what
// is damaged on the disk has to be fetched.
func TestLoadAhead(t *testing.T) {
	const size = 40
	g := newBigFile(1, size)
	dir := t.TempDir()
	round := func(what string) (gets, ahead int64) {
		b := scaletest.Wrap(g)
		c := must[*chunkcache.Cache](t)(chunkcache.Open(chunkcache.Options{Dir: dir, DiskBytes: 512 * mib, RAMBytes: 64 * kib}))
		r := must[*Fetcher](t)(New(Options{Space: space, Backend: b, Cache: c, StreamReadahead: 16 * mib, InsertQueue: 2 * size * mib}))
		s := &setup{Fetcher: r, t: t, b: b}
		f := must[*File](t)(r.Open(g.content()))
		steady(t, f)
		p, want := make([]byte, 128*kib), make([]byte, mib)
		g.data(0, want)
		for at := 128 * kib; at < size*mib; at += len(p) {
			if at%mib == 0 {
				g.data(at/mib, want)
			}
			n, err := f.ReadAt(t.Context(), p, int64(at))
			if n != len(p) || !bytes.Equal(p, want[at%mib:][:n]) {
				t.Fatalf("%s: read at %d: %d, %v, or other bytes", what, at, n, err)
			}
			held := s.Stats().AheadBytes
			if held > 16*mib+reorder+2*mib {
				t.Fatalf("%s: %d MiB held at %d MiB", what, held/mib, at/mib)
			}
			ahead = max(ahead, held)
		}
		check(t, f.Close())
		s.wantEmpty()
		check(t, r.Close())
		check(t, c.Close())
		return s.gets(), ahead
	}
	round("first")
	if gets, ahead := round("cached"); gets != 0 || ahead < 6*mib {
		t.Errorf("%d GETs, up to %d MiB held for a cached file", gets, ahead/mib)
	}
	files := must[[]string](t)(filepath.Glob(filepath.Join(dir, "seg-*.dat")))
	for _, name := range files {
		f := must[*os.File](t)(os.OpenFile(name, os.O_RDWR, 0))
		st := must[os.FileInfo](t)(f.Stat())
		for at := st.Size() / 4; at < st.Size()*3/4; at += 7 * mib {
			_, err := f.WriteAt([]byte("damage"), at)
			check(t, err)
		}
		check(t, f.Close())
	}
	if gets, _ := round("damaged"); gets == 0 || gets > 20 {
		t.Errorf("%d GETs for a few damaged chunks in %d files", gets, len(files))
	}
}
