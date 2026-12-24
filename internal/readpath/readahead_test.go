package readpath

import (
	"bytes"
	"context"
	"io"
	"sync"
	"testing"
	"time"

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
	b := scaletest.Wrap(newBigFile(1, 3))
	s := newSetup(t, func(o *Options) { o.Backend = b })
	f := s.open(newBigFile(1, 3).content())
	readPieces(t, f, 0, 256*kib)
	s.settle()
	fault := b.Inject(&scaletest.Fault{Op: scaletest.OpGet})
	readPieces(t, f, 256*kib, mib)
	s.settle()
	if fault.Fired() == 0 {
		t.Fatal("nothing was read ahead")
	}
	b.ClearFaults()
	readPieces(t, f, mib, 3*mib)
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
	g := newBigFile(1, 1000)
	b := scaletest.Wrap(g)
	gate := &gateAfter{Backend: b}
	s := newSetup(t, func(o *Options) { o.Backend = gate; o.Fetches = 8; o.InsertQueue = 512 * mib; o.Cache = smallCache(t) })
	c := g.content()
	gate.close()
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	go s.WarmUp(ctx, sliceOf(c, 0, 900)) // each a file of one chunk, in many packs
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
	for _, off := range []int64{950 * mib, at} {
		f := s.open(c)
		go f.ReadAt(ctx, make([]byte, 10), off)
		busy++
		eventually(t, "the reader's GET", func() bool { return s.Stats().Fetching == busy })
	}
}

// TestWindowFitsTheLink reads over a slow link. The window has to stay near the
// 4 * 1 MiB that arrive during one GET, not grow to the maximum.
func TestWindowFitsTheLink(t *testing.T) {
	if raceEnabled {
		t.Skip("a time measurement")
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
