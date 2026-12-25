package readpath

import (
	"bytes"
	"context"
	"errors"
	"io"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/tejaswankalluri/open-spacefs/internal/metalog"
	"github.com/tejaswankalluri/open-spacefs/internal/pack"
	"github.com/tejaswankalluri/open-spacefs/internal/scaletest"
	"github.com/tejaswankalluri/open-spacefs/internal/store"
)

// bodies lets a test replace the bodies of GETs. get counts from 1.
func bodies(change func(ctx context.Context, get int64, body io.Reader) io.Reader) tune {
	return func(o *Options) {
		var gets atomic.Int64
		b := o.Backend
		o.Backend = &hooked{b, func(ctx context.Context, key string, off, n int64) (io.ReadCloser, store.ObjectInfo, error) {
			rc, info, err := b.GetWithInfo(ctx, key, off, n)
			if err != nil {
				return nil, info, err
			}
			return struct {
				io.Reader
				io.Closer
			}{change(ctx, gets.Add(1), rc), rc}, info, nil
		}}
	}
}

// stepBody calls gate before each piece, with the number of bytes read so far.
type stepBody struct {
	ctx  context.Context
	r    io.Reader
	size int
	at   int
	gate func(at int)
}

func (b *stepBody) Read(p []byte) (int, error) {
	b.gate(b.at)
	if b.ctx != nil && b.ctx.Err() != nil {
		return 0, b.ctx.Err()
	}
	n, err := b.r.Read(p[:min(len(p), b.size)])
	b.at += n
	return n, err
}

func refsOf(c metalog.Content) []pack.Ref {
	refs := make([]pack.Ref, len(c.Chunks))
	for i, ch := range c.Chunks {
		refs[i], _ = ch.Ref()
	}
	return refs
}

func (s *setup) wantChunk(c *chunk, want []byte) {
	s.t.Helper()
	if got := must[[]byte](s.t)(s.wait(context.Background(), c)); !bytes.Equal(got, want) {
		s.t.Error("wrong bytes")
	}
}

// TestLeaveOneChunk gives up one chunk of a range while it is on its way.
func TestLeaveOneChunk(t *testing.T) {
	for _, tc := range []struct {
		name  string
		leave int // chunk
		at    int // when so many bytes have arrived
		cut   bool
		deaf  bool // the body ignores its context
		down  int64
	}{
		{"before its turn", 1, 500, false, false, 3000},
		{"half way", 1, 1500, false, false, 3000},
		{"half way, then the connection breaks", 1, 1500, true, false, 3000},
		{"the last one", 2, 500, false, false, 2000},
		{"the last one, deaf", 2, 500, false, true, 2000},
	} {
		t.Run(tc.name, func(t *testing.T) {
			reached, goOn := make(chan struct{}), make(chan struct{})
			s := newSetup(t, bodies(func(ctx context.Context, get int64, r io.Reader) io.Reader {
				if get > 1 {
					return r
				}
				if tc.cut {
					r = io.LimitReader(r, int64(tc.at))
				}
				if tc.deaf {
					ctx = nil
				}
				return &stepBody{ctx, r, 500, 0, func(at int) {
					if at == tc.at {
						close(reached)
						<-goOn
					}
				}}
			}))
			data, c := packedFile(t, s.b, 1, 3, 1000, 3)
			cs := must[[]*chunk](t)(s.acquire(refsOf(c), true, false, nil, nil))
			<-reached
			s.releaseAll(cs[tc.leave : tc.leave+1])
			close(goOn)
			want := int64(1)
			if tc.cut {
				want = 2
			}
			for i := range cs {
				if i != tc.leave {
					s.wantChunk(cs[i], data[i*1000:(i+1)*1000])
					defer s.releaseAll(cs[i : i+1])
				}
			}
			s.settle()
			if st := s.Stats(); st.Gets != want || st.Reread != 0 || st.BytesWanted != 2000 {
				t.Errorf("%+v", st)
			}
			if down := s.b.Snapshot().BytesDown; down != tc.down {
				t.Errorf("%d bytes read, want %d", down, tc.down)
			}
		})
	}
}

// slowState blocks while it looks up places.
type slowState struct{ asked, goOn chan struct{} }

func (slowState) CatchUp(context.Context) error                  { return nil }
func (slowState) Deleted(context.Context, pack.ID) (bool, error) { return false, nil }
func (l slowState) Resolve(context.Context, []pack.Ref) error {
	l.asked <- struct{}{}
	<-l.goOn
	return nil
}

// TestLeaveDuringLookup gives up a chunk before its GET is planned.
func TestLeaveDuringLookup(t *testing.T) {
	log := slowState{make(chan struct{}), make(chan struct{})}
	s := newSetup(t, func(o *Options) { o.Locator = log })
	data, c := packedFile(t, s.b, 1, 2, 1000, 1)
	cs := must[[]*chunk](t)(s.acquire(refsOf(c), true, false, nil, nil))
	<-log.asked
	s.releaseAll(cs[:1])
	close(log.goOn)
	s.wantChunk(cs[1], data[1000:])
	s.releaseAll(cs[1:])
	s.wantEmpty()
	if got := s.gets(); got != 1 {
		t.Errorf("%d GETs, want 1", got)
	}
}

// TestNewChunkAfterFailure lets go of a failed chunk after somebody else began to
// fetch it again.
func TestNewChunkAfterFailure(t *testing.T) {
	fail := true
	s := newSetup(t, func(o *Options) {
		b := o.Backend
		o.Backend = &hooked{b, func(ctx context.Context, key string, off, n int64) (io.ReadCloser, store.ObjectInfo, error) {
			if fail {
				return nil, store.ObjectInfo{}, errChaos
			}
			return b.GetWithInfo(ctx, key, off, n)
		}}
	})
	data, c := packedFile(t, s.b, 1, 1, 1000, 1)
	old := must[[]*chunk](t)(s.acquire(refsOf(c), true, false, nil, nil))
	_, err := s.wait(t.Context(), old[0])
	wantErr(t, err, errChaos)
	s.settleFetches()
	fail = false
	again := must[[]*chunk](t)(s.acquire(refsOf(c), true, false, nil, nil))
	s.releaseAll(old)
	s.mu.Lock()
	if s.table[again[0].ref] != again[0] {
		t.Error("the failed chunk took the new one out of the table")
	}
	s.mu.Unlock()
	s.wantChunk(again[0], data)
	s.releaseAll(again)
	s.wantEmpty()
}

// TestAbandonedInQueue checks that a fetch nobody wants does not wait for a slot.
func TestAbandonedInQueue(t *testing.T) {
	s := newSetup(t, func(o *Options) { o.Backend, _ = blocked(o.Backend); o.Fetches = 2 })
	_, c := packedFile(t, s.b, 1, 3, 1000, 1)
	var held [][]*chunk
	for i, ref := range refsOf(c) {
		held = append(held, must[[]*chunk](t)(s.acquire([]pack.Ref{ref}, true, false, nil, nil)))
		eventually(t, "the queue", func() bool { st := s.Stats(); return st.Fetching+st.Queued == i+1 })
	}
	s.releaseAll(held[2])
	if st := s.Stats(); st.Queued != 0 {
		t.Errorf("%d fetches queued for nobody", st.Queued)
	}
	s.releaseAll(held[0])
	s.releaseAll(held[1])
	s.wantEmpty()
	if got := s.Stats().Gets; got != 2 {
		t.Errorf("%d GETs, want 2", got)
	}
}

// TestFetchBytes checks how many bytes may be on their way together. One fetch
// always may, however large it is.
func TestFetchBytes(t *testing.T) {
	var open chan struct{}
	s := newSetup(t, func(o *Options) { o.Backend, open = blocked(o.Backend); o.FetchBytes = 8000 })
	_, c := packedFile(t, s.b, 1, 24, 1000, 1)
	refs := refsOf(c)
	fetching := func(urgent bool, refs []pack.Ref, want int) {
		t.Helper()
		before := s.Stats()
		for _, ref := range refs { // each in a pack of its own
			cs := must[[]*chunk](t)(s.acquire([]pack.Ref{ref}, urgent, false, nil, nil))
			defer s.releaseAll(cs)
		}
		all := before.Fetching + before.Queued + len(refs)
		eventually(t, "the GETs", func() bool { st := s.Stats(); return st.Fetching+st.Queued == all })
		if got := s.Stats().Fetching; got != want {
			t.Errorf("%d GETs of 1000 bytes run, want %d", got, want)
		}
	}
	func() {
		background := make([][]*chunk, 0, 12)
		for _, ref := range refs[:12] {
			background = append(background, must[[]*chunk](t)(s.acquire([]pack.Ref{ref}, false, false, nil, nil)))
		}
		eventually(t, "the GETs", func() bool { st := s.Stats(); return st.Fetching+st.Queued == 12 })
		if got := s.Stats().Fetching; got != 6 {
			t.Errorf("%d background GETs of 1000 bytes run, want 3/4 of 8", got)
		}
		fetching(true, refs[12:], 8)
		for _, cs := range background {
			s.releaseAll(cs)
		}
	}()
	s.wantEmpty()

	big := metalog.NewContent(putLegacy(t, s.b, randomBytes(newRand(2), 9000)))
	other := metalog.NewContent(putLegacy(t, s.b, randomBytes(newRand(3), 9000)))
	done := make(chan error, 2)
	go func() { done <- s.WarmUp(t.Context(), []metalog.Content{big, other}) }()
	eventually(t, "the first oversized fetch", func() bool { st := s.Stats(); return st.Fetching == 1 && st.Queued == 1 })
	close(open)
	check(t, <-done)
	_, err := s.open(big).ReadAt(t.Context(), make([]byte, 10), 0)
	check(t, err)
	s.wantEmpty()
}

// TestResumes counts how often a range goes on after the connection broke.
func TestResumes(t *testing.T) {
	run := func(piece int64) (*setup, int, error) {
		s := newSetup(t, bodies(func(_ context.Context, _ int64, r io.Reader) io.Reader {
			return io.MultiReader(io.LimitReader(r, piece), iotestErr{errChaos})
		}))
		data, c := packedFile(t, s.b, 1, 8, mib, 8)
		p := make([]byte, len(data))
		n, err := s.open(c).ReadAt(t.Context(), p, 0)
		if !bytes.Equal(p[:n], data[:n]) {
			t.Error("wrong bytes")
		}
		return s, n, err
	}
	// Each GET makes progress, so more than maxDrops in a row are fine.
	s, _, err := run(mib)
	check(t, err)
	if got := s.gets(); got < maxDrops+2 {
		t.Errorf("only %d GETs", got)
	}
	// But not without end.
	s, n, err := run(progress)
	wantErr(t, err, errChaos)
	if got := s.gets(); got != maxResumes+1 || n != (maxResumes+1)*progress/mib*mib {
		t.Errorf("gave up after %d GETs and %d bytes, want %d GETs", got, n, maxResumes+1)
	}
}

type iotestErr struct{ err error }

func (e iotestErr) Read([]byte) (int, error) { return 0, e.err }

// TestSlowBody reads a body that takes longer than the limit for silence.
func TestSlowBody(t *testing.T) {
	t.Parallel()
	s := newSetup(t, func(o *Options) { o.stallTimeout = time.Second },
		bodies(func(ctx context.Context, _ int64, r io.Reader) io.Reader {
			return &stepBody{ctx, r, 500, 0, func(int) { time.Sleep(150 * time.Millisecond) }}
		}))
	data, c := packedFile(t, s.b, 1, 5, 1000, 5)
	wantRead(t, s.open(c), data, 0, len(data))
	if st := s.Stats(); st.Resumed != 0 {
		t.Errorf("a slow body was cut off: %+v", st)
	}
}

// TestLongReadInParts checks that a huge read does not hold all of it at once.
func TestLongReadInParts(t *testing.T) {
	s := newSetup(t, func(o *Options) { o.Backend, _ = blocked(newBigFile(1, 100)) })
	f := s.open(newBigFile(1, 100).content())
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error)
	go func() {
		_, err := f.ReadAt(ctx, make([]byte, 80*mib), 10*mib)
		done <- err
	}()
	eventually(t, "the GETs", func() bool { return s.Stats().Fetching > 0 })
	s.mu.Lock()
	if n := len(s.table); n != maxPart/mib {
		t.Errorf("%d chunks of 1 MiB asked for at once", n)
	}
	s.mu.Unlock()
	cancel()
	wantErr(t, <-done, context.Canceled)
}

// TestWrongLength reads through a record with a wrong length. It must fail the
// same way whether or not the cache has the real chunk.
func TestWrongLength(t *testing.T) {
	for _, size := range []int{100_000, 5 * mib} {
		for _, wrong := range []int64{int64(size) / 2, int64(size) + 1, 20 * mib} {
			s := newSetup(t)
			data := randomBytes(newRand(1), size)
			good := putLegacy(t, s.b, data)
			bad := good
			bad.Len = wrong
			for _, state := range []string{"cold", "cached"} {
				for _, off := range []int64{0, wrong - 10} {
					ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
					_, err := s.open(metalog.NewContent(bad)).ReadAt(ctx, make([]byte, 10), off)
					cancel()
					if !errors.Is(err, pack.ErrCorrupt) {
						t.Errorf("%s, %d bytes recorded as %d, read at %d: %v", state, size, wrong, off, err)
					}
				}
				wantRead(t, s.open(metalog.NewContent(good)), data, 0, size)
				s.settle()
			}
		}
	}
}

// panics is a Locator that panics where it is told to.
type panics struct{ resolve, catchUp bool }

func (p panics) Resolve(context.Context, []pack.Ref) error {
	if p.resolve {
		panic("resolve")
	}
	return nil
}
func (panics) Deleted(context.Context, pack.ID) (bool, error) { panic("test") }
func (p panics) CatchUp(context.Context) error {
	if p.catchUp {
		panic("catch up")
	}
	return nil
}

func TestPanicsAreErrors(t *testing.T) {
	read := func(tunes ...tune) {
		t.Helper()
		s := newSetup(t, tunes...)
		_, c := packedFile(t, s.b, 1, 3, 1000, 3)
		if s.o.Locator == (panics{catchUp: true}) {
			check(t, s.mem.Delete(t.Context(), pack.Key(space, c.Chunks[0].Pack)))
		}
		for range 2 {
			n, err := s.open(c).ReadAt(t.Context(), make([]byte, 3000), 0)
			if err == nil || !bytes.Contains([]byte(err.Error()), []byte("panic")) {
				t.Errorf("%d bytes, %v", n, err)
			}
		}
		s.wantEmpty()
	}
	read(func(o *Options) { o.Locator = panics{resolve: true} })
	read(func(o *Options) { o.Locator = panics{catchUp: true} })
	read(func(o *Options) {
		o.Backend = &hooked{o.Backend, func(context.Context, string, int64, int64) (io.ReadCloser, store.ObjectInfo, error) {
			panic("get")
		}}
	})
	read(bodies(func(ctx context.Context, _ int64, r io.Reader) io.Reader {
		return &stepBody{ctx, r, 500, 0, func(at int) {
			if at == 1500 {
				panic("read")
			}
		}}
	}))
}

// slowLog knows moves as of the start of a catch-up, like a real one.
type slowLog struct {
	*fakeLog
	calls   atomic.Int64
	started chan struct{}
	goOn    chan struct{}
}

func (l *slowLog) CatchUp(ctx context.Context) error {
	l.calls.Add(1)
	l.mu.Lock()
	news := map[pack.Ref]pack.Ref{}
	for from, to := range l.pending {
		news[from] = to
	}
	l.mu.Unlock()
	l.started <- struct{}{}
	<-l.goOn
	l.mu.Lock()
	defer l.mu.Unlock()
	for from, to := range news {
		l.known[from] = to
	}
	return ctx.Err()
}

// TestMoveDuringCatchUp misses a pack while the log is read. That catch-up may
// have been too early to see the move.
func TestMoveDuringCatchUp(t *testing.T) {
	log := &slowLog{fakeLog: newFakeLog(), started: make(chan struct{}, 10), goOn: make(chan struct{}, 10)}
	s := newSetup(t, func(o *Options) { o.Locator = log })
	data, c := packedFile(t, s.b, 1, 2, 1000, 1)
	refs := refsOf(c)
	var wg sync.WaitGroup
	read := func(i int) {
		must[[]pack.Ref](t)(log.move(s.mem, refs[i:i+1]))
		wg.Add(1)
		go func() {
			defer wg.Done()
			p := make([]byte, 1000)
			if _, err := s.open(c).ReadAt(context.Background(), p, int64(i*1000)); err != nil || !bytes.Equal(p, data[i*1000:(i+1)*1000]) {
				t.Errorf("chunk %d: %v", i, err)
			}
		}()
	}
	read(0)
	<-log.started
	read(1)
	eventually(t, "the second reader", func() bool {
		s.mu.Lock()
		defer s.mu.Unlock()
		return s.catching != nil && s.catching.waiters == 2
	})
	log.goOn <- struct{}{}
	<-log.started
	log.goOn <- struct{}{}
	wg.Wait()
	if got := log.calls.Load(); got != 2 {
		t.Errorf("%d catch-ups, want 2", got)
	}
}

// TestCatchUpFails checks that readers of many missing packs share the failure.
func TestCatchUpFails(t *testing.T) {
	log := newFakeLog()
	log.err = errors.New("no network")
	goOn := make(chan struct{})
	log.hook = func(context.Context) { <-goOn }
	s := newSetup(t, noSweeps, func(o *Options) { o.Locator = log; o.catchUpPause = time.Hour })
	_, c := packedFile(t, s.b, 1, 30, 1000, 1)
	for _, ch := range c.Chunks {
		check(t, s.mem.Delete(t.Context(), pack.Key(space, ch.Pack)))
	}
	done := make(chan error)
	go func() {
		_, err := s.open(c).ReadAt(t.Context(), make([]byte, 20000), 0)
		done <- err
	}()
	eventually(t, "all to wait", func() bool {
		s.mu.Lock()
		defer s.mu.Unlock()
		return s.catching != nil && s.catching.waiters == 20
	})
	close(goOn)
	wantErr(t, <-done, log.err)
	_, err := s.open(c).ReadAt(t.Context(), make([]byte, 10), 25000) // a moment later
	wantErr(t, err, log.err)
	if log.catchUps != 1 {
		t.Errorf("%d catch-ups, want 1", log.catchUps)
	}

	// The pause ends, and with it the failure.
	s.mu.Lock()
	s.catchAgain = time.Time{}
	s.mu.Unlock()
	log.err = nil
	for range 5 {
		_, err = s.open(c).ReadAt(t.Context(), make([]byte, 10), 0)
		wantErr(t, err, ErrMissing)
	}
	if got := s.gets(); log.catchUps != 2 || got != 26 {
		t.Errorf("%d catch-ups and %d GETs, want 2 and 26: the log is not read for each", log.catchUps, got)
	}
}

// TestWrongNotFound gets one wrong 404 for a pack. When the pack really moves
// later, the log must be asked again.
func TestWrongNotFound(t *testing.T) {
	log := newFakeLog()
	var gets atomic.Int64
	s := newSetup(t, func(o *Options) {
		b := o.Backend
		o.Locator = log
		o.Backend = &hooked{b, func(ctx context.Context, key string, off, n int64) (io.ReadCloser, store.ObjectInfo, error) {
			if gets.Add(1) == 1 {
				return nil, store.ObjectInfo{}, store.ErrNotFound
			}
			return b.GetWithInfo(ctx, key, off, n)
		}}
	})
	data, c := packedFile(t, s.b, 1, 2, 1000, 2)
	_, err := s.open(c).ReadAt(t.Context(), make([]byte, 10), 0)
	wantErr(t, err, ErrMissing)
	wantRead(t, s.open(c), data, 0, 1000)
	must[[]pack.Ref](t)(log.move(s.mem, refsOf(c)))
	wantRead(t, s.open(c), data, 1000, 1000)
}

// TestCatchUpHangs has a first catch-up that never ends, even if told to.
func TestCatchUpHangs(t *testing.T) {
	for _, leave := range []bool{true, false} {
		log := newFakeLog()
		var calls atomic.Int64
		ended, told := make(chan struct{}), make(chan struct{})
		log.hook = func(ctx context.Context) {
			if calls.Add(1) == 1 {
				if leave {
					<-ctx.Done()
					close(told)
				}
				<-ended
			}
		}
		s := newSetup(t, func(o *Options) {
			o.Locator = log
			if !leave {
				o.catchUpLimit = 300 * time.Millisecond
			}
		})
		data, c := packedFile(t, s.b, 1, 2, 1000, 1)
		for _, ref := range refsOf(c) {
			must[[]pack.Ref](t)(log.move(s.mem, []pack.Ref{ref}))
		}
		ctx, cancel := context.WithCancel(t.Context())
		first := make(chan error, 1)
		go func() { _, err := s.open(c).ReadAt(ctx, make([]byte, 10), 0); first <- err }()
		eventually(t, "the catch-up", func() bool { return calls.Load() == 1 })
		if leave { // the next reader must not join what is given up
			cancel()
			wantErr(t, <-first, context.Canceled)
			eventually(t, "it to be given up", func() bool { s.mu.Lock(); defer s.mu.Unlock(); return s.catching == nil })
			eventually(t, "it to be cancelled", func() bool {
				select {
				case <-told:
					return true
				default:
					return false
				}
			})
		}
		wantRead(t, s.open(c), data, 1000, 1000)
		if !leave {
			check(t, <-first)
		}
		cancel()
		close(ended)
	}
}

// TestChunkMovesOften moves a chunk each time just before its GET. The data exists
// all the time, so the read must not fail.
func TestChunkMovesOften(t *testing.T) {
	log := newFakeLog()
	var at []pack.Ref
	moves := 0
	s := newSetup(t, func(o *Options) {
		b := o.Backend
		o.Locator = log
		o.Backend = &hooked{b, func(ctx context.Context, key string, off, n int64) (io.ReadCloser, store.ObjectInfo, error) {
			if moves < 50 {
				moves++
				at = must[[]pack.Ref](t)(log.move(b, at))
			}
			return b.GetWithInfo(ctx, key, off, n)
		}}
	})
	data, c := packedFile(t, s.mem, 1, 1, 1000, 1)
	at = refsOf(c)
	wantRead(t, s.open(c), data, 0, 1000)
}

// TestPageIsLoadedOnce lets many readers wait for one page, some of which leave.
func TestPageIsLoadedOnce(t *testing.T) {
	var open chan struct{}
	s := newSetup(t, func(o *Options) { o.Backend, open = blocked(o.Backend) })
	data, plain := packedFile(t, s.mem, 1, 20, 1000, 20)
	c := paged(t, s.mem, plain, 20)
	waiting := func(n int) {
		t.Helper()
		eventually(t, "the readers", func() bool {
			s.mu.Lock()
			defer s.mu.Unlock()
			l := s.loads[c.Pages[0]]
			return n == 0 && l == nil || l != nil && l.waiters == n
		})
	}
	ctx, cancel := context.WithCancel(t.Context())
	left := make(chan error, 8)
	for range 8 {
		go func() { _, err := s.open(c).ReadAt(ctx, make([]byte, 10), 0); left <- err }()
	}
	waiting(8)
	s.mu.Lock()
	first := s.loads[c.Pages[0]]
	s.mu.Unlock()
	var wg sync.WaitGroup
	stay := func() {
		for i := range 8 {
			wg.Add(1)
			go func() {
				defer wg.Done()
				p := make([]byte, 1000)
				if _, err := s.open(c).ReadAt(context.Background(), p, int64(i*1000)); err != nil || !bytes.Equal(p, data[i*1000:(i+1)*1000]) {
					t.Errorf("reader %d: %v", i, err)
				}
			}()
		}
	}
	stay()
	waiting(16)
	cancel()
	for range 8 {
		wantErr(t, <-left, context.Canceled)
	}
	waiting(8) // the load goes on for the others
	s.mu.Lock()
	if s.loads[c.Pages[0]] != first {
		t.Error("the page is loaded a second time")
	}
	s.mu.Unlock()

	// When all have left, the load ends.
	ctx, cancel = context.WithCancel(t.Context())
	other := paged(t, s.mem, plain, 10)
	go func() { _, err := s.open(other).ReadAt(ctx, make([]byte, 10), 0); left <- err }()
	eventually(t, "the other page", func() bool { return s.Stats().Fetching == 2 })
	cancel()
	wantErr(t, <-left, context.Canceled)
	eventually(t, "its fetch to end", func() bool { return s.Stats().Fetching == 1 })

	close(open)
	wg.Wait()
	s.wantEmpty()
}

// TestFailedPageLoadIsNotJoined checks that a reader that comes after a load has
// failed tries again, even if one that waited for it has not woken up yet.
func TestFailedPageLoadIsNotJoined(t *testing.T) {
	s := newSetup(t)
	data, plain := packedFile(t, s.mem, 1, 20, 1000, 20)
	c := paged(t, s.mem, plain, 20)
	s.b.SetLatency(scaletest.OpGet, 50*time.Millisecond)
	s.b.Inject(&scaletest.Fault{Op: scaletest.OpGet})
	failed := make(chan error, 1)
	go func() { _, err := s.open(c).ReadAt(t.Context(), make([]byte, 10), 0); failed <- err }()
	var l *pageLoad
	eventually(t, "the load", func() bool {
		s.mu.Lock()
		defer s.mu.Unlock()
		if l = s.loads[c.Pages[0]]; l != nil {
			l.waiters++ // stands for the reader that is slow to wake up
		}
		return l != nil
	})
	if err := <-failed; err == nil {
		t.Fatal("the first read did not fail")
	}
	s.b.ClearFaults()
	p := make([]byte, 1000)
	if _, err := s.open(c).ReadAt(t.Context(), p, 0); err != nil || !bytes.Equal(p, data[:1000]) {
		t.Errorf("a read that began after the failure: %v", err)
	}
	s.mu.Lock()
	l.waiters--
	s.mu.Unlock()
	l.cancel()
	s.wantEmpty()
}

// TestCatchUpAlwaysHangs checks that a reader does not try for ever.
func TestCatchUpAlwaysHangs(t *testing.T) {
	log := newFakeLog()
	var calls atomic.Int64
	log.hook = func(ctx context.Context) { calls.Add(1); <-ctx.Done() }
	s := newSetup(t, func(o *Options) { o.Locator = log; o.catchUpLimit = 10 * time.Millisecond })
	_, c := packedFile(t, s.b, 1, 1, 1000, 1)
	check(t, s.mem.Delete(t.Context(), pack.Key(space, c.Chunks[0].Pack)))
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	_, err := s.open(c).ReadAt(ctx, make([]byte, 10), 0)
	wantErr(t, err, errHung)
	if calls.Load() != 2 {
		t.Errorf("%d catch-ups, want 2", calls.Load())
	}
}

// TestSlowInserts warms up more than the insert queue holds, on a slow disk.
func TestSlowInserts(t *testing.T) {
	s := newSetup(t, func(o *Options) {
		o.InsertQueue = 400 * kib
		o.beforeInsert = func() { time.Sleep(2 * time.Millisecond) }
	})
	data, c := packedFile(t, s.b, 1, 40, 50*kib, 40)
	check(t, s.WarmUp(t.Context(), []metalog.Content{c}))
	s.wantEmpty()
	before := s.gets()
	wantRead(t, s.open(c), data, 0, len(data))
	if st := s.Stats(); st.NotCached != 0 || s.gets() != before {
		t.Errorf("WarmUp did not wait for the cache: %+v", st)
	}
}

func TestWarmUpGivesUp(t *testing.T) {
	hang := make(chan struct{})
	s := newSetup(t, func(o *Options) {
		o.InsertQueue = 100 * kib
		o.warmWait = 10 * time.Millisecond
		o.beforeInsert = func() { <-hang }
	})
	_, c := packedFile(t, s.b, 1, 10, 40*kib, 10)
	wantErr(t, s.WarmUp(t.Context(), []metalog.Content{c}), ErrCacheSlow)
	close(hang)
	s.wantEmpty()
}

func TestOneWarmUpAtATime(t *testing.T) {
	var open chan struct{}
	s := newSetup(t, func(o *Options) { o.Backend, open = blocked(o.Backend) })
	_, c := packedFile(t, s.b, 1, 2, 1000, 1)
	done := make(chan error, 1)
	go func() { done <- s.WarmUp(t.Context(), sliceOf(c, 0, 1)) }()
	eventually(t, "the first", func() bool { return s.Stats().Fetching == 1 })
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Millisecond)
	defer cancel()
	wantErr(t, s.WarmUp(ctx, sliceOf(c, 1, 2)), context.DeadlineExceeded)
	if got := s.Stats().Gets; got != 1 {
		t.Errorf("%d GETs, the second has to wait", got)
	}
	close(open)
	check(t, <-done)
	check(t, s.WarmUp(t.Context(), sliceOf(c, 1, 2)))
	s.wantEmpty()
}

// TestCacheLearnsOfReads reads a chunk from the table only and expects the cache
// to count it as used.
func TestCacheLearnsOfReads(t *testing.T) {
	s := newSetup(t)
	data, c := packedFile(t, s.b, 1, 2, 1000, 2)
	cs := must[[]*chunk](t)(s.acquire(refsOf(c), false, false, nil, nil))
	s.wantChunk(cs[0], data[:1000])
	s.wantChunk(cs[1], data[1000:])
	s.settle()
	wantRead(t, s.open(c), data, 0, 1000) // from the table
	if hits := s.o.Cache.Stats().RAMHits; hits != 0 {
		t.Fatalf("%d reads of the cache", hits)
	}
	s.releaseAll(cs)
	eventually(t, "the cache to learn of the read", func() bool { return s.o.Cache.Stats().RAMHits == 1 })
}
