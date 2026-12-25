package readpath

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/tejaswankalluri/open-spacefs/internal/metalog"
	"github.com/tejaswankalluri/open-spacefs/internal/pack"
	"github.com/tejaswankalluri/open-spacefs/internal/scaletest"
	"github.com/tejaswankalluri/open-spacefs/internal/store"
)

// hooked lets a test act on each GET.
type hooked struct {
	store.Backend
	get func(ctx context.Context, key string, off, n int64) (io.ReadCloser, store.ObjectInfo, error)
}

func (h *hooked) GetWithInfo(ctx context.Context, key string, off, n int64) (io.ReadCloser, store.ObjectInfo, error) {
	return h.get(ctx, key, off, n)
}

func damage(t testing.TB, b store.Backend, key string, change func([]byte) []byte) {
	t.Helper()
	rc, err := b.Get(context.Background(), key, 0, 0)
	check(t, err)
	data := must[[]byte](t)(io.ReadAll(rc))
	data = change(data)
	check(t, b.Put(context.Background(), key, bytes.NewReader(data), int64(len(data))))
}

func TestReadAtSemantics(t *testing.T) {
	s := newSetup(t)
	data, c := packedFile(t, s.b, 1, 5, 1000, 5)
	inline := []byte("inline")
	legacy := randomBytes(newRand(2), 3000)
	chunks := append(c.Chunks, metalog.InlineChunk(inline), putLegacy(t, s.b, legacy), c.Chunks[0], c.Chunks[0])
	data = append(append(append(append(data, inline...), legacy...), data[:1000]...), data[:1000]...)
	f := s.open(metalog.NewContent(chunks...))
	for _, r := range [][2]int{{0, len(data)}, {0, 1}, {999, 2}, {4990, 30}, {5000, 6}, {5006, 0}, {7999, 1100}, {len(data) - 1, 1}, {len(data) - 1, 2}, {0, len(data) + 1}} {
		wantRead(t, f, data, r[0], r[1])
	}
	p := make([]byte, 4)
	for _, off := range []int64{int64(len(data)), 1 << 60} {
		if n, err := f.ReadAt(t.Context(), p, off); n != 0 || err != io.EOF {
			t.Errorf("read at %d: %d, %v", off, n, err)
		}
	}
	if _, err := f.ReadAt(t.Context(), p, -1); err == nil || err == io.EOF {
		t.Errorf("negative offset: %v", err)
	}
	empty := s.open(metalog.Content{})
	if n, err := empty.ReadAt(t.Context(), p, 0); n != 0 || err != io.EOF {
		t.Errorf("empty file: %d, %v", n, err)
	}
	f.Close()
	_, err := f.ReadAt(t.Context(), p, 0)
	wantErr(t, err, ErrClosed)
	s.wantEmpty()

	for name, c := range map[string]metalog.Content{
		"size":         {Size: 5, Chunks: []metalog.Chunk{metalog.InlineChunk([]byte("1234"))}},
		"empty chunk":  {Chunks: []metalog.Chunk{{Kind: metalog.ChunkInline}}},
		"short inline": {Size: 4, Chunks: []metalog.Chunk{{Kind: metalog.ChunkInline, Len: 4, Data: []byte("123")}}},
	} {
		if _, err := s.Open(c); !errors.Is(err, ErrInvalid) {
			t.Errorf("%s: %v", name, err)
		}
	}
}

func TestOneDamagedChunk(t *testing.T) {
	s := newSetup(t)
	data, c := packedFile(t, s.b, 1, 10, 1000, 10)
	bad := c.Chunks[4]
	key := pack.Key(space, bad.Pack)
	damage(t, s.mem, key, func(b []byte) []byte { b[bad.Off+500] ^= 1; return b })
	f := s.open(c)

	p := make([]byte, len(data))
	n, err := f.ReadAt(t.Context(), p, 0)
	wantErr(t, err, pack.ErrCorrupt)
	if n != 4000 || !bytes.Equal(p[:n], data[:n]) {
		t.Errorf("%d good bytes before the damage, want 4000", n)
	}
	for _, part := range []string{bad.Pack.String(), bad.Hash.String()} {
		if !strings.Contains(err.Error(), part) {
			t.Errorf("error does not name %s: %v", part, err)
		}
	}
	// One GET for the range and one more for the bad chunk alone.
	if got := s.gets(); got != 2 {
		t.Errorf("%d GETs, want 2", got)
	}
	if down := s.b.Snapshot().BytesDown; down != 11000 {
		t.Errorf("%d bytes read, want 11000", down)
	}
	s.settle()
	wantRead(t, f, data, 5000, 5000)
	if got := s.gets(); got != 2 {
		t.Errorf("the neighbours were not cached: %d GETs", got)
	}
}

func TestDamageOnTheWay(t *testing.T) {
	first := true
	s := newSetup(t, func(o *Options) {
		b := o.Backend
		o.Backend = &hooked{b, func(ctx context.Context, key string, off, n int64) (io.ReadCloser, store.ObjectInfo, error) {
			rc, info, err := b.GetWithInfo(ctx, key, off, n)
			if first && err == nil {
				first = false
				data, _ := io.ReadAll(rc)
				data[1500] ^= 1
				rc.Close()
				rc = io.NopCloser(bytes.NewReader(data))
			}
			return rc, info, err
		}}
	})
	data, c := packedFile(t, s.b, 1, 10, 1000, 10)
	wantRead(t, s.open(c), data, 0, len(data))
}

func TestShortObject(t *testing.T) {
	s := newSetup(t, noSweeps)
	data, c := packedFile(t, s.b, 1, 10, 1000, 10)
	damage(t, s.mem, pack.Key(space, c.Chunks[0].Pack), func(b []byte) []byte { return b[:pack.HeaderSize+3500] })
	f := s.open(c)
	p := make([]byte, len(data))
	n, err := f.ReadAt(t.Context(), p, 0)
	wantErr(t, err, pack.ErrCorrupt)
	if n != 3000 || !bytes.Equal(p[:n], data[:n]) {
		t.Errorf("%d good bytes, want 3000", n)
	}
	_, err = f.ReadAt(t.Context(), p[:10], 8000) // starts past the end
	wantErr(t, err, pack.ErrCorrupt)
	if got := s.gets(); got != 2 {
		t.Errorf("%d GETs, want 2: the end of an object is no broken connection", got)
	}
}

func TestBadRefFailsAlone(t *testing.T) {
	s := newSetup(t)
	data, c := packedFile(t, s.b, 1, 6, 1000, 6)
	chunks := append([]metalog.Chunk(nil), c.Chunks...)
	chunks[1].Codec = 9                               // from a newer build
	chunks[2].Off = -5                                // nonsense
	chunks[4].Hash, chunks[4].Off = pack.Hash{1}, 500 // overlaps the first
	bad := metalog.NewContent(chunks...)
	f, good := s.open(bad), s.open(c)

	check(t, s.WarmUp(t.Context(), []metalog.Content{metalog.NewContent(c.Chunks[5])}))
	err := s.WarmUp(t.Context(), []metalog.Content{bad, c})
	wantErr(t, err, pack.ErrUnsupported)
	wantErr(t, err, pack.ErrInvalid)
	wantErr(t, err, pack.ErrCorrupt)
	s.settle()
	before := s.gets()
	wantRead(t, good, data, 0, len(data))
	if got := s.gets(); got != before {
		t.Error("bad refs kept good chunks from being fetched")
	}
	p := make([]byte, 1000)
	for i, want := range []error{nil, pack.ErrUnsupported, pack.ErrInvalid, nil, pack.ErrCorrupt, nil} {
		n, err := f.ReadAt(t.Context(), p, int64(i*1000))
		if !errors.Is(err, want) || (want == nil) != (err == nil) || err == nil && !bytes.Equal(p[:n], data[i*1000:(i+1)*1000]) {
			t.Errorf("chunk %d: %d, %v", i, n, err)
		}
	}
}

func TestBrokenBodyIsResumed(t *testing.T) {
	for _, when := range []scaletest.When{scaletest.BodyError, scaletest.BodyTruncate} {
		s := newSetup(t)
		data, c := packedFile(t, s.b, 1, 10, 1000, 10)
		s.b.Inject(&scaletest.Fault{Op: scaletest.OpGet, When: when, AfterBytes: 2500, Nth: 1})
		s.b.Inject(&scaletest.Fault{Op: scaletest.OpGet, When: when, AfterBytes: 1, Nth: 1})
		wantRead(t, s.open(c), data, 0, len(data))
		snap := s.b.Snapshot()
		if got := snap.Of(scaletest.OpGet); got != 3 {
			t.Errorf("%d GETs, want 3", got)
		}
		if snap.BytesDown != int64(len(data)) {
			t.Errorf("%d bytes read, want each of %d once", snap.BytesDown, len(data))
		}
	}
}

func TestBrokenBodyGivesUp(t *testing.T) {
	s := newSetup(t)
	data, c := packedFile(t, s.b, 1, 10, 1000, 10)
	s.b.Inject(&scaletest.Fault{Op: scaletest.OpGet, When: scaletest.BodyError, AfterBytes: 700})
	f := s.open(c)
	p := make([]byte, len(data))
	n, err := f.ReadAt(t.Context(), p, 0)
	wantErr(t, err, scaletest.ErrInjected)
	if n != 4000 || !bytes.Equal(p[:n], data[:n]) { // 6 * 700 bytes
		t.Errorf("%d good bytes, want 4000", n)
	}
	if got := s.gets(); got != maxDrops+1 {
		t.Errorf("%d GETs, want %d", got, maxDrops+1)
	}
	s.b.ClearFaults()
	wantRead(t, f, data, 0, len(data)) // the failure is not remembered
}

func TestFailedRequestIsNotRepeated(t *testing.T) {
	s := newSetup(t)
	_, c := packedFile(t, s.b, 1, 2, 1000, 2)
	s.b.Inject(&scaletest.Fault{Op: scaletest.OpGet, Err: scaletest.ErrInjectedTimeout})
	_, err := s.open(c).ReadAt(t.Context(), make([]byte, 10), 0)
	wantErr(t, err, scaletest.ErrInjected)
	if got := s.gets(); got != 1 {
		t.Errorf("%d GETs, want 1: the client has repeated it already", got)
	}
}

// silent is a body that stops without an error until its context ends.
type silent struct {
	ctx context.Context
	r   io.Reader
}

func (b silent) Read(p []byte) (int, error) {
	if n, _ := b.r.Read(p); n > 0 {
		return n, nil
	}
	<-b.ctx.Done()
	return 0, b.ctx.Err()
}
func (b silent) Close() error { return nil }

func TestSilentConnection(t *testing.T) {
	for _, after := range []int64{0, 1500} {
		t.Run(fmt.Sprint(after), func(t *testing.T) {
			t.Parallel()
			silentConnection(t, after)
		})
	}
	t.Run("silent each time", func(t *testing.T) {
		t.Parallel()
		s := newSetup(t, func(o *Options) { o.stallTimeout = 50 * time.Millisecond },
			bodies(func(ctx context.Context, _ int64, r io.Reader) io.Reader {
				return silent{ctx, io.LimitReader(r, 10)}
			}))
		_, c := packedFile(t, s.b, 1, 4, 1000, 4)
		_, err := s.open(c).ReadAt(t.Context(), make([]byte, 10), 0)
		wantErr(t, err, errSilent)
		if got := s.gets(); got != maxStalls {
			t.Errorf("%d GETs, want %d", got, maxStalls)
		}
	})
	t.Run("no answer", func(t *testing.T) {
		t.Parallel()
		var gets atomic.Int64
		s := newSetup(t, func(o *Options) {
			o.stallTimeout = 50 * time.Millisecond
			b := o.Backend
			o.Backend = &hooked{b, func(ctx context.Context, key string, off, n int64) (io.ReadCloser, store.ObjectInfo, error) {
				gets.Add(1)
				<-ctx.Done()
				return nil, store.ObjectInfo{}, ctx.Err()
			}}
		})
		_, c := packedFile(t, s.b, 1, 4, 1000, 4)
		_, err := s.open(c).ReadAt(t.Context(), make([]byte, 10), 0)
		wantErr(t, err, errSilent)
		if errors.Is(err, context.Canceled) {
			t.Errorf("looks like an interrupted read: %v", err)
		}
		if gets.Load() != maxStalls {
			t.Errorf("%d GETs, want %d", gets.Load(), maxStalls)
		}
	})
}

func silentConnection(t *testing.T, after int64) {
	var gets atomic.Int64
	s := newSetup(t, func(o *Options) {
		o.stallTimeout = 500 * time.Millisecond // a busy machine may pause that long, but not thrice
		b := o.Backend
		o.Backend = &hooked{b, func(ctx context.Context, key string, off, n int64) (io.ReadCloser, store.ObjectInfo, error) {
			rc, info, err := b.GetWithInfo(ctx, key, off, n)
			if err == nil && gets.Add(1) == 1 {
				rc = silent{ctx, io.LimitReader(rc, after)}
			}
			return rc, info, err
		}}
	})
	data, c := packedFile(t, s.b, 1, 4, 1000, 4)
	wantRead(t, s.open(c), data, 0, len(data))
	if gets.Load() < 2 {
		t.Error("the silent GET was not replaced")
	}
}

func TestMovedChunks(t *testing.T) {
	log := newFakeLog()
	s := newSetup(t, func(o *Options) { o.Locator = log; o.Cache = smallCache(t) })
	data, c := packedFile(t, s.b, 1, 40, 5000, 10)
	var refs []pack.Ref
	for _, ch := range c.Chunks {
		ref, _ := ch.Ref()
		refs = append(refs, ref)
	}
	moved := map[int][]pack.Ref{}
	for i := 0; i < 40; i += 10 {
		moved[i] = must[[]pack.Ref](t)(log.move(s.mem, refs[i:i+10]))
	}
	var wg sync.WaitGroup
	for i := range 40 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			f := must[*File](t)(s.Open(c))
			defer f.Close()
			wantRead(t, f, data, i*5000, 5000)
		}()
	}
	wg.Wait()
	// Each reader caused at most one, and those that came later none.
	if log.catchUps == 0 || log.catchUps > 40 {
		t.Errorf("%d catch-ups", log.catchUps)
	}

	// A second move, of which the log knows at once: no failing GET.
	for i := range moved {
		must[[]pack.Ref](t)(log.move(s.mem, moved[i]))
	}
	check(t, log.CatchUp(t.Context()))
	s.settle()
	s.b.Reset()
	wantRead(t, s.open(c), data, 0, len(data))
	if e := s.b.Snapshot().Ops[scaletest.OpGet].Errors; e != 0 {
		t.Errorf("%d GETs for packs known to be gone", e)
	}
}

// TestDamagedAndMoved flips a bit in the first GET of the old and of the new copy.
func TestDamagedAndMoved(t *testing.T) {
	log := newFakeLog()
	var before func(get int64)
	var gets atomic.Int64
	s := newSetup(t, func(o *Options) {
		b := o.Backend
		o.Locator = log
		o.Backend = &hooked{b, func(ctx context.Context, key string, off, n int64) (io.ReadCloser, store.ObjectInfo, error) {
			get := gets.Add(1)
			before(get)
			rc, info, err := b.GetWithInfo(ctx, key, off, n)
			if err == nil && get%2 == 1 {
				data, _ := io.ReadAll(rc)
				data[0] ^= 1
				rc = io.NopCloser(bytes.NewReader(data))
			}
			return rc, info, err
		}}
	})
	data, c := packedFile(t, s.b, 1, 1, 1000, 1)
	ref, _ := c.Chunks[0].Ref()
	before = func(get int64) {
		if get == 2 {
			must[[]pack.Ref](t)(log.move(s.mem, []pack.Ref{ref}))
		}
	}
	wantRead(t, s.open(c), data, 0, 1000)
	if gets.Load() != 4 {
		t.Errorf("%d GETs, want 4", gets.Load())
	}
}

func TestCatchUpIsShared(t *testing.T) {
	log := newFakeLog()
	reached, goOn := make(chan struct{}, 100), make(chan struct{})
	log.hook = func(context.Context) { reached <- struct{}{}; <-goOn }
	s := newSetup(t, func(o *Options) { o.Locator = log })
	data, c := packedFile(t, s.b, 1, 20, 5000, 1)
	for _, ch := range c.Chunks {
		ref, _ := ch.Ref()
		must[[]pack.Ref](t)(log.move(s.mem, []pack.Ref{ref}))
	}
	done := make(chan struct{})
	go func() {
		defer close(done)
		wantRead(t, s.open(c), data, 0, len(data))
	}()
	<-reached
	// Not only the GETs must have failed: each fetch must have noted when.
	eventually(t, "all to wait", func() bool {
		s.mu.Lock()
		defer s.mu.Unlock()
		return s.catching != nil && s.catching.waiters == 20
	})
	close(goOn)
	<-done
	// The first began before the others missed their pack.
	if log.catchUps > 2 {
		t.Errorf("%d catch-ups for one moment", log.catchUps)
	}
}

func TestMissingPack(t *testing.T) {
	log := newFakeLog()
	s := newSetup(t, func(o *Options) { o.Locator = log; o.missingFor, o.catchUpPause = time.Nanosecond, time.Nanosecond })
	data, c := packedFile(t, s.b, 1, 2, 1000, 1)
	gone := c.Chunks[0]
	check(t, s.mem.Delete(t.Context(), pack.Key(space, gone.Pack)))
	f := s.open(c)
	p := make([]byte, 1000)
	n, err := f.ReadAt(t.Context(), p, 0)
	wantErr(t, err, ErrMissing)
	if n != 0 || !strings.Contains(err.Error(), gone.Pack.String()) {
		t.Errorf("%d bytes, %v", n, err)
	}
	if got := s.gets(); got != 1 || log.catchUps != 1 {
		t.Errorf("%d GETs and %d catch-ups, want 1 and 1", got, log.catchUps)
	}
	wantRead(t, f, data, 1000, 1000)

	log.err = errors.New("no network")
	_, err = f.ReadAt(t.Context(), p, 0)
	wantErr(t, err, log.err)
	wantErr(t, err, ErrMissing)

	// A legacy block has no other place, so the log is not asked.
	block := putLegacy(t, s.b, data)
	check(t, s.mem.Delete(t.Context(), "spaces/sp/blocks/"+block.Hash.String()))
	log.catchUps = 0
	_, err = s.open(metalog.NewContent(block)).ReadAt(t.Context(), p, 0)
	wantErr(t, err, ErrMissing)
	if log.catchUps != 0 {
		t.Error("caught up for a legacy block")
	}
}

// TestDeletedPack: whether the log says that a missing pack was deleted. It is asked only
// if the store does not have the pack.
func TestDeletedPack(t *testing.T) {
	log := newFakeLog()
	s := newSetup(t, func(o *Options) { o.Locator = log; o.missingFor, o.catchUpPause = time.Hour, time.Nanosecond })
	b := s.b
	data, c := packedFile(t, b, 1, 1, 1000, 1)
	id := c.Chunks[0].Pack
	log.deleted = map[pack.ID]bool{id: true}
	wantRead(t, s.open(c), data, 0, 1000) // it is still there

	s = newSetup(t, func(o *Options) {
		o.Backend, o.Locator = b, log
		o.missingFor, o.catchUpPause = time.Hour, time.Nanosecond
	})
	check(t, b.Delete(t.Context(), pack.Key(space, id)))
	log.catchUps = 0
	p := make([]byte, 1000)
	for range 3 { // later ones do not ask again
		_, err := s.open(c).ReadAt(t.Context(), p, 0)
		wantErr(t, err, ErrDeleted)
		if errors.Is(err, ErrMissing) || !store.IsNotFound(err) || !strings.Contains(err.Error(), id.String()) {
			t.Error(err)
		}
	}
	if log.catchUps != 1 {
		t.Errorf("%d catch-ups, want 1", log.catchUps)
	}
	for _, bad := range []error{nil, errors.New("cannot read the state")} {
		log.deleted, log.badState = nil, bad
		s = newSetup(t, func(o *Options) { o.Backend, o.Locator = b, log })
		_, err := s.open(c).ReadAt(t.Context(), p, 0)
		wantErr(t, err, ErrMissing)
		if errors.Is(err, ErrDeleted) || !store.IsNotFound(err) || bad != nil && !errors.Is(err, bad) {
			t.Error(err)
		}
	}
	// If the log cannot be read, nobody knows.
	log.deleted, log.badState, log.err = map[pack.ID]bool{id: true}, nil, errors.New("no network")
	s = newSetup(t, func(o *Options) { o.Backend, o.Locator = b, log })
	_, err := s.open(c).ReadAt(t.Context(), p, 0)
	wantErr(t, err, ErrMissing)
	if errors.Is(err, ErrDeleted) {
		t.Error(err)
	}
}

// TestLogSaysDeleted: what LogLocator makes of the states of a pack.
func TestLogSaysDeleted(t *testing.T) {
	ctx := t.Context()
	b := store.NewMemory()
	must[*metalog.StoredRoot](t)(metalog.CreateRoot(ctx, b, space))
	state := metalog.NewMemState()
	log := must[*metalog.Log](t)(metalog.Open(ctx, metalog.Config{Backend: b, Space: space, Host: "x", State: state}))
	defer log.Close(ctx)
	check(t, log.CatchUp(ctx))
	stream, n := metalog.NewID(), uint64(0)
	commit := func(ops ...metalog.Op) {
		t.Helper()
		n++
		must[metalog.Result](t)(log.Commit(ctx, metalog.Request{ID: metalog.TxnID{Stream: stream, N: n}, Ops: ops}))
	}
	id := pack.NewID()
	want := func(deleted bool) {
		t.Helper()
		if got := must[bool](t)(LogLocator(state, nil).Deleted(ctx, id)); got != deleted {
			t.Errorf("deleted %v, want %v", got, deleted)
		}
	}
	want(true) // forgotten, as no content can use a pack before the log has it
	commit(&metalog.AddPack{Pack: id, Size: 100, Kind: pack.KindData})
	want(false)
	for _, x := range []struct {
		state   metalog.PackState
		deleted bool
	}{{metalog.PackRetiring, false}, {metalog.PackDeleted, true}, {metalog.PackBarred, true}} {
		commit(&metalog.SetPackState{Pack: id, State: x.state})
		want(x.deleted)
	}
}

// wrongLog sends the first two chunks to impossible places.
type wrongLog struct{}

func (wrongLog) CatchUp(context.Context) error                  { return nil }
func (wrongLog) Deleted(context.Context, pack.ID) (bool, error) { return false, nil }
func (wrongLog) Resolve(_ context.Context, refs []pack.Ref) error {
	refs[0].Codec = 9
	refs[1].Hash = pack.Hash{1}
	refs[2].Len--
	refs[2].StoredLen--
	return nil
}

func TestWrongNewPlaceFailsAlone(t *testing.T) {
	s := newSetup(t, func(o *Options) { o.Locator = wrongLog{} })
	data, c := packedFile(t, s.b, 1, 5, 1000, 5)
	err := s.WarmUp(t.Context(), []metalog.Content{c}) // all in one group
	wantErr(t, err, pack.ErrUnsupported)
	wantErr(t, err, ErrInvalid)
	s.settle()
	wantRead(t, s.open(c), data, 3000, 2000)
	if n := strings.Count(err.Error(), ErrInvalid.Error()); n != 2 {
		t.Errorf("%d chunks with a wrong new place, want 2: %v", n, err)
	}
	if got := s.gets(); got != 1 {
		t.Errorf("%d GETs, want 1", got)
	}
}

// restless always knows a new place, and nothing is there.
type restless struct{ pack.ID }

func (l *restless) CatchUp(context.Context) error                  { l.ID = pack.NewID(); return nil }
func (l *restless) Deleted(context.Context, pack.ID) (bool, error) { return false, nil }
func (l *restless) Resolve(_ context.Context, refs []pack.Ref) error {
	if !l.IsZero() {
		refs[0].Pack = l.ID
	}
	return nil
}

func TestMovesAreBounded(t *testing.T) {
	s := newSetup(t, func(o *Options) { o.Locator = &restless{} })
	_, c := packedFile(t, s.b, 1, 1, 1000, 1)
	check(t, s.mem.Delete(t.Context(), pack.Key(space, c.Chunks[0].Pack)))
	_, err := s.open(c).ReadAt(t.Context(), make([]byte, 10), 0)
	wantErr(t, err, ErrMissing)
	if got := s.gets(); got != maxMoves+1 {
		t.Errorf("%d GETs, want %d", got, maxMoves+1)
	}
}

// TestRealLog moves a chunk through the records of a real metadata log.
func TestRealLog(t *testing.T) {
	ctx := t.Context()
	s := newSetup(t)
	must[*metalog.StoredRoot](t)(metalog.CreateRoot(ctx, s.mem, space))
	join := func() (*metalog.Log, *metalog.MemState) {
		st := metalog.NewMemState()
		l := must[*metalog.Log](t)(metalog.Open(ctx, metalog.Config{Backend: s.mem, Space: space, Host: "h", State: st}))
		t.Cleanup(func() { l.Close(context.Background()) })
		return l, st
	}
	gc, _ := join()
	stream, n := metalog.NewID(), uint64(0)
	commit := func(ops ...metalog.Op) {
		t.Helper()
		n++
		must[metalog.Result](t)(gc.Commit(ctx, metalog.Request{ID: metalog.TxnID{Stream: stream, N: n}, Ops: ops}))
	}
	add := func(id pack.ID) metalog.Op {
		info := must[store.ObjectInfo](t)(s.mem.Stat(ctx, pack.Key(space, id)))
		return &metalog.AddPack{Pack: id, Size: info.Size, Kind: pack.KindData}
	}
	data, c := packedFile(t, s.b, 1, 3, 1000, 3)
	from := c.Chunks[0].Pack
	commit(add(from))
	log, state := join()
	check(t, log.CatchUp(ctx))

	refs := putPack(t, s.b, pack.KindData, data[:1000], data[1000:2000], data[2000:])
	ops := []metalog.Op{add(refs[0].Pack), &metalog.SetPackState{Pack: from, State: metalog.PackRetiring}}
	for _, ref := range refs {
		ops = append(ops, &metalog.RemapChunk{From: from, To: ref})
	}
	commit(ops...)
	commit(&metalog.SetPackState{Pack: from, State: metalog.PackDeleted})
	check(t, s.mem.Delete(ctx, pack.Key(space, from)))

	s2 := newSetup(t, func(o *Options) { o.Backend = s.b; o.Locator = LogLocator(state, log.CatchUp) })
	wantRead(t, s2.open(c), data, 0, len(data))
	if st := s2.Stats(); st.Moved != 3 || st.Gets != 2 {
		t.Errorf("want one failed and one good GET for 3 chunks: %+v", st)
	}
}

// blocked returns a backend whose GETs wait until open is closed or their context
// ends, and a channel that gets their keys.
func blocked(b store.Backend) (*hooked, chan struct{}) {
	open := make(chan struct{})
	return &hooked{b, func(ctx context.Context, key string, off, n int64) (io.ReadCloser, store.ObjectInfo, error) {
		select {
		case <-open:
		case <-ctx.Done():
			return nil, store.ObjectInfo{}, fmt.Errorf("get %s: %w", key, ctx.Err())
		}
		return b.GetWithInfo(ctx, key, off, n)
	}}, open
}

func TestInterruptedRead(t *testing.T) {
	var open chan struct{}
	s := newSetup(t, func(o *Options) { o.Backend, open = blocked(o.Backend) })
	data, c := packedFile(t, s.b, 1, 2, 1000, 1)
	f := s.open(c)
	ctx, cancel := context.WithCancel(t.Context())
	first := make(chan error, 1)
	go func() {
		_, err := f.ReadAt(ctx, make([]byte, 1000), 0)
		first <- err
	}()
	eventually(t, "the fetch", func() bool { return s.Stats().Fetching == 1 })
	second := make(chan struct{})
	go func() {
		defer close(second)
		wantRead(t, s.open(c), data, 0, 1000)
	}()
	eventually(t, "the second reader", func() bool {
		s.mu.Lock()
		defer s.mu.Unlock()
		for _, ch := range s.table {
			return ch.holds == 2
		}
		return false
	})
	cancel()
	select {
	case err := <-first:
		wantErr(t, err, context.Canceled)
	case <-time.After(5 * time.Second):
		t.Fatal("the interrupted read did not return")
	}
	if st := s.Stats(); st.Fetching != 1 {
		t.Fatal("the fetch ended although a reader waits")
	}

	// A fetch that nobody waits for ends.
	ctx, cancel = context.WithTimeout(t.Context(), 10*time.Millisecond)
	defer cancel()
	_, err := f.ReadAt(ctx, make([]byte, 1000), 1000)
	wantErr(t, err, context.DeadlineExceeded)
	eventually(t, "the abandoned fetch to end", func() bool { return s.Stats().Fetching == 1 })
	close(open)
	<-second
	wantRead(t, f, data, 1000, 1000)
	f.Close()
	s.wantEmpty()
}

func TestCloseFailsWaitingReads(t *testing.T) {
	s := newSetup(t, func(o *Options) { o.Backend, _ = blocked(o.Backend); o.Fetches = 2 })
	_, c := packedFile(t, s.b, 1, 8, 1000, 1)
	errs := make(chan error)
	for i := range 8 {
		go func() {
			f := s.open(c)
			_, err := f.ReadAt(context.Background(), make([]byte, 10), int64(i*1000))
			errs <- err
		}()
	}
	long := paged(t, s.mem, c, 1) // and some that wait for their chunk list
	for i := range 8 {
		go func() {
			_, err := s.open(long).ReadAt(context.Background(), make([]byte, 10), int64(i*1000))
			errs <- err
		}()
	}
	eventually(t, "the queue", func() bool { return s.Stats().Queued == 14 })
	check(t, s.Close())
	for range 16 {
		wantErr(t, <-errs, ErrClosed)
	}
	f := s.open(c)
	_, err := f.ReadAt(t.Context(), make([]byte, 10), 0)
	wantErr(t, err, ErrClosed)
	// A reader may see that its chunk failed before it sees why.
	ended := &chunk{done: make(chan struct{}), err: context.Canceled}
	close(ended.done)
	_, err = s.wait(t.Context(), ended)
	wantErr(t, err, ErrClosed)
	wantErr(t, s.WarmUp(t.Context(), []metalog.Content{c}), ErrClosed)
}

func TestPages(t *testing.T) {
	s := newSetup(t, func(o *Options) { o.Cache = smallCache(t) })
	data, plain := packedFile(t, s.b, 1, 200, 1000, 50)
	c := paged(t, s.b, plain, 7) // 29 pages
	f := s.open(c)
	s.b.Reset()
	wantRead(t, f, data, 150_000, 1000)
	if got := s.b.Snapshot(); got.Of(scaletest.OpGet) != 2 || got.BytesDown != c.Pages[21].Ref.Len+1000 {
		t.Errorf("want one page and one chunk for a read in the middle: %s", got)
	}
	for off := 0; off < len(data); off += 3333 {
		wantRead(t, f, data, off, 3333)
	}
	wantRead(t, f, data, 0, len(data))
	wantRead(t, s.open(c), data, 199_999, 10)

	for name, change := range map[string]func(*metalog.Content){
		"short size":  func(c *metalog.Content) { c.Size-- },
		"long size":   func(c *metalog.Content) { c.Size++ },
		"empty page":  func(c *metalog.Content) { c.Pages[1].Len += c.Pages[0].Len; c.Pages[0].Len = 0 },
		"with chunks": func(c *metalog.Content) { c.Chunks = plain.Chunks },
	} {
		bad := c
		bad.Pages = slices.Clone(c.Pages)
		change(&bad)
		if _, err := s.Open(bad); !errors.Is(err, ErrInvalid) {
			t.Errorf("%s: %v", name, err)
		}
	}

	// Two pages that cover something else than the record says, although both are
	// decoded already. The others are not affected.
	wrong := c
	wrong.Pages = slices.Clone(c.Pages)
	wrong.Pages[3].Len += 1000
	wrong.Pages[4].Len -= 1000
	f = s.open(wrong)
	_, err := f.ReadAt(t.Context(), make([]byte, 10), 3*7*1000)
	wantErr(t, err, metalog.ErrCorrupt)
	wantRead(t, f, data, 5*7*1000, 7000)

	key := pack.Key(space, c.Pages[0].Ref.Pack)
	bad := c.Pages[20].Ref
	damage(t, s.mem, key, func(b []byte) []byte { b[bad.Off] ^= 1; return b })
	s2 := newSetup(t, func(o *Options) { o.Backend = s.b })
	f = s2.open(c)
	wantRead(t, f, data, 0, 20*7*1000) // the pages before it
	_, err = f.ReadAt(t.Context(), make([]byte, 10), 20*7*1000)
	wantErr(t, err, pack.ErrCorrupt)
	wantRead(t, f, data, 21*7*1000, 1000)
}

// TestPagesAreKept reads from more paged files in turn than fit a fixed small
// number of pages, and checks the bound on their memory.
func TestPagesAreKept(t *testing.T) {
	s := newSetup(t)
	data, plain := packedFile(t, s.b, 1, 200, 1000, 50)
	c := paged(t, s.b, plain, 2)
	f := s.open(c)
	wantRead(t, f, data, 0, len(data))
	if got := s.pages.lru.Len(); got != 100 {
		t.Errorf("%d of 100 small pages kept", got)
	}
	for i := range 40 {
		pg := &page{chunks: make([]metalog.Chunk, metalog.MaxChunks)}
		s.pages.add(metalog.Page{Len: int64(i + 1)}, pg)
		s.pages.add(metalog.Page{Len: int64(i + 1)}, pg)
	}
	if got := s.pages.lru.Len(); got != 32 || s.pages.bytes != keptPages {
		t.Errorf("%d full pages of %d MiB kept", got, s.pages.bytes/mib)
	}
}

func TestLargeLegacyBlock(t *testing.T) {
	s := newSetup(t)
	data := randomBytes(newRand(1), 9*mib+5)
	f := s.open(metalog.NewContent(putLegacy(t, s.b, data)))
	wantRead(t, f, data, 5*mib, 100)
	s.settle()
	wantRead(t, f, data, 4*mib-50, 100)
	wantRead(t, f, data, 0, len(data))
	if got := s.gets(); got != 1 {
		t.Errorf("%d GETs, want 1", got)
	}
}

// TestSlowDisk reads while the cache takes nothing.
func TestSlowDisk(t *testing.T) {
	hang := make(chan struct{})
	s := newSetup(t, func(o *Options) {
		o.InsertQueue = 2 * mib
		o.beforeInsert = func() { <-hang }
	})
	data, c := packedFile(t, s.b, 1, 80, 100*kib, 40)
	f := s.open(c)
	for off := 0; off < len(data); off += 50 * kib {
		wantRead(t, f, data, off, 50*kib)
	}
	st := s.Stats()
	if st.NotCached == 0 || st.InsertBytes > 2*mib+insertBatchBytes {
		t.Errorf("the queue is not bounded: %+v", st)
	}
	s.settleFetches()
	before := s.gets()
	block := randomBytes(newRand(2), 100*kib)
	b := s.open(metalog.NewContent(putLegacy(t, s.b, block)))
	for off := 96 * kib; off >= 0; off -= 4 * kib { // no window helps this reader
		wantRead(t, b, block, off, 4*kib)
	}
	if got := s.gets() - before; got != 1 {
		t.Errorf("%d GETs for pieces of one chunk", got)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Millisecond)
	defer cancel()
	wantErr(t, s.WarmUp(ctx, []metalog.Content{c}), context.DeadlineExceeded)
	close(hang)
	f.Close()
	s.wantEmpty()
}
