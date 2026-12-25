package readpath

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"sync"
	"testing"
	"time"

	"github.com/tejaswankalluri/open-spacefs/internal/chunkcache"
	"github.com/tejaswankalluri/open-spacefs/internal/metalog"
	"github.com/tejaswankalluri/open-spacefs/internal/pack"
	"github.com/tejaswankalluri/open-spacefs/internal/scaletest"
	"github.com/tejaswankalluri/open-spacefs/internal/store"
	"github.com/tejaswankalluri/open-spacefs/proto"
)

const (
	kib = 1 << 10
	mib = 1 << 20

	space = "sp"
)

func must[T any](t testing.TB) func(T, error) T {
	return func(v T, err error) T {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
		return v
	}
}

func check(t testing.TB, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func wantErr(t testing.TB, err, want error) {
	t.Helper()
	if !errors.Is(err, want) {
		t.Fatalf("got error %v, want %v", err, want)
	}
}

// eventually waits for something that happens in the background.
func eventually(t testing.TB, what string, ok func() bool) {
	t.Helper()
	for end := time.Now().Add(10 * time.Second); !ok(); time.Sleep(time.Millisecond) {
		if time.Now().After(end) {
			t.Fatalf("timeout waiting for %s", what)
		}
	}
}

func randomBytes(rng *rand.Rand, n int) []byte {
	b := make([]byte, n)
	for i := 0; i < n; i += 8 {
		v := rng.Uint64()
		for j := i; j < min(i+8, n); j++ {
			b[j] = byte(v)
			v >>= 8
		}
	}
	return b
}

func newRand(seed uint64) *rand.Rand { return rand.New(rand.NewPCG(seed, 7)) }

// builders are reused, since each has a buffer of 16 MiB.
var builders = sync.Pool{New: func() any {
	b, err := pack.NewBuilder(pack.KindData)
	if err != nil {
		panic(err)
	}
	return b
}}

// putPack stores chunks as one pack.
func putPack(t testing.TB, b store.Backend, kind pack.Kind, chunks ...[]byte) []pack.Ref {
	t.Helper()
	bl := builders.Get().(*pack.Builder)
	if kind != pack.KindData {
		bl = must[*pack.Builder](t)(pack.NewBuilder(kind))
	} else {
		defer builders.Put(bl)
		bl.Reset()
	}
	refs := make([]pack.Ref, len(chunks))
	for i, c := range chunks {
		refs[i] = must[pack.Ref](t)(bl.Add(c))
	}
	obj := must[[]byte](t)(bl.Seal())
	check(t, b.Put(context.Background(), pack.Key(space, bl.ID()), bytes.NewReader(obj), int64(len(obj))))
	return refs
}

func putLegacy(t testing.TB, b store.Backend, data []byte) metalog.Chunk {
	t.Helper()
	h := pack.Sum(data)
	check(t, b.Put(context.Background(), proto.BlockKey(space, h.String()), bytes.NewReader(data), int64(len(data))))
	return metalog.LegacyChunk(h, int64(len(data)))
}

// packedFile stores a file of n chunks of size bytes in packs of perPack chunks.
func packedFile(t testing.TB, b store.Backend, seed uint64, n, size, perPack int) ([]byte, metalog.Content) {
	t.Helper()
	data := randomBytes(newRand(seed), n*size)
	var chunks []metalog.Chunk
	for i := 0; i < n; i += perPack {
		var part [][]byte
		for j := i; j < min(i+perPack, n); j++ {
			part = append(part, data[j*size:(j+1)*size])
		}
		for _, ref := range putPack(t, b, pack.KindData, part...) {
			chunks = append(chunks, metalog.PackedChunk(ref))
		}
	}
	return data, metalog.NewContent(chunks...)
}

// paged moves the chunk list of c into pages of perPage chunks.
func paged(t testing.TB, b store.Backend, c metalog.Content, perPage int) metalog.Content {
	t.Helper()
	var parts [][]byte
	var pages []metalog.Page
	for i := 0; i < len(c.Chunks); i += perPage {
		for _, p := range must[[]metalog.EncodedPage](t)(metalog.SplitPages(c.Chunks[i:min(i+perPage, len(c.Chunks))])) {
			parts = append(parts, p.Data)
			pages = append(pages, metalog.Page{Len: p.Len})
		}
	}
	for i, ref := range putPack(t, b, pack.KindMeta, parts...) {
		pages[i].Ref = ref
	}
	return metalog.NewPagedContent(c.Chunks, pages)
}

// setup is a Fetcher over an instrumented memory store.
type setup struct {
	*Fetcher
	t   testing.TB
	mem *store.Memory
	b   *scaletest.Instrumented
}

type tune func(*Options)

func smallCache(t testing.TB) *chunkcache.Cache {
	// RAM only, too small for chunks to stay.
	return must[*chunkcache.Cache](t)(chunkcache.Open(chunkcache.Options{RAMBytes: 64 * kib}))
}

func newSetup(t testing.TB, tunes ...tune) *setup {
	t.Helper()
	s := &setup{t: t, mem: store.NewMemory()}
	s.b = scaletest.Wrap(s.mem)
	o := Options{Space: space, Backend: s.b, retryDelay: time.Microsecond}
	for _, f := range tunes {
		f(&o)
	}
	if o.Cache == nil {
		o.Cache = must[*chunkcache.Cache](t)(chunkcache.Open(chunkcache.Options{RAMBytes: 1 << 30, RAMMaxChunk: 4 * mib}))
	}
	s.Fetcher = must[*Fetcher](t)(New(o))
	t.Cleanup(func() {
		check(t, s.Close())
		check(t, o.Cache.Close())
	})
	return s
}

func (s *setup) open(c metalog.Content) *File {
	s.t.Helper()
	f := must[*File](s.t)(s.Open(c))
	s.t.Cleanup(func() { f.Close() })
	return f
}

// wantRead reads [off, off+n) and compares it with data, the whole file.
func wantRead(t testing.TB, f *File, data []byte, off, n int) {
	t.Helper()
	p := make([]byte, n)
	got, err := f.ReadAt(context.Background(), p, int64(off))
	want := data[min(off, len(data)):min(off+n, len(data))]
	if err != nil && (err != io.EOF || len(want) == n) {
		t.Fatalf("read %d at %d: %v", n, off, err)
	}
	if err == nil && len(want) < n {
		t.Fatalf("read %d at %d past the end without io.EOF", n, off)
	}
	if !bytes.Equal(p[:got], want) {
		t.Fatalf("read %d at %d: got %d bytes that differ from the %d expected", n, off, got, len(want))
	}
}

func (s *setup) settleFetches() {
	s.t.Helper()
	eventually(s.t, "the fetches", func() bool {
		s.mu.Lock()
		defer s.mu.Unlock()
		for _, c := range s.table {
			if !c.finished {
				return false
			}
		}
		return s.running == 0
	})
}

// settle waits until nothing is on its way and the cache has everything.
func (s *setup) settle() {
	s.t.Helper()
	eventually(s.t, "the fetcher to settle", func() bool {
		s.mu.Lock()
		defer s.mu.Unlock()
		for _, c := range s.table {
			if !c.finished { // perhaps in no fetch yet
				return false
			}
		}
		return s.running == 0 && s.urgent.Len()+s.background.Len() == 0 && s.insertBytes == 0 && len(s.sweeps.running) == 0
	})
}

// wantEmpty checks that nothing is held when no file is open and no read runs.
func (s *setup) wantEmpty() {
	s.t.Helper()
	s.settle()
	eventually(s.t, "an empty table", func() bool {
		s.mu.Lock()
		defer s.mu.Unlock()
		return len(s.table) == 0
	})
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.aheadBy != 0 || len(s.runs) != 0 || s.runBytes != 0 || s.runBytesB != 0 || s.runningBG != 0 {
		s.t.Errorf("left over: %d bytes read ahead by %d files, %d and %d bytes in fetches, %d in background",
			s.aheadBy, len(s.runs), s.runBytes, s.runBytesB, s.runningBG)
	}
}

func (s *setup) gets() int64 { return s.b.Snapshot().Of(scaletest.OpGet) }

// fakeLog is a Locator whose log is a map. Moves become known on CatchUp.
type fakeLog struct {
	mu       sync.Mutex
	known    map[pack.Ref]pack.Ref
	pending  map[pack.Ref]pack.Ref
	catchUps int
	err      error
	hook     func(ctx context.Context) // runs in CatchUp
	deleted  map[pack.ID]bool
	badState error // of Deleted
}

func (l *fakeLog) Deleted(_ context.Context, id pack.ID) (bool, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.deleted[id], l.badState
}

func newFakeLog() *fakeLog {
	return &fakeLog{known: map[pack.Ref]pack.Ref{}, pending: map[pack.Ref]pack.Ref{}}
}

func (l *fakeLog) Resolve(ctx context.Context, refs []pack.Ref) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	for i := range refs {
		for {
			to, ok := l.known[refs[i]]
			if !ok {
				break
			}
			refs[i] = to
		}
	}
	return ctx.Err()
}

func (l *fakeLog) CatchUp(ctx context.Context) error {
	if l.hook != nil {
		l.hook(ctx)
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	l.catchUps++
	if l.err != nil {
		return l.err
	}
	for from, to := range l.pending {
		l.known[from] = to
	}
	clear(l.pending)
	return ctx.Err()
}

// move copies refs, which are all chunks in use of one pack, into a new pack and
// deletes the old one.
func (l *fakeLog) move(b store.Backend, refs []pack.Ref) ([]pack.Ref, error) {
	ctx := context.Background()
	key := pack.Key(space, refs[0].Pack)
	bl := builders.Get().(*pack.Builder)
	defer builders.Put(bl)
	bl.Reset()
	to := make([]pack.Ref, len(refs))
	for i, ref := range refs {
		rc, err := b.Get(ctx, key, ref.Off, ref.StoredLen)
		if err != nil {
			return nil, err
		}
		data, err := io.ReadAll(rc)
		rc.Close()
		if err != nil {
			return nil, err
		}
		if to[i], err = bl.Add(data); err != nil {
			return nil, err
		}
	}
	obj, err := bl.Seal()
	if err != nil {
		return nil, err
	}
	if err := b.Put(ctx, pack.Key(space, bl.ID()), bytes.NewReader(obj), int64(len(obj))); err != nil {
		return nil, err
	}
	l.mu.Lock()
	for i := range refs {
		l.pending[refs[i]] = to[i]
	}
	l.mu.Unlock()
	return to, b.Delete(ctx, key)
}

// chaos breaks GETs at random. Each fault is one that a read must survive, unless
// fatal is set.
type chaos struct {
	store.Backend
	mu     sync.Mutex
	rng    *rand.Rand
	rate   float64
	fatal  bool // also fail requests, which nobody may repeat
	spoilt map[string]bool
	counts map[string]int
}

var errChaos = errors.New("chaos")

func (c *chaos) GetWithInfo(ctx context.Context, key string, off, n int64) (io.ReadCloser, store.ObjectInfo, error) {
	c.mu.Lock()
	fault, at := "", int64(0)
	if c.rng.Float64() < c.rate {
		fault = []string{"error", "cut", "flip", "slow", "refuse"}[c.rng.IntN(5)]
		at = c.rng.Int64N(max(n, 1))
		if fault == "refuse" && !c.fatal || fault == "flip" && c.spoilt[key] {
			fault = "slow"
		}
		if fault == "flip" {
			c.spoilt[key] = true // once per object, so that reading again helps
		}
		c.counts[fault]++
	}
	c.mu.Unlock()
	switch fault {
	case "refuse":
		return nil, store.ObjectInfo{}, fmt.Errorf("get %s: %w", key, errChaos)
	case "slow":
		select {
		case <-time.After(time.Duration(at%3) * time.Millisecond):
		case <-ctx.Done():
		}
	}
	rc, info, err := c.Backend.GetWithInfo(ctx, key, off, n)
	if err != nil {
		return nil, info, err
	}
	data, err := io.ReadAll(rc)
	rc.Close()
	if err != nil {
		return nil, info, err
	}
	var end error = io.EOF
	switch fault {
	case "error":
		data, end = data[:min(at, int64(len(data)))], errChaos
	case "cut":
		data = data[:min(at, int64(len(data)))]
	case "flip":
		if len(data) > 0 {
			data[at%int64(len(data))] ^= 1 << (at % 8)
		}
	}
	return &endsWith{bytes.NewReader(data), end}, info, nil
}

type endsWith struct {
	r   io.Reader
	err error
}

func (e *endsWith) Read(p []byte) (int, error) {
	n, err := e.r.Read(p)
	if err == io.EOF {
		err = e.err
	}
	return n, err
}

func (e *endsWith) Close() error { return nil }

// sliceOf makes a file of each chunk from i to j.
func sliceOf(c metalog.Content, i, j int) []metalog.Content {
	var out []metalog.Content
	for ; i < j; i++ {
		out = append(out, metalog.NewContent(c.Chunks[i]))
	}
	return out
}
