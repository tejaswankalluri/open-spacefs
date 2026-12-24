package pipeline

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/tejaswankalluri/open-spacefs/internal/config"
	"github.com/tejaswankalluri/open-spacefs/internal/store"
	"github.com/tejaswankalluri/open-spacefs/proto"
)

// transientErr matches store.IsTransient via the Code() string contract.
type transientErr struct{}

func (transientErr) Error() string { return "store: SlowDown (simulated)" }
func (transientErr) Code() string  { return "SlowDown" }

// recording wraps a Backend with test instrumentation.
type recording struct {
	inner store.Backend

	mu        sync.Mutex
	inflight  int
	maxInflct int

	transientLeft atomic.Int64  // remaining transient failures before success
	gate          chan struct{} // if non-nil, each Put waits for it (once)
	gateArmed     atomic.Bool
}

func newRecording(inner store.Backend) *recording {
	return &recording{inner: inner}
}

func (r *recording) Put(ctx context.Context, key string, body io.Reader, size int64) error {
	r.mu.Lock()
	r.inflight++
	if r.inflight > r.maxInflct {
		r.maxInflct = r.inflight
	}
	r.mu.Unlock()
	defer func() {
		r.mu.Lock()
		r.inflight--
		r.mu.Unlock()
	}()

	if r.gateArmed.Load() && r.gate != nil {
		<-r.gate
	}
	if left := r.transientLeft.Add(-1); left >= 0 {
		return transientErr{}
	}
	return r.inner.Put(ctx, key, body, size)
}

func (r *recording) Probe(ctx context.Context) error { return r.inner.Probe(ctx) }
func (r *recording) Get(ctx context.Context, k string, o, l int64) (io.ReadCloser, error) {
	return r.inner.Get(ctx, k, o, l)
}

func (r *recording) Stat(ctx context.Context, k string) (store.ObjectInfo, error) {
	return r.inner.Stat(ctx, k)
}
func (r *recording) Delete(ctx context.Context, k string) error { return r.inner.Delete(ctx, k) }
func (r *recording) List(ctx context.Context, p string) ([]store.ObjectInfo, error) {
	return r.inner.List(ctx, p)
}
func (r *recording) Close() error { return r.inner.Close() }

func (r *recording) GetWithInfo(ctx context.Context, k string, o, l int64) (io.ReadCloser, store.ObjectInfo, error) {
	return r.inner.GetWithInfo(ctx, k, o, l)
}

func (r *recording) PutIfAbsent(ctx context.Context, k string, body []byte) (string, error) {
	return r.inner.PutIfAbsent(ctx, k, body)
}

func (r *recording) PutIfMatch(ctx context.Context, k string, body []byte, etag string) (string, error) {
	return r.inner.PutIfMatch(ctx, k, body, etag)
}

func (r *recording) ListAfter(ctx context.Context, p, after string, limit int) ([]store.ObjectInfo, error) {
	return r.inner.ListAfter(ctx, p, after, limit)
}

type memJournal struct {
	mu        sync.Mutex
	staged    map[string]string // "space/uuid/idx" -> key
	committed map[string]int64  // "space/uuid" -> version
}

func (m *memJournal) StageBlock(space, uuid string, idx int64, key string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.staged == nil {
		m.staged = map[string]string{}
	}
	m.staged[fmt.Sprintf("%s/%s/%d", space, uuid, idx)] = key
	return nil
}

func (m *memJournal) ManifestCommitted(space, uuid string, version int64) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.committed == nil {
		m.committed = map[string]int64{}
	}
	m.committed[space+"/"+uuid] = version
	return nil
}

func blockPayload(t *testing.T, seed byte, n int) []byte {
	t.Helper()
	out := make([]byte, n)
	for i := range out {
		out[i] = seed + byte(i%253)
	}
	return out
}

func TestFlushAllUploadsContentAddressed(t *testing.T) {
	mem := store.NewMemory()
	rec := newRecording(mem)
	j := &memJournal{}
	f, err := NewFlusher(rec, 4, j)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()

	st := newTestStaging(t, 1<<20)
	s, _ := st.Open("demo", "f1", "media/f1.bin", testBlockSize, 0)
	b0 := blockPayload(t, 10, testBlockSize)
	b1 := blockPayload(t, 20, testBlockSize)
	if _, err := s.WriteAt(b0, 0); err != nil {
		t.Fatal(err)
	}
	if _, err := s.WriteAt(b1, int64(testBlockSize)); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := f.FlushAll(ctx, s); err != nil {
		t.Fatalf("FlushAll: %v", err)
	}

	sum0 := sha256.Sum256(b0)
	key0 := hex.EncodeToString(sum0[:])
	body, err := mem.Get(ctx, proto.BlockKey("demo", key0), 0, -1)
	if err != nil {
		t.Fatalf("uploaded block 0 missing: %v", err)
	}
	got, _ := io.ReadAll(body)
	body.Close()
	if !bytes.Equal(got, b0) {
		t.Error("block 0 content mismatch")
	}
	if k, ok := s.UploadedKey(0); !ok || k != key0 {
		t.Errorf("UploadedKey(0) = %q,%v want %q", k, ok, key0)
	}
	j.mu.Lock()
	staged := len(j.staged)
	j.mu.Unlock()
	if staged != 2 {
		t.Errorf("journal recorded %d stage_block entries, want 2", staged)
	}
	if st.ResidentBytes() <= 0 {
		t.Error("pool should still hold session bytes before Release")
	}
	if err := s.Release(); err != nil {
		t.Fatal(err)
	}
	st.Forget(s)
}

func TestTransientRetriesThenSucceeds(t *testing.T) {
	mem := store.NewMemory()
	rec := newRecording(mem)
	rec.transientLeft.Store(2) // fail twice with a transient error
	f, err := NewFlusher(rec, 1, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()

	st := newTestStaging(t, 1<<20)
	s, _ := st.Open("sp", "retry", "retry.bin", testBlockSize, 0)
	payload := blockPayload(t, 3, testBlockSize)
	if _, err := s.WriteAt(payload, 0); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := f.FlushAll(ctx, s); err != nil {
		t.Fatalf("FlushAll with transient failures: %v", err)
	}
	if f.Stats().Failures != 0 || f.Stats().Uploads != 1 {
		t.Errorf("stats = %+v, want uploads=1 failures=0", f.Stats())
	}
}

// The adapter and PutBlock both retry, so their attempts multiply. Keep the
// product small: a store that is down must not be hammered.
func TestPutBlockTotalAttemptsAgainstFailingS3(t *testing.T) {
	var puts atomic.Int64
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		puts.Add(1)
		w.WriteHeader(http.StatusServiceUnavailable)
	}))
	defer srv.Close()
	b, err := store.OpenS3(config.Storage{
		Endpoint: srv.URL, Bucket: "bkt", Region: "us-east-1",
		AccessKeyID: "test", SecretAccessKey: "test-secret",
	})
	if err != nil {
		t.Fatal(err)
	}
	f, err := NewFlusher(b, 1, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	if _, err := f.PutBlock(t.Context(), "sp", []byte("x")); !store.IsTransient(err) {
		t.Fatalf("err = %v, want a transient failure", err)
	}
	if got := puts.Load(); got != 15 {
		t.Fatalf("%d PUTs for one block, want 5 x 3", got)
	}
}

func TestPutBlockBackoffHonoursContext(t *testing.T) {
	rec := newRecording(store.NewMemory())
	rec.transientLeft.Store(1000)
	f, err := NewFlusher(rec, 1, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := f.PutBlock(ctx, "sp", []byte("x")); !errors.Is(err, context.Canceled) {
		t.Fatalf("err = %v, want context.Canceled", err)
	}
	if used := 1000 - rec.transientLeft.Load(); used != 1 {
		t.Fatalf("%d attempts after cancellation, want 1", used)
	}
}

func TestPermanentFailureKeepsDirtyAndReports(t *testing.T) {
	mem := store.NewMemory()
	_ = mem.Close() // closed backend fails permanently
	rec := newRecording(mem)
	f, err := NewFlusher(rec, 1, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()

	st := newTestStaging(t, 1<<20)
	s, _ := st.Open("sp", "permfail", "permfail.bin", testBlockSize, 0)
	payload := blockPayload(t, 4, testBlockSize)
	if _, err := s.WriteAt(payload, 0); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := f.FlushAll(ctx, s); err == nil {
		t.Fatal("FlushAll should report permanent failure")
	}
	if c := s.CompleteBlocks(); len(c) != 1 {
		t.Errorf("failed block must stay dirty, CompleteBlocks = %v", c)
	}
}

func TestBoundedConcurrency(t *testing.T) {
	mem := store.NewMemory()
	rec := newRecording(mem)
	const workers = 2
	f, err := NewFlusher(rec, workers, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()

	st := newTestStaging(t, 1<<22)
	s, _ := st.Open("sp", "bounded", "bounded.bin", testBlockSize, 0)
	for i := 0; i < 8; i++ {
		if _, err := s.WriteAt(blockPayload(t, byte(i), testBlockSize), int64(i*testBlockSize)); err != nil {
			t.Fatal(err)
		}
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := f.FlushAll(ctx, s); err != nil {
		t.Fatalf("FlushAll: %v", err)
	}
	rec.mu.Lock()
	maxSeen := rec.maxInflct
	rec.mu.Unlock()
	if maxSeen > workers {
		t.Errorf("observed concurrency %d > workers %d", maxSeen, workers)
	}
	if maxSeen < 2 {
		t.Logf("note: concurrency never reached %d (timing)", workers)
	}
}

func TestOverwriteDuringUploadConverges(t *testing.T) {
	mem := store.NewMemory()
	rec := newRecording(mem)
	rec.gate = make(chan struct{}, 16)
	rec.gateArmed.Store(true)
	f, err := NewFlusher(rec, 1, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()

	st := newTestStaging(t, 1<<20)
	s, _ := st.Open("sp", "racey", "racey.bin", testBlockSize, 0)
	v1 := blockPayload(t, 100, testBlockSize)
	v2 := append([]byte{}, v1...)
	v2[7] = 0xEE

	if _, err := s.WriteAt(v1, 0); err != nil {
		t.Fatal(err)
	}
	if err := f.Submit(s, 0); err != nil {
		t.Fatal(err)
	}
	// Wait until the upload is parked on the gate, then rewrite the block.
	time.Sleep(50 * time.Millisecond)
	if _, err := s.WriteAt([]byte{0xEE}, 7); err != nil {
		t.Fatal(err)
	}
	close(rec.gate) // let the first PUT proceed

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	// The gen mismatch must trigger a re-upload; drain everything.
	for i := 0; i < 100; i++ {
		_ = f.FlushAll(ctx, s)
		if _, ok := s.UploadedKey(0); ok {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	k, ok := s.UploadedKey(0)
	if !ok {
		t.Fatal("block never reached uploaded state after overwrite race")
	}
	wantKey := sha256.Sum256(v2)
	if k != hex.EncodeToString(wantKey[:]) {
		t.Fatalf("object store converged to stale content: key %s", k)
	}
	body, err := mem.Get(ctx, proto.BlockKey("sp", k), 0, -1)
	if err != nil {
		t.Fatal(err)
	}
	got, _ := io.ReadAll(body)
	body.Close()
	if !bytes.Equal(got, v2) {
		t.Error("stored bytes differ from newest staged bytes")
	}
}

func TestTailBlockNotAutoFlushed(t *testing.T) {
	mem := store.NewMemory()
	rec := newRecording(mem)
	f, err := NewFlusher(rec, 1, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()

	st := newTestStaging(t, 1<<20)
	s, _ := st.Open("sp", "tail", "tail.bin", testBlockSize, 0)
	if _, err := s.WriteAt(blockPayload(t, 1, 512), 0); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if err := f.FlushAll(ctx, s); err != nil {
		t.Fatalf("FlushAll tail-only: %v", err)
	}
	if u := f.Stats().Uploads; u != 0 {
		t.Errorf("tail block uploaded prematurely (%d uploads)", u)
	}
}
