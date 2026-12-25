package scaletest

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"slices"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/minio/minio-go/v7"

	"github.com/tejaswankalluri/open-spacefs/internal/pack"
	"github.com/tejaswankalluri/open-spacefs/internal/store"
)

func put(t *testing.T, b store.Backend, key, val string) error {
	t.Helper()
	return b.Put(t.Context(), key, strings.NewReader(val), int64(len(val)))
}

func mustPut(t *testing.T, b store.Backend, key, val string) {
	t.Helper()
	if err := put(t, b, key, val); err != nil {
		t.Fatal(err)
	}
}

func TestCountsEveryOperation(t *testing.T) {
	ctx := t.Context()
	b := Wrap(store.NewMemory())
	mustPut(t, b, "a", "0123456789")
	rc, err := b.Get(ctx, "a", 2, 3)
	if err != nil {
		t.Fatal(err)
	}
	if s := b.Snapshot(); s.Ops[OpGet].InFlight != 1 || s.InFlight != 1 {
		t.Errorf("open body not in flight: %+v", s)
	}
	if got, _ := io.ReadAll(rc); string(got) != "234" {
		t.Errorf("body = %q", got)
	}
	rc.Close()
	rc.Close() // a second Close must not release twice
	if _, err := b.Get(ctx, "missing", 0, -1); !store.IsNotFound(err) {
		t.Errorf("missing key: %v", err)
	}
	if info, err := b.Stat(ctx, "a"); err != nil || info.Size != 10 {
		t.Errorf("stat = %+v, %v", info, err)
	}
	if objs, err := b.List(ctx, ""); err != nil || len(objs) != 1 {
		t.Errorf("list = %v, %v", objs, err)
	}
	if err := b.Delete(ctx, "a"); err != nil {
		t.Error(err)
	}
	if err := b.Probe(ctx); err != nil {
		t.Error(err)
	}

	s := b.Snapshot()
	AssertOps(t, "all ops", s, map[Op]int64{OpPut: 1, OpGet: 2, OpStat: 1, OpList: 1, OpDelete: 1, OpProbe: 1})
	if s.BytesUp != 10 || s.BytesDown != 3 || s.Requests() != 7 || s.InFlight != 0 || s.Peak != 1 {
		t.Errorf("snapshot = %+v", s)
	}
	if s.Ops[OpGet].Errors != 1 || s.Ops[OpPut].Errors != 0 {
		t.Errorf("errors = %+v", s.Ops)
	}

	mustPut(t, b, "b", "xyz")
	if _, err := b.Stat(ctx, "missing"); err == nil {
		t.Error("found a missing key")
	}
	d := b.Snapshot().Diff(s)
	AssertOps(t, "diff", d, map[Op]int64{OpPut: 1, OpStat: 1})
	if d.Ops[OpGet].Errors != 0 || d.Ops[OpStat].Errors != 1 || d.BytesUp != 3 || d.BytesDown != 0 || d.ListPages != 0 {
		t.Errorf("diff = %+v", d)
	}
	b.Reset()
	if s := b.Snapshot(); s != (Snapshot{}) {
		t.Errorf("after reset = %+v", s)
	}
}

func TestListChargedPerPage(t *testing.T) {
	b := Wrap(store.NewMemory())
	list := func(want int64) {
		t.Helper()
		b.Reset()
		if _, err := b.List(t.Context(), ""); err != nil {
			t.Fatal(err)
		}
		if s := b.Snapshot(); s.ListPages != want || s.Requests() != want || s.Ops[OpList].Count != 1 {
			t.Errorf("want %d pages, got %s", want, s)
		}
	}
	list(1)
	for i := range listPageKeys {
		mustPut(t, b, fmt.Sprint(i), "")
	}
	list(1)
	mustPut(t, b, "one more", "")
	list(2)
}

func TestPeakConcurrency(t *testing.T) {
	b := Wrap(store.NewMemory())
	// Every body blocks until all four uploads have reached the backend.
	var arrived sync.WaitGroup
	arrived.Add(4)
	var done sync.WaitGroup
	for i := range 4 {
		done.Go(func() {
			first := true
			r := readerFunc(func([]byte) (int, error) {
				if first {
					first = false
					arrived.Done()
					arrived.Wait()
				}
				return 0, io.EOF
			})
			if err := b.Put(context.Background(), fmt.Sprint(i), r, 0); err != nil {
				t.Error(err)
			}
		})
	}
	done.Wait()
	s := b.Snapshot()
	if s.Ops[OpPut].Peak != 4 || s.Peak != 4 || s.InFlight != 0 || s.Ops[OpGet].Peak != 0 {
		t.Errorf("snapshot = %+v", s)
	}
}

type readerFunc func([]byte) (int, error)

func (f readerFunc) Read(p []byte) (int, error) { return f(p) }

func TestLatency(t *testing.T) {
	b := Wrap(store.NewMemory())
	b.SetLatency(OpPut, 20*time.Millisecond)
	start := time.Now()
	mustPut(t, b, "a", "x")
	if d := time.Since(start); d < 20*time.Millisecond {
		t.Errorf("put took %v", d)
	}

	for op, do := range map[Op]func(context.Context) error{ // each kind has its own latency
		OpPut:  func(ctx context.Context) error { return b.Put(ctx, "a", strings.NewReader("x"), 1) },
		OpStat: func(ctx context.Context) error { _, err := b.Stat(ctx, "a"); return err },
	} {
		b.SetAllLatency(time.Hour)
		b.SetLatency(op, time.Millisecond)
		ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
		if err := do(ctx); err != nil {
			t.Errorf("%s: %v", op, err)
		}
		cancel()
	}

	b.SetAllLatency(time.Hour)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if err := b.Delete(ctx, "a"); !errors.Is(err, context.Canceled) {
		t.Errorf("cancelled delete: %v", err)
	}
	b.SetAllLatency(0)
	if err := b.Delete(ctx, "a"); !errors.Is(err, context.Canceled) {
		t.Errorf("cancelled delete without latency: %v", err)
	}
	if _, err := b.Stat(t.Context(), "a"); err != nil {
		t.Errorf("a cancelled delete took effect: %v", err)
	}
	if s := b.Snapshot(); s.InFlight != 0 || s.Ops[OpDelete].Errors != 2 {
		t.Errorf("snapshot = %+v", s)
	}
}

func TestFaultBeforeAndAfter(t *testing.T) {
	ctx := t.Context()
	b := Wrap(store.NewMemory())
	has := func(key string) bool {
		_, err := b.inner.Stat(ctx, key)
		return err == nil
	}
	logs := func(k string) bool { return strings.HasPrefix(k, "log/") }

	before := b.Inject(&Fault{Op: OpPut, Match: logs, Nth: 2})
	mustPut(t, b, "log/1", "x")
	mustPut(t, b, "other", "x")
	if err := put(t, b, "log/2", "x"); !errors.Is(err, ErrInjected) || store.IsTransient(err) {
		t.Errorf("second log PUT: %v", err)
	}
	if has("log/2") {
		t.Error("a Before fault let the PUT through")
	}
	mustPut(t, b, "log/2", "x")
	if before.Fired() != 1 {
		t.Errorf("fired %d times", before.Fired())
	}
	if s := b.Snapshot(); s.Ops[OpPut].Count != 4 || s.BytesUp != 3 || s.Ops[OpPut].Errors != 1 {
		t.Errorf("snapshot = %s", s)
	}

	b.ClearFaults()
	after := b.Inject(&Fault{Op: OpPut, When: After, Err: ErrInjectedTimeout})
	for _, k := range []string{"log/3", "log/4"} { // Nth 0 fails every match
		if err := put(t, b, k, "x"); !errors.Is(err, ErrInjected) || !store.IsTransient(err) {
			t.Errorf("ambiguous PUT: %v", err)
		}
		if !has(k) {
			t.Errorf("an After fault kept %s from being stored", k)
		}
	}
	if after.Fired() != 2 {
		t.Errorf("fired %d times", after.Fired())
	}

	b.ClearFaults()
	b.Inject(&Fault{Op: OpDelete, When: After})
	if err := b.Delete(ctx, "log/3"); !errors.Is(err, ErrInjected) || has("log/3") {
		t.Errorf("ambiguous DELETE: %v", err)
	}
}

func TestFaultOnReadsAndCustomError(t *testing.T) {
	ctx := t.Context()
	b := Wrap(store.NewMemory())
	mustPut(t, b, "a", "x")
	for _, when := range []When{Before, After} {
		b.ClearFaults()
		for _, op := range []Op{OpGet, OpStat, OpList, OpProbe} {
			b.Inject(&Fault{Op: op, When: when, Err: store.ErrNotFound})
		}
		rc, getErr := b.Get(ctx, "a", 0, -1)
		info, statErr := b.Stat(ctx, "a")
		objs, listErr := b.List(ctx, "")
		if rc != nil || info != (store.ObjectInfo{}) || objs != nil {
			t.Error("a failed read returned data")
		}
		for _, err := range []error{getErr, statErr, listErr, b.Probe(ctx)} {
			if !store.IsNotFound(err) || !errors.Is(err, ErrInjected) {
				t.Errorf("error = %v", err)
			}
		}
	}
	if s := b.Snapshot(); s.InFlight != 0 {
		t.Errorf("failed reads left %d requests open", s.InFlight)
	}
}

func TestFaultNthUnderConcurrency(t *testing.T) {
	b := Wrap(store.NewMemory())
	f := b.Inject(&Fault{Op: OpStat, Nth: 50})
	var wg sync.WaitGroup
	for range 8 {
		wg.Go(func() {
			for range 25 {
				_, _ = b.Stat(context.Background(), "missing")
			}
		})
	}
	wg.Wait()
	s := b.Snapshot()
	if f.Fired() != 1 || s.Ops[OpStat].Count != 200 || s.Ops[OpStat].Errors != 200 || s.InFlight != 0 {
		t.Errorf("fired %d, snapshot %+v", f.Fired(), s)
	}
}

type fakeTB struct{ msgs []string }

func (f *fakeTB) Helper()                        {}
func (f *fakeTB) Errorf(format string, a ...any) { f.msgs = append(f.msgs, fmt.Sprintf(format, a...)) }

func TestBudgetAssertions(t *testing.T) {
	var s Snapshot
	s.Ops[OpPut].Count = 3
	s.Ops[OpList].Count = 1
	s.ListPages = 5 // one call, five requests
	s.BytesUp = 100
	s.BytesDown = 50
	cases := []struct {
		name string
		bu   Budget
		want int
	}{
		{"at the limit", Budget{Requests: 8, Ops: map[Op]int64{OpPut: 3, OpGet: 0, OpList: 5}, BytesUp: 100, BytesDown: 50}, 0},
		{"over everywhere", Budget{Requests: 7, Ops: map[Op]int64{OpPut: 2, OpList: 4}, BytesUp: 99, BytesDown: 49}, 5},
		{"no limits", Budget{}, 1},
		{"unknown op", Budget{Ops: map[Op]int64{numOps: 9, -1: 9}}, 2},
	}
	for _, c := range cases {
		var f fakeTB
		AssertBudget(&f, c.name, s, c.bu)
		if len(f.msgs) != c.want {
			t.Errorf("%s: %d failures, want %d: %q", c.name, len(f.msgs), c.want, f.msgs)
		}
	}
	fails := func(what string, want int, check func(*fakeTB)) {
		t.Helper()
		var f fakeTB
		check(&f)
		if len(f.msgs) != want {
			t.Errorf("%s: %d failures, want %d: %q", what, len(f.msgs), want, f.msgs)
		}
	}
	exact := func(s Snapshot, want map[Op]int64) func(*fakeTB) {
		return func(f *fakeTB) { AssertOps(f, "exact", s, want) }
	}
	fails("exact match", 0, exact(s, map[Op]int64{OpPut: 3, OpList: 5}))
	fails("unexpected LIST", 1, exact(s, map[Op]int64{OpPut: 3}))
	fails("unknown op", 1, exact(s, map[Op]int64{OpPut: 3, OpList: 5, numOps: 0}))
	fails("nothing requested", 0, exact(Snapshot{}, nil))
	fails("budget without traffic", 1, func(f *fakeTB) { AssertBudget(f, "idle", Snapshot{}, Budget{Requests: 99}) })
	fails("idle allowed", 0, func(f *fakeTB) { AssertBudget(f, "idle", Snapshot{}, Budget{Requests: 1, AllowIdle: true}) })
	fails("idle allowed, over", 1, func(f *fakeTB) { AssertBudget(f, "idle", s, Budget{Requests: 1, AllowIdle: true}) })
	fails("idle allowed, no limits", 1, func(f *fakeTB) { AssertBudget(f, "idle", Snapshot{}, Budget{AllowIdle: true}) })
	s.InFlight = 1
	fails("open request", 1, func(f *fakeTB) { AssertBudget(f, "open", s, Budget{Requests: 99}) })
	fails("open request", 1, exact(s, map[Op]int64{OpPut: 3, OpList: 5}))
}

func TestGeneratorsAreDeterministic(t *testing.T) {
	fs := FileSet{Seed: 1, Count: 3, Size: 100, PerDir: 2}
	again := fs
	if !bytes.Equal(fs.Data(1), again.Data(1)) || fs.UUID(1) != again.UUID(1) {
		t.Error("same file, different output")
	}
	other := fs
	other.Seed = 2
	if bytes.Equal(fs.Data(1), fs.Data(2)) || bytes.Equal(fs.Data(1), other.Data(1)) || fs.UUID(1) == fs.UUID(2) {
		t.Error("different files, same output")
	}
	if fs.Path(1) != "d00000/f0000001.bin" || fs.Path(2) != "d00001/f0000002.bin" {
		t.Errorf("paths %s, %s", fs.Path(1), fs.Path(2))
	}

	base, _ := io.ReadAll(Random(7, 10_000))
	if len(base) != 10_000 {
		t.Fatalf("Random returned %d bytes", len(base))
	}
	got, _ := io.ReadAll(WithInsert(7, 10_000, 4321, []byte("!")))
	if want := slices.Concat(base[:4321], []byte("!"), base[4321:]); !bytes.Equal(got, want) {
		t.Error("WithInsert is not the base stream plus the insert")
	}
}

// cancelDuring returns a context that is cancelled once a call is in flight.
func cancelDuring(t *testing.T, b *Instrumented, op Op) context.Context {
	ctx, cancel := context.WithCancel(t.Context())
	go func() {
		for b.Snapshot().Ops[op].InFlight == 0 {
			time.Sleep(time.Millisecond)
		}
		cancel()
	}()
	return ctx
}

func TestCancelledCallDoesNotConsumeFault(t *testing.T) {
	b := Wrap(store.NewMemory())
	f := b.Inject(&Fault{Op: OpPut, Nth: 1})
	b.SetLatency(OpPut, time.Hour)
	if err := b.Put(cancelDuring(t, b, OpPut), "a", strings.NewReader("x"), 1); !errors.Is(err, context.Canceled) {
		t.Errorf("cancelled put: %v", err)
	}
	_, err := b.PutIfAbsent(cancelDuring(t, b, OpPut), "a", []byte("x"))
	if !errors.Is(err, context.Canceled) || !errors.Is(err, store.ErrAmbiguousWrite) {
		t.Errorf("conditional put cancelled on the wire: %v", err)
	}
	done, cancel := context.WithCancel(t.Context())
	cancel()
	_, err = b.PutIfAbsent(done, "a", []byte("x"))
	if !errors.Is(err, context.Canceled) || errors.Is(err, store.ErrAmbiguousWrite) {
		t.Errorf("conditional put never sent: %v", err)
	}
	b.SetLatency(OpPut, 0)
	if f.Fired() != 0 {
		t.Error("the fault fired on a cancelled call")
	}
	if err := put(t, b, "a", "x"); !errors.Is(err, ErrInjected) || f.Fired() != 1 {
		t.Errorf("first call to arrive: %v, fired %d", err, f.Fired())
	}
}

func TestNewReadMethodsAreInstrumented(t *testing.T) {
	ctx := t.Context()
	b := Wrap(store.NewMemory())
	for i := range 2500 {
		mustPut(t, b, fmt.Sprintf("k/%04d", i), "0123456789")
	}
	b.Reset()
	rc, info, err := b.GetWithInfo(ctx, "k/0000", 2, 3)
	if err != nil {
		t.Fatal(err)
	}
	got, _ := io.ReadAll(rc)
	if s := b.Snapshot(); string(got) != "234" || info.Size != 10 || info.ETag == "" || s.InFlight != 1 {
		t.Errorf("got %q, %+v, %s", got, info, s)
	}
	rc.Close()
	if objs, err := b.ListAfter(ctx, "k/", "k/0099", 1500); err != nil || len(objs) != 1500 || objs[0].Key != "k/0100" {
		t.Errorf("ListAfter = %d objects, %v", len(objs), err)
	}
	s := b.Snapshot()
	AssertOps(t, "reads", s, map[Op]int64{OpGet: 1, OpList: 2})
	if s.BytesDown != 3 {
		t.Errorf("bytes down = %d", s.BytesDown)
	}

	b.Inject(&Fault{Op: OpGet})
	b.Inject(&Fault{Op: OpList, Match: func(k string) bool { return k == "k/" }})
	rc, info, err = b.GetWithInfo(ctx, "k/0000", 0, 0)
	if rc != nil || info != (store.ObjectInfo{}) || !errors.Is(err, ErrInjected) {
		t.Errorf("faulted GetWithInfo = %v, %+v, %v", rc, info, err)
	}
	if objs, err := b.ListAfter(ctx, "k/", "", 1); objs != nil || !errors.Is(err, ErrInjected) {
		t.Errorf("faulted ListAfter = %v, %v", objs, err)
	}
	b.SetAllLatency(20 * time.Millisecond)
	start := time.Now()
	if _, err := b.ListAfter(ctx, "none/", "", 1); err != nil || time.Since(start) < 20*time.Millisecond {
		t.Errorf("ListAfter skipped the latency: %v", err)
	}
}

func TestConditionalPuts(t *testing.T) {
	ctx := t.Context()
	b := Wrap(store.NewMemory())
	body := []byte("12345")
	etag, err := b.PutIfAbsent(ctx, "a", body)
	if err != nil || etag == "" {
		t.Fatal(etag, err)
	}
	if got, err := b.PutIfAbsent(ctx, "a", body); got != "" || !store.IsPreconditionFailed(err) {
		t.Errorf("second PutIfAbsent = %q, %v", got, err)
	}
	if _, err := b.PutIfMatch(ctx, "a", []byte("new"), etag); err != nil {
		t.Error(err)
	}
	if _, err := b.PutIfMatch(ctx, "a", body, etag); !store.IsPreconditionFailed(err) {
		t.Errorf("stale PutIfMatch: %v", err)
	}
	if _, err := b.PutIfMatch(ctx, "a", body, ""); err == nil {
		t.Error("PutIfMatch without an etag worked")
	}
	s := b.Snapshot()
	AssertOps(t, "conditional", s, map[Op]int64{OpPut: 5})
	if s.Conditional != (ConditionalStats{Stored: 2, Refused: 2, Other: 1}) ||
		s.Ops[OpPut].Errors != 3 || s.BytesUp != 4*5+3 || s.InFlight != 0 {
		t.Errorf("snapshot = %+v", s)
	}
	if d := s.Diff(s); d.Conditional != (ConditionalStats{}) {
		t.Errorf("diff = %+v", d)
	}
	b.Reset()
	if s := b.Snapshot(); s != (Snapshot{}) {
		t.Errorf("after reset = %+v", s)
	}
}

func TestConditionalPutFaults(t *testing.T) {
	for _, c := range []struct {
		name                         string
		when                         When
		err                          error
		stored, ambiguous, transient bool
	}{
		{"rejected", Before, nil, false, false, false},
		{"lost request", Before, ErrInjectedTimeout, false, true, false},
		{"409", Before, store.ErrConditionalConflict, false, false, true},
		{"lost response", After, nil, true, true, false},
		{"timed out response", After, ErrInjectedTimeout, true, true, false},
		{"contradictory error", After, store.ErrPreconditionFailed, true, true, false},
		{"deadline", Before, context.DeadlineExceeded, false, true, false},
		{"deadline after", After, context.DeadlineExceeded, true, true, false},
		{"cancelled", Before, context.Canceled, false, true, false},
		{"429", Before, minio.ErrorResponse{Code: "TooManyRequests", StatusCode: 429}, false, false, true},
		{"403", Before, minio.ErrorResponse{Code: "AccessDenied", StatusCode: 403}, false, false, false},
		{"408", Before, minio.ErrorResponse{Code: "RequestTimeout", StatusCode: 408}, false, true, false},
		{"reset", Before, syscall.ECONNRESET, false, true, false},
		{"raw network error", Before, &net.OpError{Op: "read", Net: "tcp", Err: errors.New("broken")}, false, true, false},
		{"broken off", Before, io.ErrUnexpectedEOF, false, true, false},
		{"answer without a status", Before, minio.ErrorResponse{Code: "InternalError"}, false, true, false},
		{"503", Before, minio.ErrorResponse{Code: "SlowDown", StatusCode: 503}, false, true, false},
	} {
		b := Wrap(store.NewMemory())
		b.Inject(&Fault{Op: OpPut, When: c.when, Err: c.err})
		etag, err := b.PutIfAbsent(t.Context(), "a", []byte("x"))
		_, statErr := b.Stat(t.Context(), "a")
		if etag != "" || !errors.Is(err, ErrInjected) || (statErr == nil) != c.stored ||
			errors.Is(err, store.ErrAmbiguousWrite) != c.ambiguous || store.IsTransient(err) != c.transient ||
			store.IsPreconditionFailed(err) {
			t.Errorf("%s: etag %q, stored %v, err %v", c.name, etag, statErr == nil, err)
		}
		if c.err != nil && errors.Is(err, c.err) == (c.name == "contradictory error") {
			t.Errorf("%s: cause in the chain of %v: %v", c.name, err, errors.Is(err, c.err))
		}
		if got := b.Snapshot().Conditional; got != (ConditionalStats{Other: 1}) {
			t.Errorf("%s: %+v", c.name, got)
		}
	}
	// Arguments the adapter refuses are never sent, so nothing is ambiguous.
	local := Wrap(store.NewMemory())
	f := local.Inject(&Fault{Op: OpPut, When: After})
	_, etagErr := local.PutIfMatch(t.Context(), "a", nil, "")
	_, keyErr := local.PutIfAbsent(t.Context(), "", nil)
	for _, err := range []error{etagErr, keyErr} {
		if err == nil || errors.Is(err, store.ErrAmbiguousWrite) || errors.Is(err, ErrInjected) || f.Fired() != 0 {
			t.Errorf("locally refused: %v, fired %d", err, f.Fired())
		}
	}
	// The response is lost, so the caller must not learn that it was a refusal.
	b := Wrap(store.NewMemory())
	mustPut(t, b, "a", "old")
	b.Inject(&Fault{Op: OpPut, When: After})
	if _, err := b.PutIfAbsent(t.Context(), "a", []byte("x")); !errors.Is(err, store.ErrAmbiguousWrite) || store.IsPreconditionFailed(err) {
		t.Errorf("lost refusal: %v", err)
	}
}

func TestFaultOrderAndRefusedList(t *testing.T) {
	b := Wrap(store.NewMemory())
	first := b.Inject(&Fault{Op: OpList, Nth: 1})
	second := b.Inject(&Fault{Op: OpList})
	for i := range 2 {
		if _, err := b.List(t.Context(), ""); !errors.Is(err, ErrInjected) {
			t.Errorf("list %d: %v", i, err)
		}
		if first.Fired() != 1 || second.Fired() != int64(i) {
			t.Errorf("after list %d: fired %d and %d", i, first.Fired(), second.Fired())
		}
	}
	AssertOps(t, "failed lists still cost a request", b.Snapshot(), map[Op]int64{OpList: 2})
}

// fakeBody is a body of n bytes that ends with err and records Close.
type fakeBody struct {
	n      int
	err    error
	closed int
}

func (f *fakeBody) Read(p []byte) (int, error) {
	if f.n == 0 {
		return 0, f.err
	}
	n := min(f.n, len(p))
	f.n -= n
	return n, nil
}

func (f *fakeBody) Close() error { f.closed++; return nil }

type fakeBodyBackend struct {
	store.Backend
	body *fakeBody
}

func (f fakeBodyBackend) Get(context.Context, string, int64, int64) (io.ReadCloser, error) {
	return f.body, nil
}

func TestBodyFailures(t *testing.T) {
	reset := errors.New("connection reset")
	b := Wrap(fakeBodyBackend{body: &fakeBody{n: 3, err: reset}})
	rc, err := b.Get(t.Context(), "k", 0, 0)
	if err != nil {
		t.Fatal(err)
	}
	for range 2 {
		if _, err := io.ReadAll(rc); !errors.Is(err, reset) {
			t.Errorf("read: %v", err)
		}
	}
	rc.Close()
	if s := b.Snapshot(); s.Ops[OpGet].Errors != 1 || s.BytesDown != 3 || s.InFlight != 0 {
		t.Errorf("snapshot = %+v", s)
	}

	b = Wrap(store.NewMemory())
	mustPut(t, b, "a", "0123456789")
	for _, c := range []struct {
		when  When
		after int64
		want  string
		fired int64
		errs  int64
	}{
		{BodyError, 4, "0123", 1, 1},
		{BodyError, 0, "", 1, 1},
		{BodyTruncate, 4, "0123", 1, 0},
		{BodyTruncate, 10, "0123456789", 0, 0}, // nothing to withhold
		{BodyError, 11, "0123456789", 0, 0},
	} {
		b.ClearFaults()
		b.Reset()
		f := b.Inject(&Fault{Op: OpGet, When: c.when, AfterBytes: c.after})
		rc, err := b.Get(t.Context(), "a", 0, -1)
		if err != nil {
			t.Fatal(err)
		}
		got, err := io.ReadAll(rc)
		if n, _ := rc.Read(make([]byte, 4)); n != 0 {
			t.Errorf("when %d after %d: %d bytes after the end", c.when, c.after, n)
		}
		rc.Close()
		s := b.Snapshot()
		if string(got) != c.want || errors.Is(err, ErrInjected) != (c.errs > 0) || s.BytesDown != int64(len(c.want)) ||
			s.Ops[OpGet].Errors != c.errs || s.InFlight != 0 {
			t.Errorf("when %d after %d: got %q, %v, %s", c.when, c.after, got, err, s)
		}
		if f.Fired() != c.fired {
			t.Errorf("fault after %d fired %d times", c.after, f.Fired())
		}
	}
}

func TestAfterFaultClosesInnerBody(t *testing.T) {
	inner := &fakeBody{n: 3, err: io.EOF}
	b := Wrap(fakeBodyBackend{body: inner})
	b.Inject(&Fault{Op: OpGet, When: After})
	if _, err := b.Get(t.Context(), "k", 0, 0); !errors.Is(err, ErrInjected) || inner.closed != 1 {
		t.Errorf("err %v, inner body closed %d times", err, inner.closed)
	}
}

func TestAfterFaultHidesTheRealError(t *testing.T) {
	b := Wrap(store.NewMemory())
	b.Inject(&Fault{Op: OpStat, When: After})
	b.Inject(&Fault{Op: OpGet, When: After})
	_, statErr := b.Stat(t.Context(), "missing")
	_, getErr := b.Get(t.Context(), "missing", 0, 0)
	for _, err := range []error{statErr, getErr} {
		if !errors.Is(err, ErrInjected) || store.IsNotFound(err) {
			t.Errorf("err = %v", err)
		}
	}
	if s := b.Snapshot(); s.InFlight != 0 {
		t.Errorf("in flight = %d", s.InFlight)
	}
}

func TestResetKeepsOpenRequests(t *testing.T) {
	b := Wrap(store.NewMemory())
	mustPut(t, b, "a", "x")
	var open []io.Closer
	for range 3 {
		rc, err := b.Get(t.Context(), "a", 0, 0)
		if err != nil {
			t.Fatal(err)
		}
		open = append(open, rc)
	}
	open[0].Close()
	b.Reset()
	s := b.Snapshot()
	if g := s.Ops[OpGet]; g != (OpStats{InFlight: 2, Peak: 2}) || s.InFlight != 2 || s.Peak != 2 {
		t.Errorf("after reset: %+v", s)
	}
	open[1].Close()
	open[2].Close()
	if s := b.Snapshot(); s.InFlight != 0 || s.Ops[OpGet].InFlight != 0 {
		t.Errorf("after close: %+v", s)
	}
}

func TestImpossibleFaultPanics(t *testing.T) {
	for _, f := range []*Fault{{Op: numOps}, {Op: OpPut, When: BodyError}, {Op: OpGet, When: BodyTruncate + 1}} {
		func() {
			defer func() {
				if recover() == nil {
					t.Errorf("Inject accepted op %s, when %d", f.Op, f.When)
				}
			}()
			Wrap(store.NewMemory()).Inject(f)
		}()
	}
}

func onePack(t *testing.T, kind pack.Kind) string {
	t.Helper()
	b, err := pack.NewBuilder(kind)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := b.Add([]byte("x")); err != nil {
		t.Fatal(err)
	}
	obj, err := b.Seal()
	if err != nil {
		t.Fatal(err)
	}
	return string(obj)
}

// A read error is not lost because a gate looked at the start of the body.
func TestPeekKeepsReadErrors(t *testing.T) {
	for n, want := range map[int]string{0: "", 5: "xxxxx", headSize - 1: "xxxxxxxxxxxxxxx", headSize: "xxxxxxxxxxxxxxxx", 40: strings.Repeat("x", 40)} {
		broken, left := errors.New("broken"), n
		once := false
		body := readerFunc(func(p []byte) (int, error) {
			if left > 0 {
				m := copy(p, strings.Repeat("x", left))
				left -= m
				return m, nil
			}
			if once { // like a connection that says so only one time
				return 0, io.EOF
			}
			once = true
			return 0, broken
		})
		b := Wrap(store.NewMemory())
		b.SetGate(&Gate{Op: OpGet, Want: 1, Timeout: time.Second})
		r, head := b.peek(body)
		got, err := io.ReadAll(r)
		if string(got) != want || err != broken || string(head) != want[:min(n, headSize)] {
			t.Errorf("%d bytes: read %q with %v, head %q", n, got, err, head)
		}
	}
}

// Only the header tells a metadata pack, and looking at it is not a request.
func TestIsMetaPack(t *testing.T) {
	b := Wrap(store.NewMemory())
	mustPut(t, b, "spaces/s/v3/packs/m", onePack(t, pack.KindMeta))
	mustPut(t, b, "spaces/s/v3/packs/d", onePack(t, pack.KindData))
	mustPut(t, b, "spaces/s/v3/packs/short", "x")
	mustPut(t, b, "spaces/s/v3/log/m", onePack(t, pack.KindMeta))
	b.Reset()
	for key, want := range map[string]bool{"packs/m": true, "packs/d": false, "packs/short": false, "packs/none": false, "log/m": false} {
		if b.IsMetaPack("spaces/s/v3/"+key) != want {
			t.Errorf("%s: not %v", key, want)
		}
	}
	if n := b.Snapshot().Requests(); n != 0 {
		t.Errorf("%d requests", n)
	}
}

// The gate must accept exactly Want, on a machine of any speed.
func TestGate(t *testing.T) {
	data, metadata := onePack(t, pack.KindData), onePack(t, pack.KindMeta)
	for _, c := range []struct {
		workers int
		timeout time.Duration
		ok      bool
	}{
		{4, time.Minute, true},
		{3, 300 * time.Millisecond, false},
		{5, time.Minute, false},
	} {
		b := Wrap(store.NewMemory())
		gate := b.SetGate(&Gate{Op: OpPut, Match: IsDataPack, Want: 4, Timeout: c.timeout, Linger: 500 * time.Millisecond})
		mustPut(t, b, "spaces/s/v3/log/1", data) // these are neither held nor counted
		mustPut(t, b, "spaces/s/v3/packs/meta", metadata)
		mustPut(t, b, "spaces/s/v3/packs/short", "x")
		if gate.Peak() != 0 {
			t.Error("the gate counted something other than a data pack")
		}
		jobs := make(chan int)
		var wg sync.WaitGroup
		for range c.workers {
			wg.Go(func() {
				for i := range jobs {
					key := fmt.Sprintf("spaces/s/v3/packs/%d", i)
					if err := b.Put(context.Background(), key, strings.NewReader(data), int64(len(data))); err != nil {
						t.Error(err)
					}
				}
			})
		}
		for i := range 12 {
			jobs <- i
		}
		close(jobs)
		wg.Wait()
		if got := b.Snapshot().BytesUp; got != int64(13*len(data)+len(metadata)+1) {
			t.Errorf("bytes up = %d", got) // looking at the header must not lose or repeat any
		}
		if err := gate.Check(); (err == nil) != c.ok || gate.Peak() != c.workers {
			t.Errorf("%d workers: %v, peak %d", c.workers, err, gate.Peak())
		}
	}
	// The timeout does not cut the linger short once Want is reached.
	lingering := Wrap(store.NewMemory())
	lingering.SetGate(&Gate{Op: OpPut, Want: 1, Timeout: time.Millisecond, Linger: 100 * time.Millisecond})
	start := time.Now()
	mustPut(t, lingering, "a", "x")
	if d := time.Since(start); d < 100*time.Millisecond {
		t.Errorf("held for %v", d)
	}
	// Every arrival restarts the linger: a surplus request that shows up within
	// the linger of the previous one is caught, however late that is in total.
	slow := Wrap(store.NewMemory())
	gate := slow.SetGate(&Gate{Op: OpPut, Want: 1, Timeout: time.Minute, Linger: 600 * time.Millisecond})
	var wg sync.WaitGroup
	for i := range 4 {
		wg.Go(func() {
			time.Sleep(time.Duration(i) * 300 * time.Millisecond) // the last after 900 ms
			_ = slow.Put(context.Background(), fmt.Sprint(i), strings.NewReader("x"), 1)
		})
	}
	wg.Wait()
	if gate.Peak() != 4 || gate.Check() == nil {
		t.Errorf("slow surplus: peak %d, %v", gate.Peak(), gate.Check())
	}
	// But not for ever: arrivals that never end do not keep the gate closed.
	endless := Wrap(store.NewMemory())
	endless.SetGate(&Gate{Op: OpPut, Want: 1, Timeout: time.Minute, Linger: 20 * time.Millisecond})
	first := make(chan struct{})
	go func() {
		defer close(first)
		_ = endless.Put(context.Background(), "a", strings.NewReader("x"), 1)
	}()
	giveUp := time.After(20 * time.Second)
	for held := true; held; {
		wg.Go(func() { _ = endless.Put(context.Background(), "b", strings.NewReader("x"), 1) })
		select {
		case <-first:
			held = false
		case <-giveUp:
			t.Fatal("the gate stays closed")
		case <-time.After(time.Millisecond):
		}
	}
	wg.Wait()
	// A cancelled call leaves the gate.
	b := Wrap(store.NewMemory())
	b.SetGate(&Gate{Op: OpPut, Want: 2, Timeout: time.Hour})
	if err := b.Put(cancelDuring(t, b, OpPut), "a", strings.NewReader("x"), 1); !errors.Is(err, context.Canceled) {
		t.Errorf("cancelled at the gate: %v", err)
	}
}
