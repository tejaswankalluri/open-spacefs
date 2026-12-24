package scaletest

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"reflect"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/tejaswankalluri/open-spacefs/internal/store"
)

var _ store.Backend = (*Instrumented)(nil)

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
	d := b.Snapshot().Diff(s)
	AssertOps(t, "diff", d, map[Op]int64{OpPut: 1})
	if d.BytesUp != 3 || d.BytesDown != 0 || d.ListPages != 0 {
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

	b.SetAllLatency(time.Hour)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if err := b.Delete(ctx, "a"); !errors.Is(err, context.Canceled) {
		t.Errorf("cancelled delete: %v", err)
	}
	b.SetAllLatency(0)
	if _, err := b.Stat(t.Context(), "a"); err != nil {
		t.Errorf("a cancelled delete took effect: %v", err)
	}
	if s := b.Snapshot(); s.InFlight != 0 || s.Ops[OpDelete].Errors != 1 {
		t.Errorf("snapshot = %+v", s)
	}
}

func TestFaultBeforeAndAfter(t *testing.T) {
	ctx := t.Context()
	b := Wrap(store.NewMemory())
	has := func(key string) bool {
		_, err := b.Backend.Stat(ctx, key)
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

// TestBackendMethodsAreInstrumented skips, naming the methods, when
// store.Backend has grown methods that Instrumented does not count. It does
// not fail so that a change to the interface can merge on its own.
func TestBackendMethodsAreInstrumented(t *testing.T) {
	counted := []string{"Probe", "Put", "Get", "Stat", "Delete", "List", "Close"} // Close is not a request
	var missing []string
	typ := reflect.TypeFor[store.Backend]()
	for i := range typ.NumMethod() {
		if name := typ.Method(i).Name; !slices.Contains(counted, name) {
			missing = append(missing, name)
		}
	}
	if len(missing) > 0 {
		t.Skipf("NOT COUNTED by Instrumented, wrap them in backend.go: %v", missing)
	}
}

type fakeTB struct{ msgs []string }

func (f *fakeTB) Helper()                        {}
func (f *fakeTB) Errorf(format string, a ...any) { f.msgs = append(f.msgs, fmt.Sprintf(format, a...)) }

func TestBudgetAssertions(t *testing.T) {
	var s Snapshot
	s.Ops[OpPut].Count = 3
	s.Ops[OpList].Count = 1
	s.ListPages = 5
	s.BytesUp = 100
	cases := []struct {
		name string
		bu   Budget
		want int
	}{
		{"at the limit", Budget{Requests: 8, Ops: map[Op]int64{OpPut: 3, OpGet: 0}, BytesUp: 100, BytesDown: 1}, 0},
		{"over everywhere", Budget{Requests: 7, Ops: map[Op]int64{OpPut: 2, OpList: 0}, BytesUp: 99}, 4},
		{"no limits", Budget{}, 1},
	}
	for _, c := range cases {
		var f fakeTB
		AssertBudget(&f, c.name, s, c.bu)
		if len(f.msgs) != c.want {
			t.Errorf("%s: %d failures, want %d: %q", c.name, len(f.msgs), c.want, f.msgs)
		}
	}
	var f fakeTB
	AssertOps(&f, "exact", s, map[Op]int64{OpPut: 3}) // the LIST is unexpected
	if len(f.msgs) != 1 {
		t.Errorf("AssertOps failures: %q", f.msgs)
	}
}

func TestGeneratorsAreDeterministic(t *testing.T) {
	fs := FileSet{Seed: 1, Count: 3, Size: 100, PerDir: 2}
	if !bytes.Equal(fs.Data(1), fs.Data(1)) || fs.UUID(1) != fs.UUID(1) {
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
