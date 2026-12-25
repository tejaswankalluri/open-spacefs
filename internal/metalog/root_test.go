package metalog

import (
	"bytes"
	"context"
	"errors"
	"os"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/tejaswankalluri/open-spacefs/internal/store"
)

func TestMain(m *testing.M) {
	rootRetry = fastRetry
	rootRetry.attempts = 100
	os.Exit(m.Run())
}

func testRoot() *Root {
	return &Root{
		LogID: fill16(1), Rev: 9, Updates: []ID{fill16(2), fill16(3)}, LogFloor: 40, LogFloorAt: 1766620800000,
		Checkpoint: &Checkpoint{Seq: 50, Nonce: fill16(4), Root: testRef(fill16(5), "page", 100)},
		GC:         &Lease{Owner: fill16(6), Epoch: 3, Expires: 1766620900000},
	}
}

// goldenRoot is format 1. If this changes, existing spaces cannot be opened.
const goldenRoot = `{"magic":"open-spacefs root","format":1,"sha256":"SUM","body":{"log_id":"01010101010101010101010101010101","rev":9,"updates":["02020202020202020202020202020202","03030303030303030303030303030303"],"checkpoint":{"seq":50,"nonce":"04040404040404040404040404040404","root":{"hash":"5e5e6b1d8e5b0dd2d1b4a1f8","pack":"05050505050505050505050505050505","off":16,"stored_len":100,"len":100,"codec":0,"cipher":0}},"log_floor":40,"log_floor_at":1766620800000,"gc":{"owner":"06060606060606060606060606060606","epoch":3,"expires":1766620900000}}}`

func TestRootCodec(t *testing.T) {
	r := testRoot()
	b := must[[]byte](t)(EncodeRoot(r))
	want := strings.Replace(goldenRoot, "5e5e6b1d8e5b0dd2d1b4a1f8", r.Checkpoint.Root.Hash.String(), 1)
	body := want[strings.Index(want, `"body":`)+7 : len(want)-1]
	want = strings.Replace(want, "SUM", rootSum(1, []byte(body)), 1)
	if string(b) != want {
		t.Errorf("got  %s\nwant %s", b, want)
	}
	if got := must[*Root](t)(DecodeRoot(b)); !reflect.DeepEqual(got, r) {
		t.Errorf("got %+v", got)
	}
	for i := range len(b) * 8 {
		bad := bytes.Clone(b)
		bad[i/8] ^= 1 << (i % 8)
		if _, err := DecodeRoot(bad); !errors.Is(err, ErrCorrupt) {
			t.Fatalf("bit %d of byte %d (%q) flipped: %v", i%8, i/8, b[i/8], err)
		}
	}
	for n := range len(b) {
		if _, err := DecodeRoot(b[:n]); !errors.Is(err, ErrCorrupt) {
			t.Fatalf("cut to %d bytes: %v", n, err)
		}
	}
	seal := func(format, body string) []byte {
		n := 1
		if format == "2" {
			n = 2
		}
		return []byte(`{"magic":"open-spacefs root","format":` + format + `,"sha256":"` + rootSum(n, []byte(body)) + `","body":` + body + `}`)
	}
	for name, bad := range map[string][]byte{
		"newer format":  seal("2", `{"anything":[1]}`),
		"unknown field": seal("1", strings.Replace(body, `{`, `{"new":1,`, 1)),
	} {
		_, err := DecodeRoot(bad)
		if !errors.Is(err, ErrUnsupported) || errors.Is(err, ErrCorrupt) {
			t.Errorf("%s: %v", name, err)
		}
	}
	_, err := DecodeRoot(seal("1", strings.Replace(body, `"log_floor":40`, `"log_floor":51`, 1)))
	wantErr(t, err, ErrCorrupt) // above the checkpoint: the log could be empty
}

func FuzzDecodeRoot(f *testing.F) {
	b := must[[]byte](f)(EncodeRoot(testRoot()))
	f.Add(b)
	f.Fuzz(func(t *testing.T, b []byte) {
		check := func(b []byte) {
			r, err := DecodeRoot(b)
			if err != nil {
				if errors.Is(err, ErrCorrupt) == errors.Is(err, ErrUnsupported) {
					t.Fatalf("error is neither or both: %v", err)
				}
				return
			}
			if _, err := EncodeRoot(r); err != nil {
				t.Fatal(err)
			}
		}
		check(b)
		check([]byte(`{"magic":"open-spacefs root","format":1,"sha256":"` + rootSum(1, b) + `","body":` + string(b) + `}`))
	})
}

func TestCreateRootRace(t *testing.T) {
	f := &faulty{Backend: store.NewMemory(), lostAfter: 30, lostBefore: 20, conflict: 10}
	var wg sync.WaitGroup
	roots := make([]*StoredRoot, 10)
	for i := range roots {
		wg.Go(func() {
			var err error
			if roots[i], err = CreateRoot(context.Background(), f, testSpace); err != nil {
				t.Error(err)
			}
		})
	}
	wg.Wait()
	now := must[*StoredRoot](t)(LoadRoot(t.Context(), f, testSpace))
	for i, r := range roots {
		if r == nil || r.LogID != now.LogID || r.ETag != now.ETag {
			t.Errorf("creator %d has %+v", i, r)
		}
	}
}

func TestUpdateRoot(t *testing.T) {
	b := newSpace(t)
	ctx := t.Context()
	r1 := must[*StoredRoot](t)(LoadRoot(ctx, b, testSpace))
	lease := func(epoch uint64) func(*Root) error {
		return func(r *Root) error { r.GC = &Lease{Owner: fill16(9), Epoch: epoch, Expires: 1}; return nil }
	}
	nothing := func(*Root) error { return nil }
	r2 := must[*StoredRoot](t)(UpdateRoot(ctx, b, testSpace, r1, lease(1)))
	r3 := must[*StoredRoot](t)(UpdateRoot(ctx, b, testSpace, r2, nothing))
	if r3.ETag == r2.ETag || r3.Rev != 3 || r3.GC.Epoch != 1 {
		t.Fatalf("%+v", r3)
	}
	_, err := UpdateRoot(ctx, b, testSpace, r2, lease(2))
	wantErr(t, err, ErrRootChanged)
	if r2.GC.Epoch != 1 {
		t.Error("the caller's root was changed")
	}

	// The answer is lost, and another writer builds on the update before this
	// one looks again: it still learns that its update landed.
	f := &faulty{Backend: b}
	calls := 0
	f.onPut(func(key string, body []byte) error {
		if calls++; calls > 1 {
			return nil
		}
		must[string](t)(b.PutIfMatch(ctx, key, body, r3.ETag))
		cur := must[*StoredRoot](t)(LoadRoot(ctx, b, testSpace))
		must[*StoredRoot](t)(UpdateRoot(ctx, b, testSpace, cur, nothing))
		return lostErr()
	})
	r5 := must[*StoredRoot](t)(UpdateRoot(ctx, f, testSpace, r3, lease(5)))
	if r5.Rev != 5 || r5.GC.Epoch != 5 {
		t.Errorf("%+v", r5)
	}

	// So many updates later that the history no longer tells.
	calls = 0
	cur := r5
	f.onPut(func(key string, body []byte) error {
		if calls++; calls > 1 {
			return nil
		}
		must[string](t)(b.PutIfMatch(ctx, key, body, r5.ETag))
		for range rootHistory + 1 {
			cur = must[*StoredRoot](t)(LoadRoot(ctx, b, testSpace))
			cur = must[*StoredRoot](t)(UpdateRoot(ctx, b, testSpace, cur, nothing))
		}
		return lostErr()
	})
	_, err = UpdateRoot(ctx, f, testSpace, r5, nothing)
	wantErr(t, err, ErrOutcomeUnknown)

	set := func(seq, floor uint64) func(*Root) error {
		return func(r *Root) error {
			r.Checkpoint = &Checkpoint{Seq: seq, Nonce: fill16(1), Root: testRef(fill16(5), "p", 9)}
			if floor != r.LogFloor {
				r.LogFloor = floor
				r.LogFloorAt = cur.At.UnixMilli()
			}
			return nil
		}
	}
	_, err = UpdateRoot(ctx, b, testSpace, cur, func(r *Root) error { _ = set(5, 5)(r); r.LogFloorAt = 0; return nil })
	wantErr(t, err, ErrInvalid) // the first floor needs a time, too
	_, err = UpdateRoot(ctx, b, testSpace, cur, set(5, 6))
	wantErr(t, err, ErrInvalid)
	cur = must[*StoredRoot](t)(UpdateRoot(ctx, b, testSpace, cur, set(5, 5)))
	_, err = UpdateRoot(ctx, b, testSpace, cur, set(5, 4))
	wantErr(t, err, ErrInvalid)
	_, err = UpdateRoot(ctx, b, testSpace, cur, set(4, 4))
	wantErr(t, err, ErrInvalid)

	// The floor may rise again only when the segments below it can be gone.
	first := cur.LogFloorAt
	b.SetClock(func() time.Time { return time.UnixMilli(first).Add(TruncateGrace) })
	cur = must[*StoredRoot](t)(LoadRoot(ctx, b, testSpace))
	raise := func(floor uint64, later time.Duration) func(*Root) error {
		return func(r *Root) error {
			r.Checkpoint.Seq, r.LogFloor, r.LogFloorAt = 9, floor, r.LogFloorAt+later.Milliseconds()
			return nil
		}
	}
	for name, change := range map[string]func(*Root) error{
		"without a new time":   raise(6, 0),
		"too soon":             raise(6, TruncateGrace-time.Second),
		"new time, same floor": raise(5, TruncateGrace),
		"long ago":             func(r *Root) error { _ = raise(6, 0)(r); r.LogFloorAt = 1; return nil },
		"in the future":        raise(6, TruncateGrace+MaxClockError+time.Second),
	} {
		if _, err := UpdateRoot(ctx, b, testSpace, cur, change); !errors.Is(err, ErrInvalid) {
			t.Errorf("%s: %v", name, err)
		}
	}
	unknown := *cur
	unknown.At = time.Time{}
	_, err = UpdateRoot(ctx, b, testSpace, &unknown, raise(6, TruncateGrace))
	wantErr(t, err, ErrClock)
	must[*StoredRoot](t)(UpdateRoot(ctx, b, testSpace, cur, raise(6, TruncateGrace)))
	_, err = LoadRoot(ctx, b, "nowhere")
	wantErr(t, err, ErrNoLog)
}

func TestRootCounter(t *testing.T) {
	f := &faulty{Backend: newSpace(t), lostAfter: 20, lostBefore: 10, conflict: 10, repeated: 10}
	var wg sync.WaitGroup
	for range 4 {
		wg.Go(func() {
			for n := 0; n < 5; {
				cur, err := LoadRoot(context.Background(), f, testSpace)
				if err == nil {
					_, err = UpdateRoot(context.Background(), f, testSpace, cur, func(r *Root) error {
						if r.GC == nil {
							r.GC = &Lease{Owner: fill16(1)}
						}
						r.GC.Epoch++
						return nil
					})
				}
				if err == nil {
					n++
				} else if !errors.Is(err, ErrRootChanged) {
					t.Error(err)
					return
				}
			}
		})
	}
	wg.Wait()
	r := must[*StoredRoot](t)(LoadRoot(t.Context(), f, testSpace))
	if r.GC.Epoch != 20 || r.Rev != 21 {
		t.Errorf("20 increments gave %d at revision %d", r.GC.Epoch, r.Rev)
	}
}
