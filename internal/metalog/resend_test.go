package metalog

import (
	"context"
	"errors"
	"io"
	"net/url"
	"sync/atomic"
	"testing"
	"time"

	"github.com/tejaswankalluri/open-spacefs/internal/store"
)

// flaky is a Backend whose network can be down for PUTs and for reads of ROOT.
type flaky struct {
	store.Backend
	noPut, noRoot bool
	onLost        func() // once, after a PUT got no answer
	puts, roots   atomic.Int64
}

func (f *flaky) PutIfAbsent(ctx context.Context, key string, body []byte) (string, error) {
	f.puts.Add(1)
	if f.noPut {
		if g := f.onLost; g != nil {
			f.onLost = nil
			g()
		}
		return "", lostErr()
	}
	return f.Backend.PutIfAbsent(ctx, key, body)
}

func (f *flaky) GetWithInfo(ctx context.Context, key string, off, n int64) (io.ReadCloser, store.ObjectInfo, error) {
	if key == RootKey(testSpace) {
		f.roots.Add(1)
		if f.noRoot {
			return nil, store.ObjectInfo{}, &url.Error{Op: "Get", URL: "x", Err: errors.New("network is unreachable")}
		}
	}
	return f.Backend.GetWithInfo(ctx, key, off, n)
}

type resendWorld struct {
	mem   *store.Memory
	f     *flaky
	clock *testClock
	w, m  *machine
}

func newResendWorld(t *testing.T) *resendWorld {
	x := &resendWorld{mem: newSpace(t), clock: &testClock{}}
	x.w = newMachine(t, x.mem, "W")
	x.w.do(newFile(RootIno, "a", "x"))
	x.w.do(newFile(RootIno, "b", "x"))
	x.f = &flaky{Backend: x.mem}
	x.m = newMachine(t, x.f, "M", func(l *Log) {
		l.clock = x.clock.now
		l.retry = retry{attempts: 3, first: time.Millisecond, most: time.Millisecond, timeout: time.Second}
	})
	x.m.sync()
	return x
}

// TestResendAfterRemoval: a segment is pending while the machine sleeps, and the
// drive is not the same afterwards. It must not be sent there, but what became of
// the first attempt is as unknown as before.
func TestResendAfterRemoval(t *testing.T) {
	setRoot := func(t *testing.T, x *resendWorld, data []byte) {
		old := must[*StoredRoot](t)(LoadRoot(t.Context(), x.mem, testSpace))
		must[string](t)(x.mem.PutIfMatch(t.Context(), RootKey(testSpace), data, old.ETag))
	}
	wipe := func(t *testing.T, x *resendWorld) {
		for _, o := range must[[]store.ObjectInfo](t)(x.mem.List(t.Context(), Prefix(testSpace))) {
			check(t, x.mem.Delete(t.Context(), o.Key))
		}
	}
	for name, c := range map[string]struct {
		change func(*testing.T, *resendWorld)
		want   error
	}{
		"being removed": {func(t *testing.T, x *resendWorld) {
			setRoot(t, x, removedRoot(t))
			lose(t, x.mem, 1, 2)
		}, ErrUnsupported},
		"gone": {wipe, ErrNoLog},
		"made again": {func(t *testing.T, x *resendWorld) {
			wipe(t, x)
			must[*StoredRoot](t)(CreateRoot(t.Context(), x.mem, testSpace))
			w := newMachine(t, x.mem, "W2")
			w.do(newFile(RootIno, "a", "x"))
			w.do(newFile(RootIno, "b", "x"))
		}, ErrForked},
		"damaged ROOT": {func(t *testing.T, x *resendWorld) { setRoot(t, x, []byte("{")) }, ErrCorrupt},
		"truncated": {func(t *testing.T, x *resendWorld) {
			for range 3 {
				x.w.do(newFile(RootIno, "c", "x"))
			}
			truncate(t, x.mem, x.w.st, 5, true)
		}, ErrNeedCheckpoint},
	} {
		for _, inside := range []bool{false, true} {
			t.Run(name+map[bool]string{false: ", between commits", true: ", between attempts"}[inside], func(t *testing.T) {
				x := newResendWorld(t)
				back := func() {
					x.clock.off.Add(int64(3 * time.Hour))
					c.change(t, x)
					x.f.noPut = false
				}
				req := Request{ID: x.m.id(), Ops: []Op{newFile(RootIno, "f", "x")}}
				x.f.noPut = true
				if inside {
					x.f.onLost = back
				}
				_, err := x.m.l.Commit(t.Context(), req)
				wantErr(t, err, ErrOutcomeUnknown)
				if !inside {
					back()
				}
				req.Resubmit = true
				sent := must[[]store.ObjectInfo](t)(x.mem.List(t.Context(), LogPrefix(testSpace)))
				for range 3 {
					_, err = x.m.l.Commit(t.Context(), req)
					wantErr(t, err, c.want)
					wantErr(t, err, ErrOutcomeUnknown)
				}
				// A transaction that was never sent is not in doubt.
				_, err = x.m.l.Commit(t.Context(), Request{ID: TxnID{NewID(), 1}, Ops: []Op{newFile(RootIno, "g", "x")}})
				wantErr(t, err, c.want)
				if errors.Is(err, ErrOutcomeUnknown) {
					t.Errorf("never sent, but %v", err)
				}
				if now := must[[]store.ObjectInfo](t)(x.mem.List(t.Context(), LogPrefix(testSpace))); len(now) != len(sent) {
					t.Errorf("%d segments became %d", len(sent), len(now))
				}
				if _, err := x.mem.Stat(t.Context(), SegmentKey(testSpace, 3)); !store.IsNotFound(err) {
					t.Errorf("a stray segment: %v", err)
				}
			})
		}
	}
}

// TestResendOffline: a long outage changes nothing. The same segment is tried as
// often as ever, and lands once when the network is back.
func TestResendOffline(t *testing.T) {
	x := newResendWorld(t)
	req := Request{ID: x.m.id(), Ops: []Op{newFile(RootIno, "f", "x")}}
	x.f.noPut, x.f.noRoot = true, true
	_, err := x.m.l.Commit(t.Context(), req)
	wantErr(t, err, ErrOutcomeUnknown)
	req.Resubmit = true
	p := x.m.l.pending
	x.clock.off.Add(int64(3 * time.Hour))

	for range 2 {
		x.f.puts.Store(0)
		x.f.roots.Store(0)
		_, err = x.m.l.Commit(t.Context(), req)
		wantErr(t, err, ErrOutcomeUnknown)
		if n := x.f.puts.Load() + x.f.roots.Load(); n != 3 {
			t.Errorf("%d attempts, want 3", n)
		}
		x.f.noPut = false // the network comes back for some requests first
	}
	if x.f.puts.Load() != 0 || x.m.l.pending != p {
		t.Errorf("%d PUTs without knowing ROOT, pending %p, was %p", x.f.puts.Load(), x.m.l.pending, p)
	}

	x.f.noRoot = false
	x.f.roots.Store(0)
	if res := must[Result](t)(x.m.l.Commit(t.Context(), req)); res.Seq != 3 {
		t.Errorf("landed at %d", res.Seq)
	}
	if x.f.roots.Load() != 1 || x.f.puts.Load() != 1 {
		t.Errorf("%d reads of ROOT and %d PUTs, want 1 of each", x.f.roots.Load(), x.f.puts.Load())
	}
	if got := readLog(t, x.mem); len(got) != 3 || got[2].Nonce != p.seg.Nonce {
		t.Errorf("%d segments, and the last is not the pending one", len(got))
	}
}

// TestResendCost: while ROOT is new enough, sending again does not read it.
func TestResendCost(t *testing.T) {
	x := newResendWorld(t)
	req := Request{ID: x.m.id(), Ops: []Op{newFile(RootIno, "f", "x")}}
	x.f.noPut = true
	x.f.roots.Store(0)
	_, err := x.m.l.Commit(t.Context(), req)
	wantErr(t, err, ErrOutcomeUnknown)
	req.Resubmit = true
	x.f.noPut = false
	x.clock.off.Add(int64(RootMaxAge - time.Minute))
	must[Result](t)(x.m.l.Commit(t.Context(), req))
	if n := x.f.roots.Load(); n != 0 {
		t.Errorf("ROOT was read %d times", n)
	}
}
