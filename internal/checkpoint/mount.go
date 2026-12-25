package checkpoint

import (
	"bytes"
	"context"
	"errors"
	"io"
	"sync/atomic"
	"time"

	"golang.org/x/sync/errgroup"

	"github.com/tejaswankalluri/open-spacefs/internal/metalog"
	"github.com/tejaswankalluri/open-spacefs/internal/store"
)

const (
	// warmSegments is how many segments after the checkpoint are fetched at once
	// with it. DefaultPolicy hardly lets it get more.
	warmSegments = 1000
	warmBytes    = 32 << 20
	// warmParallel is how many of them. A drive that was idle has fewer, see
	// DefaultPolicy, so all of them come in one round trip.
	warmParallel = 40
	// listMaxAge is how old the listing may be that a Log gets from warm.
	listMaxAge = 10 * time.Second
	// openAttempts is how often Open and Mount start again because ROOT has changed
	// under them.
	openAttempts = 3
)

// Mount opens the State and the Log of a space and catches up. While the
// checkpoint is loading it gets the segments after it, so that a mount takes four
// round trips more or less: ROOT, the checkpoint, what its hot part did not have,
// and ROOT again with a listing.
//
// ROOT is read again because the machine may have slept for days meanwhile. The
// Log trusts the ROOT it gets for metalog.RootMaxAge, and the segments after an old
// one may have been deleted, and their numbers be free again.
func Mount(ctx context.Context, cfg Config) (s *State, l *metalog.Log, err error) {
	err = again(ctx, cfg.Store, func(root *metalog.StoredRoot) error {
		s, l, err = mount(ctx, cfg, root)
		return err
	})
	return s, l, err
}

// again calls fn with ROOT, and once more if it fails and ROOT names other
// segments or another checkpoint by now: then what was missing or did not fit may
// just have been deleted.
func again(ctx context.Context, st Store, fn func(*metalog.StoredRoot) error) error {
	root, err := metalog.LoadRoot(ctx, st.Backend, st.Space)
	if err != nil {
		return err
	}
	for n := 1; ; n++ {
		err := fn(root)
		if err == nil || n == openAttempts || ctx.Err() != nil {
			return err
		}
		now, rerr := metalog.LoadRoot(ctx, st.Backend, st.Space)
		if rerr != nil || now.LogFloor == root.LogFloor && sameCheckpoint(now, root) {
			return err
		}
		root = now
	}
}

// sameCheckpoint reports whether both are of one log and name one checkpoint, or
// none. A space that was deleted and made again has another log.
func sameCheckpoint(a, b *metalog.StoredRoot) bool {
	x, y := a.Checkpoint, b.Checkpoint
	return a.LogID == b.LogID && (x == y || x != nil && y != nil && *x == *y)
}

func mount(ctx context.Context, cfg Config, root *metalog.StoredRoot) (*State, *metalog.Log, error) {
	s, pos, err := newState(ctx, cfg)
	if err != nil {
		return nil, nil, err
	}
	fail := func(err error) (*State, *metalog.Log, error) { return nil, nil, errors.Join(err, s.Close()) }
	from := pos.Seq
	if ck := root.Checkpoint; ck != nil {
		from = max(from, ck.Seq)
	}
	w := &warm{Backend: cfg.Backend, space: cfg.Space}
	h := &heat{ctx: ctx, after: metalog.SegmentKey(cfg.Space, from), segs: map[string]object{}}
	g, gctx := errgroup.WithContext(ctx)
	g.Go(func() error {
		h.fetch(gctx, cfg.Backend, cfg.Space, from)
		return nil
	})
	g.Go(func() error { return s.attach(gctx, root, pos) })
	if err := g.Wait(); err != nil {
		return fail(err)
	}
	w.heat.Store(h)
	defer w.heat.Store(nil)
	l, err := metalog.Open(ctx, metalog.Config{Backend: w, Space: cfg.Space, Host: cfg.Host, State: s})
	if err != nil {
		return fail(err)
	}
	if err := l.CatchUp(ctx); err != nil {
		done, cancel := context.WithCancel(ctx)
		cancel()
		_ = l.Close(done)
		return fail(err)
	}
	return s, l, nil
}

type object struct {
	data []byte
	info store.ObjectInfo
}

// warm answers the first requests of a Log from what was fetched a moment ago.
// After Mount it only passes on.
type warm struct {
	store.Backend
	space string
	heat  atomic.Pointer[heat]
}

// heat has segments that were read before the Log has read ROOT. That is safe,
// however long ago it was: segments are only deleted below the floor, and the
// floor never goes back. So if that ROOT has the floor at or below a segment, then
// nothing of that number had been deleted when it was read. ROOT itself is never
// served from here, and a listing only if it was asked for after ROOT.
type heat struct {
	ctx     context.Context
	after   string // of the listing
	segs    map[string]object
	listing atomic.Pointer[listing]
}

// listing is one that runs at the same time as a request for ROOT.
type listing struct {
	start time.Time
	done  chan struct{}
	objs  []store.ObjectInfo
	err   error
}

// fetch gets segments. If something fails the Log does it itself, also if one is
// damaged: then it is read once more.
func (h *heat) fetch(ctx context.Context, b store.Backend, space string, seq uint64) {
	list, err := b.ListAfter(ctx, metalog.LogPrefix(space), h.after, 1000)
	if err != nil {
		return
	}
	objs := make([]object, min(len(list), warmSegments))
	var g errgroup.Group
	g.SetLimit(warmParallel)
	var size int64
	for i := range objs {
		if size += list[i].Size; size > warmBytes {
			break
		}
		g.Go(func() error {
			rc, info, err := b.GetWithInfo(ctx, list[i].Key, 0, 0)
			if err != nil {
				return nil
			}
			defer rc.Close()
			if info.Size != list[i].Size {
				return nil
			}
			data := make([]byte, info.Size)
			if _, err := io.ReadFull(rc, data); err != nil {
				return nil
			}
			if _, err := metalog.DecodeSegment(data, seq+1+uint64(i)); err == nil {
				objs[i] = object{data, info}
			}
			return nil
		})
	}
	_ = g.Wait()
	for i, o := range objs {
		if o.data != nil {
			h.segs[list[i].Key] = o
		}
	}
}

func (w *warm) GetWithInfo(ctx context.Context, key string, off, n int64) (io.ReadCloser, store.ObjectInfo, error) {
	if h := w.heat.Load(); h != nil && off == 0 && n <= 0 {
		if o, ok := h.segs[key]; ok {
			return io.NopCloser(bytes.NewReader(o.data)), o.info, nil
		}
		if key == metalog.RootKey(w.space) { // after ROOT the Log is going to ask for a listing
			l := &listing{start: time.Now(), done: make(chan struct{})}
			h.listing.Store(l)
			go func() {
				defer close(l.done)
				l.objs, l.err = w.Backend.ListAfter(h.ctx, metalog.LogPrefix(w.space), h.after, 1000)
			}()
		}
	}
	return w.Backend.GetWithInfo(ctx, key, off, n)
}

func (w *warm) ListAfter(ctx context.Context, prefix, after string, limit int) ([]store.ObjectInfo, error) {
	if h := w.heat.Load(); h != nil && prefix == metalog.LogPrefix(w.space) && after == h.after && limit == 1000 {
		if l := h.listing.Swap(nil); l != nil {
			select {
			case <-l.done:
			case <-ctx.Done():
				return nil, ctx.Err()
			}
			if l.err == nil && !longerThan(l.start, listMaxAge) {
				return l.objs, nil
			}
		}
	}
	return w.Backend.ListAfter(ctx, prefix, after, limit)
}

// longerThan reports whether more than d has passed since start by any of the two
// clocks. The monotonic one may stand still while the machine sleeps, the other one
// may be set. If it goes back, nobody knows.
func longerThan(start time.Time, d time.Duration) bool { return passed(start, time.Now(), d) }

func passed(start, now time.Time, d time.Duration) bool {
	return tooLong(now.Sub(start), now.Round(0).Sub(start.Round(0)), d)
}

func tooLong(mono, wall, d time.Duration) bool {
	return mono > d || wall > d || wall < -min(d, time.Minute)
}
