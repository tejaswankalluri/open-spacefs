package checkpoint

import (
	"bytes"
	"context"
	"errors"
	"io"
	"sync/atomic"

	"golang.org/x/sync/errgroup"

	"github.com/tejaswankalluri/open-spacefs/internal/metalog"
	"github.com/tejaswankalluri/open-spacefs/internal/store"
)

// warmSegments is how many segments after the checkpoint are fetched at once with
// it.
const warmSegments = 256

// warmParallel is how many of them. A drive that was idle has fewer, see
// DefaultPolicy, so all of them come in one round trip.
const warmParallel = 40

// Mount opens the State and the Log of a space and catches up. While the
// checkpoint is loading it gets the segments after it, so that a mount takes three
// round trips more or less: ROOT, the checkpoint, and what its hot part did not
// have.
func Mount(ctx context.Context, cfg Config) (*State, *metalog.Log, error) {
	first := &rootKeeper{Backend: cfg.Backend, key: metalog.RootKey(cfg.Space)}
	root, err := metalog.LoadRoot(ctx, first, cfg.Space)
	if err != nil {
		return nil, nil, err
	}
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
	h := &heat{root: object{first.data, first.info}}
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

// rootKeeper keeps the ROOT that goes through it.
type rootKeeper struct {
	store.Backend
	key  string
	data []byte
	info store.ObjectInfo
}

func (k *rootKeeper) GetWithInfo(ctx context.Context, key string, off, n int64) (io.ReadCloser, store.ObjectInfo, error) {
	rc, info, err := k.Backend.GetWithInfo(ctx, key, off, n)
	if err != nil || key != k.key {
		return rc, info, err
	}
	defer rc.Close()
	data, err := io.ReadAll(rc)
	if err != nil {
		return nil, info, err
	}
	k.data, k.info = data, info
	return io.NopCloser(bytes.NewReader(data)), info, nil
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

// heat is ROOT, one listing, and segments. metalog allows a ROOT to be an hour
// old, so the seconds that this one is older than the Log thinks do not matter. A
// listing may always lack what is written while it runs.
type heat struct {
	root  object
	after string // of the listing, "" if there is none
	list  []store.ObjectInfo
	segs  map[string]object

	usedRoot, usedList atomic.Bool
}

// fetch gets the listing and segments. If something fails the Log does it itself.
func (h *heat) fetch(ctx context.Context, b store.Backend, space string, seq uint64) {
	after := metalog.SegmentKey(space, seq)
	list, err := b.ListAfter(ctx, metalog.LogPrefix(space), after, 1000)
	if err != nil {
		return
	}
	objs := make([]object, min(len(list), warmSegments))
	var g errgroup.Group
	g.SetLimit(warmParallel)
	var size int64
	for i := range objs {
		if size += list[i].Size; size > 32<<20 {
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
			if _, err := io.ReadFull(rc, data); err == nil {
				objs[i] = object{data, info}
			}
			return nil
		})
	}
	_ = g.Wait()
	h.segs = map[string]object{}
	for i, o := range objs {
		if o.data != nil {
			h.segs[list[i].Key] = o
		}
	}
	h.after, h.list = after, list
}

func (w *warm) GetWithInfo(ctx context.Context, key string, off, n int64) (io.ReadCloser, store.ObjectInfo, error) {
	if h := w.heat.Load(); h != nil && off == 0 && n <= 0 {
		o, ok := h.segs[key]
		if key == metalog.RootKey(w.space) && !h.usedRoot.Swap(true) {
			o, ok = h.root, true
		}
		if ok {
			return io.NopCloser(bytes.NewReader(o.data)), o.info, nil
		}
	}
	return w.Backend.GetWithInfo(ctx, key, off, n)
}

func (w *warm) ListAfter(ctx context.Context, prefix, after string, limit int) ([]store.ObjectInfo, error) {
	if h := w.heat.Load(); h != nil && prefix == metalog.LogPrefix(w.space) && after == h.after && limit >= 1000 && !h.usedList.Swap(true) {
		return h.list, nil
	}
	return w.Backend.ListAfter(ctx, prefix, after, limit)
}
