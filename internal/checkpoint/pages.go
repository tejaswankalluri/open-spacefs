package checkpoint

import (
	"bytes"
	"container/list"
	"context"
	"errors"
	"fmt"
	"io"
	"sync"
	"time"

	"golang.org/x/sync/errgroup"

	"github.com/tejaswankalluri/open-spacefs/internal/pack"
	"github.com/tejaswankalluri/open-spacefs/internal/store"
)

// ErrGone means that a pack of the checkpoint does not exist. If ROOT names a
// newer checkpoint by now, that is no damage: the pack was deleted because nobody
// was supposed to read the old one any more.
var ErrGone = errors.New("checkpoint: a pack is gone")

const (
	// fetchParallel is how many reads one client has on the way.
	fetchParallel = 24
	// Pages that are at most maxGap apart are read together, up to maxRange. With
	// fetchParallel reads of that size, both bound the memory a load takes.
	maxGap      = 128 << 10
	maxRange    = 2 << 20
	attempts    = 5
	readTimeout = 2 * time.Minute

	// DefaultCache is how many bytes of pages a client keeps in memory.
	DefaultCache = 32 << 20
)

// retryDelay is the wait before the second attempt. It doubles each time. Tests
// change it.
var retryDelay = 200 * time.Millisecond

// client reads and writes the packs of a space. Pages go through a cache, whose
// key is the hash: a page that two checkpoints share is there once.
type client struct {
	b     store.Backend
	space string
	slots chan struct{}

	mu    sync.Mutex
	most  int64
	bytes int64
	order list.List // of *cached, the last used first
	pages map[pack.Hash]*list.Element
}

type cached struct {
	hash pack.Hash
	data []byte
}

func newClient(b store.Backend, space string, cache int64) *client {
	if cache == 0 {
		cache = DefaultCache
	}
	return &client{b: b, space: space, slots: make(chan struct{}, fetchParallel), most: cache, pages: map[pack.Hash]*list.Element{}}
}

func (c *client) cached(h pack.Hash) []byte {
	c.mu.Lock()
	defer c.mu.Unlock()
	e := c.pages[h]
	if e == nil {
		return nil
	}
	c.order.MoveToFront(e)
	return e.Value.(*cached).data
}

// keep puts a page into the cache, unless it would push out much else.
func (c *client) keep(h pack.Hash, data []byte) {
	if int64(len(data)) > c.most/8 {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.pages[h] != nil {
		return
	}
	c.pages[h] = c.order.PushFront(&cached{h, data})
	c.bytes += int64(len(data))
	for c.bytes > c.most {
		last := c.order.Back()
		old := c.order.Remove(last).(*cached)
		delete(c.pages, old.hash)
		c.bytes -= int64(len(old.data))
	}
}

// transient reports whether it makes sense to repeat a read or a Put. The error
// of a body that breaks off can be anything, so all errors count but the few that
// say something definite.
func transient(ctx context.Context, err error) bool {
	return err != nil && ctx.Err() == nil && !store.IsNotFound(err) && !errors.Is(err, store.ErrOutOfRange) && !errors.Is(err, ErrCorrupt)
}

// retry calls fn until it succeeds or fails for good.
func retry(ctx context.Context, fn func(context.Context) error) error {
	delay := retryDelay
	for n := 1; ; n++ {
		try, cancel := context.WithTimeout(ctx, readTimeout)
		err := fn(try)
		cancel()
		if n == attempts || !transient(ctx, err) {
			return err
		}
		t := time.NewTimer(delay)
		select {
		case <-t.C:
		case <-ctx.Done():
			t.Stop()
			return err
		}
		delay *= 2
	}
}

// read returns n bytes of an object from off, and how long the object is. With n
// = 0 it reads to the end.
func (c *client) read(ctx context.Context, key string, off, n int64) (data []byte, size int64, err error) {
	select {
	case c.slots <- struct{}{}:
	case <-ctx.Done():
		return nil, 0, ctx.Err()
	}
	defer func() { <-c.slots }()
	err = retry(ctx, func(ctx context.Context) error {
		rc, info, err := c.b.GetWithInfo(ctx, key, off, n)
		if err != nil {
			return err
		}
		defer rc.Close()
		size = info.Size
		want := size - off
		if n > 0 {
			want = min(want, n)
		}
		if want < 0 || want > pack.MaxPackSize {
			return corrupt("%s has %d bytes", key, size)
		}
		data = make([]byte, want)
		_, err = io.ReadFull(rc, data)
		return err
	})
	switch {
	case store.IsNotFound(err):
		err = fmt.Errorf("%w: %w", ErrGone, err)
	case errors.Is(err, store.ErrOutOfRange) || err == nil && int64(len(data)) < n:
		err = corrupt("%s ends early", key)
	case err != nil && !errors.Is(err, ErrCorrupt):
		err = fmt.Errorf("checkpoint: read %s: %w", key, err)
	}
	return data, size, err
}

// fetch returns pages in the order of refs, each checked against its hash.
func (c *client) fetch(ctx context.Context, refs []pack.Ref) ([][]byte, error) {
	out := make([][]byte, len(refs))
	var need []pack.Ref
	var at []int
	for i, r := range refs {
		if out[i] = c.cached(r.Hash); out[i] == nil {
			need, at = append(need, r), append(at, i)
		}
	}
	if len(need) == 0 {
		return out, nil
	}
	plan, err := pack.Plan(need, maxGap, maxRange)
	if err != nil {
		return nil, corrupt("%v", err)
	}
	g, ctx := errgroup.WithContext(ctx)
	g.SetLimit(fetchParallel)
	for _, r := range plan {
		g.Go(func() error {
			data, _, err := c.read(ctx, pack.Key(c.space, r.Pack), r.Off, r.Len)
			if err != nil {
				return err
			}
			for i, w := range r.Wants {
				page, err := r.Chunk(i, data)
				if err != nil { // perhaps only on the way
					if page, err = c.reread(ctx, w.Ref); err != nil {
						return err
					}
				}
				page = bytes.Clone(page) // do not keep all of data alive
				c.keep(w.Ref.Hash, page)
				out[at[w.Index]] = page
			}
			return nil
		})
	}
	if err := g.Wait(); err != nil {
		return nil, err
	}
	return out, nil
}

func (c *client) reread(ctx context.Context, r pack.Ref) ([]byte, error) {
	page, _, err := c.read(ctx, pack.Key(c.space, r.Pack), r.Off, r.StoredLen)
	if err != nil {
		return nil, err
	}
	if err := r.Check(page); err != nil {
		return nil, corrupt("%v", err)
	}
	return page, nil
}

// put stores a pack and reads it back. Its key is random, so repeating the Put
// is harmless, also if an earlier attempt arrives late.
func (c *client) put(ctx context.Context, id pack.ID, body []byte) error {
	if _, err := pack.Verify(id, body); err != nil {
		return fmt.Errorf("checkpoint: own pack: %w", err)
	}
	key := pack.Key(c.space, id)
	if err := retry(ctx, func(ctx context.Context) error {
		return c.b.Put(ctx, key, bytes.NewReader(body), int64(len(body)))
	}); err != nil {
		return fmt.Errorf("checkpoint: store %s: %w", key, err)
	}
	got, _, err := c.read(ctx, key, 0, 0)
	if err != nil {
		return err
	}
	if !bytes.Equal(got, body) {
		return corrupt("%s is not what was stored", key)
	}
	return nil
}
