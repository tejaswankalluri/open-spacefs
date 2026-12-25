package importer

import (
	"context"
	"io"
	"sync/atomic"

	"github.com/tejaswankalluri/open-spacefs/internal/store"
)

// counted counts the requests of one import.
type counted struct {
	store.Backend
	a, b atomic.Int64
}

func (c *counted) used() Requests { return Requests{c.a.Load(), c.b.Load()} }

func (c *counted) Put(ctx context.Context, key string, r io.Reader, size int64) error {
	c.a.Add(1)
	return c.Backend.Put(ctx, key, r, size)
}

func (c *counted) PutIfAbsent(ctx context.Context, key string, body []byte) (string, error) {
	c.a.Add(1)
	return c.Backend.PutIfAbsent(ctx, key, body)
}

func (c *counted) PutIfMatch(ctx context.Context, key string, body []byte, etag string) (string, error) {
	c.a.Add(1)
	return c.Backend.PutIfMatch(ctx, key, body, etag)
}

func (c *counted) Get(ctx context.Context, key string, off, length int64) (io.ReadCloser, error) {
	c.b.Add(1)
	return c.Backend.Get(ctx, key, off, length)
}

func (c *counted) GetWithInfo(ctx context.Context, key string, off, length int64) (io.ReadCloser, store.ObjectInfo, error) {
	c.b.Add(1)
	return c.Backend.GetWithInfo(ctx, key, off, length)
}

func (c *counted) Stat(ctx context.Context, key string) (store.ObjectInfo, error) {
	c.b.Add(1)
	return c.Backend.Stat(ctx, key)
}

func (c *counted) List(ctx context.Context, prefix string) ([]store.ObjectInfo, error) {
	objs, err := c.Backend.List(ctx, prefix)
	c.a.Add(max(1, int64(len(objs)+listPage-1)/listPage))
	return objs, err
}

// ListAfter is only called for pages of up to 1000 objects, which are one request.
func (c *counted) ListAfter(ctx context.Context, prefix, after string, limit int) ([]store.ObjectInfo, error) {
	c.a.Add(1)
	return c.Backend.ListAfter(ctx, prefix, after, limit)
}
