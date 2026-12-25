package collector

import (
	"context"
	"crypto/sha256"
	"io"
	"sync"

	"github.com/tejaswankalluri/open-spacefs/internal/store"
)

type readCloser = io.ReadCloser

// counter counts requests.
type counter struct {
	*reader
	mu                 sync.Mutex
	gets, heads, lists *int
	bytes              int64
}

func (c *counter) add(n *int) {
	c.mu.Lock()
	defer c.mu.Unlock()
	*n++
}

func (c *counter) GetWithInfo(ctx context.Context, key string, off, n int64) (readCloser, store.ObjectInfo, error) {
	c.add(c.gets)
	rc, info, err := c.reader.GetWithInfo(ctx, key, off, n)
	c.mu.Lock()
	defer c.mu.Unlock()
	if got := info.Size - off; n > 0 {
		c.bytes += min(n, got)
	} else {
		c.bytes += got
	}
	return rc, info, err
}

func (c *counter) Stat(ctx context.Context, key string) (store.ObjectInfo, error) {
	c.add(c.heads)
	return c.reader.Stat(ctx, key)
}

func (c *counter) ListAfter(ctx context.Context, prefix, after string, limit int) ([]store.ObjectInfo, error) {
	c.add(c.lists)
	return c.reader.ListAfter(ctx, prefix, after, limit)
}

// seal makes the checksum of a segment right again.
func seal(b []byte) {
	end := len(b) - sha256.Size
	sum := sha256.Sum256(b[:end])
	copy(b[end:], sum[:])
}
