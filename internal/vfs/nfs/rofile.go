package nfs

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path"

	lru "github.com/hashicorp/golang-lru/v2"

	"github.com/tejaswankalluri/open-spacefs/internal/cache"
	"github.com/tejaswankalluri/open-spacefs/internal/fscore"
)

// readerCache memoizes per-file CachedReaders so repeated Open/Close cycles
// from go-nfs (one open per kernel READ op) reuse pinned readers instead of
// re-fetching manifests. Evicted entries are properly closed (unpinned).
type readerCache struct {
	lru *lru.Cache[string, *cache.CachedReader]
}

func newReaderCache(size int) *readerCache {
	rc := &readerCache{}
	rc.lru, _ = lru.NewWithEvict[string, *cache.CachedReader](size, func(_ string, r *cache.CachedReader) {
		if r != nil {
			_ = r.Release()
		}
	})
	return rc
}

// getOrAdd returns the reader of a file. One of an older version is replaced.
func (rc *readerCache) getOrAdd(f *fscore.FileEntry, add func() (*cache.CachedReader, error)) (*cache.CachedReader, error) {
	if r, ok := rc.lru.Get(f.UUID); ok && r.Version() >= f.Version {
		return r, nil
	}
	r, err := add()
	if err != nil {
		return nil, err
	}
	rc.lru.Remove(f.UUID) // Add would not release it
	rc.lru.Add(f.UUID, r)
	return r, nil
}

// Remove drops one file's reader (commit/invalidation): the LRU evict
// callback releases it without poisoning.
func (rc *readerCache) Remove(uuid string) {
	rc.lru.Remove(uuid)
}

// roFile is a billy.File view over one CachedReader.
type roFile struct {
	name string
	size int64
	cr   *cache.CachedReader
}

func (f *roFile) Name() string { return f.name }

func (f *roFile) Read(p []byte) (int, error) { return f.ReadAt(p, 0) }

func (f *roFile) ReadAt(p []byte, off int64) (n int, err error) {
	defer func() {
		if r := recover(); r != nil {
			slog.Error("ospacefs-nfs: PANIC in ReadAt", "name", f.name, "off", off,
				"want", len(p), "panic", r)
			err = fmt.Errorf("panic: %v", r)
		}
		tail := off+int64(n) >= f.size
		if err != nil || (n < len(p) && !tail) {
			lvl := slog.LevelWarn
			if err != nil && n == 0 && off < f.size && !tail {
				lvl = slog.LevelError
			}
			slog.Log(context.Background(), lvl, "ospacefs-nfs: short/err read",
				"name", f.name, "off", off, "want", len(p), "got", n,
				"err", err, "size", f.size)
		}
	}()
	n, err = f.cr.ReadAt(p, off)
	if n < len(p) && errors.Is(err, io.EOF) {
		err = nil // short tail at EOF is a normal result here
	}
	if err == io.EOF && n > 0 {
		err = nil
	}
	if n == 0 && err == nil && len(p) > 0 && off < f.size {
		err = fmt.Errorf("zero-progress read")
	}
	return n, err
}

func (f *roFile) Seek(offset int64, whence int) (int64, error) {
	switch whence {
	case io.SeekEnd:
		offset += f.size
	case io.SeekCurrent:
		// stateless adapter: only absolute positioning is meaningful
	}
	if offset < 0 || offset > f.size {
		return 0, fmt.Errorf("nfs: seek out of range")
	}
	return offset, nil
}

func (f *roFile) Write([]byte) (int, error) { return 0, errReadOnly }

// Close is per-op bookkeeping only: go-nfs opens/closes per kernel READ.
// The shared CachedReader's lifetime is owned by readerCache (Release on
// eviction), so we must not poison it here.
func (f *roFile) Close() error         { return nil }
func (f *roFile) Lock() error          { return nil }
func (f *roFile) Unlock() error        { return nil }
func (f *roFile) Truncate(int64) error { return errReadOnly }

var (
	_ = path.Clean
	_ = os.FileMode(0)
	_ = fscore.ErrNotFound
)
