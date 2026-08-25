package nfs

import (
	"errors"
	"fmt"
	"io"
	"os"
	"path"

	lru "github.com/hashicorp/golang-lru/v2"

	"github.com/tejaswankalluri/open-spacefs/internal/cache"
	"github.com/tejaswankalluri/open-spacefs/internal/fscore"
)

// readerCache memoizes per-path CachedReaders so repeated Open/Close cycles
// from go-nfs (one open per kernel READ op) reuse pinned readers instead of
// re-fetching manifests. Evicted entries are properly closed (unpinned).
type readerCache struct {
	lru *lru.Cache[string, *cache.CachedReader]
}

func newReaderCache(size int) *readerCache {
	rc := &readerCache{}
	rc.lru, _ = lru.NewWithEvict[string, *cache.CachedReader](size, func(_ string, r *cache.CachedReader) {
		if r != nil {
			_ = r.Close()
		}
	})
	return rc
}

func (rc *readerCache) getOrAdd(p string, add func() (*cache.CachedReader, error)) (*cache.CachedReader, error) {
	if r, ok := rc.lru.Get(p); ok && r != nil {
		return r, nil
	}
	r, err := add()
	if err != nil {
		return nil, err
	}
	rc.lru.Add(p, r)
	return r, nil
}

// roFile is a billy.File view over one CachedReader.
type roFile struct {
	name string
	size int64
	cr   *cache.CachedReader
}

func (f *roFile) Name() string { return f.name }

func (f *roFile) Read(p []byte) (int, error) { return f.ReadAt(p, 0) }

func (f *roFile) ReadAt(p []byte, off int64) (int, error) {
	n, err := f.cr.ReadAt(p, off)
	if n < len(p) && errors.Is(err, io.EOF) {
		err = nil // short tail at EOF is a normal result here
	}
	if err == io.EOF && n > 0 {
		err = nil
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
func (f *roFile) Close() error              { return f.cr.Close() }
func (f *roFile) Lock() error               { return nil }
func (f *roFile) Unlock() error             { return nil }
func (f *roFile) Truncate(int64) error      { return errReadOnly }

var (
	_ = path.Clean
	_ = os.FileMode(0)
	_ = fscore.ErrNotFound
)
