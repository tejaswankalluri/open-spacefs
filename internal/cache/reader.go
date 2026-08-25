package cache

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"sync"
	"sync/atomic"

	"golang.org/x/sync/singleflight"
)

// BlockSource is the cache's view of a remote file. *fscore.FileReader
// satisfies it; defining the interface here keeps this package free of
// internal/fscore and internal/store dependencies (dependency direction:
// transports adapt both layers together).
type BlockSource interface {
	Size() int64
	BlockSize() int64
	ReadBlock(ctx context.Context, idx int64) ([]byte, error)
}

// ReaderOpts tunes one CachedReader.
type ReaderOpts struct {
	MaxReadahead int // adaptive window ceiling in blocks (0 disables prefetch)
}

// CachedReader serves positioned reads for one immutable remote file through
// the sparse block cache: cached blocks are served locally; misses fetch via
// BlockSource under singleflight (concurrent readers of the same block make
// exactly one network request), fill the cache, and trigger adaptive
// sequential prefetch.
//
// Reads are safe for concurrent use. Close releases the cache pin and waits
// for outstanding prefetches.
type CachedReader struct {
	c       *Cache
	src     BlockSource
	space   string
	uuid    string
	version int64

	sfg    singleflight.Group
	prefwg sync.WaitGroup
	closed atomic.Bool

	raMu      sync.Mutex
	lastEnd   int64
	seqStreak int
	window    int64
	maxWin    int64
}

// NewCachedReader pins uuid in the cache until Close.
func NewCachedReader(c *Cache, src BlockSource, space, uuid string, version int64, opts ReaderOpts) (*CachedReader, error) {
	if c == nil || src == nil {
		return nil, errors.New("cache: nil cache or source")
	}
	maxWin := int64(opts.MaxReadahead)
	if maxWin < 0 {
		maxWin = 0
	}
	if maxWin == 0 {
		maxWin = 1 // window of at least self (no-op prefetching)
	}
	c.Pin(uuid)
	return &CachedReader{
		c:       c,
		src:     src,
		space:   space,
		uuid:    uuid,
		version: version,
		window:  1,
		maxWin:  maxWin,
	}, nil
}

// Size returns the file size per its manifest.
func (cr *CachedReader) Size() int64 { return cr.src.Size() }

// BlockSize returns the manifest block size.
func (cr *CachedReader) BlockSize() int64 { return cr.src.BlockSize() }

// ReadAt implements io.ReaderAt semantics against cached blocks.
func (cr *CachedReader) ReadAt(p []byte, off int64) (int, error) {
	if cr.closed.Load() {
		return 0, errors.New("cache: reader closed")
	}
	size := cr.src.Size()
	switch {
	case off < 0:
		return 0, fmt.Errorf("cache: negative offset %d", off)
	case off >= size:
		return 0, io.EOF
	case len(p) == 0:
		return 0, nil
	}
	end := min64(off+int64(len(p)), size)

	total := 0
	for cur := off; cur < end; {
		bs := cr.src.BlockSize()
		idx := cur / bs
		blockOff := cur - idx*bs

		want := bs - blockOff
		if rem := end - cur; want > rem {
			want = rem
		}
		data, err := cr.block(idx, blockOff, want)
		if err != nil {
			return total, fmt.Errorf("cache: block %d: %w", idx, err)
		}
		n := copy(p[total:], data)
		total += n
		cur += int64(n)
		if n == 0 {
			break // defensive: cannot make progress
		}
	}

	cr.trackAndPrefetch(off, end, total)
	if total < len(p) && off+int64(total) >= size {
		return total, io.EOF
	}
	return total, nil
}

// Close marks the reader unusable, waits for prefetches, and unpins.
// Only call when the reader will never be served again (e.g., final teardown).
func (cr *CachedReader) Close() error {
	if cr.closed.CompareAndSwap(false, true) {
		cr.prefwg.Wait()
		cr.c.Unpin(cr.uuid)
	}
	return nil
}

// Release unpins without poisoning the reader: it may still be shared by
// in-flight handles (go-nfs opens/closes per READ op while the adapter keeps
// one long-lived reader per path).
func (cr *CachedReader) Release() error {
	cr.prefwg.Wait()
	cr.c.Unpin(cr.uuid)
	return nil
}

// block serves [off, off+n) of one block: exact range from the disk cache on
// hit (small RPCs must not pay whole-block reads), or a full-block network
// fetch under singleflight with the requested window sliced out on fill.
func (cr *CachedReader) block(idx, off, n int64) ([]byte, error) {
	bs := cr.src.BlockSize()
	if data, err := cr.c.ReadRange(cr.space, cr.uuid, idx, bs, off, n, cr.version); err == nil {
		return data, nil
	} else if !errors.Is(err, ErrNotCached) {
		return nil, err
	}

	v, err, _ := cr.sfg.Do(fmt.Sprintf("%d", idx), func() (any, error) {
		// Double-check: a concurrent flight may have filled it.
		if data, err := cr.c.ReadBlock(cr.space, cr.uuid, idx, bs, cr.version); err == nil {
			return data, nil
		} else if !errors.Is(err, ErrNotCached) {
			return nil, err
		}
		data, err := cr.src.ReadBlock(context.Background(), idx)
		if err != nil {
			slog.Error("cache: fetch failed", "uuid", cr.uuid, "idx", idx, "err", err)
			return nil, err
		}
		if werr := cr.c.WriteBlock(cr.space, cr.uuid, idx, bs, data, cr.version); werr != nil {
			// Serve anyway: cache write failures are non-fatal.
			slog.Warn("cache: fill failed", "uuid", cr.uuid, "idx", idx, "err", werr)
			return data, nil
		}
		return data, nil
	})
	if err != nil {
		return nil, err
	}
	data := v.([]byte)
	if off >= int64(len(data)) {
		return nil, ErrNotCached // short final block: caller clamps via size
	}
	endIdx := min64(off+n, int64(len(data)))
	return data[off:endIdx], nil
}

// trackAndPrefetch grows the window while reads are sequential and kicks off
// background prefetches for upcoming blocks.
func (cr *CachedReader) trackAndPrefetch(off, end int64, totalRead int) {
	cr.raMu.Lock()
	defer cr.raMu.Unlock()
	if off != cr.lastEnd || totalRead == 0 {
		cr.seqStreak = 0
		cr.window = 1
		cr.lastEnd = off + int64(totalRead)
		return
	}
	cr.seqStreak++
	cr.lastEnd = end
	if cr.seqStreak%2 == 0 && cr.window < cr.maxWin {
		cr.window++
	}
	if cr.closed.Load() || cr.window <= 1 {
		return
	}
	startIdx := end / cr.src.BlockSize()
	bs := cr.src.BlockSize()
	lo := startIdx
	hi := startIdx + cr.window
	if hi*bs > cr.src.Size() {
		hi = (cr.src.Size() + bs - 1) / bs // clamp to last block index+1
	}
	present := cr.c.HasCachedRange(cr.uuid, cr.version, lo, hi)
	for i := int64(0); i < cr.window; i++ {
		idx := startIdx + i
		if (idx+1)*bs > cr.src.Size() && idx*bs >= cr.src.Size() {
			break
		}
		if present != nil && present[idx] {
			continue // already resident: prefetch must not re-read 4MiB for it
		}
		cr.prefwg.Add(1)
		go func(idx int64) {
			defer cr.prefwg.Done()
			_, _ = cr.block(idx, 0, bs) // fill-through; errors ignored (best-effort)
		}(idx)
	}
}

func min64(a, b int64) int64 {
	if a < b {
		return a
	}
	return b
}
