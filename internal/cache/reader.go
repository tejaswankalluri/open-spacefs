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
//
// Chunk geometry is explicit: ChunkAt maps a file offset to its chunk, so
// fixed blocks (chunk i at i×size) and content-defined chunks (stored
// offsets) share one code path. BlockSize remains as the manifest scale
// (readahead byte budget, fill-size continuity).
type BlockSource interface {
	Size() int64
	BlockSize() int64
	// ChunkAt returns the index, file offset, and length of the chunk
	// containing off. ok is false past EOF or on invalid offsets.
	ChunkAt(off int64) (idx, coff, clen int64, ok bool)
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

// Version returns the version of the file that it reads.
func (cr *CachedReader) Version() int64 { return cr.version }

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
		idx, coff, clen, ok := cr.src.ChunkAt(cur)
		if !ok {
			return total, fmt.Errorf("cache: no chunk covers offset %d", cur)
		}
		want := coff + clen - cur
		if rem := end - cur; want > rem {
			want = rem
		}
		data, err := cr.block(idx, coff, clen, cur-coff, want)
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

// block serves [off, off+n) of one chunk (off relative to the chunk start
// coff): exact range from the disk cache on hit (small RPCs must not pay
// whole-chunk reads), or a full-chunk network fetch under singleflight with
// the requested window sliced out on fill.
func (cr *CachedReader) block(idx, coff, clen, off, n int64) ([]byte, error) {
	if data, err := cr.c.ReadRange(cr.space, cr.uuid, idx, coff, off, n, cr.version); err == nil {
		return data, nil
	} else if !errors.Is(err, ErrNotCached) {
		return nil, err
	}

	v, err, _ := cr.sfg.Do(fmt.Sprintf("%d", idx), func() (any, error) {
		// Double-check the exact window: a concurrent flight may have
		// filled it between our miss and this call.
		if data, err := cr.c.ReadRange(cr.space, cr.uuid, idx, coff, off, n, cr.version); err == nil {
			return data, nil
		} else if !errors.Is(err, ErrNotCached) {
			return nil, err
		}
		data, err := cr.src.ReadBlock(context.Background(), idx)
		if err != nil {
			slog.Error("cache: fetch failed", "uuid", cr.uuid, "idx", idx, "err", err)
			return nil, err
		}
		if werr := cr.c.WriteBlock(cr.space, cr.uuid, idx, coff, cr.src.BlockSize(), data, cr.version); werr != nil {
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
		return nil, ErrNotCached // short final chunk: caller clamps via size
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
	// Prefetch window in bytes (window × manifest scale) with a chunk-count
	// cap of window: uniform chunks bind both equally; oversized CDC chunks
	// bind the byte budget first.
	if end >= cr.src.Size() {
		return // at EOF: nothing ahead to fetch
	}
	startIdx, _, _, ok := cr.src.ChunkAt(end)
	if !ok {
		return
	}
	scale := cr.src.BlockSize()
	if scale <= 0 {
		scale = 1 << 20
	}
	budget := cr.window * scale
	type upcoming struct {
		idx, coff, clen int64
	}
	var ups []upcoming
	var nbytes int64
	for cur := end; len(ups) < int(cr.window) && nbytes < budget; {
		idx, coff, clen, ok := cr.src.ChunkAt(cur)
		if !ok {
			break
		}
		ups = append(ups, upcoming{idx, coff, clen})
		nbytes += coff + clen - cur
		cur = coff + clen
		if cur >= cr.src.Size() {
			break
		}
	}
	present := cr.c.HasCachedRange(cr.uuid, cr.version, startIdx, startIdx+int64(len(ups)))
	for _, u := range ups {
		if present != nil && present[u.idx] {
			continue // resident: prefetch must not re-read MiBs for it
		}
		cr.prefwg.Add(1)
		go func(u upcoming) {
			defer cr.prefwg.Done()
			_, _ = cr.block(u.idx, u.coff, u.clen, 0, u.clen) // fill-through; best-effort
		}(u)
	}
}

func min64(a, b int64) int64 {
	if a < b {
		return a
	}
	return b
}
