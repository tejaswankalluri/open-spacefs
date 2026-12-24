// Package cache implements Open-SpaceFS's sparse block cache (architecture.md
// §4.4): one OS-sparse file per remote file, presence + LRU tracked in SQLite,
// budget-bounded background eviction with hole punching, and a read-through
// reader that wraps fscore.FileReader.
package cache

import (
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"time"

	"github.com/tejaswankalluri/open-spacefs/internal/meta"
)

// ErrNotCached is returned by Get when the block is absent or stale.
var ErrNotCached = errors.New("cache: block not cached")

// Options configures a Cache instance. Field semantics mirror config.Cache.
type Options struct {
	Dir          string // root dir; created if missing
	BudgetBytes  int64  // max bytes of live cached blocks
	MaxReadahead int    // adaptive readahead ceiling (blocks)
}

// Cache is safe for concurrent use.
type Cache struct {
	opts Options
	db   *meta.DB

	pinMu sync.Mutex
	pins  map[string]int // file_uuid -> open reader count

	evictMu sync.Mutex // serializes eviction sweeps (see evict.go)

	used      atomic.Int64
	hits      atomic.Int64
	misses    atomic.Int64
	evictions atomic.Int64

	lastTouchAll atomic.Int64 // unix sec of last batched LRU sweep

	kickCh    chan struct{}
	stop      chan struct{}
	stopped   chan struct{}
	closeOnce sync.Once
}

// Open initializes directory layout, reconciles the byte counter, and starts
// the background evictor. Call Close to stop it.
func Open(opts Options, db *meta.DB) (*Cache, error) {
	if opts.Dir == "" {
		return nil, fmt.Errorf("cache: dir required")
	}
	if opts.BudgetBytes <= 0 {
		return nil, fmt.Errorf("cache: budget must be positive")
	}
	if err := os.MkdirAll(opts.Dir, 0o755); err != nil {
		return nil, fmt.Errorf("cache: mkdir %s: %w", opts.Dir, err)
	}
	c := &Cache{
		opts:    opts,
		db:      db,
		pins:    map[string]int{},
		kickCh:  make(chan struct{}, 1),
		stop:    make(chan struct{}),
		stopped: make(chan struct{}),
	}
	used, err := db.CacheBytesUsed()
	if err != nil {
		return nil, err
	}
	c.used.Store(used)
	go c.evictLoop()
	return c, nil
}

// Close stops the evictor. Idempotent.
func (c *Cache) Close() error {
	c.closeOnce.Do(func() {
		close(c.stop)
		<-c.stopped
	})
	return nil
}

// FilePath is where file's sparse backing store lives.
func (c *Cache) FilePath(space, uuid string) string {
	return filepath.Join(c.opts.Dir, "spaces", space, "data", uuid+".sparse")
}

// Pin marks a file's blocks as eviction-immune while any reader holds it open.
func (c *Cache) Pin(uuid string) {
	c.pinMu.Lock()
	c.pins[uuid]++
	c.pinMu.Unlock()
}

// Unpin releases one pin reference.
func (c *Cache) Unpin(uuid string) {
	c.pinMu.Lock()
	if c.pins[uuid] > 1 {
		c.pins[uuid]--
	} else {
		delete(c.pins, uuid)
	}
	c.pinMu.Unlock()
}

func (c *Cache) pinnedSet() map[string]bool {
	c.pinMu.Lock()
	defer c.pinMu.Unlock()
	out := make(map[string]bool, len(c.pins))
	for k := range c.pins {
		out[k] = true
	}
	return out
}

// HasCached reports whether (space,uuid,idx) is present at expectVersion,
// without reading any bytes. Prefer HasCachedRange for prefetch probing of
// several consecutive indexes.
func (c *Cache) HasCached(space, uuid string, idx int64, expectVersion int64) bool {
	ok, err := c.db.IsBlockCached(space, uuid, idx, expectVersion)
	return err == nil && ok
}

// HasCachedRange returns which of the consecutive indexes [lo,hi) are present
// at expectVersion, in a single query.
func (c *Cache) HasCachedRange(uuid string, expectVersion, lo, hi int64) map[int64]bool {
	present, err := c.db.CachedIdxRange(uuid, expectVersion, lo, hi)
	if err != nil {
		return nil // treat probes as absent on error; fill path self-corrects
	}
	return present
}

// lruTouchGate bounds LRU bookkeeping to one batched DB sweep per interval.
var lruTouchInterval = int64(30)

func (c *Cache) maybeTouchLRU() {
	now := time.Now().Unix()
	last := c.lastTouchAll.Load()
	if now-last < lruTouchInterval || !c.lastTouchAll.CompareAndSwap(last, now) {
		return
	}
	go func() { _ = c.db.TouchAllStale() }() // best-effort, off the read path
}

// ReadBlock returns cached bytes for one chunk at the expected manifest
// version, or ErrNotCached on miss/staleness. The returned slice is owned by
// the caller. chunkOff is the chunk's byte offset in the file; length caps
// the read (final chunks may be short on disk).
func (c *Cache) ReadBlock(space, uuid string, idx, chunkOff, length, expectVersion int64) ([]byte, error) {
	return c.ReadRange(space, uuid, idx, chunkOff, 0, length, expectVersion)
}

// ReadRange serves [off, off+n) within one cached chunk without materializing
// the rest of it. NFS transports deliver small READ RPCs (macOS negotiates
// rsize=32KiB); reading whole multi-MiB chunks per RPC dominated served-path
// latency until this existed. chunkOff is the chunk's file offset (sparse
// position); off is relative to the chunk start. Staleness semantics match
// ReadBlock. Callers clamp to the chunk length; short tails read short.
func (c *Cache) ReadRange(space, uuid string, idx, chunkOff, off, n, expectVersion int64) ([]byte, error) {
	if off < 0 || n < 0 || chunkOff < 0 {
		return nil, fmt.Errorf("cache: negative range [%d+%d,%d)", chunkOff, off, n)
	}
	ok, err := c.db.IsBlockCached(space, uuid, idx, expectVersion)
	if err != nil {
		return nil, err
	}
	if !ok {
		c.misses.Add(1)
		return nil, ErrNotCached
	}
	f, err := os.Open(c.FilePath(space, uuid))
	if err != nil {
		c.misses.Add(1)
		return nil, ErrNotCached // row without bytes: treat as miss
	}
	defer f.Close()

	// Final chunk may be short; read up to n and tolerate a short tail.
	buf := make([]byte, n)
	rn, err := f.ReadAt(buf, chunkOff+off)
	if rn == 0 || (err != nil && !errors.Is(err, io.EOF)) {
		c.misses.Add(1)
		return nil, ErrNotCached
	}
	c.maybeTouchLRU() // LRU best-effort, off the hot path
	c.hits.Add(1)
	return buf[:rn], nil
}

// WriteBlock stores chunk bytes at the chunk's file offset in the sparse
// backing file and records presence + budget accounting. data length may be
// short for the final chunk. blockSize carries the manifest scale for
// legacy-row detection continuity (block size for fixed rows, chunking
// target for CDC rows); placement comes from off alone.
func (c *Cache) WriteBlock(space, uuid string, idx, off, blockSize int64, data []byte, version int64) error {
	p := c.FilePath(space, uuid)
	f, err := os.OpenFile(p, os.O_RDWR|os.O_CREATE, 0o600)
	if err != nil {
		if mkErr := os.MkdirAll(filepath.Dir(p), 0o755); mkErr != nil {
			return fmt.Errorf("cache: mkdir data: %w", mkErr)
		}
		if f, err = os.OpenFile(p, os.O_RDWR|os.O_CREATE, 0o600); err != nil {
			return fmt.Errorf("cache: open %s: %w", p, err)
		}
	}
	defer f.Close()

	if _, err := f.WriteAt(data, off); err != nil {
		return fmt.Errorf("cache: write %s#%d: %w", uuid, idx, err)
	}
	wasPresent, err := c.db.IsBlockCached(space, uuid, idx, version)
	if err != nil {
		return err
	}
	if err := c.db.MarkBlockCached(space, uuid, idx, off, blockSize, int64(len(data)), version); err != nil {
		return err
	}
	if !wasPresent {
		c.bumpUsed(int64(len(data)))
	}
	c.maybeKickEvictor()
	return nil
}

// bumpUsed adjusts the in-memory counter and persists it to kv so restarts
// reconcile without a full table scan.
func (c *Cache) bumpUsed(delta int64) {
	v := c.used.Add(delta)
	if err := c.db.SetCacheBytesUsed(v); err != nil {
		// Counter is reconciled from rows on Open if persistence fails.
		return
	}
}

// Stats is a point-in-time snapshot for status plumbing.
type Stats struct {
	BytesUsed   int64
	Budget      int64
	Hits        int64
	Misses      int64
	Evictions   int64
	PinnedFiles int
}

func (c *Cache) Stats() Stats {
	c.pinMu.Lock()
	pinned := len(c.pins)
	c.pinMu.Unlock()
	return Stats{
		BytesUsed:   c.used.Load(),
		Budget:      c.opts.BudgetBytes,
		Hits:        c.hits.Load(),
		Misses:      c.misses.Load(),
		Evictions:   c.evictions.Load(),
		PinnedFiles: pinned,
	}
}

func (c *Cache) maybeKickEvictor() {
	select {
	case c.kickCh <- struct{}{}:
	default:
	}
}
