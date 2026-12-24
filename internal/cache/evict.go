package cache

import (
	"fmt"
	"os"
	"time"

	"github.com/tejaswankalluri/open-spacefs/internal/meta"
)

const (
	evictHighWatermark = 0.95 // kick evictor above this fraction of budget
	evictLowWatermark  = 0.80 // evict down to this fraction
	evictBatch         = 16
)

func (c *Cache) evictLoop() {
	defer close(c.stopped)
	ticker := time.NewTicker(30 * time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-c.stop:
			return
		case <-c.kickCh:
			c.evictToTarget()
		case <-ticker.C:
			c.evictToTarget()
		}
	}
}

// evictMu on Cache serializes sweeps: the kicked background loop and any
// direct caller (kick storm, tests, future flusher hooks) must never
// interleave, or two sweeps each acting on stale byte counters evict past
// the low watermark.

func (c *Cache) evictToTarget() {
	c.evictMu.Lock()
	defer c.evictMu.Unlock()
	target := int64(float64(c.opts.BudgetBytes) * evictLowWatermark)
	for c.used.Load() > target {
		blocks, err := c.db.EvictableBlocks(evictBatch, c.pinnedSet())
		if err != nil || len(blocks) == 0 {
			return // nothing evictable (all pinned / db error)
		}
		for _, b := range blocks {
			if err := c.evictOne(b); err != nil {
				continue // skip problematic block; try the rest
			}
			if c.used.Load() <= target {
				return
			}
		}
	}
}

func (c *Cache) evictOne(b meta.CachedBlock) error {
	p := c.FilePath(b.Space, b.FileUUID)
	f, err := os.OpenFile(p, os.O_RDWR, 0o600) // punch needs write access
	if err != nil {
		// No backing file: just drop the stale row.
		if derr := c.db.DropBlock(b.Space, b.FileUUID, b.Idx); derr != nil {
			return fmt.Errorf("evict: drop row: %w", derr)
		}
		c.bumpUsed(-b.Len)
		c.evictions.Add(1)
		return nil
	}
	defer f.Close()
	if b.BlockSize <= 0 {
		// Legacy row without recorded block size: cannot locate bytes.
		// Drop bookkeeping only; orphaned bytes are reclaimed by M3 GC.
		// (Pre-v7 rows carry a backfilled off, but block_size 0 still marks
		// rows whose placement was never trustworthy.)
	} else if err := punchHole(f, b.Off, b.Len); err != nil {
		return fmt.Errorf("evict: punch: %w", err)
	}
	if err := c.db.DropBlock(b.Space, b.FileUUID, b.Idx); err != nil {
		return err
	}
	c.bumpUsed(-b.Len)
	c.evictions.Add(1)
	return nil
}
