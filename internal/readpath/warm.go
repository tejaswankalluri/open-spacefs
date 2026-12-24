package readpath

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/tejaswankalluri/open-spacefs/internal/metalog"
	"github.com/tejaswankalluri/open-spacefs/internal/pack"
)

// ErrCacheSlow means that WarmUp stopped because the cache does not take chunks
// as fast as they arrive.
var ErrCacheSlow = errors.New("readpath: cache is too slow to warm up")

// warmWait is how long WarmUp waits for the disk between two parts.
const warmWait = 2 * time.Second

// WarmUp fetches whole files into the cache with few requests, for example the
// small files of a folder that is likely to be read. Files that were written
// together are in the same packs, so a thousand of them often need one GET.
//
// It works in the background class and in parts, so it does not hold up readers.
// The caller chooses files that fit the cache; contents with paged chunk lists
// are skipped. A file that cannot be fetched does not stop the others. The error
// joins the first few failures and is only of interest for a log: a later read
// tries again.
//
// Calls run one after the other. A read that comes in the meantime shares the
// fetch.
func (r *Fetcher) WarmUp(ctx context.Context, files []metalog.Content) error {
	select {
	case r.warm <- struct{}{}:
	case <-ctx.Done():
		return ctx.Err()
	case <-r.ctx.Done():
		return ErrClosed
	}
	defer func() { <-r.warm }()

	var errs []error
	failed := 0
	fail := func(err error) {
		if failed++; len(errs) < 5 {
			errs = append(errs, err)
		}
	}
	// Half of the insert queue at a time: more would push itself out of it.
	limit := r.o.InsertQueue / 2
	var part []pack.Ref
	size := int64(0)
	flush := func() error {
		if len(part) == 0 {
			return nil
		}
		wctx, cancel := context.WithTimeout(ctx, warmWait)
		err := r.waitForRoom(wctx, limit)
		cancel()
		if err != nil {
			if ctx.Err() == nil && errors.Is(err, context.DeadlineExceeded) {
				err = ErrCacheSlow
			}
			return err
		}
		cs, err := r.acquire(part, false, false, nil, nil)
		if err != nil {
			return err
		}
		defer r.releaseAll(cs)
		part, size = nil, 0
		for _, c := range cs {
			if c == nil { // cached
				continue
			}
			if _, err := r.wait(ctx, c); err != nil {
				if ctx.Err() != nil || r.ctx.Err() != nil {
					return err
				}
				fail(err)
			}
		}
		return nil
	}
	for i := range files {
		for j := range files[i].Chunks {
			c := &files[i].Chunks[j]
			if c.Kind == metalog.ChunkInline {
				continue
			}
			ref, err := refOf(c)
			if err != nil {
				fail(err)
				continue
			}
			if size > 0 && size+ref.Len > limit {
				if err := flush(); err != nil {
					return err
				}
			}
			part = append(part, ref)
			size += ref.Len
		}
	}
	if err := flush(); err != nil {
		return err
	}
	if failed > len(errs) {
		errs = append(errs, fmt.Errorf("and %d more", failed-len(errs)))
	}
	return errors.Join(errs...)
}
