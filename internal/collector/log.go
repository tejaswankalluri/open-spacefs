package collector

import (
	"context"
	"errors"
	"fmt"

	"github.com/tejaswankalluri/open-spacefs/internal/metalog"
)

// truncate deletes old segments of the log. They hold the content of small files too, so
// without this a new small file that is removed frees nothing. checkpoint.Truncator has
// the rules, and a machine that is behind or asleep loads the checkpoint, as it does anyway
// after a long time. Added here are the lease, the alarm, and the wait. That is as long as
// for a dead pack, so that the drive can be put right if a checkpoint was wrong. It is no
// promise about small files: an old one is only in the checkpoint, and goes 48 hours after
// a later checkpoint has replaced that.
//
// Unlike a pack, a segment has a key that comes again if the drive is deleted and made
// anew. So this is the one place where a late DELETE could do harm, and why ROOT is read
// for each batch.
func (c *Collector) truncate(ctx context.Context, plan *Plan, rules Rules, rep *Report) error {
	c.trunc.Keep = rules.Wait
	if plan.Total > rules.Full {
		c.trunc.Keep = rules.FullWait
	}
	c.trunc.Check = func(r *metalog.StoredRoot) error { return c.may(ctx, r, plan.LogID) }
	for n := 1; ; n++ {
		did, err := c.trunc.Run(ctx)
		if did.Deleted > 0 {
			rep.Segments += did.Deleted
			rep.Freed += did.Bytes
			err = errors.Join(err, c.update(func(f *file) { f.Freed += did.Bytes }))
		}
		switch {
		case (errors.Is(err, metalog.ErrRootChanged) || errors.Is(err, metalog.ErrClock)) && n < tries:
			// Most likely a new checkpoint, or the machine slept after it had read ROOT.
		case err != nil:
			return fmt.Errorf("collector: truncate the log: %w", err)
		case did.DeleteBelow == 0 || n >= tries:
			return nil
		}
		// After a deletion the floor can be raised again at once.
	}
}
