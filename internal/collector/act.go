package collector

import (
	"context"
	"fmt"
	"time"

	"github.com/tejaswankalluri/open-spacefs/internal/metalog"
	"github.com/tejaswankalluri/open-spacefs/internal/pack"
	"github.com/tejaswankalluri/open-spacefs/internal/store"
)

// permitFor is how old the ROOT may be by which something is done.
const permitFor = time.Minute

// permit says that ROOT was read a moment ago, and that this machine may go on. What is
// done with it can never be undone and never be wrong either, however late it arrives.
// So the permit is there to stop soon if there is an alarm or the drive is another one.
type permit struct {
	c   *Collector
	log metalog.ID
	at  time.Time // before ROOT was read, by the clock of this machine
}

// check returns nil if the next action may be sent.
func (p *permit) check(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	now := p.c.o.clock()
	if !p.at.IsZero() && !over(p.at, now, permitFor) {
		return nil
	}
	r, err := p.c.root(ctx)
	if err != nil {
		return err
	}
	if r.LogID != p.log {
		return fmt.Errorf("%w: the drive was made again", metalog.ErrRootChanged)
	}
	if err := p.c.checkAlarm(ctx, r); err != nil {
		return err
	}
	mine, _, err := p.c.standing(r, false)
	if err != nil {
		return p.c.leased(err)
	}
	if !mine {
		return fmt.Errorf("%w: the lease has ended", metalog.ErrRootChanged)
	}
	p.at = now
	return nil
}

// over reports whether more than d has passed since start by any of the two clocks. The
// monotonic one may stand still while the machine sleeps, the other one may be set.
func over(start, now time.Time, d time.Duration) bool {
	mono, wall := now.Sub(start), now.Round(0).Sub(start.Round(0))
	return mono > d || wall > d || wall < 0
}

// act does what the plan says. The memory is saved by now.
func (c *Collector) act(ctx context.Context, plan *Plan, rep *Report) error {
	steps, err := plan.Steps()
	if err != nil {
		return err
	}
	p := &permit{c: c, log: plan.LogID}
	want := plan.WantCheckpoint
	for _, x := range plan.Packs {
		want = want || x.Reason == GivenUp && x.next == Keep && len(plan.Alarm) == 0
	}
	if err := c.delete(ctx, p, steps, rep); err != nil {
		return err
	}
	if want {
		c.checkpoint(ctx)
	}
	return ctx.Err()
}

// delete deletes objects, one after the other. Those that are given up are deleted in
// the checkpoint that ROOT names, and neither that nor anything after it uses them. That
// can't change any more: ids are used once, a state never goes back, and ROOT neither.
// Those that a checkpoint has dropped are used by no checkpoint after it, as a new one
// takes over pages only from the one that it replaces. Who still reads the old one has
// had droppedWait to end.
func (c *Collector) delete(ctx context.Context, p *permit, steps []Step, rep *Report) (err error) {
	freed := int64(0)
	defer func() {
		if freed > 0 {
			if serr := c.update(func(f *file) { f.Freed += freed }); err == nil {
				err = serr
			}
		}
	}()
	for _, s := range steps {
		if s.Do != Delete {
			continue
		}
		if err := p.check(ctx); err != nil {
			return err
		}
		if err := c.o.Store.Backend.Delete(ctx, pack.Key(c.o.Store.Space, s.ID)); err != nil && !store.IsNotFound(err) {
			return fmt.Errorf("collector: delete pack %s: %w", s.ID, err)
		}
		rep.Deleted++
		rep.Freed += s.Size
		freed += s.Size
	}
	return nil
}

// checkpoint asks for one. What waits for it can also wait for the next one.
func (c *Collector) checkpoint(ctx context.Context) {
	if err := c.o.Checkpoint(ctx); err != nil && ctx.Err() == nil {
		c.o.Logger.Warn("collector: no checkpoint", "err", err)
	}
}
