package collector

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/tejaswankalluri/open-spacefs/internal/metalog"
	"github.com/tejaswankalluri/open-spacefs/internal/pack"
	"github.com/tejaswankalluri/open-spacefs/internal/store"
)

// permitFor is how old the ROOT may be by which something is done.
const permitFor = time.Minute

// maxFailed is how many DELETEs in a row may fail before a run stops.
const maxFailed = 3

var errGaveUp = errors.New("collector: the run has stopped early")

// opsAtOnce is how many packs change their state in one transaction.
const opsAtOnce = 200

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
	now := p.c.o.Clock()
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
	// What is given up can only be deleted when that is in a checkpoint.
	want := plan.WantCheckpoint
	for _, x := range plan.Packs {
		want = want || x.Reason == GivenUp && x.next == Keep && len(plan.Alarm) == 0
	}
	derr := c.delete(ctx, p, plan, steps, rep)
	if errors.Is(derr, errGaveUp) || ctx.Err() != nil {
		return derr // most likely nothing works
	}
	if err := c.states(ctx, p, plan, steps, rep); err != nil {
		return errors.Join(derr, err)
	}
	made := (want || rep.GivenUp > 0) && c.checkpoint(ctx)
	rep.more = made || rep.Retired > 0
	return errors.Join(derr, ctx.Err())
}

// delete deletes objects, one after the other. Those that are given up are deleted in
// the checkpoint that ROOT names, and neither that nor anything after it uses them. That
// can't change any more: ids are used once, a state never goes back, and ROOT neither.
// Those that a checkpoint has dropped are used by no checkpoint after it, as a new one
// takes over pages only from the one that it replaces. Who still reads the old one has
// had droppedWait to end.
func (c *Collector) delete(ctx context.Context, p *permit, plan *Plan, steps []Step, rep *Report) (err error) {
	freed, failed, gone := int64(0), 0, map[pack.ID]bool{}
	defer func() {
		if freed > 0 {
			last := plan.without(gone).Summary()
			err = errors.Join(err, c.update(func(f *file) { f.Freed, f.Last = f.Freed+freed, last }))
		}
	}()
	for _, s := range steps {
		if s.Do != Delete {
			continue
		}
		if perr := p.check(ctx); perr != nil {
			return errors.Join(err, perr, errGaveUp)
		}
		if derr := c.o.Store.Backend.Delete(ctx, pack.Key(c.o.Store.Space, s.ID)); derr != nil && !store.IsNotFound(derr) {
			// One that can't be deleted must not keep all others for ever.
			err = errors.Join(err, fmt.Errorf("collector: delete pack %s: %w", s.ID, derr))
			if failed++; failed == maxFailed {
				return errors.Join(err, errGaveUp)
			}
			continue
		}
		failed, gone[s.ID] = 0, true
		rep.Deleted++
		rep.Freed += s.Size
		freed += s.Size
	}
	return err
}

// states changes the states of dead packs in the log. A pack becomes retiring first, and
// no machine can refer to it after that, as the log refuses it. So once a sweep after
// that finds it unused, it stays unused, and only then it begins to wait.
func (c *Collector) states(ctx context.Context, p *permit, plan *Plan, steps []Step, rep *Report) error {
	var up, retire []metalog.Op
	for _, s := range steps {
		switch s.Do {
		case GiveUp:
			up = append(up, &metalog.SetPackState{Pack: s.ID, State: metalog.PackDeleted})
		case Retire:
			retire = append(retire, &metalog.SetPackState{Pack: s.ID, State: metalog.PackRetiring})
		}
	}
	if len(up)+len(retire) == 0 {
		return nil
	}
	used, err := c.usedSince(ctx, plan.End)
	if err != nil {
		return err
	}
	for _, x := range []struct {
		ops []metalog.Op
		n   *int
	}{{up, &rep.GivenUp}, {retire, &rep.Retired}} {
		ops := slices.DeleteFunc(x.ops, func(op metalog.Op) bool { return used[op.(*metalog.SetPackState).Pack] })
		for part := range slices.Chunk(ops, opsAtOnce) {
			n, err := c.commit(ctx, p, part)
			*x.n += n
			if err != nil {
				return err
			}
		}
	}
	return nil
}

// usedSince returns the packs that anything in the log after pos refers to. A sweep of a
// large drive takes minutes. Without this a pack that has just come into use would
// become retiring. That does no harm, but nobody could share its chunks any more.
func (c *Collector) usedSince(ctx context.Context, pos metalog.Position) (map[pack.ID]bool, error) {
	u, used := newUses(), map[pack.ID]bool{}
	if _, err := c.o.Store.Follow(ctx, pos, func(s *metalog.Segment) error {
		for i := range s.Txns {
			for _, r := range s.Txns[i].Records {
				if r, ok := r.(*metalog.RemapRecord); ok {
					used[r.To.Pack] = true
				}
				u.record(r)
			}
		}
		return nil
	}); err != nil {
		// It may have slept since the sweep.
		if r, rerr := c.root(ctx); rerr == nil && r.LogFloor > pos.Seq+1 {
			err = fmt.Errorf("%w: the log was truncated after the sweep", metalog.ErrRootChanged)
		}
		return nil, err
	}
	// The packs of chunk lists are in Content.PagePacks too, so nobody has to read them.
	for id := range u.packs {
		used[id] = true
	}
	return used, nil
}

// commit writes ops in one transaction and returns how many of them have worked. Those
// that the log refuses are left out: another machine was faster.
func (c *Collector) commit(ctx context.Context, p *permit, ops []metalog.Op) (int, error) {
	ops = slices.Clone(ops)
	for len(ops) > 0 {
		if err := p.check(ctx); err != nil {
			return 0, err
		}
		c.n++
		_, err := c.o.Log.Commit(ctx, metalog.Request{ID: metalog.TxnID{Stream: c.stream, N: c.n}, Ops: ops})
		c.o.Log.Settled(c.stream, c.n+1) // never again, whatever the outcome: the next sweep sees it
		if r := (*metalog.RejectError)(nil); errors.As(err, &r) && r.Op >= 0 && r.Op < len(ops) {
			c.o.Logger.Debug("collector: refused", "op", ops[r.Op], "err", err)
			ops = slices.Delete(ops, r.Op, r.Op+1)
			continue
		}
		if err != nil {
			return 0, fmt.Errorf("collector: change the state of %d packs: %w", len(ops), err)
		}
		return len(ops), nil
	}
	return 0, nil
}

// checkpoint asks for one. What waits for it can also wait for the next one.
func (c *Collector) checkpoint(ctx context.Context) bool {
	err := c.o.Checkpoint(ctx)
	if err != nil && ctx.Err() == nil {
		c.o.Logger.Warn("collector: no checkpoint", "err", err)
	}
	return err == nil
}
