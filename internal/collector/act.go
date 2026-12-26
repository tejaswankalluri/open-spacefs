package collector

import (
	"context"
	"errors"
	"fmt"
	"io"
	"slices"
	"time"

	"github.com/tejaswankalluri/open-spacefs/internal/checkpoint"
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
	if err := p.c.may(ctx, r, p.log); err != nil {
		return err
	}
	p.at = now
	return nil
}

// may returns nil if this machine may go on by what r says.
func (c *Collector) may(ctx context.Context, r *metalog.StoredRoot, log metalog.ID) error {
	if r.LogID != log {
		return fmt.Errorf("%w: the space was made again", metalog.ErrRootChanged)
	}
	if err := c.checkAlarm(ctx, r); err != nil {
		return err
	}
	mine, _, err := c.standing(r, false)
	if err != nil {
		return c.leased(err)
	}
	if !mine {
		return fmt.Errorf("%w: the lease has ended", metalog.ErrRootChanged)
	}
	return nil
}

// over reports whether more than d has passed since start by any of the two clocks. The
// monotonic one may stand still while the machine sleeps, the other one may be set.
func over(start, now time.Time, d time.Duration) bool {
	mono, wall := now.Sub(start), now.Round(0).Sub(start.Round(0))
	return mono > d || wall > d || wall < 0
}

// act does what the plan says. The memory is saved by now.
func (c *Collector) act(ctx context.Context, plan *Plan, rules Rules, rep *Report) error {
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
		return errors.Join(derr, ctx.Err()) // most likely nothing works
	}
	if err := c.states(ctx, p, plan, steps, rep); err != nil {
		return errors.Join(derr, err)
	}
	berr := c.bar(ctx, p, plan, steps, rep)
	cerr := c.compact(ctx, p, plan, rep)
	// Packs that were emptied are in use until there is a checkpoint.
	made := (want || rep.GivenUp+rep.Barred+rep.Moved > 0) && ctx.Err() == nil && c.checkpoint(ctx)
	rep.more = made || rep.Retired > 0
	return errors.Join(derr, berr, cerr, c.truncate(ctx, plan, rules, rep), ctx.Err())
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
			n, err := c.commit(ctx, p, part, 1)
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
	u, used, err := c.usesSince(ctx, pos)
	if err != nil {
		return nil, err
	}
	// The packs of chunk lists are in Content.PagePacks too, so nobody has to read them.
	for id := range u.packs {
		used[id] = true
	}
	return used, nil
}

// usesSince returns the uses in the log after pos, and the packs that remaps lead to.
func (c *Collector) usesSince(ctx context.Context, pos metalog.Position) (*uses, map[pack.ID]bool, error) {
	u, remapped := newUses(), map[pack.ID]bool{}
	if _, err := c.o.Store.Follow(ctx, pos, func(s *metalog.Segment) error {
		for i := range s.Txns {
			for _, r := range s.Txns[i].Records {
				if r, ok := r.(*metalog.RemapRecord); ok {
					remapped[r.To.Pack] = true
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
		return nil, nil, err
	}
	return u, remapped, nil
}

// commit writes ops in one transaction. Each pack has as many of them in a row as each
// says. It returns how many packs have worked. Those that the log refuses are left out:
// another machine was faster.
func (c *Collector) commit(ctx context.Context, p *permit, ops []metalog.Op, each int) (int, error) {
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
			first := r.Op - r.Op%each
			ops = slices.Delete(ops, first, first+each)
			continue
		}
		if err != nil {
			return 0, fmt.Errorf("collector: change the state of %d packs: %w", len(ops)/each, err)
		}
		return len(ops) / each, nil
	}
	return 0, nil
}

// bar enters packs in the log that nothing has named for unnamedWait, and gives them up
// there at once. There are two that could still name one:
//
//   - A commit that is late. The log refuses it, as it has the pack by then, and its
//     owner uploads again. If that one was first, ours is refused.
//   - A checkpoint that is late. ROOT is changed here before its lists are read again. So
//     the swap of a writer that has begun before fails, and it does not begin again if it
//     has already taken hours. One that begins later uploads packs with new ids.
func (c *Collector) bar(ctx context.Context, p *permit, plan *Plan, steps []Step, rep *Report) (err error) {
	var adds []*metalog.AddPack
	failed := 0
	for _, s := range steps {
		if s.Do != Bar || s.Size == 0 { // the log takes no empty ones
			continue
		}
		kind, kerr := c.kind(ctx, s.Pack)
		switch {
		case kerr == nil:
			failed = 0
			adds = append(adds, &metalog.AddPack{Pack: s.ID, Size: s.Size, Kind: kind})
		case ctx.Err() != nil:
			return ctx.Err()
		case store.IsNotFound(kerr):
		case errors.Is(kerr, pack.ErrUnsupported): // a newer build knows what it is for
			c.o.Logger.Warn("collector: left alone", "pack", s.ID, "err", kerr)
		default:
			err = errors.Join(err, fmt.Errorf("collector: look at pack %s: %w", s.ID, kerr))
			if failed++; failed == maxFailed {
				return err
			}
		}
	}
	if len(adds) == 0 {
		return err
	}
	var named map[pack.ID]bool
	for n := 1; ; n++ {
		root, herr := c.hold(ctx, plan.LogID, false, true)
		if herr != nil {
			return errors.Join(err, herr)
		}
		var lerr error
		if named, lerr = c.named(ctx, root); lerr == nil {
			break
		}
		// If the machine slept, there is a new checkpoint by now, and the packs of this one
		// are deleted. Then the next round finds it. If they are missing in the present one,
		// that is damage.
		if n == tries || !errors.Is(lerr, checkpoint.ErrGone) {
			return errors.Join(err, fmt.Errorf("collector: read the lists of the checkpoint: %w", lerr))
		}
	}
	var ops []metalog.Op
	for _, a := range adds {
		if named[a.Pack] {
			continue
		}
		ops = append(ops, a)
		for s := metalog.PackRetiring; s <= metalog.PackBarred; s++ {
			ops = append(ops, &metalog.SetPackState{Pack: a.Pack, State: s})
		}
	}
	const each = 1 + int(metalog.PackBarred-metalog.PackLive)
	for part := range slices.Chunk(ops, opsAtOnce/each*each) {
		n, cerr := c.commit(ctx, p, part, each)
		rep.Barred += n
		if cerr != nil {
			return errors.Join(err, cerr)
		}
	}
	return err
}

// kind reads what a pack is for. One that is damaged counts as data.
func (c *Collector) kind(ctx context.Context, x Pack) (pack.Kind, error) {
	idx, err := pack.Open(ctx, object{c.o.Store.Backend, pack.Key(c.o.Store.Space, x.ID)}, x.ID, x.Size, 0)
	if errors.Is(err, pack.ErrCorrupt) {
		return pack.KindData, nil
	}
	if err != nil {
		return 0, err
	}
	return idx.Kind(), nil
}

// named returns the packs that the checkpoint of root names in any way.
func (c *Collector) named(ctx context.Context, root *metalog.StoredRoot) (map[pack.ID]bool, error) {
	ids := map[pack.ID]bool{}
	if root.Checkpoint == nil {
		return ids, nil
	}
	r, err := checkpoint.OpenReader(ctx, c.o.Store, root, 0)
	if err != nil {
		return nil, err
	}
	l, err := r.Lists(ctx)
	if err != nil {
		return nil, err
	}
	for _, x := range l.Own {
		ids[x.ID] = true
	}
	for _, x := range l.Dropped {
		ids[x.ID] = true
	}
	for id := range l.Packs {
		ids[id] = true
	}
	return ids, nil
}

// object reads one, for package pack.
type object struct {
	b   store.Backend
	key string
}

func (o object) ReadAt(ctx context.Context, p []byte, off int64) (int, error) {
	body, err := o.b.Get(ctx, o.key, off, int64(len(p)))
	if errors.Is(err, store.ErrOutOfRange) {
		return 0, io.EOF
	}
	if err != nil {
		return 0, err
	}
	defer body.Close()
	n, err := io.ReadFull(body, p)
	if err != nil { // it was cut off, which says nothing about the object
		return n, fmt.Errorf("%s: %w", o.key, io.ErrUnexpectedEOF)
	}
	return n, nil
}

// checkpoint asks for one. What waits for it can also wait for the next one.
func (c *Collector) checkpoint(ctx context.Context) bool {
	err := c.o.Checkpoint(ctx)
	if err != nil && ctx.Err() == nil {
		c.o.Logger.Warn("collector: no checkpoint", "err", err)
	}
	return err == nil
}
