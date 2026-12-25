package checkpoint

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/tejaswankalluri/open-spacefs/internal/metalog"
	"github.com/tejaswankalluri/open-spacefs/internal/store"
)

// ErrDeletionOff means that Truncator.Run was called without Truncator.Delete.
var ErrDeletionOff = errors.New("checkpoint: deletion of log segments is switched off")

const (
	// deleteBatch is how many segments are deleted before ROOT is read again, and
	// rootTrust how long that may take.
	deleteBatch = 200
	rootTrust   = time.Minute
	// fruitless is how often ROOT may be too old already when it arrives.
	fruitless = 3
	listPage  = 1000
	// maxFailed is how many DELETEs in a row may fail before Run stops. Those that fail
	// each time soon follow one another, so this is also how many of them there may be. If
	// the store can't be reached, reading ROOT after the first one ends it.
	maxFailed = 20
)

// errStuck means that some segments could not be deleted, but all others were.
var errStuck = errors.New("checkpoint: the other old segments are deleted")

// TruncatePlan says what may be done about the log at one moment, by the rules of
// ADR-023 §4. Plan sets at most one of RaiseTo and DeleteBelow.
type TruncatePlan struct {
	// DeleteBelow says that the segments below it may be deleted, 0 for none.
	DeleteBelow uint64
	// RaiseTo is the new floor, 0 if it has to stay.
	RaiseTo uint64
	// Wait is about how long it takes until more can be done, 0 if that depends on
	// the next checkpoint.
	Wait time.Duration

	// Deleted and Bytes are how many segments Run has deleted, also before an error.
	Deleted int
	Bytes   int64
}

// Truncator deletes the segments of a log that a checkpoint has replaced. Keep one
// for as long as the process runs: each update of ROOT hides for how long it has
// had its floor, and a Truncator remembers the oldest ROOT with that floor that it
// has seen. Otherwise nothing would be deleted in a space whose ROOT changes more
// often than every two hours. The zero value with a Store only plans.
type Truncator struct {
	Store Store
	// Delete allows Run to do anything at all.
	Delete bool
	// Keep is for how long a segment stays after it was stored. Less than TruncateGrace
	// changes nothing, as each one stays for that long below the floor. Nobody needs the
	// segments. But should a checkpoint be wrong in a way that Verify can't see, they are
	// what is left to put it right.
	Keep time.Duration
	// Check is asked about each ROOT by which something is going to be done. An error ends
	// Run. May be nil.
	Check func(*metalog.StoredRoot) error
	// Clock is that of this machine. Nil is time.Now, anything else is for tests.
	Clock func() time.Time

	mu     sync.Mutex
	oldest *metalog.StoredRoot
}

// Saw tells of a ROOT that was read. Run does so itself. Who updates ROOT before
// Run, say to take the lease, passes the one that was read before that. Any ROOT of
// this space may be passed at any time.
func (t *Truncator) Saw(root *metalog.StoredRoot) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if o := t.oldest; root.Written.IsZero() || o != nil && o.LogID == root.LogID &&
		(root.LogFloor < o.LogFloor || root.LogFloor == o.LogFloor && !root.Written.Before(o.Written)) {
		return
	}
	t.oldest = root
}

// Oldest returns what Saw has kept, or nil. LogID, LogFloor and Written of it are enough
// for Saw in the next process.
func (t *Truncator) Oldest() *metalog.StoredRoot {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.oldest
}

func (t *Truncator) now() time.Time {
	if t.Clock != nil {
		return t.Clock()
	}
	return time.Now()
}

// planTruncate decides from a ROOT that was just read. stale says that there are
// segments below the floor. local is the time of this machine.
func planTruncate(root, earlier *metalog.StoredRoot, stale bool, local time.Time) (TruncatePlan, error) {
	if root.LogFloor > 1 {
		err := root.MayTruncate(earlier, local)
		if errors.Is(err, metalog.ErrTooEarly) {
			// The later one of the two things that MayTruncate asks for, as far as is known.
			left := metalog.TruncateGrace - root.At.Sub(time.UnixMilli(root.LogFloorAt))
			return TruncatePlan{Wait: max(left, time.Hour)}, nil
		}
		if err != nil {
			return TruncatePlan{}, err
		}
	}
	// First delete, then raise: raising starts the wait again.
	if stale {
		return TruncatePlan{DeleteBelow: root.LogFloor}, nil
	}
	if ck := root.Checkpoint; ck != nil && ck.Seq > root.LogFloor {
		return TruncatePlan{RaiseTo: ck.Seq}, nil
	}
	return TruncatePlan{}, nil
}

// Plan reads ROOT and the start of the log and says what may be done. It returns
// metalog.ErrClock if the server's time is not known for sure.
func (t *Truncator) Plan(ctx context.Context) (*metalog.StoredRoot, TruncatePlan, error) {
	return t.plan(ctx, false)
}

// plan with tried does not ask for segments to be deleted.
func (t *Truncator) plan(ctx context.Context, tried bool) (*metalog.StoredRoot, TruncatePlan, error) {
	root, err := metalog.LoadRoot(ctx, t.Store.Backend, t.Store.Space)
	if err != nil {
		return nil, TruncatePlan{}, err
	}
	local := t.now()
	t.Saw(root)
	objs, err := t.Store.Backend.ListAfter(ctx, metalog.LogPrefix(t.Store.Space), "", 1)
	if err != nil {
		return nil, TruncatePlan{}, fmt.Errorf("checkpoint: list segments: %w", err)
	}
	stale := !tried && len(objs) > 0 && objs[0].Key < metalog.SegmentKey(t.Store.Space, root.LogFloor)
	plan, err := planTruncate(root, t.Oldest(), stale, local)
	if err == nil && plan.RaiseTo > 0 && t.Keep > metalog.TruncateGrace {
		plan.RaiseTo, err = t.oldEnough(ctx, root)
	}
	return root, plan, err
}

// oldEnough returns the highest floor below which all segments were stored long enough
// ago, 0 if that is not above the present one. The time that they stay below the floor
// counts. It is right behind the last one that is seen to be old, and not at the first that
// is new: a listing may lack some.
func (t *Truncator) oldEnough(ctx context.Context, root *metalog.StoredRoot) (uint64, error) {
	prefix, end := metalog.LogPrefix(t.Store.Space), metalog.SegmentKey(t.Store.Space, root.Checkpoint.Seq)
	last := ""
	for more := true; more; {
		objs, err := t.Store.Backend.ListAfter(ctx, prefix, last, listPage)
		if err != nil {
			return 0, fmt.Errorf("checkpoint: list segments: %w", err)
		}
		more = len(objs) > 0
		for _, x := range objs {
			if x.Key >= end || x.ModTime.IsZero() || root.At.Sub(x.ModTime) < t.Keep-metalog.TruncateGrace {
				more = false
				break
			}
			last = x.Key
		}
	}
	if last == "" {
		return 0, nil
	}
	seq, err := strconv.ParseUint(strings.TrimPrefix(last, prefix), 16, 64)
	if err != nil {
		return 0, fmt.Errorf("checkpoint: %s is no segment", last)
	}
	if seq++; seq > root.LogFloor {
		return seq, nil
	}
	return 0, nil
}

func (t *Truncator) check(root *metalog.StoredRoot) error {
	if t.Check == nil {
		return nil
	}
	return t.Check(root)
}

// Run does what Plan says: it raises the log floor, at most to the checkpoint, or, two
// days later, deletes the segments below the floor. Before it raises the floor it reads
// the whole checkpoint, because from then on nothing else holds what the old
// segments said. After metalog.ErrRootChanged call it again.
//
// If a segment can't be deleted, it goes on with the others. Then it also raises the
// floor, as that one would stop all truncation for good otherwise. The error says so.
func (t *Truncator) Run(ctx context.Context) (TruncatePlan, error) {
	if !t.Delete {
		return TruncatePlan{}, ErrDeletionOff
	}
	root, plan, err := t.Plan(ctx)
	switch {
	case err != nil:
		return plan, err
	case plan.RaiseTo > 0:
		return plan, t.raise(ctx, root, plan.RaiseTo)
	case plan.DeleteBelow > 0:
		err = t.deleteBelow(ctx, root, plan.DeleteBelow, &plan)
		if !errors.Is(err, errStuck) {
			return plan, err
		}
		root, next, perr := t.plan(ctx, true)
		if perr == nil && next.RaiseTo > 0 {
			plan.RaiseTo = next.RaiseTo
			perr = t.raise(ctx, root, next.RaiseTo)
		}
		return plan, errors.Join(err, perr)
	}
	return plan, nil
}

func (t *Truncator) raise(ctx context.Context, root *metalog.StoredRoot, floor uint64) error {
	if _, err := root.ServerTime(t.now()); err != nil {
		return err // before all the work
	}
	if err := t.check(root); err != nil {
		return err
	}
	r, err := OpenReader(ctx, t.Store, root, 0)
	if err == nil {
		err = r.Verify(ctx)
	}
	if errors.Is(err, ErrGone) {
		// If the machine slept, there is a new one by now, and the packs of this one are
		// deleted. That is no damage.
		if now, rerr := metalog.LoadRoot(ctx, t.Store.Backend, t.Store.Space); rerr == nil && !sameCheckpoint(now, root) {
			return fmt.Errorf("%w while the checkpoint was read: %v", metalog.ErrRootChanged, err)
		}
	}
	if err != nil {
		return fmt.Errorf("checkpoint %d must not replace the log: %w", root.Checkpoint.Seq, err)
	}
	// That may have taken long, and the wait begins now.
	now, err := metalog.LoadRoot(ctx, t.Store.Backend, t.Store.Space)
	if err != nil {
		return err
	}
	if now.LogFloor != root.LogFloor || !sameCheckpoint(now, root) {
		return fmt.Errorf("%w while the checkpoint was read", metalog.ErrRootChanged)
	}
	if err := t.check(now); err != nil {
		return err
	}
	at, err := now.ServerTime(t.now())
	if err != nil {
		return err
	}
	now, err = metalog.UpdateRoot(ctx, t.Store.Backend, t.Store.Space, now, func(r *metalog.Root) error {
		r.LogFloor, r.LogFloorAt = floor, at.UnixMilli()
		return nil
	})
	if err == nil {
		t.Saw(now)
	}
	return err
}

// deleteBelow deletes the segments below floor in the log of root. If the space is
// deleted and made again meanwhile, those keys are segments of the new log, which
// must stay. So no DELETE is sent with a ROOT that is older than rootTrust by one of
// the local clocks. These may stand still while the machine sleeps, or it may sleep
// while a DELETE is on its way; the server's time in the answer shows that. Then
// this one may have hit the new log, but no other does. It counts in did.
func (t *Truncator) deleteBelow(ctx context.Context, root *metalog.StoredRoot, floor uint64, did *TruncatePlan) (err error) {
	after, failed := "", 0
	b, prefix, end := t.Store.Backend, metalog.LogPrefix(t.Store.Space), metalog.SegmentKey(t.Store.Space, floor)
	for tries := 0; ; tries++ {
		if tries == fruitless {
			return errors.Join(err, fmt.Errorf("checkpoint: nothing deleted, as reading root takes longer than %v", rootTrust))
		}
		// Always from the start, where a machine that slept may have left one, or from the
		// last one that can't be deleted.
		objs, lerr := b.ListAfter(ctx, prefix, after, deleteBatch)
		if lerr != nil {
			return errors.Join(err, fmt.Errorf("checkpoint: list segments: %w", lerr))
		}
		if len(objs) == 0 || objs[0].Key >= end {
			if err != nil {
				return errors.Join(err, errStuck)
			}
			return nil
		}
		// If the space was deleted and made again, these may be segments of the new one.
		// So this comes after the listing.
		start := t.now()
		now, rerr := metalog.LoadRoot(ctx, b, t.Store.Space)
		if rerr != nil {
			return errors.Join(err, rerr)
		}
		if now.LogID != root.LogID || now.LogFloor < floor {
			return errors.Join(err, fmt.Errorf("%w: the space now has log %s", metalog.ErrForked, now.LogID))
		}
		if cerr := t.check(now); cerr != nil {
			return errors.Join(err, cerr)
		}
		for _, x := range objs {
			if x.Key >= end {
				break
			}
			if passed(start, t.now(), rootTrust) {
				break
			}
			var at store.ServerTime
			if derr := b.Delete(store.WithServerTime(ctx, &at), x.Key); derr != nil {
				err = errors.Join(err, fmt.Errorf("checkpoint: delete %s: %w", x.Key, derr))
				if failed++; failed == maxFailed || ctx.Err() != nil {
					return err
				}
				tries, after = -1, x.Key
				break // the answer had no time, so ROOT is read again
			}
			tries, failed = -1, 0
			did.Deleted++
			did.Bytes += x.Size
			if at.Time().IsZero() || at.Time().Sub(now.At).Abs() > rootTrust {
				break
			}
		}
	}
}
