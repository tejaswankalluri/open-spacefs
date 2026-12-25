package checkpoint

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/tejaswankalluri/open-spacefs/internal/metalog"
)

// ErrDeletionOff means that Truncate was called without TruncateOptions.Delete.
var ErrDeletionOff = errors.New("checkpoint: deletion of log segments is switched off")

// TruncatePlan says what may be done about the log at one moment, by the rules of
// ADR-023 §4. At most one of RaiseTo and DeleteBelow is set.
type TruncatePlan struct {
	// DeleteBelow says that the segments below it may be deleted, 0 for none.
	DeleteBelow uint64
	// RaiseTo is the new floor, 0 if it has to stay.
	RaiseTo uint64
	// Wait is how long it takes until more can be done, 0 if that depends on the
	// next checkpoint.
	Wait time.Duration
}

// planTruncate decides from a ROOT that was just read. stale says that there are
// segments below the floor. now is the server's time.
func planTruncate(root *metalog.Root, stale bool, now time.Time) TruncatePlan {
	var since time.Duration
	if root.LogFloor > 1 {
		since = now.Sub(time.UnixMilli(root.LogFloorAt))
		if since < metalog.TruncateGrace { // also if the clock says it is in the future
			return TruncatePlan{Wait: metalog.TruncateGrace - since}
		}
	}
	// First delete, then raise: raising starts the wait again.
	if stale {
		return TruncatePlan{DeleteBelow: root.LogFloor}
	}
	if ck := root.Checkpoint; ck != nil && ck.Seq > root.LogFloor {
		return TruncatePlan{RaiseTo: ck.Seq}
	}
	return TruncatePlan{}
}

// PlanTruncate reads ROOT and the start of the log and says what may be done.
// now must be the server's time: a local clock that is ahead would delete what
// others still need.
func PlanTruncate(ctx context.Context, st Store, now time.Time) (*metalog.StoredRoot, TruncatePlan, error) {
	root, err := metalog.LoadRoot(ctx, st.Backend, st.Space)
	if err != nil {
		return nil, TruncatePlan{}, err
	}
	objs, err := st.Backend.ListAfter(ctx, metalog.LogPrefix(st.Space), "", 1)
	if err != nil {
		return nil, TruncatePlan{}, fmt.Errorf("checkpoint: list segments: %w", err)
	}
	stale := len(objs) > 0 && objs[0].Key < metalog.SegmentKey(st.Space, root.LogFloor)
	return root, planTruncate(&root.Root, stale, now), nil
}

// TruncateOptions switch on what Truncate does.
type TruncateOptions struct {
	// Delete allows Truncate to do anything at all. Do not set it before the store
	// API gives the server's time (T6-D8).
	Delete bool
	// ServerTime returns the time of the store's server, never of this machine.
	ServerTime func(context.Context) (time.Time, error)
}

// Truncate does what PlanTruncate says: it raises the log floor to the
// checkpoint, or, two days later, deletes the segments below the floor. Before it
// raises the floor it reads the whole checkpoint, because from then on nothing
// else holds what the old segments said.
func Truncate(ctx context.Context, st Store, o TruncateOptions) (TruncatePlan, error) {
	if !o.Delete || o.ServerTime == nil {
		return TruncatePlan{}, ErrDeletionOff
	}
	// The time comes first, so that it is not later than ROOT.
	now, err := o.ServerTime(ctx)
	if err != nil {
		return TruncatePlan{}, err
	}
	root, plan, err := PlanTruncate(ctx, st, now)
	if err != nil {
		return plan, err
	}
	switch {
	case plan.RaiseTo > 0:
		r, err := OpenReader(ctx, st, root, 0)
		if err != nil {
			return plan, err
		}
		if err := r.Verify(ctx); err != nil {
			return plan, fmt.Errorf("checkpoint %d must not replace the log: %w", root.Checkpoint.Seq, err)
		}
		// The wait begins now and not when the check did.
		if now, err = o.ServerTime(ctx); err != nil {
			return plan, err
		}
		_, err = metalog.UpdateRoot(ctx, st.Backend, st.Space, root, func(r *metalog.Root) error {
			r.LogFloor, r.LogFloorAt = plan.RaiseTo, now.UnixMilli()
			return nil
		})
		return plan, err
	case plan.DeleteBelow > 0:
		prefix, end := metalog.LogPrefix(st.Space), metalog.SegmentKey(st.Space, plan.DeleteBelow)
		for {
			// Always from the start, where a machine that slept may have left one.
			objs, err := st.Backend.ListAfter(ctx, prefix, "", 1000)
			if err != nil {
				return plan, fmt.Errorf("checkpoint: list segments: %w", err)
			}
			n := 0
			for _, x := range objs {
				if x.Key >= end {
					break
				}
				if err := st.Backend.Delete(ctx, x.Key); err != nil {
					return plan, fmt.Errorf("checkpoint: delete %s: %w", x.Key, err)
				}
				n++
			}
			if n == 0 {
				return plan, nil
			}
		}
	}
	return plan, nil
}
