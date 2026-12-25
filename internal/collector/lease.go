package collector

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/tejaswankalluri/open-spacefs/internal/metalog"
	"github.com/tejaswankalluri/open-spacefs/internal/pack"
)

// The lease is Root.GC. It saves work and requests, as only one machine sweeps, but
// nothing depends on it: what is deleted can never be needed again, whoever deletes
// it. So a machine that wrongly thinks that it has the lease does no harm.
//
// An alarm is a lease too, of an owner that is no machine, and it never ends. So every
// machine obeys it, and ROOT has no field that older builds do not know: they would
// refuse to work with it. All builds keep the lease as it is when they change ROOT.

const (
	// leaseFor is long because the waits are only known to the machine that has them.
	// If two laptops took a short lease from each other each day, none would get far.
	leaseFor = 7 * day
	// renewBelow is how much is left when the lease is renewed.
	renewBelow = 4 * day
	// alarmFor is a thousand years in milliseconds. The end of an alarm minus this is
	// when it was raised.
	alarmFor = 1000 * 365 * 24 * 3600 * 1000
)

// alarmOwner is the owner of a lease that is an alarm.
var alarmOwner = metalog.ID([]byte("gc stopped alarm"))

// LeaseError means that another machine collects. That is as it should be.
type LeaseError struct{ Until time.Time }

func (e *LeaseError) Error() string {
	return fmt.Sprintf("collector: another computer has the lease until %s", e.Until.UTC().Format(time.RFC3339))
}

// AlarmError means that a pack which can never be used again was in use, so this
// package or the log is wrong. No machine deletes anything on this drive until a person
// has called ClearAlarm.
type AlarmError struct {
	Since time.Time
	Packs []pack.ID // only the machine that found them knows
}

func (e *AlarmError) Error() string {
	return fmt.Sprintf("collector: nothing is deleted from this space since %s, because a pack that was given up was in use (%d known here)",
		e.Since.UTC().Format(time.RFC3339), len(e.Packs))
}

// Alarm is what this machine knows about an alarm.
type Alarm struct {
	Since time.Time
	Packs []pack.ID // only the machine that found them knows
}

// alarmIn returns since when there is an alarm.
func alarmIn(l *metalog.Lease) (since time.Time, ok bool) {
	if l == nil || l.Owner != alarmOwner {
		return time.Time{}, false
	}
	return time.UnixMilli(l.Expires - alarmFor).UTC(), true
}

func epoch(l *metalog.Lease) uint64 {
	if l == nil {
		return 0
	}
	return l.Epoch
}

// root reads ROOT.
func (c *Collector) root(ctx context.Context) (*metalog.StoredRoot, error) {
	r, err := metalog.LoadRoot(ctx, c.o.Store.Backend, c.o.Store.Space)
	if err == nil {
		c.trunc.Saw(r)
	}
	return r, err
}

// setLease puts l in the place of the lease in r. The result may be newer than that.
func (c *Collector) setLease(ctx context.Context, r *metalog.StoredRoot, l metalog.Lease) (*metalog.StoredRoot, error) {
	return metalog.UpdateRoot(ctx, c.o.Store.Backend, c.o.Store.Space, r, func(r *metalog.Root) error {
		r.GC = &l
		return nil
	})
}

// rootMoved reports whether a change of ROOT has to be decided again by a new ROOT. That
// also goes for one of which nobody can say whether it has landed, as when the machine
// slept meanwhile and there are many newer ones: the lease and the floor are in ROOT, so
// it does no harm to ask for the same once more.
func rootMoved(err error) bool {
	return errors.Is(err, metalog.ErrRootChanged) || errors.Is(err, metalog.ErrOutcomeUnknown)
}

// checkAlarm compares what this machine knows about an alarm with ROOT, and returns an
// *AlarmError if there is one.
func (c *Collector) checkAlarm(ctx context.Context, r *metalog.StoredRoot) error {
	f := c.known()
	var packs []pack.ID
	if f.Memory != nil && f.Memory.LogID == r.LogID {
		packs = f.Memory.Alarm
	}
	if since, ok := alarmIn(r.GC); ok {
		if f.Mark != r.GC.Epoch {
			mark := func(f *file) { f.Mark, f.AlarmSince, f.Marked = r.GC.Epoch, since, packs }
			err := error(nil)
			if len(packs) > 0 { // that has been told
				err = c.update(mark)
			} else {
				err = c.tell(AlarmRaised, "Another computer has stopped the deletion in this space for all computers. "+
					"If you can still use that one, it says why. No storage is freed until somebody allows it again, on any computer.", mark)
			}
			if err != nil {
				return err
			}
		}
		return &AlarmError{since, packs}
	}
	if f.Mark > 0 && epoch(r.GC) > f.Mark {
		// A person has cleared it, maybe on another machine.
		packs = slices.DeleteFunc(slices.Clone(packs), func(id pack.ID) bool { return slices.Contains(f.Marked, id) })
		if err := c.update(func(f *file) {
			f.Mark, f.AlarmSince, f.Marked, f.Memory = 0, time.Time{}, nil, f.Memory.restart()
			if f.Memory != nil {
				f.Memory.Alarm = packs
			}
		}); err != nil {
			return err
		}
	}
	if len(packs) > 0 {
		return c.raise(ctx, r.LogID, packs, true)
	}
	return nil
}

func alarmText(packs int, files []string) string {
	s := fmt.Sprintf("Nothing is deleted from this space any more, by any computer, so no storage is freed. %d packs of data were given up for good, "+
		"but then a file used them. That must not happen, and it is a fault in ospacefs or in the space. "+
		"Please report it before you allow deletion again.", packs)
	if len(files) > 0 {
		s += fmt.Sprintf(" Files that use them: %q.", files[:min(len(files), 5)])
	}
	return s
}

// raise stops all machines. It returns an *AlarmError, or another error if ROOT could not
// be changed. told says that the news about it are saved. Then the memory has the alarm, and the next Run tries again. If the answer
// of a change that has worked is lost and a person clears the alarm before that, it comes
// back once.
func (c *Collector) raise(ctx context.Context, log metalog.ID, packs []pack.ID, told bool) error {
	for n := 1; ; n++ {
		r, err := c.root(ctx)
		if err != nil {
			return err
		}
		if r.LogID != log {
			return fmt.Errorf("%w: the drive was made again", metalog.ErrRootChanged)
		}
		since, ok := alarmIn(r.GC)
		if !ok {
			// An alarm does not wait for a clock that is right.
			if since = r.At; since.IsZero() {
				since = c.o.Clock()
			}
			since = since.UTC().Truncate(time.Millisecond)
			r, err = c.setLease(ctx, r, metalog.Lease{Owner: alarmOwner, Epoch: epoch(r.GC) + 1, Expires: since.UnixMilli() + alarmFor})
			if rootMoved(err) && n < 2*tries {
				continue
			}
			if err != nil {
				return fmt.Errorf("collector: raise the alarm: %w", err)
			}
			if _, ok := alarmIn(r.GC); !ok { // somebody has cleared it in this moment
				return fmt.Errorf("%w: the alarm is gone again", metalog.ErrRootChanged)
			}
		}
		if told {
			if err := c.update(func(f *file) { f.Mark, f.AlarmSince, f.Marked = r.GC.Epoch, since, packs }); err != nil {
				return err
			}
		}
		return &AlarmError{since, packs}
	}
}

// ClearAlarm lets all machines delete again. Only a person may decide that. All waits of
// this machine begin again. It leaves a lease that has ended, so that any machine can
// take it, and the epoch says that the alarm was cleared.
func (c *Collector) ClearAlarm(ctx context.Context) error {
	select {
	case c.running <- struct{}{}:
		defer func() { <-c.running }()
	case <-ctx.Done():
		return ctx.Err()
	}
	seen := uint64(0) // the epoch of the alarm that the person has decided about
	for n := 1; ; n++ {
		r, err := c.root(ctx)
		if err != nil {
			return err
		}
		if since, ok := alarmIn(r.GC); ok {
			if seen > 0 && r.GC.Epoch != seen {
				return &AlarmError{since, nil} // a new one, raised while this machine slept
			}
			seen = r.GC.Epoch
			_, err = c.setLease(ctx, r, metalog.Lease{Owner: c.known().Owner, Epoch: r.GC.Epoch + 1, Expires: 1})
			if rootMoved(err) && n < 2*tries {
				continue
			}
			if err != nil {
				return fmt.Errorf("collector: clear the alarm: %w", err)
			}
		}
		return c.update(func(f *file) {
			f.Mark, f.AlarmSince, f.Marked, f.Next, f.Fails = 0, time.Time{}, nil, 0, 0
			if f.Memory = f.Memory.restart(); f.Memory != nil {
				f.Memory.Alarm = nil
			}
		})
	}
}

// standing returns nil if this machine may collect by what r says: the lease is its
// own, or free, or take is set.
func (c *Collector) standing(r *metalog.StoredRoot, take bool) (mine bool, left time.Duration, err error) {
	now, err := r.ServerTime(c.o.Clock())
	if err != nil {
		return false, 0, err
	}
	l := r.GC
	if l == nil {
		return false, 0, nil
	}
	until := time.UnixMilli(l.Expires).UTC()
	left = until.Sub(now)
	if l.Expires-now.UnixMilli() > int64(leaseFor/time.Millisecond)*2 {
		left = 2 * leaseFor // so far away that a Duration can't hold it
	}
	switch {
	case left <= 0:
		return false, 0, nil
	case l.Owner == c.known().Owner:
		return true, left, nil
	case take:
		return false, 0, nil
	}
	return false, 0, &LeaseError{until}
}

// begin looks whether this machine may sweep in order to delete something. It does not
// take the lease: that is only for one that has got through a sweep.
func (c *Collector) begin(ctx context.Context, o Order) error {
	r, err := c.root(ctx)
	if err != nil {
		return err
	}
	if err := c.checkAlarm(ctx, r); err != nil || !o.Act {
		return err
	}
	_, _, err = c.standing(r, o.TakeLease)
	return c.leased(err)
}

// leased notes whose lease it is if that is another machine.
func (c *Collector) leased(err error) error {
	if e := (*LeaseError)(nil); errors.As(err, &e) {
		return errors.Join(err, c.update(func(f *file) { f.Lease = Lease{Until: e.Until} }))
	}
	return err
}

// hold takes the lease after a complete sweep of log, or renews it if it ends soon. With
// always, ROOT is changed in any case. The result is ROOT as it is then.
func (c *Collector) hold(ctx context.Context, log metalog.ID, take, always bool) (*metalog.StoredRoot, error) {
	for n := 1; ; n++ {
		r, err := c.root(ctx)
		if err != nil {
			return nil, err
		}
		if r.LogID != log {
			return nil, fmt.Errorf("%w: the drive was made again", metalog.ErrRootChanged)
		}
		if err := c.checkAlarm(ctx, r); err != nil {
			return nil, err
		}
		mine, left, err := c.standing(r, take)
		if err != nil {
			return nil, c.leased(err)
		}
		if !mine || left < renewBelow || always {
			l := metalog.Lease{Owner: c.known().Owner, Epoch: epoch(r.GC), Expires: r.At.Add(leaseFor).UnixMilli()}
			if !mine {
				l.Epoch++
			}
			r, err = c.setLease(ctx, r, l)
			if rootMoved(err) && n < 2*tries {
				continue
			}
			if err != nil {
				return nil, fmt.Errorf("collector: take the lease: %w", err)
			}
			if r.GC == nil || r.GC.Owner != l.Owner { // somebody was faster
				take = false
				continue
			}
		}
		until := time.UnixMilli(r.GC.Expires).UTC()
		return r, c.update(func(f *file) { f.Lease = Lease{Mine: true, Until: until} })
	}
}

func (f *file) alarm() *Alarm {
	var packs []pack.ID
	if f.Memory != nil {
		packs = slices.Clone(f.Memory.Alarm)
	}
	if f.Mark == 0 && len(packs) == 0 {
		return nil
	}
	return &Alarm{f.AlarmSince, packs}
}
