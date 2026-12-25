package nsdb

import (
	"context"
	"errors"
	"time"
)

// When Check runs by itself. Variables for tests.
var (
	checkDelay = time.Minute      // after Open, as there is much else to do then
	checkEvery = 24 * time.Hour   // if all went well
	checkRetry = 10 * time.Minute // after it was stopped or failed
)

// pacer makes a Check that nobody waits for work half of the time only. Longer rests
// would let the WAL grow for longer. A low priority of its thread would do harm: the
// scheduler of Go and the allocator of SQLite have locks, and everybody would wait
// for a thread that holds one and does not get to run. If somebody calls Check, it
// does not rest any more.
type pacer struct {
	d     *DB
	since time.Time
}

func (p *pacer) rest() {
	if worked := time.Since(p.since); worked > 5*time.Millisecond && p.d.awaited.Load() == 0 {
		time.Sleep(min(worked, 50*time.Millisecond))
		p.since = time.Now()
	}
}

// watch runs Check in the background: soon after an unclean stop, and from time to
// time. If that finds damage, the database is condemned, as always.
func (d *DB) watch(ctx context.Context, delay, every, retry time.Duration) {
	defer close(d.watched)
	if d.due.Load() {
		// Remember it, in case the check does not happen this time.
		select {
		case d.checking <- struct{}{}: // or else it could undo what a Check has noted
			if d.due.Load() {
				_ = d.setChecked(ctx, time.Time{})
			}
			<-d.checking
		case <-ctx.Done():
		}
	}
	for wait := delay; ; {
		ended := d.checked.Load()
		last, err := d.LastCheck(ctx)
		if err != nil && ctx.Err() == nil {
			return // closed or damaged
		}
		if !last.IsZero() {
			// The clock may have been wrong, so never wait longer than every.
			due := min(time.Until(last.Add(every)), every)
			wait = max(wait, due)
		}
		timer := time.NewTimer(wait)
		select {
		case <-ctx.Done():
			timer.Stop()
			return
		case <-timer.C:
		}
		if d.checked.Load() != ended {
			wait = delay // somebody called Check meanwhile
			continue
		}
		if err := d.checkNow(ctx, ended); errors.Is(err, ErrDamaged) || errors.Is(err, ErrClosed) {
			return
		} else if wait = delay; err != nil {
			wait = retry
		}
	}
}

func (d *DB) setChecked(ctx context.Context, at time.Time) error {
	return d.update(ctx, func(t *tx) error {
		if at.IsZero() {
			return t.setMeta(metaChecked, nil)
		}
		return t.setNumber(metaChecked, uint64(at.Unix()))
	})
}

func (d *DB) checkNow(ctx context.Context, ended int64) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	d.mu.Lock()
	d.cancelCheck = cancel
	d.mu.Unlock()
	p := pacer{d, time.Now()}
	return d.check(ctx, ended, p.rest)
}

// stopCheck ends a Check that runs by itself, because it holds up the WAL.
func (d *DB) stopCheck() {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.cancelCheck != nil {
		d.cancelCheck()
	}
}
