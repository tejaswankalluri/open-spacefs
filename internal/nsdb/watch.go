package nsdb

import (
	"context"
	"errors"
	"time"
)

// When Check runs by itself. Variables for tests.
var (
	checkDelay = time.Minute        // after Open, as there is much else to do then
	checkEvery = 7 * 24 * time.Hour // if all went well
	checkRetry = 10 * time.Minute   // after it was stopped or failed
)

// watch runs Check in the background: soon after an unclean stop, and from time to
// time. If that finds damage, the database is condemned, as always.
func (d *DB) watch(ctx context.Context, clean bool, delay, every, retry time.Duration) {
	defer close(d.watched)
	if !clean {
		// Remember it, in case the check does not happen this time.
		_ = d.setChecked(ctx, time.Time{})
	}
	for wait := delay; ; {
		var last uint64
		if err := d.read(ctx, func(v *view) (err error) {
			last, err = v.metaNumber(metaChecked)
			return err
		}); err != nil && ctx.Err() == nil {
			return // closed or damaged
		}
		if last != 0 {
			// The clock may have been wrong, so never wait longer than every.
			due := min(time.Until(time.Unix(int64(last), 0).Add(every)), every)
			wait = max(wait, due)
		}
		timer := time.NewTimer(wait)
		select {
		case <-ctx.Done():
			timer.Stop()
			return
		case <-timer.C:
		}
		if err := d.checkNow(ctx); errors.Is(err, ErrDamaged) || errors.Is(err, ErrClosed) {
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

func (d *DB) checkNow(ctx context.Context) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	d.mu.Lock()
	d.cancelCheck = cancel
	d.mu.Unlock()
	if err := d.Check(ctx); err != nil {
		return err
	}
	return d.setChecked(ctx, time.Now())
}

// stopCheck ends a Check that runs by itself, because it holds up the WAL.
func (d *DB) stopCheck() {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.cancelCheck != nil {
		d.cancelCheck()
	}
}
