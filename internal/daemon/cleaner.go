package daemon

import (
	"context"
	"errors"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/tejaswankalluri/open-spacefs/internal/collector"
	"github.com/tejaswankalluri/open-spacefs/internal/control"
	"github.com/tejaswankalluri/open-spacefs/internal/drive"
	"github.com/tejaswankalluri/open-spacefs/internal/localstate"
	"github.com/tejaswankalluri/open-spacefs/internal/messages"
)

const (
	// firstSweep leaves the time after a mount to the user.
	firstSweep = 5 * time.Minute
	// sweepCheck is how often to ask the collector whether it is time.
	sweepCheck = 10 * time.Minute
)

// cleaner frees space in the bucket once a day, if the user has switched that on. As long as
// it is off it does not even look. Its zero value is off.
type cleaner struct {
	switching sync.Mutex // held while on and the file for it change

	// short: the last sweep was one with the short wait. When it expects something to go
	// is not when the daily ones do it.
	short atomic.Bool

	mu    sync.Mutex
	on    bool
	ended bool          // no more runs
	stop  func()        // ends the run that is going on, or nil
	idle  chan struct{} // closed when that has ended
	kick  chan struct{} // to look at once
}

var errCleanupOff = errors.New("daemon: the cleanup is switched off")

// run calls fn, unless another run is going on: then it waits for the end of that first. fn
// ends early if the cleanup is switched off, or if the drive is about to be closed.
func (c *cleaner) run(ctx context.Context, fn func(context.Context) error) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	for {
		c.mu.Lock()
		if !c.on || c.ended {
			c.mu.Unlock()
			return errCleanupOff
		}
		if c.stop == nil {
			break
		}
		idle := c.idle
		c.mu.Unlock()
		select {
		case <-idle:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	c.stop, c.idle = cancel, make(chan struct{})
	c.mu.Unlock()
	defer func() {
		c.mu.Lock()
		close(c.idle)
		c.stop, c.idle = nil, nil
		c.mu.Unlock()
	}()
	return fn(ctx)
}

// halt switches it off, for good if ended is set, and returns when nothing is going on any
// more.
func (c *cleaner) halt(ended bool) {
	c.mu.Lock()
	c.on, c.ended = c.on && ended, c.ended || ended
	idle := c.idle
	if c.stop != nil {
		c.stop()
	}
	c.mu.Unlock()
	if idle != nil {
		<-idle
	}
}

func (c *cleaner) isOn() (on, running bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.on, c.stop != nil
}

// switchCleanup notes what the user wants, also for later mounts, and does it.
func (d *daemon) switchCleanup(on bool) error {
	d.clean.switching.Lock()
	defer d.clean.switching.Unlock()
	if !on {
		d.clean.halt(false) // first: it must be off even if that cannot be noted
	}
	if err := localstate.Write(d.held.Dir, localstate.CleanupFile, localstate.Cleanup{On: on}); err != nil {
		return err
	}
	d.Log.Info("cleanup", "on", on)
	if on {
		d.clean.mu.Lock()
		d.clean.on = true
		d.clean.mu.Unlock()
		select {
		case d.clean.kick <- struct{}{}:
		default:
		}
	}
	return nil
}

// cleanUp makes a sweep when it is time for one. It returns when ctx ends.
func (d *daemon) cleanUp(ctx context.Context) {
	t := time.NewTimer(firstSweep)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		case <-d.clean.kick:
		}
		t.Reset(sweepCheck)
		if on, _ := d.clean.isOn(); !on {
			continue
		}
		if _, due, err := d.drive.CollectorStatus(); err != nil || !due {
			continue
		}
		_, _ = d.collect(ctx, collector.Order{Act: true})
	}
}

// collect makes a sweep now.
func (d *daemon) collect(ctx context.Context, o collector.Order) (freed int64, err error) {
	start := time.Now()
	err = d.clean.run(ctx, func(ctx context.Context) error {
		rep, err := d.drive.Collect(ctx, o)
		freed = rep.Freed
		if rep.Plan != nil {
			d.clean.short.Store(o.AtOnce)
		}
		return err
	})
	switch lease := (*collector.LeaseError)(nil); {
	case errors.Is(err, errCleanupOff), errors.Is(err, context.Canceled):
	case errors.As(err, &lease):
		d.Log.Debug("cleanup", "err", err)
	case err != nil:
		d.Log.Warn("cleanup", "err", err, "freed", freed)
	default:
		d.Log.Info("cleanup", "freed", freed, "took", time.Since(start).Round(time.Millisecond))
	}
	return freed, err
}

// cleanup says how the cleanup is, and what of it needs the user.
func (d *daemon) cleanup() (*control.Cleanup, []messages.Message) {
	on, running := d.clean.isOn()
	s, _, err := d.drive.CollectorStatus()
	if err != nil {
		c := &control.Cleanup{On: on, Running: running}
		if !errors.Is(err, drive.ErrNoCollector) {
			c.Error = err.Error()
		}
		return c, nil
	}
	c := &control.Cleanup{
		On: on, Running: running, Known: true, Last: s.Last.Time, Error: s.Err,
		Waiting: s.Last.Waiting, AtOnce: s.Last.AtOnce, Next: s.Last.Next, NextBytes: s.Last.NextBytes, Freed: s.Freed,
	}
	if d.clean.short.Load() {
		c.Next, c.NextBytes = time.Time{}, 0
	}
	if !s.Lease.Mine && s.Lease.Until.After(time.Now()) {
		c.Elsewhere = s.Lease.Until
	}
	var needs []messages.Message
	if s.Alarm != nil {
		c.Alarm = alarmID(s.Alarm)
		needs = append(needs, messages.CleanupStopped(d.Space, s.Alarm.Since, c.Alarm))
	}
	for _, n := range s.News {
		if n.Kind != collector.AlarmRaised { // the alarm itself says it, for as long as there is one
			needs = append(needs, messages.News(d.Space, string(n.Kind), n.Text, strconv.FormatInt(n.Time.UnixNano(), 36)))
		}
	}
	return c, needs
}

// alarmID names an alarm, so that nobody clears one that they have not seen.
func alarmID(a *collector.Alarm) string {
	return strconv.FormatInt(max(0, a.Since.UnixMilli()), 36)
}

// cleaning answers the calls that change something about the cleanup.
func (d *daemon) cleaning(ctx context.Context, r *replies, req control.Request) {
	var do func() error
	var freed int64
	switch req.Call {
	case control.CallCleanupOn:
		do = func() error { return d.switchCleanup(true) }
	case control.CallCleanupOff:
		do = func() error { return d.switchCleanup(false) }
	case control.CallCleanupNow:
		do = func() (err error) {
			freed, err = d.collect(ctx, collector.Order{Act: true, AtOnce: true})
			return err
		}
	case control.CallCleanupTake:
		do = func() (err error) {
			_, err = d.collect(ctx, collector.Order{Act: true, TakeLease: true})
			return err
		}
	case control.CallCleanupSeen:
		do = func() error {
			at, err := strconv.ParseInt(req.ID, 36, 64)
			if err != nil {
				return messages.OtherNews(d.Space)
			}
			return d.drive.AcknowledgeNews(time.Unix(0, at))
		}
	case control.CallClearAlarm:
		do = func() error {
			s, _, err := d.drive.CollectorStatus()
			if err != nil {
				return err
			}
			if s.Alarm == nil || alarmID(s.Alarm) != req.ID {
				return messages.OtherAlarm(d.Space)
			}
			return d.drive.ClearAlarm(ctx)
		}
	default:
		_ = r.fail(messages.NotYet(req.Call))
		return
	}
	done := make(chan error, 1)
	go func() { done <- do() }()
	t := time.NewTicker(500 * time.Millisecond)
	defer t.Stop()
	for {
		select {
		case err := <-done:
			if err != nil {
				_ = r.fail(d.noCleanup(err))
				return
			}
			st := d.status()
			st.Cleanup.FreedNow = freed
			r.end(st)
			return
		case <-t.C:
			r.progress(r.said)
		}
	}
}

func (d *daemon) noCleanup(err error) *messages.Error {
	var said *messages.Error
	switch {
	case errors.As(err, &said):
		return said
	case errors.Is(err, errCleanupOff):
		return messages.CleanupOff(d.Space)
	}
	return &messages.Error{Message: messages.Explain(err, messages.About{Drive: d.Space})}
}
