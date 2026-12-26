package drive

import (
	"context"
	"errors"
	"path/filepath"
	"time"

	"github.com/tejaswankalluri/open-spacefs/internal/checkpoint"
	"github.com/tejaswankalluri/open-spacefs/internal/collector"
	"github.com/tejaswankalluri/open-spacefs/internal/localstate"
	"github.com/tejaswankalluri/open-spacefs/internal/metalog"
)

// ErrNoCollector means that the drive cannot be cleaned up right now: it is not connected
// yet, or its local state is being opened again.
var ErrNoCollector = errors.New("drive: it cannot be cleaned up right now")

// engineLog is the log of an engine for its Collector. After each CatchUp e.log is there and
// stays the same.
type engineLog struct {
	d *Drive
	e *engine
}

func (l engineLog) CatchUp(ctx context.Context) error {
	if err := l.d.halted(); err != nil {
		return err
	}
	return l.d.follow(ctx, l.e)
}

func (l engineLog) Position(ctx context.Context) (metalog.Position, error) {
	return l.e.log.Position(ctx)
}

func (l engineLog) Commit(ctx context.Context, r metalog.Request) (metalog.Result, error) {
	if err := l.d.halted(); err != nil {
		return metalog.Result{}, err
	}
	return l.e.log.Commit(ctx, r)
}

func (l engineLog) Settled(stream metalog.ID, n uint64) { l.e.log.Settled(stream, n) }

// openCollector gives e a Collector. A drive without one works as well, but is not cleaned
// up.
func (d *Drive) openCollector(e *engine) {
	ns, ok := e.ns.(interface{ Generation() (string, error) })
	if !ok {
		e.collErr = ErrNoCollector
		return
	}
	g, err := ns.Generation()
	if err == nil {
		o := collector.Options{
			Store: checkpoint.Store{Backend: d.cfg.Backend, Space: d.cfg.Space}, Log: engineLog{d, e}, State: e.ns,
			File: filepath.Join(d.cfg.Dir, localstate.CollectorFile), Generation: g, Logger: d.cfg.Logger,
			Checkpoint: func(ctx context.Context) error { return d.checkpointNow(ctx, e) },
		}
		if d.cfg.Collector != nil {
			d.cfg.Collector(&o)
		}
		e.coll, err = collector.Open(o)
	}
	if err != nil {
		e.coll, e.collErr = nil, err
		d.cfg.Logger.Error("drive: nothing can be cleaned up until the next mount", "err", err)
	}
}

// Collect runs the Collector. It ends early if ctx does, or if the drive is closed or
// repaired. The Report is never nil.
func (d *Drive) Collect(ctx context.Context, o collector.Order) (*collector.Report, error) {
	var rep *collector.Report
	err := d.collecting(ctx, func(ctx context.Context, c *collector.Collector) (err error) {
		rep, err = c.Run(ctx, o)
		return err
	})
	if rep == nil {
		rep = &collector.Report{}
	}
	return rep, err
}

// ClearAlarm is that of the Collector. Only a person may ask for it.
func (d *Drive) ClearAlarm(ctx context.Context) error {
	return d.collecting(ctx, func(ctx context.Context, c *collector.Collector) error { return c.ClearAlarm(ctx) })
}

// collecting calls fn with a Collector that may use the store.
func (d *Drive) collecting(ctx context.Context, fn func(context.Context, *collector.Collector) error) error {
	e, err := d.acquire(ctx)
	if err != nil {
		return err
	}
	defer d.release(e)
	if err := d.halted(); err != nil {
		return err
	}
	if e.coll == nil {
		return e.collErr
	}
	if !e.caught.Load() {
		return ErrNoCollector
	}
	ctx, done := e.within(ctx)
	defer done()
	return fn(ctx, e.coll)
}

// CollectorStatus returns what the Collector knows, and whether it is time for Collect. It
// asks nobody. The error says why nothing is known: ErrNoCollector while the local state is
// being opened again, and otherwise what is wrong until the next mount.
func (d *Drive) CollectorStatus() (s collector.Status, due bool, err error) {
	e := d.current()
	if e == nil {
		return s, false, ErrNoCollector
	}
	defer d.release(e)
	if e.coll == nil {
		return s, false, e.collErr
	}
	return e.coll.Status(), e.coll.Due() && e.caught.Load(), nil
}

// AcknowledgeNews says that a person has read what the Collector had to say until then.
func (d *Drive) AcknowledgeNews(until time.Time) error {
	e := d.current()
	if e == nil {
		return ErrNoCollector
	}
	defer d.release(e)
	if e.coll == nil {
		return e.collErr
	}
	return e.coll.Acknowledge(until)
}
