package drive

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/tejaswankalluri/open-spacefs/internal/collector"
	"github.com/tejaswankalluri/open-spacefs/internal/localstate"
	"github.com/tejaswankalluri/open-spacefs/internal/store"
)

// lists holds the listing of the packs, which only a sweep needs.
type lists struct {
	store.Backend
	begun chan struct{}
	hold  chan struct{} // nil lets it go on
}

func (l *lists) ListAfter(ctx context.Context, prefix, after string, limit int) ([]store.ObjectInfo, error) {
	if l.hold != nil && strings.Contains(prefix, "/packs/") {
		select {
		case l.begun <- struct{}{}:
		default:
		}
		select {
		case <-l.hold:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	return l.Backend.ListAfter(ctx, prefix, after, limit)
}

func TestCollect(t *testing.T) {
	t.Parallel()
	b := &lists{Backend: newStore(), begun: make(chan struct{}, 1)}
	cfg := testConfig(b, t.TempDir())
	m := boot(t, cfg)
	ok(t, m.put("a", strings.Repeat("a", 100_000)))
	m.flush()
	s, due, err := m.CollectorStatus()
	if err != nil || !due || !s.Last.Time.IsZero() {
		t.Fatalf("at first: %+v, due %v, %v", s, due, err)
	}
	rep, err := m.Collect(bg, collector.Order{Act: true})
	ok(t, err)
	s, due, _ = m.CollectorStatus()
	if rep.Plan == nil || due || s.Last.Total == 0 || !s.Lease.Mine {
		t.Errorf("after a sweep: %+v, due %v, plan %v", s, due, rep.Plan)
	}
	if _, err := os.Stat(filepath.Join(cfg.Dir, localstate.CollectorFile)); err != nil {
		t.Error(err)
	}
	ok(t, m.AcknowledgeNews(time.Now()))
	ok(t, m.ClearAlarm(bg))

	// A repair and Close do not wait for a sweep, and uploads go on during one.
	begin := func() (ended chan error) {
		b.hold, ended = make(chan struct{}), make(chan error, 1)
		go func() {
			rep, err := m.Collect(bg, collector.Order{Act: true})
			if rep == nil {
				err = errors.New("no report")
			}
			ended <- err
		}()
		<-b.begun
		return ended
	}
	end := func(what string, ended chan error) {
		t.Helper()
		select {
		case err := <-ended:
			if !errors.Is(err, context.Canceled) {
				t.Errorf("%s: %v", what, err)
			}
		case <-time.After(10 * time.Second):
			t.Fatalf("%s: the sweep goes on", what)
		}
	}
	ended := begin()
	ok(t, m.put("b", strings.Repeat("b", 100_000)))
	m.flush()
	eq(t, "saved during a sweep", len(m.mustGet("b")), 100_000)
	e := m.engine()
	m.repair(e, errors.New("test"))
	end("repair", ended)
	eventually(t, "the engine", func() error {
		if m.engine() == nil {
			return errors.New("not yet")
		}
		return nil
	})
	if s, _, err := m.CollectorStatus(); err != nil || s.Last.Total == 0 {
		t.Errorf("after the repair: %+v, %v", s, err)
	}
	eventually(t, "a connection", func() error {
		if e := m.engine(); e == nil || !e.caught.Load() {
			return errors.New("not yet")
		}
		return nil
	})
	ended = begin()
	start := time.Now()
	ok(t, m.Close(bg))
	if d := time.Since(start); d > 5*time.Second {
		t.Errorf("Close took %v", d)
	}
	end("close", ended)
	if _, err := m.Collect(bg, collector.Order{}); !errors.Is(err, ErrClosed) {
		t.Errorf("after Close: %v", err)
	}
	if _, _, err := m.CollectorStatus(); !errors.Is(err, ErrNoCollector) {
		t.Error("a status after Close")
	}
}

// Without the memory of the collector nothing is cleaned up, and that is all.
func TestCollectorCannotOpen(t *testing.T) {
	t.Parallel()
	b := newStore()
	cfg := testConfig(b, t.TempDir())
	file := filepath.Join(cfg.Dir, localstate.CollectorFile)
	ok(t, os.MkdirAll(filepath.Join(file, "x"), 0o700)) // reading it fails, for root too
	m := boot(t, cfg)
	ok(t, m.put("a", strings.Repeat("a", 100_000)))
	m.flush()
	eq(t, "saved", len(m.mustGet("a")), 100_000)
	if wait, err := m.Checkpoint(bg, 0); err != nil || wait > 0 {
		t.Errorf("checkpoint: %v, %v", wait, err)
	}
	if _, due, err := m.CollectorStatus(); err == nil || errors.Is(err, ErrNoCollector) || due {
		t.Errorf("status: due %v, %v", due, err)
	}
	if rep, err := m.Collect(bg, collector.Order{Act: true}); err == nil || rep == nil {
		t.Errorf("collect: %v, %v", rep, err)
	}
	ok(t, m.Close(bg))
	if _, err := os.Stat(filepath.Join(file, "x")); err != nil {
		t.Error("it was replaced: ", err)
	}

	ok(t, os.RemoveAll(file)) // the next mount finds it in order
	m = boot(t, cfg)
	if _, _, err := m.CollectorStatus(); err != nil {
		t.Error(err)
	}
	eq(t, "after that", len(m.mustGet("a")), 100_000)
}
