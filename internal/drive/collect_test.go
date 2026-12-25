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
