package pipeline

import (
	"context"
	"log/slog"
	"sync"
	"time"

	"github.com/tejaswankalluri/open-spacefs/internal/store"
	"github.com/tejaswankalluri/open-spacefs/proto"
)

// RefChecker reports whether a content key is still referenced by any
// manifest the daemon knows about. The daemon wiring supplies an
// implementation over fscore/meta in T3-04; until then nil means "assume
// referenced" — superseded blocks are retained rather than deleted.
type RefChecker interface {
	Referenced(key string) bool
}

// gcItem pairs a content key with its space (block keys are space-scoped).
type gcItem struct {
	space string
	key   string
	due   time.Time
}

// GC deletes superseded block objects asynchronously. Two safety valves keep
// it from pulling data out from under readers: a grace window after enqueue
// (in-flight readers may still hold the old manifest version) and a final
// RefChecker consult immediately before each delete. Deletion failures are
// logged and retried by nothing — leftover orphans are swept at mount time
// per architecture §5.3.
type GC struct {
	b     store.Backend
	grace time.Duration
	refs  RefChecker

	ch        chan gcItem
	wake      chan struct{}
	stop      chan struct{}
	stopped   chan struct{}
	closeOnce sync.Once

	mu      sync.Mutex
	pending []gcItem
}

const gcQueueDepth = 4096

// NewGC starts the background deletion loop. grace <= 0 deletes as soon as
// the item is processed (tests); production passes minutes.
func NewGC(b store.Backend, grace time.Duration, refs RefChecker) *GC {
	g := &GC{
		b:       b,
		grace:   grace,
		refs:    refs,
		ch:      make(chan gcItem, gcQueueDepth),
		wake:    make(chan struct{}, 1),
		stop:    make(chan struct{}),
		stopped: make(chan struct{}),
	}
	go g.loop()
	return g
}

// Enqueue schedules keys for deletion once their grace window elapses.
func (g *GC) Enqueue(space string, keys []string) {
	if len(keys) == 0 {
		return
	}
	due := time.Now().Add(g.grace)
	for _, k := range keys {
		select {
		case g.ch <- gcItem{space: space, key: k, due: due}:
		default:
			// Queue pressure: leave the object; T3-03's orphan sweep reaps it.
			slog.Warn("pipeline: gc queue full, deferring key to mount sweep",
				"space", space, "key", k)
		}
	}
	if g.grace <= 0 {
		select {
		case g.wake <- struct{}{}:
		default:
		}
	}
}

func (g *GC) loop() {
	defer close(g.stopped)
	var timer *time.Timer
	var timerC <-chan time.Time
	for {
		if earliest, ok := g.nextDue(); ok {
			d := time.Until(earliest)
			if d < 0 {
				d = 0
			} else if d > time.Second {
				d = time.Second // bound sleep so stop stays responsive
			}
			if timer != nil {
				timer.Stop()
			}
			timer = time.NewTimer(d)
			timerC = timer.C
		} else {
			timerC = nil
		}

		select {
		case it := <-g.ch:
			g.mu.Lock()
			g.pending = append(g.pending, it)
			g.mu.Unlock()
		case <-timerC:
			g.processDue()
		case <-g.wake:
			g.processDue()
		case <-g.stop:
			if timer != nil {
				timer.Stop()
			}
			return
		}
	}
}

func (g *GC) nextDue() (time.Time, bool) {
	g.mu.Lock()
	defer g.mu.Unlock()
	if len(g.pending) == 0 {
		return time.Time{}, false
	}
	earliest := g.pending[0].due
	for _, it := range g.pending[1:] {
		if it.due.Before(earliest) {
			earliest = it.due
		}
	}
	return earliest, true
}

func (g *GC) processDue() {
	now := time.Now()
	g.mu.Lock()
	var due []gcItem
	kept := g.pending[:0]
	for _, it := range g.pending {
		if !it.due.After(now) {
			due = append(due, it)
		} else {
			kept = append(kept, it)
		}
	}
	g.pending = kept
	g.mu.Unlock()

	for _, it := range due {
		if g.refs != nil && g.refs.Referenced(it.key) {
			continue // another file still uses this content
		}
		objKey := proto.BlockKey(it.space, it.key)
		if err := g.b.Delete(context.Background(), objKey); err != nil && !store.IsNotFound(err) {
			slog.Error("pipeline: gc delete failed", "key", objKey, "err", err)
		}
	}
}

func (g *GC) Close() {
	g.closeOnce.Do(func() {
		close(g.stop)
		<-g.stopped
	})
}

// Pending reports the queue depth (tests, status plumbing).
func (g *GC) Pending() int {
	g.mu.Lock()
	defer g.mu.Unlock()
	return len(g.pending)
}
