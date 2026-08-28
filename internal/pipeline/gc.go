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

// refInvalidator is optionally implemented by RefChecker caches (SpaceRefs).
type refInvalidator interface {
	Invalidate()
}

// gcItem pairs a content key with its space (block keys are space-scoped).
type gcItem struct {
	space    string
	key      string
	due      time.Time
	attempts int
}

// GC deletes superseded block objects asynchronously. Two safety valves keep
// it from pulling data out from under readers: a grace window after enqueue
// (in-flight readers may still hold the old manifest version) and a final
// RefChecker consult immediately before each delete.
//
// If the ref checker still reports a key as live (stale snapshot, shared
// content, or a transient list/get race), the item is re-queued with backoff
// instead of being dropped — dropping leaked blocks until the next mount
// sweep (Finder deletes surfaced this). Leftovers after max retries are
// left for the mount-time orphan scan (architecture §5.3).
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

const (
	gcQueueDepth    = 4096
	maxGCRefRetries = 8
	gcRefRetryDelay = 2 * time.Second
	// UnlinkGrace is the cap for remove/retire GC delays. Production edit
	// grace is often minutes; Finder deletes should reclaim sooner. Tests
	// that construct NewGC with grace 0 stay immediate via EnqueueUnlink.
	UnlinkGrace = 5 * time.Second
)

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
// Any RefChecker cache is invalidated so a stale snapshot cannot keep the
// just-unlinked blocks alive across the grace window.
func (g *GC) Enqueue(space string, keys []string) {
	g.EnqueueAfter(space, keys, g.grace)
}

// EnqueueAfter is Enqueue with an explicit grace (unlink uses a short window
// so Finder deletes reclaim blocks without waiting the full edit grace).
func (g *GC) EnqueueAfter(space string, keys []string, grace time.Duration) {
	if len(keys) == 0 {
		return
	}
	if inv, ok := g.refs.(refInvalidator); ok {
		inv.Invalidate()
	}
	if grace < 0 {
		grace = 0
	}
	due := time.Now().Add(grace)
	for _, k := range keys {
		select {
		case g.ch <- gcItem{space: space, key: k, due: due}:
		default:
			slog.Warn("pipeline: gc queue full, deferring key to mount sweep",
				"space", space, "key", k)
		}
	}
	select {
	case g.wake <- struct{}{}:
	default:
	}
}

// EnqueueUnlink schedules keys after min(UnlinkGrace, g.grace) so production
// unlinks reclaim in seconds while grace-0 test GCs stay synchronous.
func (g *GC) EnqueueUnlink(space string, keys []string) {
	grace := UnlinkGrace
	if g.grace < grace {
		grace = g.grace
	}
	g.EnqueueAfter(space, keys, grace)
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
			g.processDue(false)
		case <-g.wake:
			g.processDue(false)
		case <-g.stop:
			if timer != nil {
				timer.Stop()
			}
			// Final drain: attempt every pending delete so unmount does not
			// abandon a Finder-unlink that landed just before shutdown.
			g.processDue(true)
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

// processDue deletes items whose due time has passed. When force is set
// (Close drain), grace is ignored and every pending item is attempted.
func (g *GC) processDue(force bool) {
	now := time.Now()
	g.mu.Lock()
	var due []gcItem
	kept := g.pending[:0]
	for _, it := range g.pending {
		if force || !it.due.After(now) {
			due = append(due, it)
		} else {
			kept = append(kept, it)
		}
	}
	g.pending = kept
	g.mu.Unlock()

	var retry []gcItem
	for _, it := range due {
		if g.refs != nil && g.refs.Referenced(it.key) {
			if force || it.attempts+1 >= maxGCRefRetries {
				slog.Warn("pipeline: gc deferring still-referenced key to mount sweep",
					"space", it.space, "key", it.key, "attempts", it.attempts+1)
				continue
			}
			it.attempts++
			it.due = now.Add(gcRefRetryDelay)
			retry = append(retry, it)
			continue
		}
		objKey := proto.BlockKey(it.space, it.key)
		if err := g.b.Delete(context.Background(), objKey); err != nil && !store.IsNotFound(err) {
			slog.Error("pipeline: gc delete failed", "key", objKey, "err", err)
		}
	}
	if len(retry) > 0 {
		g.mu.Lock()
		g.pending = append(g.pending, retry...)
		g.mu.Unlock()
	}
}

// Close stops the loop after a final forced drain of the pending queue.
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
