package pipeline

import (
	"context"
	"log/slog"
	"slices"
	"sync"
	"time"

	"github.com/tejaswankalluri/open-spacefs/internal/store"
	"github.com/tejaswankalluri/open-spacefs/proto"
)

// RefChecker reports whether any manifest in the bucket has a block, as far as it knows.
// Without one, the GC deletes what it is told to, and nothing else.
type RefChecker interface {
	Referenced(key string) bool
}

// gcItem pairs a content key with its space (block keys are space-scoped).
type gcItem struct {
	blockID
	queued   time.Time
	due      time.Time
	attempts int
	young    bool // due is when the block is old enough
}

// GC deletes superseded block objects asynchronously. A block goes if
//
//   - its grace window is over, since readers may still have the old manifest,
//   - nobody claims it, see Claim,
//   - the RefChecker does not know a manifest with it. SpaceRefs works from a list that
//     was begun after the key was queued, so a key can wait for the next list, and
//   - with SpaceRefs, it is so old that no other machine can be about to use it, see
//     BlockAge.
//
// What it cannot delete is left for the mount-time orphan scan (architecture §5.3).
type GC struct {
	b     store.Backend
	grace time.Duration
	refs  RefChecker
	list  *SpaceRefs // refs, if it is one

	wake      chan struct{}
	stop      context.Context
	stopNow   context.CancelFunc
	stopped   chan struct{}
	closeOnce sync.Once

	mu      sync.Mutex
	pending map[blockID]gcItem
	full    bool // pending is, and that is in the log
	claims  map[blockID]*claimed
	// current is the block that the loop decides about, and taken says that somebody has
	// claimed it since. deleting is closed at the end of its request, and nil before.
	current  blockID
	taken    bool
	deleting chan struct{}
}

const (
	maxGCAttempts = 8
	// maxPending is how many blocks can wait, with about 200 bytes for each. They wait for
	// long if the bucket cannot be read.
	maxPending   = 100_000
	gcRetryDelay = 2 * time.Second
	// UnlinkGrace is the cap for remove/retire GC delays. Production edit
	// grace is often minutes; Finder deletes should reclaim sooner. Tests
	// that construct NewGC with grace 0 stay immediate via EnqueueUnlink.
	UnlinkGrace = 5 * time.Second
	// lastListLimit is how long the end of the daemon waits for the list of what is in use.
	lastListLimit = 30 * time.Second
	// deleteLimit is how long the bucket may take to delete a block. A commit can wait
	// for it.
	deleteLimit = time.Minute
)

// NewGC starts the background deletion loop. grace <= 0 deletes as soon as
// the item is processed (tests); production passes minutes.
func NewGC(b store.Backend, grace time.Duration, refs RefChecker) *GC {
	g := &GC{
		b:       b,
		grace:   grace,
		refs:    refs,
		wake:    make(chan struct{}, 1),
		stopped: make(chan struct{}),
		pending: map[blockID]gcItem{},
		claims:  map[blockID]*claimed{},
	}
	g.list, _ = refs.(*SpaceRefs)
	g.stop, g.stopNow = context.WithCancel(context.Background())
	go g.loop()
	return g
}

// Enqueue schedules keys for deletion once their grace window elapses.
func (g *GC) Enqueue(space string, keys []string) {
	g.EnqueueAfter(space, keys, g.grace)
}

// EnqueueAfter is Enqueue with an explicit grace (unlink uses a short window
// so Finder deletes reclaim blocks without waiting the full edit grace).
func (g *GC) EnqueueAfter(space string, keys []string, grace time.Duration) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.enqueueLocked(space, keys, grace)
}

func (g *GC) enqueueLocked(space string, keys []string, grace time.Duration) {
	now := time.Now()
	for _, k := range keys {
		it := gcItem{blockID: blockID{space, k}, queued: now, due: now.Add(max(grace, 0))}
		if old, ok := g.pending[it.blockID]; ok && old.due.After(it.due) {
			it.due = old.due // the readers of all versions count
		}
		g.putLocked(it)
	}
	select {
	case g.wake <- struct{}{}:
	default:
	}
}

func (g *GC) putLocked(it gcItem) {
	if _, ok := g.pending[it.blockID]; ok || len(g.pending) < maxPending {
		g.pending[it.blockID] = it
		return
	}
	if !g.full {
		g.full = true
		slog.Warn("pipeline: gc list is full, more blocks are left for the next mount", "blocks", maxPending)
	}
}

// EnqueueUnlink schedules keys after min(UnlinkGrace, g.grace) so production
// unlinks reclaim in seconds while grace-0 test GCs stay synchronous.
func (g *GC) EnqueueUnlink(space string, keys []string) {
	g.EnqueueAfter(space, keys, min(UnlinkGrace, g.grace))
}

func (g *GC) loop() {
	defer close(g.stopped)
	timer := time.NewTimer(time.Hour)
	defer timer.Stop()
	for {
		if earliest, ok := g.nextDue(); ok {
			timer.Reset(time.Until(earliest))
		} else {
			timer.Stop()
		}
		select {
		case <-timer.C:
			g.processDue()
		case <-g.wake: // there may be an earlier one now
		case <-g.stop.Done():
			// Final drain: attempt every pending delete so unmount does not
			// abandon a Finder-unlink that landed just before shutdown.
			g.drain()
			return
		}
	}
}

func (g *GC) nextDue() (earliest time.Time, ok bool) {
	g.mu.Lock()
	defer g.mu.Unlock()
	for _, it := range g.pending {
		if !ok || it.due.Before(earliest) {
			earliest, ok = it.due, true
		}
	}
	return earliest, ok
}

// takeDue takes the keys from pending whose grace window is over, or all. The first is the
// one that was queued first.
func (g *GC) takeDue(all bool) (due []gcItem) {
	now := time.Now()
	g.mu.Lock()
	defer g.mu.Unlock()
	for id, it := range g.pending {
		if all || !it.due.After(now) {
			due = append(due, it)
			delete(g.pending, id)
		}
	}
	g.full = g.full && len(g.pending) == maxPending
	slices.SortFunc(due, func(a, b gcItem) int { return a.queued.Compare(b.queued) })
	return due
}

func (g *GC) processDue() {
	var later []gcItem
	for _, it := range g.takeDue(false) {
		if g.stop.Err() != nil {
			later = append(later, it)
			continue
		}
		if g.list != nil {
			if ok, _ := g.list.look(it.queued); !ok { // the list is not read for a new block
				if wait, err := g.list.youngFor(g.stop, it.key, false); err == nil && wait > 0 {
					it.due, it.young = time.Now().Add(wait), true
					later = append(later, it)
					continue
				}
			}
			if ok, wait := g.list.ready(g.stop, it.queued); !ok {
				it.due = time.Now().Add(wait)
				later = append(later, it)
				continue
			}
		}
		wait, err := g.collect(it.blockID)
		if wait > 0 {
			it.due, it.young = time.Now().Add(wait), true
			later = append(later, it)
		}
		if err != nil {
			it.attempts++
			slog.Error("pipeline: gc delete failed", "key", it.key, "attempts", it.attempts, "err", err)
			if it.attempts < maxGCAttempts {
				it.due = time.Now().Add(gcRetryDelay)
				later = append(later, it)
			}
		}
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	for _, it := range later {
		if _, ok := g.pending[it.blockID]; !ok { // or it was queued once more meanwhile
			g.putLocked(it)
		}
	}
}

// drain is the last round. It does not wait for the grace windows, since this machine has
// no readers any more, but the other conditions hold.
func (g *GC) drain() {
	due := g.takeDue(true)
	young := 0
	defer func() {
		if young > 0 {
			slog.Info("pipeline: gc leaves blocks for a later mount, they are too new to be deleted", "blocks", young)
		}
	}()
	for i, it := range due {
		if it.young && it.due.After(time.Now()) {
			young++
			continue
		}
		if g.list != nil {
			ok, _ := g.list.look(it.queued)
			if !ok { // now it is never too early
				ctx, cancel := context.WithTimeout(context.Background(), lastListLimit)
				if wait, err := g.list.youngFor(ctx, it.key, false); err == nil && wait > 0 {
					cancel()
					young++
					continue
				}
				g.list.read(ctx)
				cancel()
				ok, _ = g.list.look(it.queued)
			}
			if !ok {
				slog.Warn("pipeline: gc leaves blocks for the next mount", "blocks", len(due)-i)
				return
			}
		}
		wait, err := g.collect(it.blockID)
		if err != nil {
			slog.Warn("pipeline: gc leaves blocks for the next mount", "blocks", len(due)-i, "err", err)
			return
		}
		if wait > 0 {
			young++
		}
	}
}

// collect deletes a block unless somebody needs it. wait is more than 0 if the block is
// too new for that.
func (g *GC) collect(id blockID) (wait time.Duration, err error) {
	g.mu.Lock()
	if e := g.claims[id]; e != nil {
		e.loose = true
		g.mu.Unlock()
		return 0, nil
	}
	g.current, g.taken = id, false
	g.mu.Unlock()

	ctx, cancel := context.WithTimeout(context.Background(), deleteLimit)
	defer cancel()
	needed := g.refs != nil && g.refs.Referenced(id.key)
	if !needed && g.list != nil {
		wait, err = g.list.youngFor(ctx, id.key, true)
	}

	g.mu.Lock()
	if needed || g.taken { // who has claimed it meanwhile sees to it
		if e := g.claims[id]; e != nil {
			e.loose = true
		}
		g.current = blockID{}
		g.mu.Unlock()
		return 0, nil
	}
	if wait > 0 || err != nil {
		g.current = blockID{}
		g.mu.Unlock()
		return wait, err
	}
	g.deleting = make(chan struct{})
	g.mu.Unlock()

	err = g.b.Delete(ctx, proto.BlockKey(id.space, id.key))

	g.mu.Lock()
	defer g.mu.Unlock()
	close(g.deleting)
	g.current, g.deleting = blockID{}, nil
	if store.IsNotFound(err) {
		return 0, nil
	}
	return 0, err
}

// Close stops the loop after a last round over the pending queue.
func (g *GC) Close() {
	g.closeOnce.Do(func() {
		g.stopNow()
		<-g.stopped
	})
}

// Pending reports the queue depth (tests, status plumbing).
func (g *GC) Pending() int {
	g.mu.Lock()
	defer g.mu.Unlock()
	return len(g.pending)
}
