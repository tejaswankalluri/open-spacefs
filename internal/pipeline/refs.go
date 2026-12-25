package pipeline

import (
	"context"
	"errors"
	"log/slog"
	"sync"
	"time"

	"github.com/tejaswankalluri/open-spacefs/internal/store"
	"github.com/tejaswankalluri/open-spacefs/proto"
)

// SpaceRefs implements RefChecker for one space, with a list of the blocks that the
// manifests in the bucket have. Reading it costs a request for each file, so it is read
// once per interval at most, and the GC lets its keys wait for that. As long as it fails,
// the interval doubles each time.
//
// The list has to be begun after a key was queued, or it may know a file that is deleted
// by now, or not know one of another machine. What this daemon stores later is added to it.
// Nothing is ever taken from it: in doubt a block stays until the next list.
type SpaceRefs struct {
	b     store.Backend
	space string
	every time.Duration

	mu    sync.Mutex
	known map[string]bool // nil if there is no list
	began time.Time       // the reading of known
	ended time.Time       // the last reading, also if it has failed
	fails int             // readings that have failed since the last good one
	added map[string]bool // since the reading that runs has begun; nil if none does
}

const maxDoubling = 7 // from 30 s to about an hour

// NewSpaceRefs builds a ref checker whose list is read every so often at most, and is used
// for as long.
func NewSpaceRefs(b store.Backend, space string, every time.Duration) *SpaceRefs {
	if every <= 0 {
		every = 30 * time.Second
	}
	return &SpaceRefs{b: b, space: space, every: every}
}

// Referenced reports whether a manifest of the space has key, or may have it.
func (r *SpaceRefs) Referenced(key string) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.known == nil || r.known[key]
}

// ready reports whether the list says something about a key that was queued at that time.
// If need be it reads the list. If it is too early for that, wait says how long.
func (r *SpaceRefs) ready(ctx context.Context, queued time.Time) (ok bool, wait time.Duration) {
	if ok, wait = r.look(queued); ok || wait > 0 {
		return ok, wait
	}
	r.read(ctx)
	ok, wait = r.look(queued)
	return ok, max(wait, time.Millisecond)
}

func (r *SpaceRefs) look(queued time.Time) (ok bool, wait time.Duration) {
	r.mu.Lock()
	defer r.mu.Unlock()
	wait = r.every<<min(r.fails, maxDoubling) - time.Since(r.ended)
	return r.known != nil && wait >= 0 && r.began.After(queued), wait
}

// read reads the list. If that fails, there is none.
func (r *SpaceRefs) read(ctx context.Context) {
	r.mu.Lock()
	began := time.Now()
	r.added = map[string]bool{}
	r.mu.Unlock()

	_, known, err := storageIndex(ctx, r.b, r.space)

	r.mu.Lock()
	defer r.mu.Unlock()
	added := r.added
	r.known, r.added, r.ended = nil, nil, time.Now()
	if errors.Is(ctx.Err(), context.Canceled) {
		return // the daemon ends, and reads it once more
	}
	if err != nil {
		r.fails++
		slog.Warn("pipeline: gc cannot read which blocks are in use, so it deletes none for now",
			"space", r.space, "err", err)
		return
	}
	for key := range added {
		known[key] = true
	}
	r.known, r.began, r.fails = known, began, 0
}

// add adds the blocks of a manifest that this daemon has stored, or may have.
func (r *SpaceRefs) add(man *proto.Manifest) {
	if man.Space != r.space {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if time.Since(r.ended) > r.every {
		r.known = nil // nobody needs it any more
	}
	for _, b := range man.Blocks {
		if r.known != nil {
			r.known[b.Key] = true
		}
		if r.added != nil {
			r.added[b.Key] = true
		}
	}
}
