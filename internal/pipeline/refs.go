package pipeline

import (
	"context"
	"sync"
	"time"

	"github.com/tejaswankalluri/open-spacefs/internal/store"
)

// SpaceRefs implements RefChecker for one space: a key is referenced when any
// current manifest lists it. Manifests are refetched only after a TTL, so GC
// candidates check against a recent-enough snapshot without hammering object
// storage per candidate. A stale snapshot errs on the side of retention —
// Invalidate (called from GC.Enqueue) forces a refresh after unlinks so
// Finder deletes do not keep blocks forever behind a warm cache.
type SpaceRefs struct {
	b     store.Backend
	space string
	ttl   time.Duration

	mu      sync.Mutex
	known   map[string]bool
	fetched time.Time
}

// NewSpaceRefs builds a ref checker with the given snapshot TTL.
func NewSpaceRefs(b store.Backend, space string, ttl time.Duration) *SpaceRefs {
	if ttl <= 0 {
		ttl = 30 * time.Second
	}
	return &SpaceRefs{b: b, space: space, ttl: ttl}
}

// Invalidate drops the cached snapshot so the next Referenced call re-lists.
func (r *SpaceRefs) Invalidate() {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.known = nil
	r.fetched = time.Time{}
}

// Referenced reports whether key appears in any manifest of the space.
// Fetch errors count as "referenced" — never delete on uncertainty.
func (r *SpaceRefs) Referenced(key string) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.known == nil || time.Since(r.fetched) > r.ttl {
		if err := r.refresh(context.Background()); err != nil {
			return true // uncertainty ⇒ retain
		}
	}
	return r.known[key]
}

func (r *SpaceRefs) refresh(ctx context.Context) error {
	_, keys, err := storageIndex(ctx, r.b, r.space)
	if err != nil {
		return err
	}
	r.known = keys
	r.fetched = time.Now()
	return nil
}
