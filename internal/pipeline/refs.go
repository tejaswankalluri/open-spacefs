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
// keys referenced only by manifests newer than the snapshot are deleted at
// worst by the next sweep or the mount-time orphan scan.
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
	keys, err := referencedKeySet(ctx, r.b, r.space)
	if err != nil {
		return err
	}
	r.known = keys
	r.fetched = time.Now()
	return nil
}
