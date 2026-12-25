package ingest

import (
	"sync"
	"time"
)

// credit limits the requests that a slow trickle of changes makes. Object storage
// charges for each, and all machines of the owner share one allowance. A commit,
// or a pack that is not full, takes one, and so does each further segment of a
// commit. A few saves in a row go out at once, and after that one for each refill.
//
// Its state is the time at which it will be full again, which is all that has to
// be stored for a process that starts over and over to not get a full one each
// time.
type credit struct {
	size  int
	every time.Duration // negative: no limit

	mu   sync.Mutex
	full time.Time
	owed time.Duration // for further segments: debt that comes on top of the usual one
}

// wait returns how long it takes until there is credit for one request.
func (c *credit) wait(now time.Time) time.Duration {
	if c.every < 0 {
		return 0
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.set(c.full, now) // the clock may have been set back
	return max(0, c.full.Add(-time.Duration(c.size-1)*c.every).Sub(now))
}

// take uses credit for one request. Some do not wait for it. The debt is one at
// most, for a pack that goes out together with its commit.
func (c *credit) take(now time.Time) {
	if c.every < 0 {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.full.Before(now) {
		c.full = now
	}
	c.set(c.full.Add(c.every), now)
}

// takeMore uses credit for n further segments of a commit that has landed. They are
// known only then, so it is always possible, and all of them are paid back.
func (c *credit) takeMore(n int, now time.Time) {
	if c.every < 0 || n <= 0 {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.set(c.full, now)
	if c.full.Before(now) {
		c.full = now
	}
	more := time.Duration(n) * c.every
	c.owed += more
	c.set(c.full.Add(more), now)
}

func (c *credit) set(full, now time.Time) {
	most := now.Add(time.Duration(c.size+1) * c.every)
	c.owed = min(c.owed, max(0, full.Sub(most)))
	if most = most.Add(c.owed); full.After(most) {
		full = most
	}
	c.full = full
}

// state is what the WAL keeps: Unix nanoseconds.
func (c *credit) state() int64 {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.full.IsZero() {
		return 0
	}
	return c.full.UnixNano()
}

// restore takes over a state from the WAL, if it is a later one. The clock may
// have been changed since, so it cannot be worse than no credit at all.
func (c *credit) restore(state int64, now time.Time) {
	if c.every < 0 {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if full := time.Unix(0, state); full.After(c.full) {
		c.set(full, now)
	}
}
