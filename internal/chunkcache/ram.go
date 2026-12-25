package chunkcache

import (
	"sync"
	"sync/atomic"
)

const (
	// ramEntryOverhead is charged per entry for its struct, map slot and share of
	// the ghost, so that tiny chunks cannot overrun the budget.
	ramEntryOverhead = 256
	ramShardBytes    = 16 << 20
	maxRAMShards     = 16
)

type ramEntry struct {
	hash Hash
	data []byte // immutable once inserted
	next *ramEntry
	usage
}

// cost counts the capacity, which put makes equal to what the allocator used.
func (e *ramEntry) cost() int64 { return int64(cap(e.data)) + ramEntryOverhead }

type ramQueue struct {
	head, tail *ramEntry
	bytes      int64
}

func (q *ramQueue) push(e *ramEntry) {
	e.next = nil
	if q.tail == nil {
		q.head = e
	} else {
		q.tail.next = e
	}
	q.tail = e
	q.bytes += e.cost()
}

func (q *ramQueue) pop() *ramEntry {
	e := q.head
	if e == nil {
		return nil
	}
	q.head = e.next
	if q.head == nil {
		q.tail = nil
	}
	e.next = nil
	q.bytes -= e.cost()
	return e
}

type ramShard struct {
	mu        sync.Mutex
	entries   map[Hash]*ramEntry
	probation ramQueue
	main      ramQueue
	unread    ramQueue // only if there is no disk tier, see PutAhead
	ghost     ghost
	budget    int64
}

// ramTier holds whole chunks in memory. A nil *ramTier is a disabled tier.
type ramTier struct {
	shards    []ramShard
	evictions atomic.Int64
}

func newRAMTier(budget int64) *ramTier {
	n := min(max(budget/ramShardBytes, 1), maxRAMShards)
	r := &ramTier{shards: make([]ramShard, n)}
	for i := range r.shards {
		s := &r.shards[i]
		s.budget = budget / n
		s.entries = map[Hash]*ramEntry{}
		s.ghost = newGhost(s.budget)
	}
	return r
}

func (r *ramTier) shard(h *Hash) *ramShard {
	return &r.shards[int(h[1])%len(r.shards)]
}

// get returns the chunk's immutable bytes and records a read of [off, off+n).
// first is true for an entry's first read and reused for a repeated one; the
// caller passes both on to the disk tier.
func (r *ramTier) get(h *Hash, off, n int64) (data []byte, first, reused bool) {
	if r == nil {
		return nil, false, false
	}
	s := r.shard(h)
	s.mu.Lock()
	defer s.mu.Unlock()
	e := s.entries[*h]
	if e == nil {
		return nil, false, false
	}
	first = !e.wasRead()
	reused = e.note(int64(len(e.data)), off, n)
	return e.data, first, reused
}

// absorb adds reads recorded while the chunk was not in the tier yet.
func (r *ramTier) absorb(h *Hash, u usage) {
	if r == nil {
		return
	}
	s := r.shard(h)
	s.mu.Lock()
	defer s.mu.Unlock()
	if e := s.entries[*h]; e != nil {
		e.absorb(u)
	}
}

func (r *ramTier) contains(h *Hash) bool {
	if r == nil {
		return false
	}
	s := r.shard(h)
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.entries[*h] != nil
}

// put inserts a private copy of data. Chunks over half a shard are refused.
func (r *ramTier) put(h *Hash, data []byte) { r.putAs(h, data, false) }

func (r *ramTier) putAs(h *Hash, data []byte, unread bool) {
	if r == nil {
		return
	}
	s := r.shard(h)
	if int64(len(data)) > s.budget/2 || r.contains(h) {
		return
	}
	// Appending to nil gives a capacity of the full allocator size class.
	e := &ramEntry{hash: *h, data: append([]byte(nil), data...)}
	cost := e.cost()
	if cost > s.budget/2 {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.entries[*h] != nil {
		return
	}
	for s.probation.bytes+s.main.bytes+s.unread.bytes+cost > s.budget {
		r.evictOne(s, unread)
	}
	s.entries[*h] = e
	if unread {
		s.unread.push(e)
	} else if s.ghost.take(h) {
		s.main.push(e)
	} else {
		s.probation.push(e)
	}
}

// evictOne takes one S3-FIFO step. Every step drops an entry, moves one out of
// a queue it cannot return to, or lowers a frequency, so the caller's loop ends.
func (r *ramTier) evictOne(s *ramShard, unread bool) {
	limit := unreadLimit(s.budget*int64(len(r.shards))) / int64(len(r.shards))
	if s.unread.head != nil && (!unread || s.unread.bytes > limit || s.probation.head == nil && s.main.head == nil) {
		e := s.unread.pop()
		switch {
		case e.freq > 0:
			e.freq = 0
			s.main.push(e)
		case e.wasRead():
			s.probation.push(e)
		default:
			delete(s.entries, e.hash)
			r.evictions.Add(1)
		}
		return
	}
	if s.probation.head != nil && (s.probation.bytes > s.budget/probationShare || s.main.head == nil) {
		e := s.probation.pop()
		if e.freq > 0 {
			e.freq = 0
			s.main.push(e)
			return
		}
		s.ghost.drop(&e.hash, e.cost(), e.wasRead())
		delete(s.entries, e.hash)
	} else {
		e := s.main.pop()
		if e.freq > 0 {
			e.decay()
			s.main.push(e)
			return
		}
		delete(s.entries, e.hash)
	}
	r.evictions.Add(1)
}

func (r *ramTier) usage() (entries, bytes int64) {
	if r == nil {
		return 0, 0
	}
	for i := range r.shards {
		s := &r.shards[i]
		s.mu.Lock()
		entries += int64(len(s.entries))
		bytes += s.probation.bytes + s.main.bytes + s.unread.bytes
		s.mu.Unlock()
	}
	return entries, bytes
}
