package chunkcache

import "sync"

const indexShards = 64

// location says where a chunk's payload is on disk.
type location struct {
	seg uint32 // segment id
	off uint32 // payload offset in the segment file
}

// entry is one disk index value. It is kept to 16 bytes and free of pointers:
// with the 32-byte key a slot takes 48 bytes, and the GC never scans the maps.
type entry struct {
	location
	meta uint32 // length | freq<<freqShift | verifiedBit
	seen uint32 // see readParts
}

const (
	lenMask     = 1<<23 - 1 // holds MaxChunkSize
	freqShift   = 23
	freqMask    = 3 << freqShift
	verifiedBit = 1 << 25
)

func (e *entry) size() int64    { return int64(e.meta & lenMask) }
func (e *entry) freq() uint32   { return e.meta & freqMask >> freqShift }
func (e *entry) verified() bool { return e.meta&verifiedBit != 0 }

func (e *entry) setFreq(f uint32) { e.meta = e.meta&^freqMask | f<<freqShift }

func (e *entry) decay() {
	if f := e.freq(); f > 0 {
		e.setFreq(f - 1)
	}
}

type indexShard struct {
	mu sync.Mutex
	m  map[Hash]entry
	_  [48]byte // keep neighbouring locks off one cache line
}

type index struct{ shards [indexShards]indexShard }

func newIndex() *index {
	x := &index{}
	for i := range x.shards {
		x.shards[i].m = map[Hash]entry{}
	}
	return x
}

func (x *index) shard(h *Hash) *indexShard { return &x.shards[h[0]%indexShards] }

func (x *index) get(h *Hash) (entry, bool) {
	s := x.shard(h)
	s.mu.Lock()
	e, ok := s.m[*h]
	s.mu.Unlock()
	return e, ok
}

// touch looks h up and records a read of [off, off+n). force counts it as a
// re-use even if this tier did not see the earlier read (the RAM tier did).
func (x *index) touch(h *Hash, off, n int64, force bool) (e entry, reused, ok bool) {
	s := x.shard(h)
	s.mu.Lock()
	defer s.mu.Unlock()
	e, ok = s.m[*h]
	if !ok {
		return e, false, false
	}
	before := e
	reused = noteRead(&e.seen, readParts(e.size(), off, n)) || force
	if f := e.freq(); reused && f < maxFreq {
		e.setFreq(f + 1)
	}
	if e != before {
		s.m[*h] = e
	}
	return e, reused, true
}

// insert adds a new entry unless h is already present.
func (x *index) insert(h *Hash, loc location, size uint32, verified bool) {
	e := entry{location: loc, meta: size}
	if verified {
		e.meta |= verifiedBit
	}
	s := x.shard(h)
	s.mu.Lock()
	if _, ok := s.m[*h]; !ok {
		s.m[*h] = e
	}
	s.mu.Unlock()
}

// update edits h's entry if it is still at loc.
func (x *index) update(h *Hash, loc location, edit func(*entry)) {
	s := x.shard(h)
	s.mu.Lock()
	if e, ok := s.m[*h]; ok && e.location == loc {
		edit(&e)
		s.m[*h] = e
	}
	s.mu.Unlock()
}

// remove deletes h's entry if it is still at loc.
func (x *index) remove(h *Hash, loc location) (entry, bool) {
	s := x.shard(h)
	s.mu.Lock()
	defer s.mu.Unlock()
	e, ok := s.m[*h]
	if !ok || e.location != loc {
		return entry{}, false
	}
	delete(s.m, *h)
	return e, true
}

// removeSegment deletes every entry in a segment by walking the whole index.
// Only needed when the segment's own record list cannot be read.
func (x *index) removeSegment(seg uint32) (removed int64) {
	for i := range x.shards {
		s := &x.shards[i]
		s.mu.Lock()
		for h, e := range s.m {
			if e.seg == seg {
				delete(s.m, h)
				removed++
			}
		}
		s.mu.Unlock()
	}
	return removed
}

func (x *index) len() (n int64) {
	for i := range x.shards {
		s := &x.shards[i]
		s.mu.Lock()
		n += int64(len(s.m))
		s.mu.Unlock()
	}
	return n
}
