package chunkcache

import "encoding/binary"

// Both tiers run S3-FIFO: new chunks enter a small probation queue; only those
// read again before they reach its end move to the main queue. A long scan
// therefore passes through probation and leaves main alone. It was chosen over
// 2Q and SIEVE because it needs no reordering on a hit and its queues are plain
// FIFOs, which on disk become append-only segment files.
const (
	maxFreq = 3
	// probationShare is the divisor for the probation queue's target share.
	probationShare = 10

	// unreadShare is the divisor for the shares of chunks that nobody has read: those
	// of PutAhead and those of PutSaved have one each, but not less than unreadBytes.
	unreadShare = 10
	unreadBytes = 16 << 20
	minUnread   = 4 * unreadBytes // smaller caches take none
)

// unreadLimit is what each kind of unread chunks may keep of a full cache.
func unreadLimit(budget int64) int64 { return max(budget/unreadShare, unreadBytes) }

// usage records how a chunk was read. The zero value means never.
//
// The kernel reads one chunk in many small pieces, so counting every read as a
// use would make a single scan look hot. Only a repeated read is a re-use, and
// two marks recognise one:
//   - seen covers the chunk's 32 equal parts. A read touches the parts whose
//     first byte it includes, so reading a chunk once, in pieces of any size and
//     in any order, touches each part once.
//   - tag remembers the last read that touched no part, such as a hot 4 KiB page
//     in the middle of a big chunk (see pageTag).
type usage struct {
	seen uint32
	tag  uint8
	freq uint8 // re-uses, up to maxFreq
}

func (u *usage) wasRead() bool { return u.seen != 0 || u.tag != 0 }

// note records a read of [off, off+n) and reports whether it was a re-use.
func (u *usage) note(size, off, n int64) bool {
	if parts := readParts(size, off, n); parts != 0 {
		if u.seen&parts == 0 {
			u.seen |= parts
			u.tag = 0 // the scan moved on, so pages 63 apart are never compared
			return false
		}
		u.seen, u.tag = parts, 0 // new round: one more full pass counts once
	} else if tag := pageTag(size, off, n); tag == 0 {
		return false
	} else if tag != u.tag {
		u.tag = tag
		return false
	}
	u.count()
	return true
}

func (u *usage) count() { u.freq = min(u.freq+1, maxFreq) }

// decay is applied each time a chunk gets another round in the main queue.
func (u *usage) decay() {
	if u.freq > 0 {
		u.freq--
	}
}

// absorb adds reads that were recorded elsewhere.
func (u *usage) absorb(o usage) {
	if u.seen&o.seen != 0 {
		o.freq++
	}
	u.seen |= o.seen
	if o.tag != 0 {
		u.tag = o.tag
	}
	u.freq = min(u.freq+o.freq, maxFreq)
}

// readParts returns which of a chunk's 32 equal parts have their first byte
// inside [off, off+n).
func readParts(size, off, n int64) uint32 {
	if n <= 0 || off < 0 || off >= size {
		return 0
	}
	part := max((size+31)/32, 4096)
	first := (off + part - 1) / part
	last := (min(off+n, size) - 1) / part
	if first > last {
		return 0
	}
	return uint32((uint64(1)<<(last-first+1) - 1) << first)
}

// pageTag identifies the last 4 KiB page start, or the chunk's end, included in
// [off, off+n); 0 means neither. A forward scan includes each only once.
func pageTag(size, off, n int64) uint8 {
	if n <= 0 || off < 0 || off >= size {
		return 0
	}
	page := (off + n - 1) / 4096
	if off+n >= size {
		page = (size + 4095) / 4096
	} else if page*4096 < off {
		return 0
	}
	return uint8(1 + page%63)
}

// ghost remembers chunks dropped from probation. A chunk that returns while
// remembered goes straight to main; that is the only way for a new working set
// larger than probation to replace an old one that main still holds.
//
// Chunks are forgotten once window more bytes have left probation. The window is
// the size of the main queue: a chunk that returns later than that would not have
// survived there either, and promoting it would let a repeated scan flush main.
//
// There is no limit on the count, since any limit low enough to matter breaks the
// rule for small files. Memory is about 14 bytes per remembered chunk, and at most
// 1.5 windows of chunks are held, against some 130 bytes for each indexed chunk.
type ghost struct {
	// gens maps fingerprints to the clock when dropped, newest generation first.
	// Expired entries go away with their generation. A fingerprint collision only
	// misplaces a chunk.
	gens    [3]map[uint32]uint32
	dropped uint64 // bytes that left probation
	started uint32 // clock when gens[0] was started
	window  uint32 // in clock units; a generation lasts half of it
}

const ghostShift = 12 // the clock counts 4 KiB units

// newGhost returns a ghost for a pair of queues sharing budget.
func newGhost(budget int64) ghost {
	g := ghost{window: uint32((budget - budget/probationShare) >> ghostShift)}
	for i := range g.gens {
		g.gens[i] = map[uint32]uint32{}
	}
	return g
}

func (g *ghost) clock() uint32 { return uint32(g.dropped >> ghostShift) }

func fingerprint(h *Hash) uint32 { return binary.LittleEndian.Uint32(h[8:]) }

// drop notes that a chunk left probation, and remembers it if it had been read.
// Chunks that were only prefetched get no credit.
func (g *ghost) drop(h *Hash, size int64, wasRead bool) {
	g.dropped += uint64(size)
	if g.clock()-g.started > g.window/2 {
		g.gens[2], g.gens[1], g.gens[0] = g.gens[1], g.gens[0], map[uint32]uint32{}
		g.started = g.clock()
	}
	if wasRead {
		g.gens[0][fingerprint(h)] = g.clock()
	}
}

// take reports whether h is remembered, and forgets it.
func (g *ghost) take(h *Hash) bool {
	fp := fingerprint(h)
	for _, gen := range g.gens {
		if at, ok := gen[fp]; ok {
			delete(gen, fp)
			return g.clock()-at <= g.window
		}
	}
	return false
}
