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
)

// readParts returns which of a chunk's 32 equal parts have their first byte
// inside [off, off+n).
//
// The kernel reads one chunk in many small pieces, so counting every read as a
// use would make a single scan look hot. A read is a re-use only if it covers a
// part start that was already covered. Reading a chunk once, in pieces of any
// size and in any order, covers each part start exactly once and counts nothing.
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

// noteRead records a read in seen and reports whether it was a re-use. A re-use
// starts a new round, so one more full pass counts once.
func noteRead(seen *uint32, parts uint32) bool {
	if *seen&parts != 0 {
		*seen = parts
		return true
	}
	*seen |= parts
	return false
}

// ghost remembers fingerprints of chunks recently dropped from probation, in
// fixed memory (8 bytes per slot). A chunk that returns while remembered goes
// straight to main. A fingerprint collision only misplaces a chunk.
type ghost struct {
	slots []uint64 // fingerprint<<32 | insertion clock; 0 is empty
	clock uint32
}

const ghostWays = 4

// newGhost rounds want up to a power of two.
func newGhost(want int) ghost {
	n := ghostWays
	for n < want {
		n *= 2
	}
	return ghost{slots: make([]uint64, n)}
}

func (g *ghost) bucket(h *Hash) ([]uint64, uint32) {
	i := int(binary.LittleEndian.Uint32(h[8:])) & (len(g.slots) - 1) &^ (ghostWays - 1)
	return g.slots[i : i+ghostWays], binary.LittleEndian.Uint32(h[12:])
}

func (g *ghost) add(h *Hash) {
	b, fp := g.bucket(h)
	g.clock++
	oldest, oldestAge := 0, uint32(0)
	for i, s := range b {
		if s == 0 || uint32(s>>32) == fp {
			oldest = i
			break
		}
		if age := g.clock - uint32(s); age >= oldestAge {
			oldest, oldestAge = i, age
		}
	}
	b[oldest] = uint64(fp)<<32 | uint64(g.clock)
}

// take reports whether h is remembered, and forgets it.
func (g *ghost) take(h *Hash) bool {
	b, fp := g.bucket(h)
	for i, s := range b {
		if s != 0 && uint32(s>>32) == fp {
			b[i] = 0
			return g.clock-uint32(s) < uint32(len(g.slots))
		}
	}
	return false
}
