package nsdb

import "encoding/binary"

// Types of b-tree pages, see the file format of SQLite.
const (
	pageIndexInner = 2
	pageTableInner = 5
	pageIndexLeaf  = 10
	pageTableLeaf  = 13
)

// wholePage checks that the cells of a b-tree page, its free blocks and its
// fragments fill the page and do not overlap, as in every page that SQLite writes.
// If a bit of the cell count flips, SQLite no longer sees the last rows of the
// page, or in an inner page whole subtrees, and nothing else tells. The page is not
// the first one of the file.
//
// It also looks for a key in an index that has become NULL, for which every
// comparison is false. SQLite passes over such a row, also when asked for the
// neighbours of a gap.
func wholePage(b []byte) bool {
	const usable = pageSize
	if len(b) != pageSize {
		return false
	}
	at16 := func(i int) int { return int(binary.BigEndian.Uint16(b[i:])) }
	kind, count, content := b[0], at16(3), at16(5)
	head := 8
	switch kind {
	case pageIndexInner, pageTableInner:
		head = 12
	case pageIndexLeaf, pageTableLeaf:
	default:
		return false
	}
	pointers := head + 2*count
	if pointers > content || content > usable {
		return false
	}
	var taken [pageSize / 64]uint64
	take := func(at, size int) bool { // at least 4 bytes
		if at < content || size > usable-at {
			return false
		}
		for size > 0 {
			n := min(size, 64-at%64)
			bits := ^uint64(0) >> (64 - n) << (at % 64)
			if taken[at/64]&bits != 0 {
				return false
			}
			taken[at/64] |= bits
			at, size = at+n, size-n
		}
		return true
	}
	used := int(b[7]) // fragments
	for i := head; i < pointers; i += 2 {
		at := at16(i)
		if at > usable-4 {
			return false
		}
		size := cellSize(b, at, kind)
		if !take(at, size) {
			return false
		}
		used += size
	}
	for at := at16(1); at != 0; at = at16(at) { // free blocks; a loop would overlap
		if at > usable-4 || at16(at+2) < 4 || !take(at, at16(at+2)) {
			return false
		}
		used += at16(at + 2)
	}
	return used == usable-content
}

// cellSize returns more than a page for a cell that makes no sense.
func cellSize(b []byte, at int, kind byte) int {
	start := at
	if kind == pageIndexInner || kind == pageTableInner {
		at += 4 // the page below
	}
	if kind == pageTableInner {
		_, n := pageVarint(b, at)
		return at + n - start
	}
	payload, n := pageVarint(b, at)
	at += n
	most := (pageSize-12)*64/255 - 23
	if kind != pageTableLeaf && !wholeKey(b[min(at, len(b)):], payload) {
		return 2 * pageSize
	}
	if kind == pageTableLeaf {
		_, n := pageVarint(b, at)
		at += n
		most = pageSize - 35
	}
	local := payload
	if payload > uint64(most) { // the rest is in other pages
		const least = (pageSize-12)*32/255 - 23
		local = least + (payload-least)%(pageSize-4)
		if local > uint64(most) {
			local = least
		}
		local += 4
	}
	return max(4, at+int(local)-start)
}

// wholeKey checks the header of a record: the types of its columns, of which none
// is NULL, and whether their sizes add up. All keys are short enough for it to be in
// the page.
func wholeKey(b []byte, payload uint64) bool {
	head, at := pageVarint(b, 0)
	size := head
	for uint64(at) < head {
		kind, n := pageVarint(b, at)
		at += n
		switch {
		case kind == 0, kind == 10, kind == 11: // SQLite takes these two for NULL as well
			return false
		case kind <= 4:
			size += kind
		case kind == 5:
			size += 6
		case kind <= 7:
			size += 8
		case kind <= 9: // the numbers 0 and 1
		default:
			size += (kind - 12) / 2
		}
	}
	return uint64(at) == head && size == payload
}

// pageVarint reads a number as SQLite writes it, and returns its length, too.
func pageVarint(b []byte, at int) (n uint64, size int) {
	for i := range 9 {
		if at+i >= len(b) {
			return 0, pageSize
		}
		c := b[at+i]
		if i == 8 {
			return n<<8 | uint64(c), 9
		}
		n = n<<7 | uint64(c&0x7f)
		if c < 0x80 {
			return n, i + 1
		}
	}
	return n, 9
}
