package ingest

import (
	"slices"
	"sort"

	"github.com/tejaswankalluri/open-spacefs/internal/wal"
)

// extent is a range of a file whose bytes are in a WAL record.
type extent struct {
	off, n int64
	loc    wal.Location
	skip   int64 // where its bytes begin in the payload
}

func (e extent) end() int64 { return e.off + e.n }

// layer is what a run of writes and truncations did to a file. Below cut the
// content under the layer shows wherever no extent covers it. From cut to size
// there are zeros where no extent is. So a hole costs nothing.
type layer struct {
	ext  []extent // sorted, without overlaps
	cut  int64    // the smallest size the file had since, never above size
	size int64
}

// find returns the index of the first extent that ends after off.
func (l *layer) find(off int64) int {
	return sort.Search(len(l.ext), func(i int) bool { return l.ext[i].end() > off })
}

// write puts e on top.
func (l *layer) write(e extent) {
	l.size = max(l.size, e.end())
	i := l.find(e.off)
	if i == len(l.ext) { // the usual append
		l.ext = append(l.ext, e)
		return
	}
	var keep []extent
	j := i
	for ; j < len(l.ext) && l.ext[j].off < e.end(); j++ {
		old := l.ext[j]
		if old.off < e.off {
			keep = append(keep, extent{old.off, e.off - old.off, old.loc, old.skip})
		}
	}
	keep = append(keep, e)
	if j > i {
		if old := l.ext[j-1]; old.end() > e.end() {
			d := e.end() - old.off
			keep = append(keep, extent{e.end(), old.n - d, old.loc, old.skip + d})
		}
	}
	l.ext = slices.Replace(l.ext, i, j, keep...)
}

// truncate sets the size.
func (l *layer) truncate(size int64) {
	i := l.find(size)
	if i < len(l.ext) && l.ext[i].off < size {
		l.ext[i].n = size - l.ext[i].off
		i++
	}
	l.ext = l.ext[:i]
	l.cut = min(l.cut, size)
	l.size = size
}

// touched reports whether [from, to) may differ from the content below, and
// where the first difference begins and ends.
func (l *layer) touched(from, to int64) (off, end int64, ok bool) {
	off, end = to, to
	if i := l.find(from); i < len(l.ext) && l.ext[i].off < to {
		off, end, ok = max(from, l.ext[i].off), l.ext[i].end(), true
	}
	if to > l.cut && max(from, l.cut) <= off {
		// All above cut counts as different.
		return max(from, l.cut), max(l.size, to), true
	}
	return off, end, ok
}

// hole returns how many zeros follow from off without any extent.
func (l *layer) hole(off int64) int64 {
	if off < l.cut || off >= l.size {
		return 0
	}
	i := l.find(off)
	if i == len(l.ext) {
		return l.size - off
	}
	return max(0, l.ext[i].off-off)
}

type pieceKind uint8

const (
	pieceData pieceKind = iota // from the WAL
	pieceZero
	pieceBelow // from the content below
)

type piece struct {
	kind   pieceKind
	off, n int64
	ext    extent // pieceData only: the bytes from off on
}

// pieces calls fn for each part of [from, to), which is within the size.
func (l *layer) pieces(from, to int64, fn func(piece)) {
	gap := func(a, b int64) {
		if a < min(b, l.cut) {
			fn(piece{kind: pieceBelow, off: a, n: min(b, l.cut) - a})
		}
		if a = max(a, l.cut); a < b {
			fn(piece{kind: pieceZero, off: a, n: b - a})
		}
	}
	for i := l.find(from); from < to; i++ {
		if i == len(l.ext) || l.ext[i].off >= to {
			gap(from, to)
			return
		}
		e := l.ext[i]
		if e.off > from {
			gap(from, e.off)
			from = e.off
		}
		d := from - e.off
		n := min(e.n-d, to-from)
		fn(piece{pieceData, from, n, extent{from, n, e.loc, e.skip + d}})
		from += n
	}
}
