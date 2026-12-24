package wal

import (
	"context"
	"errors"
	"slices"
)

// Compact frees segments that are mostly dead by relocating the live records
// left in them, oldest segment first. A segment qualifies when the live share of
// its bytes is at most maxLive (0 to 1). Compact may briefly exceed the disk cap
// by about one segment and therefore works when appends are blocked. It returns
// the number of bytes it moved. A segment with a damaged record stays, and is
// reported, but does not keep the others from being compacted.
func (l *Log) Compact(ctx context.Context, maxLive float64) (moved int64, err error) {
	l.compactMu.Lock()
	defer l.compactMu.Unlock()

	qualifies := func(seg *segment) bool { // needs mu
		dead := seg.size - seg.hdr.size() - seg.liveBytes
		return dead > 0 && seg.live > 0 && float64(seg.liveBytes) <= maxLive*float64(seg.size)
	}

	// The active segment is only worth sealing early if appends wait for disk
	// space.
	l.wmu.Lock()
	if err = l.usable(); err == nil {
		l.mu.Lock()
		seal := l.active != nil && l.needSpace() && qualifies(l.active)
		l.mu.Unlock()
		if seal {
			err = l.rotate()
		}
	}
	l.wmu.Unlock()
	if err != nil {
		return 0, err
	}

	l.mu.Lock()
	bySeg := map[*segment][]uint64{}
	for _, seg := range l.segs {
		if seg != l.active && qualifies(seg) {
			bySeg[seg] = nil
		}
	}
	for seq, r := range l.index {
		if s, ok := bySeg[r.seg]; ok {
			bySeg[r.seg] = append(s, seq)
		}
	}
	l.mu.Unlock()
	var errs []error
	for _, seg := range l.segments() {
		seqs := bySeg[seg]
		if len(seqs) == 0 {
			continue
		}
		n, err := l.relocate(ctx, seqs)
		moved += n
		errs = append(errs, err)
		if err != nil && !errors.Is(err, ErrCorrupt) {
			break
		}
	}
	return moved, errors.Join(errs...)
}

// Relocate re-appends the given records at the tail of the log, keeping their
// Seq, so that their old segments can be deleted. Records that are released, or
// already in the segment being written, are skipped. When it returns nil the
// copies are durable. Existing Locations keep working.
func (l *Log) Relocate(ctx context.Context, seqs ...uint64) error {
	l.compactMu.Lock()
	defer l.compactMu.Unlock()
	_, err := l.relocate(ctx, seqs)
	return err
}

// relocate works in batches of up to one segment, which bounds how far the disk
// cap is exceeded: each batch frees what it can before the next. Needs compactMu.
func (l *Log) relocate(ctx context.Context, seqs []uint64) (moved int64, err error) {
	seqs = slices.Clone(seqs)
	slices.Sort(seqs)
	seqs = slices.Compact(seqs)
	for len(seqs) > 0 && err == nil {
		var n int64
		n, seqs, err = l.relocateBatch(ctx, seqs)
		moved += n
	}
	return moved, err
}

func (l *Log) relocateBatch(ctx context.Context, seqs []uint64) (moved int64, rest []uint64, err error) {
	type move struct {
		from *segment
		to   *record
	}
	var moves []move
	for len(seqs) > 0 && err == nil && moved < l.segSize {
		seq := seqs[0]
		seqs = seqs[1:]
		if err = ctx.Err(); err != nil {
			break
		}
		l.mu.Lock()
		old := l.index[seq]
		if err = l.failed; l.closed {
			err = ErrClosed
		}
		if err != nil || old == nil || old.seg == l.active {
			l.mu.Unlock()
			continue
		}
		src := *old
		src.seg.refs++
		// Until the copy is durable and in the index, a Release only marks the
		// old segment. Deleting that would forget the release.
		src.seg.hold++
		l.mu.Unlock()

		cp := &record{hdr: src.hdr, seq: src.seq, len: src.len, crc: src.crc}
		var payload []byte
		if payload, err = src.read(); err == nil {
			l.mu.Lock()
			l.used += cp.frameSize() // not subject to the cap
			l.mu.Unlock()
			if _, err = l.write(cp, [][]byte{payload}); err != nil {
				l.unreserve(cp.frameSize(), 0)
			}
		}
		l.unref(src.seg)
		if err != nil {
			l.mu.Lock()
			src.seg.hold--
			l.mu.Unlock()
			break
		}
		moves = append(moves, move{src.seg, cp})
		moved += cp.frameSize()
	}

	// Finish the copies that were made even if a later one failed. The sync must
	// not be cancelled halfway through the protocol.
	syncErr := error(nil)
	if len(moves) > 0 {
		syncErr = l.Sync(context.WithoutCancel(ctx))
	}
	l.relMu.Lock()
	defer l.relMu.Unlock()
	if syncErr != nil {
		// The copies may not be durable: keep reading the originals. The copies
		// stay counted as live, which only keeps their segment around.
		l.mu.Lock()
		for _, m := range moves {
			m.from.hold--
		}
		l.mu.Unlock()
		return moved, seqs, errors.Join(err, syncErr)
	}
	l.mu.Lock()
	marks := make([]uint32, len(moves))
	for i, m := range moves {
		if cur := l.index[m.to.seq]; cur != nil {
			m.from.live--
			m.from.liveBytes -= m.to.frameSize()
			l.index[m.to.seq] = m.to
			marks[i] = relMoved
		} else { // released while being copied
			m.to.seg.live--
			m.to.seg.liveBytes -= m.to.frameSize()
			marks[i] = relReleased
		}
	}
	l.mu.Unlock()
	for i, m := range moves {
		seg := m.from
		if marks[i] == relReleased {
			seg = m.to.seg
		}
		seg.mark(marks[i], []uint64{m.to.seq})
	}
	err = errors.Join(err, l.flushAllMarks())
	l.mu.Lock()
	for _, m := range moves {
		m.from.hold--
	}
	l.mu.Unlock()
	return moved, seqs, errors.Join(err, l.makeRoom())
}
