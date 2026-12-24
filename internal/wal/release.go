package wal

import (
	"errors"
	"fmt"
	"io/fs"
	"path/filepath"
	"slices"
)

// Release declares records finished: their effects are committed elsewhere and
// they must not be replayed. Releasing a record twice is harmless.
//
// The records are released even if an error is returned. The error then means
// that the marks could not be stored, so a restart may replay the records, or
// that space could not be freed. Both are retried by later calls: once Release
// returns nil, everything released so far is stored.
func (l *Log) Release(seqs ...uint64) error {
	l.relMu.Lock()
	defer l.relMu.Unlock()

	bySeg := map[*segment][]uint64{}
	l.mu.Lock()
	if l.closed {
		l.mu.Unlock()
		return ErrClosed
	}
	for _, seq := range seqs {
		if seq == 0 || seq > l.issued {
			l.mu.Unlock()
			return fmt.Errorf("wal: release of unknown record %d", seq)
		}
	}
	for _, seq := range seqs {
		r := l.index[seq]
		if r == nil {
			continue
		}
		delete(l.index, seq)
		r.seg.live--
		r.seg.liveBytes -= r.frameSize()
		bySeg[r.seg] = append(bySeg[r.seg], seq)
		l.recs--
	}
	l.grant()
	l.mu.Unlock()
	for seg, s := range bySeg {
		seg.mark(relReleased, s)
	}
	// Delete first: on a full disk that makes room for the remaining marks.
	err := l.makeRoom()
	return errors.Join(err, l.flushAllMarks())
}

// mark queues release marks for the given records. Needs relMu.
func (seg *segment) mark(kind uint32, seqs []uint64) {
	slices.Sort(seqs)
	for _, seq := range seqs {
		if n := len(seg.relPending); n > 0 {
			if e := &seg.relPending[n-1]; e.kind == kind && e.first+e.count == seq {
				e.count++
				continue
			}
		}
		seg.relPending = append(seg.relPending, relEntry{kind, seq, 1})
	}
}

// flushMarks writes queued marks to the page cache. Needs relMu.
func (l *Log) flushMarks(seg *segment) error {
	if len(seg.relPending) == 0 {
		return nil
	}
	b := make([]byte, 0, len(seg.relPending)*relSlotSize)
	for _, e := range seg.relPending {
		b = append(b, e.encode(seg.id)...)
	}
	if err := writeFull(seg.rel, seg.relOff, b); err != nil {
		return fmt.Errorf("wal: store release: %w", err)
	}
	seg.relOff += int64(len(b))
	seg.relPending = nil
	return nil
}

// flushAllMarks stores the queued marks of all segments. Needs relMu.
func (l *Log) flushAllMarks() error {
	var errs []error
	for _, seg := range l.segments() {
		errs = append(errs, l.flushMarks(seg))
	}
	if err := errors.Join(errs...); err != nil {
		return err
	}
	l.pruneTombs()
	return nil
}

// pruneTombs removes .rel files of deleted segments that are no longer needed.
// Needs relMu, and no queued marks: a release stored in one of these files may
// also be what keeps a copy in another segment dead until that segment has a
// mark of its own.
func (l *Log) pruneTombs() {
	l.mu.Lock()
	tombs, newest := l.tombs, l.newest
	l.mu.Unlock()
	var keep []uint64
	for _, id := range tombs {
		// The newest header must explain the absence from now on.
		if newest.hdr.explains(id) {
			err := l.fs.Remove(filepath.Join(l.dir, relName(id)))
			if err == nil || errors.Is(err, fs.ErrNotExist) {
				continue
			}
		}
		keep = append(keep, id)
	}
	l.mu.Lock()
	l.tombs = keep
	l.mu.Unlock()
}

// segments lists the current segments, oldest first.
func (l *Log) segments() []*segment {
	l.mu.Lock()
	defer l.mu.Unlock()
	out := make([]*segment, 0, len(l.segs))
	for _, seg := range l.segs {
		out = append(out, seg)
	}
	slices.SortFunc(out, func(a, b *segment) int {
		if a.id < b.id {
			return -1
		}
		return 1
	})
	return out
}

// makeRoom deletes dead segments, and fails the waiting appends if it cannot:
// nothing else might ever wake them, as there may be no records left to release.
// Needs relMu.
func (l *Log) makeRoom() error {
	err := l.tryMakeRoom()
	if err != nil {
		l.mu.Lock()
		l.failWaiters(err)
		l.mu.Unlock()
	}
	return err
}

// tryMakeRoom deletes dead segments. If appends still wait for space and the
// newest segment is dead too, it is rotated out so that it can go as well.
func (l *Log) tryMakeRoom() error {
	if err := l.deleteDead(); err != nil {
		return err
	}
	stuck := func() bool {
		l.mu.Lock()
		defer l.mu.Unlock()
		return len(l.waiters) > 0 && l.used+l.waiters[0].need > l.maxBytes && l.newest != nil &&
			l.newest.live == 0 && l.newest.records > 0 && l.newest.hold == 0
	}
	if !stuck() {
		return nil
	}
	l.wmu.Lock()
	err := l.usable()
	if err == nil && stuck() {
		err = l.rotate()
	}
	l.wmu.Unlock()
	if err != nil {
		return err
	}
	return l.deleteDead()
}

// deleteDead removes every segment without live records, except the newest.
// Needs relMu.
func (l *Log) deleteDead() error {
	for _, seg := range l.segments() {
		l.mu.Lock()
		dead := seg.live == 0 && seg.hold == 0 && seg != l.newest
		l.mu.Unlock()
		if !dead {
			continue
		}
		// Normally these marks go away with the segment. But if a relocation
		// failed to sync, copies of its records exist elsewhere, and only these
		// marks say that they are released.
		if err := l.flushMarks(seg); err != nil {
			if l.usable() != nil {
				return err
			}
		}
		// The mark must be durable first. Otherwise a power loss could leave the
		// segment missing with nothing to show that it was deleted on purpose.
		err := writeFull(seg.rel, segHeaderSize, relEntry{kind: relDead}.encode(seg.id))
		if err != nil {
			return fmt.Errorf("wal: reclaim: %w", err)
		}
		if err := seg.rel.Sync(); err != nil {
			// Trying again is sound, as it writes the mark again.
			return l.fail(err)
		}
		if err := l.fs.Remove(seg.path); err != nil && !errors.Is(err, fs.ErrNotExist) {
			return fmt.Errorf("wal: reclaim: %w", err)
		}
		seg.rel.Close()

		l.mu.Lock()
		delete(l.segs, seg.id)
		l.tombs = append(l.tombs, seg.id)
		l.used -= seg.size
		l.grant()
		l.mu.Unlock()
		l.unref(seg)
	}
	return nil
}
