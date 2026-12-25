package wal

import (
	"bytes"
	"cmp"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"io/fs"
	"math"
	"os"
	"path/filepath"
	"slices"
)

// How true frames are told from data that looks like one. The log ID excludes
// other logs, but a user may well store a copy of this very directory, and its
// frames are then found inside the payload of a damaged record. Such a copy was
// made before the record around it was written, so its LSN is lower than that of
// the record, and lower than anything in later segments. Hence:
//
//   - After an intact frame its payload is skipped, never searched.
//   - The first LSN of the segment is a lower bound. Its header has it, and so
//     has its .rel file. The end of the segment before is as good. LSNs are never
//     used twice, so a frame between that and the end of the segment is one of
//     this segment's, byte for byte, wherever in the file it turns up. It is
//     accepted if no intact one with the same LSN was found before.
//   - If none of these is known, an old frame could pass, so what is found is
//     doubtful, and only accepted with a higher LSN than all before.
//   - A frame needs 80 bytes, which limits how far the LSN can have advanced.
//
// So a block written to the wrong place, with frames from further on, does not
// hide those in between, except in a doubtful segment: there they cannot be told
// from old ones.

// openEnd stands for an unknown highest LSN. It leaves room for sums.
const openEnd = math.MaxInt64

// Sizes and counts in a damaged log cannot be trusted, so memory has fixed
// limits that do not depend on them.
const (
	salvageMaxHeader = 16 << 20 // of a segment header: 700,000 gaps
	salvageMaxList   = 100_000  // of each list in the report
	// A .rel file is smaller: two marks take less than the smallest record.
	salvageMaxFile = maxSegmentSize + salvageMaxHeader
)

// markBatch is how many release marks are read before they are merged.
const markBatch = 1 << 16

type salvageSeg struct {
	id        uint64
	path      string
	relPath   string
	hasWal    bool // the file exists, readable or not
	hasRel    bool
	skip      bool // nothing in the .wal file can be used
	hdrOK     bool
	hdr       segHeader
	relHdrOK  bool
	relHdr    segHeader
	marksOK   bool // no release mark can have been overlooked
	dead      bool // everything in it is released or relocated
	own       ranges
	movedSeqs ranges
	runs      []salvageRun
	lost      bool // it may have held frames that were not found
	relDamage []Damage
}

// salvageRun is a sequence of intact frames, back to back with consecutive LSNs.
type salvageRun struct {
	off, end int64
	lsn      uint64
	n        uint64
	doubtful bool
}

// salvageCopy is a frame that needs attention beyond its place in a run.
type salvageCopy struct {
	seq, lsn uint64
	seg      *salvageSeg
	off      int64
	bad      bool // the payload is damaged
	doubtful bool
}

// track counts one more item kept in memory.
func (s *Salvage) track() error { return s.trackN(1) }

func (s *Salvage) trackN(n int) error {
	if s.items += n; s.items > s.maxItems {
		return fmt.Errorf("%w: %s has more than %d fragments, relocated records and release marks; "+
			"a higher limit takes about 200 MiB of memory per million", ErrSalvageLimit, s.dir, s.maxItems)
	}
	return nil
}

func (s *Salvage) damage(path string, off, n int64, reason string) {
	if len(s.report.Damage) >= salvageMaxList {
		s.report.Truncated = true
		return
	}
	s.report.Damage = append(s.report.Damage, Damage{path, off, n, reason})
}

// salvageName is a .wal or .rel file.
type salvageName struct {
	id   uint64
	path string
	hdr  segHeader
	ok   bool // the header is intact
	err  error
}

// load reads everything but the frames.
func (s *Salvage) load() error {
	names, err := s.fs.ReadDir(s.dir)
	if err != nil {
		return fmt.Errorf("wal: %w", err)
	}
	slices.Sort(names)
	var wals, rels []salvageName
	hint := false
	for _, name := range names {
		hint = hint || name == "synced"
		id, ok := parseID(name)
		switch path := filepath.Join(s.dir, name); {
		case !ok:
		case name == segName(id):
			wals = append(wals, salvageName{id: id, path: path})
		case name == relName(id):
			rels = append(rels, salvageName{id: id, path: path})
		}
	}
	if len(wals)+len(rels) == 0 && !hint {
		return fmt.Errorf("wal: no log in %s: %w", s.dir, fs.ErrNotExist)
	}

	// The ID that most files agree on. The newest wins a tie.
	votes := map[uint64]int{}
	vote := func(id uint64) {
		if votes[id]++; votes[id] >= votes[s.id] {
			s.id = id
		}
	}
	hintID, hintLSN, err := s.loadHint(hint)
	if err != nil {
		return err
	}
	if hintID != 0 {
		vote(hintID)
	}
	headers := func(files []salvageName, magic string) error {
		for i := range files {
			if err := s.loadHeader(&files[i], magic); err != nil {
				return err
			}
			if files[i].ok {
				vote(files[i].hdr.logID)
			}
		}
		return nil
	}
	if err := headers(rels, relMagic); err != nil {
		return err
	}
	if err := headers(wals, segMagic); err != nil {
		return err
	}
	for _, f := range wals {
		if !f.ok && f.err == nil {
			if id := s.frameID(f.path, votes); id != 0 {
				vote(id)
			}
		}
	}

	for i := range wals {
		if s.strayHeader(wals[i], wals, rels) {
			wals[i].hdr, wals[i].ok = segHeader{}, false
		}
	}
	segs := map[uint64]*salvageSeg{}
	at := func(id uint64) *salvageSeg {
		seg := segs[id]
		if seg == nil {
			seg = &salvageSeg{id: id, path: filepath.Join(s.dir, segName(id)), relPath: filepath.Join(s.dir, relName(id))}
			segs[id] = seg
			s.segs = append(s.segs, seg)
		}
		return seg
	}
	for _, f := range s.place(wals) {
		seg := at(f.id)
		seg.path, seg.hasWal, seg.hdr, seg.hdrOK = f.path, true, f.hdr, f.ok
		if f.err != nil {
			seg.skip = true
			s.damage(f.path, 0, 0, f.err.Error())
		}
	}
	for _, f := range s.place(rels) {
		seg := at(f.id)
		seg.relPath, seg.hasRel, seg.relHdr, seg.relHdrOK = f.path, true, f.hdr, f.ok
		if err := s.loadRel(seg); err != nil {
			return err
		}
	}
	slices.SortFunc(s.segs, func(a, b *salvageSeg) int { return cmp.Compare(a.id, b.id) })

	if hintID == s.id {
		s.synced = hintLSN
	} else if hintID != 0 {
		s.damage(filepath.Join(s.dir, "synced"), 0, syncedSize, "belongs to another log")
	}
	for _, seg := range s.segs {
		if seg.hdrOK && seg.hdr.logID != s.id {
			seg.hdrOK, seg.skip = false, true
			s.damage(seg.path, 0, segHeaderSize, "segment belongs to another log")
		}
		if seg.relHdrOK && seg.relHdr.logID != s.id {
			seg.relHdrOK = false
			seg.relDamage = []Damage{{seg.relPath, 0, segHeaderSize, "belongs to another log"}}
		}
		if !seg.relHdrOK {
			// Nothing says which log the marks belong to.
			seg.marksOK, seg.dead, seg.own = false, false, nil
		}
		for _, e := range seg.own {
			last := e.first + e.count - 1
			s.marked = max(s.marked, last)
			if e.kind == relReleased {
				s.released = append(s.released, e)
				continue
			}
			seg.movedSeqs = append(seg.movedSeqs, e)
			s.synced = max(s.synced, last) // copies are synced before they are relied on
		}
		seg.own = seg.own.normalize()
		if seg.hdrOK {
			s.synced = max(s.synced, seg.hdr.prevLast)
			s.explain(1, seg.hdr.low-1)
			for _, gap := range seg.hdr.absent {
				s.explain(gap.first, gap.first+gap.count-1)
			}
		}
		if seg.relHdrOK {
			s.synced = max(s.synced, seg.relHdr.prevLast)
			s.explain(1, seg.relHdr.low-1)
		}
	}
	s.released = s.released.normalize()
	s.explained = s.explained.normalize()
	for _, seg := range s.segs {
		for _, d := range seg.relDamage {
			s.damage(d.Path, d.Offset, d.Length, d.Reason)
		}
		if s.explained.contains(seg.id) {
			seg.dead = true
			// Its marks are only removed once nothing depends on them.
			seg.marksOK = seg.marksOK || !seg.hasRel
		} else if !seg.hasRel {
			s.damage(seg.relPath, 0, 0, "file is missing")
		}
	}
	// Records that were relocated must have a copy in a newer segment, unless one
	// of those was deleted.
	gone := uint64(0)
	if n := len(s.explained); n > 0 {
		gone = s.explained[n-1].first + s.explained[n-1].count - 1
	}
	for _, seg := range slices.Backward(s.segs) {
		if seg.id < gone {
			break
		}
		s.moved = append(s.moved, seg.movedSeqs...)
		if seg.dead {
			break
		}
	}
	return nil
}

func (s *Salvage) explain(first, last uint64) {
	if first <= last {
		s.explained = append(s.explained, relEntry{first: first, count: last - first + 1})
	}
}

func (s *Salvage) loadHint(exists bool) (id, lsn uint64, err error) {
	path := filepath.Join(s.dir, "synced")
	if !exists {
		s.damage(path, 0, 0, "file is missing")
		return 0, 0, nil
	}
	f, err := s.open(path, syncedSize)
	if err != nil {
		s.damage(path, 0, 0, err.Error())
		return 0, 0, nil
	}
	defer f.f.Close()
	id, lsn, ok, err := decodeSynced(f.peek(0))
	if err != nil {
		return 0, 0, fmt.Errorf("%s: %w", path, err)
	}
	if !ok || lsn > openEnd {
		s.damage(path, 0, f.size, "invalid contents")
		return 0, 0, nil
	}
	return id, lsn, nil
}

func (s *Salvage) loadHeader(n *salvageName, magic string) error {
	f, err := s.open(n.path, segHeaderSize)
	if err != nil {
		n.err = err
		return nil
	}
	defer f.f.Close()
	b := f.head(segHeaderSize)
	if len(b) == segHeaderSize {
		b = f.head(segHeaderLen(b))
	}
	hdr, ok, err := decodeSegHeader(b, magic)
	if ok && magic == relMagic && len(hdr.absent) > 0 {
		err = errVersion // a newer build put something here
	}
	if err != nil {
		return fmt.Errorf("%s: %w", n.path, err)
	}
	if ok && hdr.valid() && hdr.first <= openEnd {
		n.hdr, n.ok = hdr, true
		return s.trackN(3 * len(hdr.absent)) // kept in three places
	}
	return nil
}

// strayHeader reports whether the header of a file with the wrong name comes
// from a stored copy of an older segment, of which a block was written to the
// beginning of this one. The file then has frames that are too new for it.
func (s *Salvage) strayHeader(f salvageName, others ...[]salvageName) bool {
	if !f.ok || f.hdr.logID != s.id || f.hdr.id >= f.id {
		return false
	}
	next := uint64(openEnd) // first LSN after the segment that the header is for
	for _, files := range others {
		for _, o := range files {
			if o.ok && o.hdr.logID == s.id && o.hdr.id > f.hdr.id {
				next = min(next, o.hdr.first)
			}
		}
	}
	file, err := s.open(f.path, 1<<20)
	if err != nil {
		return false
	}
	defer file.f.Close()
	_, _, found := file.search(segHeaderSize, func(_ int64, h frameHeader) bool {
		return h.logID == s.id && h.lsn >= next
	})
	return found
}

// place decides which segment each file belongs to. That is what its header
// says rather than its name, unless there is a file with that name already.
func (s *Salvage) place(files []salvageName) []salvageName {
	taken := map[uint64]bool{}
	var out, misnamed []salvageName
	for _, f := range files {
		if f.ok && f.hdr.logID == s.id && f.hdr.id != f.id {
			misnamed = append(misnamed, f)
			continue
		}
		taken[f.id] = true
		out = append(out, f)
	}
	var rest []salvageName
	for _, f := range misnamed {
		if taken[f.hdr.id] {
			rest = append(rest, f)
			continue
		}
		s.damage(f.path, 0, 0, fmt.Sprintf("wrong name, belongs to segment %d", f.hdr.id))
		f.id = f.hdr.id
		taken[f.id] = true
		out = append(out, f)
	}
	for _, f := range rest {
		if taken[f.id] {
			s.damage(f.path, 0, 0, fmt.Sprintf("ignored, one more file of segment %d", f.hdr.id))
			continue
		}
		f.hdr, f.ok = segHeader{}, false
		taken[f.id] = true
		out = append(out, f)
	}
	return out
}

// loadRel reads release marks. Its header has been read already.
func (s *Salvage) loadRel(seg *salvageSeg) error {
	f, err := s.open(seg.relPath, 64<<10)
	if err != nil {
		seg.relDamage = []Damage{{seg.relPath, 0, 0, err.Error()}}
		return nil
	}
	defer f.f.Close()
	bad := func(from, to int64, reason string) {
		if n := len(seg.relDamage); n > 0 && seg.relDamage[n-1].Reason == reason &&
			seg.relDamage[n-1].Offset+seg.relDamage[n-1].Length == from {
			seg.relDamage[n-1].Length += to - from
			return
		}
		seg.relDamage = append(seg.relDamage, Damage{seg.relPath, from, to - from, reason})
	}
	if !seg.relHdrOK {
		bad(0, min(segHeaderSize, f.size), "invalid header")
	}

	merged, twice := 0, false
	merge := func() error {
		before, overlap := merged, false
		seg.own, overlap = mergeMarks(seg.own)
		merged, twice = len(seg.own), twice || overlap
		return s.trackN(merged - before)
	}
	var zero [relSlotSize]byte
	hole := int64(0) // start of unused slots
	off := int64(segHeaderSize)
	for ; off+relSlotSize <= f.size; off += relSlotSize {
		slot := f.peek(off)[:relSlotSize]
		if bytes.Equal(slot, zero[:]) {
			if hole == 0 && off >= relFirstMark {
				hole = off
			}
			continue
		}
		if hole > 0 { // marks are written without gaps
			bad(hole, off, "release marks are missing")
			hole = 0
		}
		e, ok := decodeRelEntry(slot, seg.id)
		switch {
		case !ok || (off == segHeaderSize) != (e.kind == relDead) && e.kind <= relDead,
			e.kind < relDead && (e.first == 0 || e.count == 0 || e.count > openEnd || e.first > openEnd-e.count):
			n := len(seg.relDamage)
			bad(off, off+relSlotSize, "damaged release mark")
			err = s.trackN(len(seg.relDamage) - n)
		case off == segHeaderSize && e.kind == relDead:
			seg.dead = true
		case e.kind == relReleased || e.kind == relMoved:
			// Records are released in any order, one mark each, but once sorted
			// and merged the marks take little room.
			seg.own = append(seg.own, e)
			if len(seg.own) >= 2*merged+markBatch {
				err = merge()
			}
		default:
			err = fmt.Errorf("%s: %w", seg.relPath, errVersion)
		}
		if err != nil {
			return err
		}
	}
	// The file is created with its full size and then only grows with marks.
	switch {
	case f.size < relInitialSize:
		bad(f.size, relInitialSize, "file is too short")
	case hole > 0 && f.size > relInitialSize:
		bad(hole, f.size, "release marks are missing")
	case off != f.size:
		bad(off, f.size, "damaged release mark")
	}
	if err := merge(); err != nil {
		return err
	}
	seg.own = slices.Clone(seg.own) // without the room for more
	if twice {
		bad(relFirstMark, off, "a release mark was overwritten")
	}
	if f.excess > 0 {
		bad(f.size, f.size+f.excess, "file is too large")
	}
	for _, r := range f.unreadable {
		bad(int64(r.first), int64(r.first+r.count), "cannot be read: "+f.err.Error())
	}
	seg.marksOK = len(seg.relDamage) == 0
	return nil
}

// mergeMarks sorts marks by kind and Seq, and joins those that follow each other.
// It also reports whether any overlap. No record is marked twice in the same way,
// so then one is a copy of another, and the mark it has overwritten is lost.
func mergeMarks(rs ranges) (out ranges, overlap bool) {
	slices.SortFunc(rs, func(a, b relEntry) int {
		return cmp.Or(cmp.Compare(a.kind, b.kind), cmp.Compare(a.first, b.first))
	})
	out = rs[:0]
	for _, r := range rs {
		if n := len(out); n > 0 && out[n-1].kind == r.kind && r.first-out[n-1].first <= out[n-1].count {
			prev := &out[n-1]
			overlap = overlap || r.first-prev.first < prev.count
			prev.count = max(prev.count, r.first-prev.first+r.count)
			continue
		}
		out = append(out, r)
	}
	return out, overlap
}

// frameID tells from its frames which log a segment without a header belongs to.
// The first record of the file is certain not to be inside another one. Failing
// that, any frame of a log that other files belong to is better than one that
// may come from a stored copy of something else.
func (s *Salvage) frameID(path string, votes map[uint64]int) uint64 {
	f, err := s.open(path, 1<<20)
	if err != nil {
		return 0
	}
	defer f.f.Close()
	first := uint64(0)
	_, h, ok := f.search(segHeaderSize, func(pos int64, h frameHeader) bool {
		if first == 0 {
			first = h.logID
		}
		return pos == segHeaderSize || votes[h.logID] > 0
	})
	if ok {
		return h.logID
	}
	return first
}

// scan finds the intact frames of all segments, and what is missing.
func (s *Salvage) scan() error {
	// Later headers limit what earlier segments can contain. Limits[i] is for
	// everything before segment i, including segments that are gone.
	limits := make([]uint64, len(s.segs)+1)
	limits[len(s.segs)] = openEnd
	gaps := map[uint64]uint64{}
	var known uint64 // no later frame has an LSN up to this one
	anyHeader := false
	for i, seg := range slices.Backward(s.segs) {
		limits[i] = limits[i+1]
		if seg.relHdrOK {
			limits[i] = seg.relHdr.prevLast
		}
		if seg.hdrOK {
			limits[i] = seg.hdr.prevLast
			for _, gap := range seg.hdr.absent {
				if gap.prevLast != 0 {
					gaps[gap.first] = gap.prevLast
				}
			}
		}
		anyHeader = anyHeader || seg.hdrOK || seg.relHdrOK
	}
	var open []uint64 // starts of losses whose end is not known yet
	lose := func(first, last uint64) {
		if last == openEnd {
			open = append(open, first)
		} else if first <= last {
			s.lost = append(s.lost, relEntry{first: first, count: last - first + 1})
			s.maxLost = max(s.maxLost, last)
		}
	}

	prevID := uint64(0)
	if !anyHeader && len(s.segs) > 0 {
		prevID = s.segs[0].id - 1 // nothing says whether there were older ones
	}
	clean := anyHeader // the end of the previous segment is known
	for i, seg := range s.segs {
		if missing := (ranges{{first: prevID + 1, count: seg.id - prevID - 1}}).subtract(s.explained); len(missing) > 0 {
			for _, r := range missing {
				reason := "segment is missing"
				if r.count > 1 {
					reason = fmt.Sprintf("%d segments are missing from here on", r.count)
				}
				s.damage(filepath.Join(s.dir, segName(r.first)), 0, 0, reason)
			}
			lose(known+1, limits[i])
			s.setUnsure(missing[0].first)
			clean = false
		} else if seg.id > prevID+1 {
			clean = false // where a deleted segment ended is not recorded
		}
		prevID = seg.id
		if seg.relHdrOK {
			known = max(known, seg.relHdr.first-1)
		}
		if seg.hdrOK {
			known = max(known, seg.hdr.first-1)
		}

		if seg.hasWal && !seg.skip {
			end, ok := uint64(0), false // LSN of the last frame it should have
			if i+1 < len(s.segs) && s.segs[i+1].id == seg.id+1 && (s.segs[i+1].hdrOK || s.segs[i+1].relHdrOK) {
				end, ok = limits[i+1], true
			} else {
				end, ok = gaps[seg.id+1]
			}
			last, err := s.scanSegment(seg, known, limits[i+1], i+1 < len(s.segs), clean, end, ok, lose)
			if err != nil {
				return err
			}
			known = max(known, last, end)
			clean = !seg.lost
		} else {
			seg.lost, clean = true, false
			if !seg.dead {
				if !seg.hasWal {
					s.damage(seg.path, 0, 0, "segment is missing")
				}
				// Its marks should say that it is dead. They may be old ones.
				s.setUnsure(seg.id)
				lose(known+1, limits[i+1])
			}
		}
		if seg.lost && !seg.marksOK {
			s.setUnsure(seg.id)
		}
	}
	// The newest segment is never deleted, and records are relocated only to
	// newer segments.
	if n := len(s.segs); n > 0 && (s.segs[n-1].dead || len(s.segs[n-1].movedSeqs) > 0) {
		s.damage(filepath.Join(s.dir, segName(prevID+1)), 0, 0, "segment is missing")
		lose(known+1, openEnd)
	}
	for _, first := range open {
		last := known // later frames were found, so it ends before them
		if first > known {
			last = openEnd
			s.maxLost = last
		}
		s.lost = append(s.lost, relEntry{first: first, count: last - first + 1})
	}
	if s.marked > max(known, s.maxLost) {
		s.damage(s.dir, 0, 0, "records with release marks are missing at the end")
		lose(known+1, s.marked)
	}
	if s.synced > max(known, s.maxLost) {
		s.damage(s.dir, 0, 0, "synced records are missing at the end")
		lose(known+1, s.synced)
	}
	s.lost = s.lost.normalize()
	slices.SortFunc(s.copies, func(a, b salvageCopy) int {
		return cmp.Or(cmp.Compare(a.seq, b.seq), cmp.Compare(a.lsn, b.lsn))
	})
	return nil
}

func (s *Salvage) setUnsure(id uint64) {
	if s.unsure == 0 || id < s.unsure {
		s.unsure = id
	}
}

// scanSegment finds the intact frames of a segment. They have LSNs above low, up
// to limit, and up to exactly end if that is known. Later says that there are
// newer segments, and clean that nothing between low and this one was lost. It
// returns the highest LSN seen.
func (s *Salvage) scanSegment(seg *salvageSeg, low, limit uint64, later, clean bool, end uint64, endKnown bool, lose func(first, last uint64)) (last uint64, err error) {
	f, err := s.open(seg.path, 1<<20)
	if err != nil {
		s.damage(seg.path, 0, 0, err.Error())
		seg.lost = true
		if !seg.dead {
			lose(low+1, limit)
		}
		return low, nil
	}
	defer f.f.Close()

	last = low
	off, badFrom, reason := int64(segHeaderSize), int64(-1), ""
	// The place where the frame with LSN next begins. It is exact as long as
	// each frame's length is known from the start of the segment.
	anchor, next, exact := off, uint64(0), false
	doubtful := false
	switch {
	case seg.hdrOK:
		off = seg.hdr.size()
		anchor, next, exact = off, seg.hdr.first, true
	case seg.relHdrOK:
		next = seg.relHdr.first
	default:
		doubtful = !clean && seg.id != 1
	}
	if !seg.hdrOK {
		badFrom, reason = 0, "invalid segment header"
	}
	unknownFirst := next == 0

	// After a block was written to the wrong place, frames from further on come
	// first. Gaps has the LSNs up to last of which no intact frame was found in
	// passing, and late those that then turned up. If doubtful, it only has those
	// of damaged frames that were accepted.
	var gaps ranges
	late := map[uint64]bool{}
	gap := func(first, last uint64) {
		if n := len(gaps); n > 0 && gaps[n-1].first+gaps[n-1].count == first {
			gaps[n-1].count += last - first + 1
		} else if first <= last {
			gaps = append(gaps, relEntry{first: first, count: last - first + 1})
		}
	}
	plausible := func(pos int64, h frameHeader) bool {
		if h.logID != s.id || h.seq == 0 || h.seq > h.lsn || h.lsn > limit || h.length > maxSegmentSize ||
			h.lsn <= last && (!gaps.contains(h.lsn) || late[h.lsn]) {
			return false
		}
		if next == 0 {
			return true
		}
		return h.lsn >= next && h.lsn-next <= uint64(pos-anchor)/frameHeaderSize &&
			(!exact || pos == anchor || h.lsn > next)
	}
	miss := func(first, last uint64) {
		if first <= last {
			seg.lost = true
			if !seg.dead { // else nothing of value was in there
				lose(first, last)
			}
		}
	}
	// Headers found by searching may claim overlapping payloads. The budget keeps
	// the time linear; without such headers half of it would be plenty.
	budget, exhausted := 4*f.size, false
	intact := func(pos int64, h frameHeader, proven bool) bool {
		n := int64(h.length)
		if n > f.size-pos-frameHeaderSize {
			return false
		}
		if !proven && n > budget {
			if !exhausted {
				exhausted = true
				s.damage(seg.path, pos, f.size-pos, "too many damaged records to check all")
			}
			return false
		}
		ok := f.intact(pos+frameHeaderSize, n, h.payloadCRC)
		if !ok && !proven {
			budget -= n
		}
		return ok
	}
	tail := true // the damage at the end may contain more frames
	prev := low  // LSN of the intact frame that ended at off, if badFrom < 0
	for off < f.size {
		if prev < last && badFrom < 0 && !doubtful {
			// Copies of these were found before, in the wrong place.
			h, ok := decodeFrameHeader(f.peek(off))
			if ok && h.logID == s.id && h.lsn == prev+1 && !plausible(off, h) && intact(off, h, false) {
				off += frameHeaderSize + int64(h.length)
				prev++
				continue
			}
		}
		if err := s.track(); err != nil {
			return 0, err
		}
		pos, h, ok := f.search(off, plausible)
		if !ok {
			if badFrom < 0 {
				badFrom, reason = off, "invalid record"
			}
			break
		}
		if h.reserved {
			return 0, fmt.Errorf("%s: record at offset %d: %w", seg.path, pos, errVersion)
		}
		if pos > off && badFrom < 0 {
			badFrom, reason = off, "invalid record"
		}
		if h.lsn > last {
			first := last + 1
			if !doubtful {
				gap(first, h.lsn-1)
			}
			miss(first, h.lsn-1) // some may have been in older segments
			last = h.lsn
		} else {
			late[h.lsn] = true
		}
		if pos == segHeaderSize {
			doubtful = false // nothing comes before it that could contain it
		}
		unknownFirst = false
		s.synced = max(s.synced, h.synced) // true even in an old frame

		stop := pos + frameHeaderSize + int64(h.length)
		proven := exact && pos == anchor && h.lsn == next
		if intact(pos, h, proven) {
			if badFrom >= 0 {
				s.damage(seg.path, badFrom, pos-badFrom, reason)
				badFrom = -1
			}
			if s.found(seg, pos, stop, h, doubtful) {
				s.items-- // nothing new to remember
			}
			off, prev = stop, h.lsn
			if proven {
				anchor, next = stop, next+1
			}
			continue
		}
		s.copies = append(s.copies, salvageCopy{h.seq, h.lsn, seg, pos, true, doubtful})
		if late[h.lsn] {
			delete(late, h.lsn) // an intact one may still follow
		} else {
			gap(h.lsn, h.lsn)
		}
		if badFrom < 0 {
			badFrom, reason = pos, "damaged record payload"
		}
		switch {
		case !proven:
			off = pos + frameHeaderSize // its length may not be ours to follow
		case stop <= f.size:
			off = stop
			anchor, next = stop, next+1
		default:
			reason = "incomplete record payload"
			off, tail = f.size, false
		}
	}
	if len(late) > 0 {
		slices.SortFunc(seg.runs, func(a, b salvageRun) int { return cmp.Compare(a.lsn, b.lsn) })
	}
	if badFrom >= 0 && badFrom < f.size || !seg.hdrOK && badFrom == 0 {
		s.damage(seg.path, badFrom, f.size-badFrom, reason)
	}
	switch {
	case endKnown:
		if last < end && badFrom < 0 {
			s.damage(seg.path, f.size, 0, "records are missing at the end")
		}
		miss(last+1, end)
	case unknownFirst:
		miss(last+1, limit)
	case later:
		// The file may have been longer, whatever is left of it. Numbers that
		// turn up in later segments are subtracted in the end.
		if badFrom >= 0 {
			miss(last+1, limit)
		} else if !seg.dead {
			if !seg.marksOK {
				s.setUnsure(seg.id)
			}
			lose(last+1, limit)
		}
	case badFrom >= 0 && tail:
		miss(last+1, min(limit, last+uint64(max(0, f.size-badFrom)+frameHeaderSize-1)/frameHeaderSize))
	}
	seg.lost = seg.lost || badFrom >= 0 && !endKnown
	if f.excess > 0 {
		s.damage(seg.path, f.size, f.excess, "file is too large")
	}
	for _, r := range f.unreadable.normalize() {
		s.damage(seg.path, int64(r.first), int64(r.count), "cannot be read: "+f.err.Error())
	}
	return last, nil
}

// found remembers an intact frame, and reports whether that took no memory.
func (s *Salvage) found(seg *salvageSeg, off, end int64, h frameHeader, doubtful bool) bool {
	s.maxPayload = max(s.maxPayload, int64(h.length))
	if h.seq != h.lsn {
		s.copies = append(s.copies, salvageCopy{h.seq, h.lsn, seg, off, false, doubtful})
	}
	if n := len(seg.runs); n > 0 {
		if r := &seg.runs[n-1]; r.end == off && r.lsn+r.n == h.lsn && r.doubtful == doubtful {
			r.end = end
			r.n++
			return h.seq == h.lsn
		}
	}
	seg.runs = append(seg.runs, salvageRun{off, end, h.lsn, 1, doubtful})
	return false
}

// sum completes the report.
func (s *Salvage) sum() error {
	r := &s.report
	r.ID = s.id
	err := s.walk(func(rec SalvagedRecord, intact bool) error {
		switch {
		case !intact:
			s.lostRecord(rec)
		case rec.State == StateLive:
			r.Live++
			r.LiveBytes += rec.Length
		case rec.State == StateReleased:
			r.Released++
			r.ReleasedBytes += rec.Length
		default:
			r.Unknown++
			r.UnknownBytes += rec.Length
		}
		return nil
	})
	if err != nil {
		return err
	}
	// A record that was moved had a Seq of its own, even if all copies are gone.
	s.lost = append(s.lost, s.moved...).normalize()
	var moved ranges // all of them, wherever the copies should be
	for _, seg := range s.segs {
		moved = append(moved, seg.movedSeqs...)
	}
	var known ranges // Seqs and LSNs of what was found
	for _, c := range s.copies {
		known = append(known, relEntry{first: c.seq, count: 1}, relEntry{first: c.lsn, count: 1})
	}
	for _, seg := range s.segs {
		for _, run := range seg.runs {
			known = append(known, relEntry{first: run.lsn, count: run.n})
		}
	}
	known = known.normalize()
	for _, m := range moved.normalize().subtract(s.lost).subtract(s.released).subtract(known) {
		r.Unaccounted += m.count
	}
	for _, m := range s.lost.subtract(s.released).subtract(known) {
		last := m.first + m.count - 1
		if last == openEnd {
			last = math.MaxUint64
		}
		if len(r.Missing) < salvageMaxList {
			r.Missing = append(r.Missing, SeqRange{m.first, last})
		} else {
			r.Truncated = true
		}
		r.SyncedLoss = r.SyncedLoss || m.first <= s.synced
	}
	return nil
}

// lostRecord adds a damaged record to the report, unless it is there already.
func (s *Salvage) lostRecord(rec SalvagedRecord) {
	// Records are synced before they are relocated.
	if rec.State != StateReleased && rec.Seq <= s.synced {
		s.report.SyncedLoss = true
	}
	if s.inReport[rec.Seq] {
		return
	}
	if len(s.report.Damaged) >= salvageMaxList {
		s.report.Truncated = true
		return
	}
	if s.inReport == nil {
		s.inReport = map[uint64]bool{}
	}
	s.inReport[rec.Seq] = true
	s.report.Damaged = append(s.report.Damaged, rec)
}

// walk calls fn for every record in Seq order. Frames that were never relocated
// already are in that order in seg.runs; the others are merged in from memory.
// What cannot be read any more goes to the report instead.
func (s *Salvage) walk(fn func(r SalvagedRecord, intact bool) error) error {
	rest := s.copies
	take := func() []salvageCopy {
		n := 1
		for n < len(rest) && rest[n].seq == rest[0].seq {
			n++
		}
		g := rest[:n]
		rest = rest[n:]
		return g
	}
	var group []salvageCopy
	// h is nil if the header can no longer be read.
	natural := func(c salvageCopy, h *frameHeader) error {
		for len(rest) > 0 && rest[0].seq < c.seq {
			if err := s.emit(take(), nil, fn); err != nil {
				return err
			}
		}
		group = append(group[:0], c)
		if len(rest) > 0 && rest[0].seq == c.seq {
			group = append(group, take()...)
		}
		return s.emit(group, h, fn)
	}
	for _, seg := range s.segs {
		if len(seg.runs) == 0 {
			continue
		}
		err := func() error {
			f, err := s.open(seg.path, 64<<10)
			if err != nil {
				return fmt.Errorf("wal: %w", err)
			}
			defer f.f.Close()
			for _, run := range seg.runs {
				off, lsn := run.off, run.lsn
				for lsn < run.lsn+run.n {
					h, ok := decodeFrameHeader(f.peek(off))
					if !ok || h.logID != s.id || h.lsn != lsn {
						resume, next := s.resume(f, run, off, lsn)
						for ; lsn < next; lsn++ {
							if s.isRelocated(lsn) {
								continue // the copy is reported by its Seq
							}
							if err := natural(salvageCopy{lsn, lsn, seg, off, false, run.doubtful}, nil); err != nil {
								return err
							}
						}
						off = resume
						continue
					}
					if h.seq == h.lsn {
						if err := natural(salvageCopy{lsn, lsn, seg, off, false, run.doubtful}, &h); err != nil {
							return err
						}
					}
					off += frameHeaderSize + int64(h.length)
					lsn++
				}
			}
			return nil
		}()
		if err != nil {
			return err
		}
	}
	for len(rest) > 0 {
		if err := s.emit(take(), nil, fn); err != nil {
			return err
		}
	}
	return nil
}

// resume finds the next frame of a run after the one with the given LSN, at off,
// has become unreadable. It returns the end of the run if there is none.
func (s *Salvage) resume(f *salvageFile, run salvageRun, off int64, lsn uint64) (int64, uint64) {
	defer func(n int64) { f.size = n }(f.size)
	f.size = min(f.size, run.end)
	pos, h, ok := f.search(off+1, func(_ int64, h frameHeader) bool {
		return h.logID == s.id && h.lsn > lsn && h.lsn < run.lsn+run.n
	})
	if !ok {
		return run.end, run.lsn + run.n
	}
	return pos, h.lsn
}

// isRelocated reports whether the frame with this LSN is a relocated copy.
func (s *Salvage) isRelocated(lsn uint64) bool {
	if s.relocated == nil {
		s.relocated = ranges{}
		for _, c := range s.copies {
			if c.seq != c.lsn {
				s.relocated = append(s.relocated, relEntry{first: c.lsn, count: 1})
			}
		}
		s.relocated = s.relocated.normalize()
	}
	return s.relocated.contains(lsn)
}

// emit reports the record of which g are all known copies, oldest first. H is
// the header of the first one, if at hand.
func (s *Salvage) emit(g []salvageCopy, h *frameHeader, fn func(SalvagedRecord, bool) error) error {
	doubtful := true
	for _, c := range g {
		doubtful = doubtful && c.doubtful
	}
	r := SalvagedRecord{Doubtful: doubtful}
	r.State, r.Why = s.state(g)
	changed := false
	for {
		best := 0 // the newest intact copy, or else the newest
		for i, c := range g {
			if !c.bad || g[best].bad {
				best = i
			}
		}
		c := g[best]
		var fh frameHeader
		ok := h != nil && best == 0
		if ok {
			fh = *h
		} else {
			f, err := s.file(c.seg)
			if err != nil {
				return err
			}
			fh, ok = decodeFrameHeader(f.peek(c.off))
			ok = ok && fh.logID == s.id && fh.lsn == c.lsn
		}
		if !ok && !c.bad {
			if !changed {
				g = slices.Clone(g) // the next walk counts it again
			}
			g[best].bad, changed = true, true // there may be another copy
			continue
		}
		r.Record = Record{fh.hdr, Location{Seq: c.seq, Segment: c.seg.id, Offset: c.off + frameHeaderSize, Length: int64(fh.length)}}
		r.crc = fh.payloadCRC
		if !ok || c.bad && changed {
			if changed && r.State != StateReleased {
				s.changed++
			}
			s.lostRecord(r)
			return nil
		}
		return fn(r, !c.bad)
	}
}

// state decides from all known copies of a record, oldest first. The newest one
// counts, even if its payload is damaged: all have the same contents.
func (s *Salvage) state(g []salvageCopy) (State, string) {
	c := g[len(g)-1]
	if s.released.contains(c.seq) {
		return StateReleased, ""
	}
	if slices.ContainsFunc(g, func(c salvageCopy) bool { return c.doubtful }) {
		return StateUnknown, "may be old data that was stored in a file"
	}
	if c.seg.dead || c.seg.own.contains(c.seq) {
		// There was a newer copy. Either it was released and its segment deleted
		// or it was lost, which does not always leave a trace.
		return StateUnknown, "was moved, and the new copy is gone"
	}
	// If a relocation did not complete, a release is noted only with the older
	// copy. If it did, the older one is marked as moved.
	for _, c := range g {
		if !c.seg.marksOK && !c.seg.own.contains(c.seq) {
			return StateUnknown, "release marks are damaged"
		}
	}
	if c.seq != c.lsn && s.unsure != 0 && s.unsure < c.seg.id {
		return StateUnknown, "release marks of an older copy may be damaged"
	}
	return StateLive, ""
}

// subtract returns what is in rs but not in other; both must be normalized.
func (rs ranges) subtract(other ranges) ranges {
	var out ranges
	i := 0
	for _, r := range rs {
		for i < len(other) && other[i].first+other[i].count <= r.first {
			i++
		}
		for j := i; r.count > 0; j++ {
			if j == len(other) || other[j].first >= r.first+r.count {
				out = append(out, r)
				break
			}
			end := r.first + r.count
			if o := other[j]; o.first > r.first {
				out = append(out, relEntry{first: r.first, count: o.first - r.first})
			}
			r.first = min(end, other[j].first+other[j].count)
			r.count = end - r.first
		}
	}
	return out
}

// salvageFile reads a file whatever happens. Blocks that cannot be read are
// taken as zeros; checksums decide whether that matters.
type salvageFile struct {
	f          file
	path       string
	size       int64
	excess     int64 // size beyond salvageMaxFile, which is not looked at
	buf        []byte
	start      int64
	n          int
	unreadable ranges
	err        error
}

func (s *Salvage) open(path string, buf int) (*salvageFile, error) {
	f, err := s.fs.OpenFile(path, os.O_RDONLY)
	if err != nil {
		return nil, fmt.Errorf("cannot be opened: %w", err)
	}
	size, err := f.Size()
	if err != nil {
		f.Close()
		return nil, fmt.Errorf("cannot be opened: %w", err)
	}
	excess := max(0, size-salvageMaxFile)
	size -= excess
	return &salvageFile{f: f, path: path, size: size, excess: excess, buf: make([]byte, min(int64(buf), size))}, nil
}

// file is for random access to one segment after another.
func (s *Salvage) file(seg *salvageSeg) (*salvageFile, error) {
	if s.cur != nil && s.cur.path == seg.path {
		return s.cur, nil
	}
	f, err := s.open(seg.path, frameHeaderSize)
	if err != nil {
		return nil, fmt.Errorf("wal: %s: %w", seg.path, err)
	}
	if s.cur != nil {
		s.cur.f.Close()
	}
	s.cur = f
	return f, nil
}

// head returns the first n bytes of the file, or none if that is out of bounds.
func (f *salvageFile) head(n int64) []byte {
	if n > min(f.size, salvageMaxHeader) {
		return nil
	}
	b := make([]byte, n)
	f.readAt(b, 0)
	return b
}

func (f *salvageFile) readAt(b []byte, off int64) {
	n, err := f.f.ReadAt(b, off)
	if n == len(b) {
		return
	}
	clear(b[n:])
	if errors.Is(err, io.EOF) {
		return
	}
	const block = 4096
	for pos := off; pos < off+int64(len(b)); {
		end := min(pos/block*block+block, off+int64(len(b)))
		part := b[pos-off : end-off]
		if n, err := f.f.ReadAt(part, pos); n < len(part) {
			clear(part[n:])
			if err != nil && !errors.Is(err, io.EOF) {
				f.err = err
				if k := len(f.unreadable); k == 0 || f.unreadable[k-1].first+f.unreadable[k-1].count != uint64(pos) {
					f.unreadable = append(f.unreadable, relEntry{first: uint64(pos)})
				}
				f.unreadable[len(f.unreadable)-1].count += uint64(end - pos)
			}
		}
		pos = end
	}
}

// peek returns some bytes from off on: at least a frame header, unless the file
// ends before. They are valid until the next call.
func (f *salvageFile) peek(off int64) []byte {
	if off >= f.size {
		return nil
	}
	if off < f.start || off+min(frameHeaderSize, f.size-off) > f.start+int64(f.n) {
		f.start, f.n = off, int(min(int64(len(f.buf)), f.size-off))
		f.readAt(f.buf[:f.n], off)
	}
	return f.buf[off-f.start : f.n]
}

// search returns the first acceptable frame header at or after off.
func (f *salvageFile) search(off int64, accept func(pos int64, h frameHeader) bool) (int64, frameHeader, bool) {
	for off+frameHeaderSize <= f.size {
		b := f.peek(off)
		i := bytes.Index(b, []byte(frameMagic))
		if i < 0 {
			off += int64(len(b) - len(frameMagic) + 1)
			continue
		}
		off += int64(i)
		if h, ok := decodeFrameHeader(f.peek(off)); ok && accept(off, h) {
			return off, h, true
		}
		off++
	}
	return 0, frameHeader{}, false
}

// intact reports whether the n bytes at off exist and have the given checksum.
func (f *salvageFile) intact(off, n int64, want uint32) bool {
	crc := uint32(0)
	for n > 0 {
		b := f.peek(off)
		if len(b) == 0 {
			return false
		}
		b = b[:min(int64(len(b)), n)]
		crc = crc32.Update(crc, castagnoli, b)
		off += int64(len(b))
		n -= int64(len(b))
	}
	return crc == want
}
