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
	"strings"
)

// How true frames are told from data that looks like one. The log ID excludes
// other logs, but a user may well store a copy of this very directory, and its
// frames are then found inside the payload of a damaged record. Such a copy was
// made before the record around it was written, so its LSN is lower than that of
// the record, and lower than anything in later segments. Hence:
//
//   - After an intact frame its payload is skipped, never searched.
//   - After damage, only frames with a higher LSN than all before are accepted.
//   - The first LSN of the segment is a lower bound. Its header has it, and so
//     has its .rel file. The end of the segment before is as good. If all of
//     them are gone, an old frame could pass, so what is found is doubtful.
//   - A frame needs 80 bytes, which limits how far the LSN can have advanced.
//
// What can still pass is a copy of a frame that itself was lost, in the same
// damaged region. That is the lost record, byte for byte.

// openEnd stands for an unknown highest LSN. It leaves room for sums.
const openEnd = math.MaxInt64

// Sizes and counts in a damaged log cannot be trusted, so memory has fixed
// limits that do not depend on them.
const (
	salvageMaxHeader = 16 << 20 // of a segment header: 700,000 gaps
	salvageMaxList   = 100_000  // of each list in the report
)

// salvageMaxItems limits runs, copies, marks and losses together, which take 24
// to about 100 bytes each. Variable for tests.
var salvageMaxItems = 16 << 20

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
	moved     bool // some of it is relocated
	own       ranges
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
func (s *Salvage) track() error {
	if s.items++; s.items > salvageMaxItems {
		return fmt.Errorf("wal: %s: more than %d fragments, relocated records and release marks", s.dir, salvageMaxItems)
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

// load reads everything but the frames.
func (s *Salvage) load() error {
	names, err := s.fs.ReadDir(s.dir)
	if err != nil {
		return fmt.Errorf("wal: %w", err)
	}
	segs := map[uint64]*salvageSeg{}
	hint := false
	for _, name := range names {
		isWal, isRel := strings.HasSuffix(name, ".wal"), strings.HasSuffix(name, ".rel")
		hint = hint || name == "synced"
		id, ok := parseID(name)
		if !ok || !isWal && !isRel {
			continue
		}
		seg := segs[id]
		if seg == nil {
			seg = &salvageSeg{id: id, path: filepath.Join(s.dir, segName(id)), relPath: filepath.Join(s.dir, relName(id))}
			segs[id] = seg
			s.segs = append(s.segs, seg)
		}
		seg.hasWal = seg.hasWal || isWal
		seg.hasRel = seg.hasRel || isRel
	}
	if len(segs) == 0 && !hint {
		return fmt.Errorf("wal: no log in %s: %w", s.dir, fs.ErrNotExist)
	}
	slices.SortFunc(s.segs, func(a, b *salvageSeg) int { return cmp.Compare(a.id, b.id) })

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
	for _, seg := range s.segs {
		if seg.hasRel {
			if err := s.loadRel(seg); err != nil {
				return err
			}
			if seg.relHdrOK {
				vote(seg.relHdr.logID)
			}
		}
		if seg.hasWal {
			if err := s.loadHeader(seg); err != nil {
				return err
			}
			if seg.hdrOK {
				vote(seg.hdr.logID)
			}
		}
	}
	if len(votes) == 0 {
		for _, seg := range s.segs {
			if seg.hasWal && !seg.skip {
				id, err := s.firstFrameID(seg)
				if err != nil {
					return err
				}
				if id != 0 {
					vote(id)
				}
			}
		}
	}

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
			seg.relHdrOK, seg.marksOK, seg.dead, seg.moved, seg.own = false, false, false, false, nil
			seg.relDamage = []Damage{{seg.relPath, 0, segHeaderSize, "belongs to another log"}}
		}
		for _, e := range seg.own {
			if e.kind == relReleased {
				s.released = append(s.released, e)
			}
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
	if !ok {
		s.damage(path, 0, f.size, "invalid contents")
	}
	return id, lsn, nil
}

func (s *Salvage) loadHeader(seg *salvageSeg) error {
	f, err := s.open(seg.path, 64<<10)
	if err != nil {
		s.damage(seg.path, 0, 0, err.Error())
		seg.skip = true
		return nil
	}
	defer f.f.Close()
	b := f.head(segHeaderSize)
	if len(b) == segHeaderSize {
		b = f.head(segHeaderLen(b))
	}
	hdr, ok, err := decodeSegHeader(b, segMagic)
	if err != nil {
		return fmt.Errorf("%s: %w", seg.path, err)
	}
	seg.hdr, seg.hdrOK = hdr, ok && hdr.id == seg.id && hdr.valid()
	return nil
}

// loadRel reads release marks. Each has its own checksum and segment ID, so they
// are good even if the file's header is not.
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
	b := f.head(segHeaderSize)
	if len(b) == segHeaderSize {
		b = f.head(segHeaderLen(b))
	}
	hdr, ok, err := decodeSegHeader(b, relMagic)
	if ok && len(hdr.absent) > 0 {
		err = errVersion // a newer build put something here
	}
	if err != nil {
		return fmt.Errorf("%s: %w", seg.relPath, err)
	}
	seg.relHdr, seg.relHdrOK = hdr, ok && hdr.id == seg.id && hdr.valid()
	if !seg.relHdrOK {
		bad(0, min(segHeaderSize, f.size), "invalid header")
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
		case !ok || (off == segHeaderSize) != (e.kind == relDead) && e.kind <= relDead:
			bad(off, off+relSlotSize, "damaged release mark")
			err = s.track()
		case off == segHeaderSize && e.kind == relDead:
			seg.dead = true
		case e.kind == relReleased || e.kind == relMoved:
			seg.own = append(seg.own, e)
			seg.moved = seg.moved || e.kind == relMoved
			err = s.track()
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
	for _, r := range f.unreadable {
		bad(int64(r.first), int64(r.first+r.count), "cannot be read: "+f.err.Error())
	}
	seg.marksOK = len(seg.relDamage) == 0
	return nil
}

// firstFrameID is the last resort for a log without any intact file header.
func (s *Salvage) firstFrameID(seg *salvageSeg) (uint64, error) {
	f, err := s.open(seg.path, 1<<20)
	if err != nil {
		return 0, nil // already reported
	}
	defer f.f.Close()
	_, h, _ := f.search(segHeaderSize, func(int64, frameHeader) bool { return true })
	return h.logID, nil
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
				lose(known+1, limits[i+1])
			}
		}
		if seg.lost && !seg.marksOK {
			s.setUnsure(seg.id)
		}
	}
	// The newest segment is never deleted, and records are relocated only to
	// newer segments.
	if n := len(s.segs); n > 0 && (s.segs[n-1].dead || s.segs[n-1].moved) {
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
// newer segments, and clean that nothing between low and this one was lost. It returns the highest LSN seen.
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
	plausible := func(pos int64, h frameHeader) bool {
		if h.logID != s.id || h.seq == 0 || h.seq > h.lsn || h.lsn <= last || h.lsn > limit || h.length > maxSegmentSize {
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
	tail := true // the damage at the end may contain more frames
	for off < f.size {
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
		if pos == segHeaderSize {
			doubtful = false // nothing comes before it that could contain it
		}
		// As many frames as there is room for can have been lost before it.
		first := last + 1
		if room := uint64(pos-segHeaderSize) / frameHeaderSize; h.lsn > room {
			first = max(first, h.lsn-room)
		}
		miss(first, h.lsn-1)
		last = h.lsn
		unknownFirst = false
		if !doubtful {
			s.synced = max(s.synced, h.synced)
		}

		stop := pos + frameHeaderSize + int64(h.length)
		proven := exact && pos == anchor && h.lsn == next
		if stop <= f.size && f.intact(pos+frameHeaderSize, int64(h.length), h.payloadCRC) {
			if badFrom >= 0 {
				s.damage(seg.path, badFrom, pos-badFrom, reason)
				badFrom = -1
			}
			if s.found(seg, pos, stop, h, doubtful) {
				s.items-- // nothing new to remember
			}
			off = stop
			if proven {
				anchor, next = stop, next+1
			}
			continue
		}
		s.copies = append(s.copies, salvageCopy{h.seq, h.lsn, seg, pos, true, doubtful})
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
			lose(last+1, limit)
		}
	case badFrom >= 0 && tail:
		miss(last+1, min(limit, last+uint64(max(0, f.size-badFrom)+frameHeaderSize-1)/frameHeaderSize))
	}
	seg.lost = seg.lost || badFrom >= 0 && !endKnown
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
			if len(r.Damaged) < salvageMaxList {
				r.Damaged = append(r.Damaged, rec)
			} else {
				r.Truncated = true
			}
			// Records are synced before they are relocated.
			if rec.State != StateReleased && rec.Seq <= s.synced {
				r.SyncedLoss = true
			}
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
	var known ranges // Seqs and LSNs of what was found
	for _, c := range s.copies {
		known = append(known, relEntry{first: c.seq, count: 1}, relEntry{first: c.lsn, count: 1})
	}
	for _, seg := range s.segs {
		for _, run := range seg.runs {
			known = append(known, relEntry{first: run.lsn, count: run.n})
		}
	}
	for _, m := range s.lost.subtract(s.released).subtract(known.normalize()) {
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

// walk calls fn for every record in Seq order. Frames that were never relocated
// already are in that order on disk; the others are merged in from memory.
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
				off := run.off
				for i := range run.n {
					h, ok := decodeFrameHeader(f.peek(off))
					if !ok || h.lsn != run.lsn+i {
						return &CorruptError{seg.path, off, "contents changed since they were first read"}
					}
					if h.seq == h.lsn {
						for len(rest) > 0 && rest[0].seq < h.seq {
							if err := s.emit(take(), nil, fn); err != nil {
								return err
							}
						}
						group = append(group[:0], salvageCopy{h.seq, h.lsn, seg, off, false, run.doubtful})
						if len(rest) > 0 && rest[0].seq == h.seq {
							group = append(group, take()...)
						}
						if err := s.emit(group, &h, fn); err != nil {
							return err
						}
					}
					off += frameHeaderSize + int64(h.length)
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

// emit reports the record of which g are all known copies, oldest first. H is
// the header of the first one, if at hand.
func (s *Salvage) emit(g []salvageCopy, h *frameHeader, fn func(SalvagedRecord, bool) error) error {
	best := 0 // the newest intact copy, or else the newest
	doubtful := true
	for i, c := range g {
		if !c.bad || g[best].bad {
			best = i
		}
		doubtful = doubtful && c.doubtful
	}
	c := g[best]
	if h == nil || best > 0 {
		f, err := s.file(c.seg)
		if err != nil {
			return err
		}
		fh, ok := decodeFrameHeader(f.peek(c.off))
		if !ok || fh.lsn != c.lsn {
			return &CorruptError{c.seg.path, c.off, "contents changed since they were first read"}
		}
		h = &fh
	}
	r := SalvagedRecord{
		Record:   Record{h.hdr, Location{Seq: h.seq, Segment: c.seg.id, Offset: c.off + frameHeaderSize, Length: int64(h.length)}},
		Doubtful: doubtful,
		crc:      h.payloadCRC,
	}
	r.State, r.Why = s.state(g)
	return fn(r, !c.bad)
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
	return &salvageFile{f: f, path: path, size: size, buf: make([]byte, min(int64(buf), size))}, nil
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
