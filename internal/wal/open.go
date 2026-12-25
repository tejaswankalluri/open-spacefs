package wal

import (
	"bufio"
	"bytes"
	"cmp"
	"crypto/rand"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
)

// Open opens the log in dir, creating it if needed, and recovers its live
// records; read them with Replay or Live. Every recovered record is durable by
// the time Open returns.
//
// Damage that is not a torn tail is returned as a *CorruptError, with the log
// files left as they were. Files written by a newer build give ErrUnsupported.
// Open reads every segment in full.
func Open(dir string, o Options) (*Log, error) {
	if o.SegmentSize == 0 {
		o.SegmentSize = DefaultSegmentSize
	}
	if o.MaxBytes == 0 {
		o.MaxBytes = max(DefaultMaxBytes, 2*o.SegmentSize)
	}
	if o.SegmentSize < minSegmentSize || o.SegmentSize > maxSegmentSize {
		return nil, fmt.Errorf("wal: segment size %d outside [%d, %d]", o.SegmentSize, minSegmentSize, maxSegmentSize)
	}
	if o.MaxRecords == 0 {
		o.MaxRecords = DefaultMaxRecords
	}
	if o.MaxRecords < 0 {
		return nil, fmt.Errorf("wal: invalid record cap %d", o.MaxRecords)
	}
	if o.flushEvery == 0 {
		o.flushEvery = defaultFlushEvery
	}
	if o.MaxBytes < 2*o.SegmentSize {
		return nil, fmt.Errorf("wal: cap of %d bytes is below two segments of %d", o.MaxBytes, o.SegmentSize)
	}
	if o.fs == nil {
		o.fs = osFS{}
	}
	dir, err := filepath.Abs(dir)
	if err != nil {
		return nil, fmt.Errorf("wal: %w", err)
	}
	if err := checkReplacing(o.fs, dir); err != nil {
		return nil, err
	}
	if err := o.fs.MkdirAll(dir); err != nil {
		return nil, fmt.Errorf("wal: create directory: %w", err)
	}
	lock, err := o.fs.Lock(filepath.Join(dir, "lock"), true)
	if err != nil {
		return nil, err
	}
	// Again, as it may have begun just before the directory was locked.
	if err := checkReplacing(o.fs, dir); err != nil {
		lock.Close()
		return nil, err
	}
	for try := 0; ; try++ {
		l := &Log{
			dir: dir, fs: o.fs, segSize: o.SegmentSize, maxBytes: o.MaxBytes, maxRecs: o.MaxRecords, lock: lock,
			flushEvery: o.flushEvery,
			syncSem:    make(chan struct{}, 1),
			segs:       map[uint64]*segment{},
			index:      map[uint64]*record{},
		}
		err := l.recover()
		if err == nil {
			return l, nil
		}
		for _, seg := range l.segs {
			seg.relPending = nil
		}
		l.closeFiles()
		// Once read again, the tail is what is really on disk.
		if try > 0 || !errors.Is(err, errChanged) {
			lock.Close()
			return nil, err
		}
	}
}

// recover rebuilds the state from disk. Everything is checked before anything
// is changed.
func (l *Log) recover() error {
	names, err := l.fs.ReadDir(l.dir)
	if err != nil {
		return fmt.Errorf("wal: %w", err)
	}
	var walIDs, relIDs []uint64
	var garbage []string // leftovers that hold no records
	for _, name := range names {
		switch {
		case strings.HasSuffix(name, tmpSuffix):
			garbage = append(garbage, name)
		case strings.HasSuffix(name, ".wal"):
			if id, ok := parseID(name); ok {
				walIDs = append(walIDs, id)
			}
		case strings.HasSuffix(name, ".rel"):
			if id, ok := parseID(name); ok {
				relIDs = append(relIDs, id)
			}
		}
	}
	slices.Sort(walIDs)
	slices.Sort(relIDs)

	l.syncedFile, err = l.fs.OpenFile(filepath.Join(l.dir, "synced"), os.O_RDWR|os.O_CREATE)
	if err != nil {
		return fmt.Errorf("wal: %w", err)
	}
	mark, err := readUpTo(l.syncedFile, syncedSize)
	if err != nil {
		return fmt.Errorf("wal: %w", err)
	}
	markID, markLSN, markOK, err := decodeSynced(mark)
	if err != nil {
		return fmt.Errorf("%s: %w", filepath.Join(l.dir, "synced"), err)
	}

	rels := map[uint64]relFile{}
	for _, id := range relIDs {
		r, ok, err := l.readRel(id)
		if err != nil {
			return err
		}
		if ok {
			rels[id] = r
		}
	}

	if len(walIDs) == 0 {
		if markOK && markLSN > 0 {
			return l.missing(1, "synced records existed but there are no segments")
		}
		if len(relIDs) > 0 {
			return l.missing(relIDs[len(relIDs)-1], "segment is missing")
		}
		// Always a new identity: Seqs start over, even if an older log was here.
		var b [8]byte
		if _, err := rand.Read(b[:]); err != nil {
			return fmt.Errorf("wal: %w", err)
		}
		l.logID = le.Uint64(b[:]) | 1
		l.next, l.nextSegID = 1, 1
		l.removeAll(garbage)
		_ = writeFull(l.syncedFile, 0, encodeSynced(l.logID, 0))
		return nil
	}

	final := walIDs[len(walIDs)-1]
	for _, id := range walIDs {
		seg, err := l.openSegment(id)
		if err != nil {
			return err
		}
		if id == walIDs[0] {
			l.logID = seg.hdr.logID
		}
		if seg.hdr.logID != l.logID {
			return &CorruptError{seg.path, 0, "segment belongs to another log"}
		}
	}
	fin := l.segs[final]
	markOK = markOK && markID == l.logID
	for id, r := range rels {
		if r.hdr.logID != l.logID {
			delete(rels, id)
		}
	}
	if n := len(relIDs); n > 0 && relIDs[n-1] > final {
		return l.missing(relIDs[n-1], "segment is missing")
	}
	// Every absence must be explained, or records would vanish silently.
	for id := fin.hdr.low; id < final; id++ {
		if l.segs[id] != nil || rels[id].dead {
			continue
		}
		gap, ok := fin.hdr.gapAt(id)
		if ok {
			id += gap.count - 1
		} else if !fin.hdr.explains(id) {
			return l.missing(id, "segment is missing")
		}
	}
	if rels[final].dead {
		return l.missing(final+1, "segment is missing") // never deleted without a successor
	}

	// Scan. Segments already condemned are deleted unread.
	idx := newIndexer(l, rels)
	// These end up describing the final segment.
	var last uint64   // last LSN
	var tail int64    // end of the intact frames
	var suspect int64 // start of the frames not proven durable
	var suspectLSN uint64
	for _, id := range walIDs {
		seg := l.segs[id]
		if rels[id].dead || fin.hdr.explains(id) {
			continue // a power loss may have undone its deletion
		}
		next := seg.hdr.first
		suspect, suspectLSN = seg.hdr.size(), next
		end, reason, err := l.scan(seg, func(h frameHeader, off int64) {
			next = h.lsn + 1
			if markOK && h.lsn <= markLSN {
				suspect, suspectLSN = off+frameHeaderSize+int64(h.length), next
			}
			seg.records++
			idx.add(record{
				hdr: h.hdr, seq: h.seq, seg: seg,
				off: off + frameHeaderSize, len: h.length, crc: h.payloadCRC,
			})
		})
		if err != nil {
			return err
		}
		tail, last = end, next-1
		if seg.records == 0 {
			last = seg.hdr.prevLast
		}
		if id != final {
			if reason != "" {
				return &CorruptError{seg.path, end, reason}
			}
			// The successor says where this segment ended. If it is gone, its
			// .rel file does, or else the newest header.
			want := last
			if next := l.segs[id+1]; next != nil {
				want = next.hdr.prevLast
			} else if r, ok := rels[id+1]; ok {
				want = r.hdr.prevLast
			} else if gap, ok := fin.hdr.gapAt(id + 1); ok && gap.prevLast != 0 {
				want = gap.prevLast
			}
			if want != last {
				return &CorruptError{seg.path, end, "records are missing at the end"}
			}
			seg.last = last
			continue
		}
		if markOK && markLSN > last {
			return &CorruptError{seg.path, end, orDefault(reason, "synced records are missing at the end")}
		}
		if reason != "" {
			proof, err := l.laterProof(seg, end, next)
			if err != nil {
				return err
			}
			if proof {
				return &CorruptError{seg.path, end, reason + ", in a record that was synced"}
			}
		}
	}

	// All checks passed; from here on files are modified.
	//
	// The newest segment may have been created without its directory entry
	// having reached the disk. It explains why older files are gone, so it has
	// to be durable before any more .rel files are removed.
	if err := l.fs.SyncDir(l.dir); err != nil {
		return fmt.Errorf("wal: sync directory: %w", err)
	}
	l.removeAll(garbage)
	l.torn = fin.size - tail
	if l.torn > 0 {
		if err := fin.f.Truncate(tail); err != nil {
			return fmt.Errorf("wal: drop torn tail: %w", err)
		}
		fin.size = tail
	}
	// Records may be readable from the page cache but not be on disk, even after
	// a new fsync: if an earlier one failed, the kernel considers their pages
	// clean. Writing the same bytes again makes the sync below meaningful.
	if err := l.rewrite(fin, suspect, tail, suspectLSN); err != nil {
		return fmt.Errorf("wal: secure tail: %w", err)
	}
	if err := fin.f.Sync(); err != nil {
		return fmt.Errorf("wal: secure tail: %w", err)
	}
	l.newest = fin
	l.next = fin.hdr.first + lsnEpoch
	l.nextSegID = final + 1
	l.appended, l.synced, l.issued = last, last, l.next-1

	for _, id := range relIDs {
		if l.segs[id] == nil {
			l.tombs = append(l.tombs, id)
		}
	}
	for _, seg := range l.segments() {
		l.used += seg.size
		if err := l.openRel(seg, rels); err != nil {
			return err
		}
	}
	idx.finish()
	l.recs = len(l.index)
	if err := l.fs.SyncDir(l.dir); err != nil {
		return fmt.Errorf("wal: sync directory: %w", err)
	}
	_ = writeFull(l.syncedFile, 0, encodeSynced(l.logID, last))

	// Housekeeping. Marks inferred from other segments must be stored before
	// those segments go. If the disk is full, the next Release or blocked Append
	// retries.
	if l.flushAllMarks() == nil {
		_ = l.makeRoom()
	}
	return l.failed // a log that starts out failed would be of little use
}

// indexer works out, while frames are read in LSN order, which copy of which
// record is live.
type indexer struct {
	l        *Log
	own      map[uint64]ranges // by segment: copies that its marks declare dead
	released ranges            // from all segments: a release holds for all copies
	inferred map[*segment][2][]uint64
}

func newIndexer(l *Log, rels map[uint64]relFile) *indexer {
	x := &indexer{l: l, own: map[uint64]ranges{}, inferred: map[*segment][2][]uint64{}}
	for id, rel := range rels {
		x.own[id] = ranges(slices.Clone(rel.entries)).normalize()
		for _, e := range rel.entries {
			if e.kind == relReleased {
				x.released = append(x.released, e)
			}
		}
	}
	x.released = x.released.normalize()
	return x
}

func (x *indexer) add(r record) {
	if x.own[r.seg.id].contains(r.seq) {
		return
	}
	if x.released.contains(r.seq) {
		x.infer(&r, 0)
		return
	}
	// Of two copies left by an interrupted relocation, keep the later one.
	if old := x.l.index[r.seq]; old != nil {
		old.seg.live--
		old.seg.liveBytes -= old.frameSize()
		if old.seg != r.seg {
			x.infer(old, 1)
		}
	}
	x.l.index[r.seq] = &r
	r.seg.live++
	r.seg.liveBytes += r.frameSize()
}

func (x *indexer) infer(r *record, i int) {
	m := x.inferred[r.seg]
	m[i] = append(m[i], r.seq)
	x.inferred[r.seg] = m
}

// finish queues marks for what was inferred, so that it no longer depends on
// files of other segments.
func (x *indexer) finish() {
	for seg, m := range x.inferred {
		seg.mark(relReleased, m[0])
		seg.mark(relMoved, m[1])
	}
}

// ranges is a set of Seqs.
type ranges []relEntry

// normalize sorts and merges, so that contains can use binary search.
func (rs ranges) normalize() ranges {
	slices.SortFunc(rs, func(a, b relEntry) int { return cmp.Compare(a.first, b.first) })
	out := rs[:0]
	for _, r := range rs {
		if n := len(out); n > 0 && r.first <= out[n-1].first+out[n-1].count {
			out[n-1].count = max(out[n-1].count, r.first+r.count-out[n-1].first)
			continue
		}
		out = append(out, r)
	}
	return out
}

func (rs ranges) contains(seq uint64) bool {
	i, found := slices.BinarySearchFunc(rs, seq, func(r relEntry, seq uint64) int {
		return cmp.Compare(r.first, seq)
	})
	return found || i > 0 && seq-rs[i-1].first < rs[i-1].count
}

func (l *Log) openSegment(id uint64) (*segment, error) {
	seg := &segment{
		id: id, refs: 1,
		path:    filepath.Join(l.dir, segName(id)),
		relPath: filepath.Join(l.dir, relName(id)),
	}
	var err error
	if seg.f, err = l.fs.OpenFile(seg.path, os.O_RDWR); err != nil {
		return nil, fmt.Errorf("wal: %w", err)
	}
	l.segs[id] = seg
	if seg.size, err = seg.f.Size(); err != nil {
		return nil, fmt.Errorf("wal: %w", err)
	}
	b, err := readUpTo(seg.f, segHeaderSize)
	if err == nil && len(b) == segHeaderSize {
		b, err = readUpTo(seg.f, min(segHeaderLen(b), seg.size))
	}
	if err != nil {
		return nil, fmt.Errorf("wal: %w", err)
	}
	// Segments appear under their name only once their header is durable, so
	// even in the newest one a bad header is damage.
	hdr, ok, err := decodeSegHeader(b, segMagic)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", seg.path, err)
	}
	if !ok || hdr.id != id || !hdr.valid() {
		return nil, &CorruptError{seg.path, 0, "invalid segment header"}
	}
	seg.hdr = hdr
	return seg, nil
}

func (l *Log) readRel(id uint64) (r relFile, ok bool, err error) {
	f, err := l.fs.OpenFile(filepath.Join(l.dir, relName(id)), os.O_RDONLY)
	if err != nil {
		return r, false, fmt.Errorf("wal: %w", err)
	}
	defer f.Close()
	size, err := f.Size()
	if err != nil {
		return r, false, fmt.Errorf("wal: %w", err)
	}
	b, err := readUpTo(f, size)
	if err != nil {
		return r, false, fmt.Errorf("wal: %w", err)
	}
	r, ok, err = decodeRelFile(b, id)
	if err != nil {
		return r, false, fmt.Errorf("%s: %w", filepath.Join(l.dir, relName(id)), err)
	}
	return r, ok, nil
}

// readUpTo returns the first n bytes, or fewer if the file is shorter.
func readUpTo(f file, n int64) ([]byte, error) {
	b := make([]byte, n)
	got, err := f.ReadAt(b, 0)
	if err != nil && err != io.EOF {
		return nil, err
	}
	return b[:got], nil
}

// openRel opens a segment's release marks for writing. An unusable file is
// replaced by an empty one, which at worst replays released records.
func (l *Log) openRel(seg *segment, rels map[uint64]relFile) (err error) {
	if r, ok := rels[seg.id]; ok {
		seg.relOff = r.end
		seg.rel, err = l.fs.OpenFile(seg.relPath, os.O_RDWR)
	} else {
		seg.relOff = relFirstMark
		if seg.rel, err = l.prepareFile(seg.relPath, relInitial(seg.hdr)); err == nil {
			err = l.fs.Rename(seg.relPath+tmpSuffix, seg.relPath)
		}
	}
	if err != nil {
		return fmt.Errorf("wal: release marks: %w", err)
	}
	return nil
}

// scan calls fn for each intact frame. It stops at the first bad one and
// returns its offset and what is wrong with it; reason is empty if the segment
// is intact to its end. Failing to read is an error, never "bad data".
func (l *Log) scan(seg *segment, fn func(h frameHeader, off int64)) (end int64, reason string, err error) {
	off := seg.hdr.size()
	br := bufio.NewReaderSize(io.NewSectionReader(seg.f, off, seg.size-off), int(min(256<<10, seg.size)))
	hdr := make([]byte, frameHeaderSize)
	buf := make([]byte, min(64<<10, seg.size))
	want := seg.hdr.first
	for off < seg.size {
		left := seg.size - off
		if left < frameHeaderSize {
			return off, "incomplete record header", nil
		}
		if _, err := io.ReadFull(br, hdr); err != nil {
			return off, "", fmt.Errorf("wal: read %s: %w", seg.path, err)
		}
		h, ok := decodeFrameHeader(hdr)
		switch {
		case !ok:
			return off, "invalid record header", nil
		case h.logID != l.logID || h.lsn != want || h.seq == 0 || h.seq > h.lsn:
			return off, "record out of sequence", nil
		case h.reserved:
			return off, "", fmt.Errorf("%s: record at offset %d: %w", seg.path, off, errVersion)
		case int64(h.length) > left-frameHeaderSize:
			return off, "incomplete record payload", nil
		}
		crc := uint32(0)
		for n := int64(h.length); n > 0; {
			b := buf[:min(n, int64(len(buf)))]
			if _, err := io.ReadFull(br, b); err != nil {
				return off, "", fmt.Errorf("wal: read %s: %w", seg.path, err)
			}
			crc = crc32.Update(crc, castagnoli, b)
			n -= int64(len(b))
		}
		if crc != h.payloadCRC {
			return off, "payload checksum mismatch", nil
		}
		fn(h, off)
		off += frameHeaderSize + int64(h.length)
		want++
	}
	return off, "", nil
}

// laterProof looks beyond a bad frame for one stating that LSN bad had been
// synced, which makes the bad frame damage rather than a torn write. File data
// that happens to contain a copy of this log cannot mislead it: a copy made
// before LSN bad was written cannot mention it as synced.
func (l *Log) laterProof(seg *segment, off int64, bad uint64) (bool, error) {
	buf := make([]byte, min(1<<20, seg.size))
	for off+frameHeaderSize <= seg.size {
		b := buf[:min(int64(len(buf)), seg.size-off)]
		if _, err := seg.f.ReadAt(b, off); err != nil && err != io.EOF {
			return false, fmt.Errorf("wal: read %s: %w", seg.path, err)
		}
		for i := 0; ; i++ {
			j := bytes.Index(b[i:], []byte(frameMagic))
			if j < 0 {
				break
			}
			i += j
			h, ok := decodeFrameHeader(b[i:])
			if ok && h.logID == l.logID && h.lsn > bad && h.synced >= bad {
				return true, nil
			}
		}
		off += int64(len(b)) - (frameHeaderSize - 1)
	}
	return false, nil
}

var errChanged = errors.New("contents changed during recovery")

// rewrite writes the frames in [from, to), the first of which has the given
// LSN, back in place. It checks the very bytes it writes: a page that is clean
// but was never stored can be evicted at any time, and reading it again then
// gives what is on disk instead of what scan saw.
func (l *Log) rewrite(seg *segment, from, to int64, lsn uint64) error {
	buf := make([]byte, max(0, min(1<<20, to-from)))
next:
	for from < to {
		b := buf[:min(int64(len(buf)), to-from)]
		if n, err := seg.f.ReadAt(b, from); n < len(b) {
			return errors.Join(err, errChanged)
		}
		done := 0
		for done < len(b) {
			h, ok := decodeFrameHeader(b[done:])
			if !ok && len(b)-done < frameHeaderSize {
				break // continues in the next round
			}
			end := int64(done) + frameHeaderSize + int64(h.length)
			if !ok || h.logID != l.logID || h.lsn != lsn || from+end > to {
				return errChanged
			}
			if end > int64(len(b)) {
				if done == 0 { // larger than the buffer
					buf = make([]byte, end)
					continue next
				}
				break
			}
			if crc32.Checksum(b[done+frameHeaderSize:end], castagnoli) != h.payloadCRC {
				return errChanged
			}
			done = int(end)
			lsn++
		}
		if done == 0 {
			return errChanged
		}
		if err := writeFull(seg.f, from, b[:done]); err != nil {
			return err
		}
		from += int64(done)
	}
	return nil
}

func (l *Log) missing(id uint64, reason string) error {
	return &CorruptError{filepath.Join(l.dir, segName(id)), 0, reason}
}

// removeAll deletes files known to hold no records. Failure costs only space.
func (l *Log) removeAll(names []string) {
	for _, name := range names {
		_ = l.fs.Remove(filepath.Join(l.dir, name))
	}
}

func parseID(name string) (uint64, bool) {
	hex, _, _ := strings.Cut(name, ".")
	id, err := strconv.ParseUint(hex, 16, 64)
	return id, err == nil && id > 0 && len(hex) == 16
}

func orDefault(s, def string) string {
	if s == "" {
		return def
	}
	return s
}
