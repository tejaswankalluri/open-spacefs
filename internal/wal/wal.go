package wal

import (
	"context"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"path/filepath"
	"sync"
)

const (
	DefaultSegmentSize = 64 << 20
	DefaultMaxBytes    = 8 << 30

	minSegmentSize = 512
	maxSegmentSize = 1 << 30
)

var (
	// ErrLocked: another process (or another Log here) has the directory open.
	ErrLocked = errors.New("wal: directory is in use")
	// ErrClosed: the log was closed.
	ErrClosed = errors.New("wal: closed")
	// ErrSyncFailed: a disk sync failed, so the log can no longer promise
	// durability. Permanent until the log is reopened.
	ErrSyncFailed = errors.New("wal: disk sync failed")
	// ErrCorrupt is matched by every *CorruptError.
	ErrCorrupt = errors.New("wal: corrupt")
	// ErrReleased: the record is no longer live, so its data must be read from
	// wherever it was committed.
	ErrReleased = errors.New("wal: record released")
	// ErrTooLarge: the payload does not fit in one segment.
	ErrTooLarge = errors.New("wal: record too large")
)

// CorruptError locates damage that is not an ordinary torn tail.
type CorruptError struct {
	Path   string
	Offset int64
	Reason string
}

func (e *CorruptError) Error() string {
	return fmt.Sprintf("wal: corrupt: %s at offset %d: %s", e.Path, e.Offset, e.Reason)
}

func (e *CorruptError) Is(target error) bool { return target == ErrCorrupt }

// Options configures Open. The zero value uses the defaults.
type Options struct {
	SegmentSize int64
	// MaxBytes caps the segment files; Append blocks when it is reached. It must
	// be at least two segments. Compact may exceed it by about one segment and
	// Relocate by two, since they need room to free room. Release marks (at most 32 bytes per
	// record) are not counted.
	MaxBytes int64

	fs fsys
}

// Header is the typed part of a record. The log stores it without interpreting it.
type Header struct {
	Type   uint16
	File   [16]byte
	Offset int64 // position in the file, for data records
}

// Location says where a payload is stored. It stays usable after the record is
// relocated, because lookups go by Seq; Segment and Offset are then outdated.
type Location struct {
	Seq     uint64
	Segment uint64
	Offset  int64 // of the payload, within the segment file
	Length  int64
}

// Record describes one live record. Both embedded structs have an Offset, so
// callers name the one they mean: r.Header.Offset or r.Location.Offset.
type Record struct {
	Header
	Location
}

type segment struct {
	id      uint64
	path    string
	relPath string
	f       file
	hdr     segHeader

	// Guarded by Log.mu. size only changes while Log.wmu is also held.
	size      int64
	records   int
	live      int
	liveBytes int64 // frames of live records
	hold      int   // relocation in progress: do not delete
	refs      int   // open handles on f; the segment list holds one

	// Guarded by Log.relMu.
	rel        file
	relOff     int64
	relPending []relEntry
	relFailed  bool
}

type record struct {
	hdr Header
	seq uint64
	lsn uint64
	seg *segment
	off int64 // payload offset
	len int64
	crc uint32
}

func (r *record) location() Location {
	return Location{Seq: r.seq, Segment: r.seg.id, Offset: r.off, Length: r.len}
}

func (r *record) frameSize() int64 { return frameHeaderSize + r.len }

type waiter struct {
	need    int64
	ready   chan struct{} // closed when granted or failed
	granted bool
	err     error
}

// Log is an open write-ahead log. All methods are safe for concurrent use.
//
// Lock order: compactMu, relMu, wmu, syncSem, mu. No I/O happens under mu.
type Log struct {
	dir      string
	fs       fsys
	segSize  int64
	maxBytes int64
	lock     io.Closer
	logID    uint64
	torn     int64

	compactMu sync.Mutex
	relMu     sync.Mutex // release marks and segment deletion

	wmu       sync.Mutex // frame order: LSN assignment, writes, rotation
	next      uint64     // next LSN
	nextSegID uint64
	dirtyTail bool // a failed write may have left bytes after active.size
	hdrBuf    [frameHeaderSize]byte

	syncSem    chan struct{} // held during any segment sync; see flush
	syncedFile file

	mu       sync.Mutex
	closed   bool
	failed   error
	segs     map[uint64]*segment
	active   *segment // nil until the first append after Open
	newest   *segment // never deleted: it anchors the LSN sequence
	tombs    []uint64 // deleted segments whose .rel still explains their absence
	index    map[uint64]*record
	appended uint64 // last LSN written
	issued   uint64 // no Seq above this was ever handed out; >= appended after Open
	synced   uint64 // last LSN known durable
	used     int64  // bytes of segment files, including reservations
	waiters  []*waiter
	syncs    uint64
}

func segName(id uint64) string { return fmt.Sprintf("%016x.wal", id) }
func relName(id uint64) string { return fmt.Sprintf("%016x.rel", id) }

// Append writes one record whose payload is the concatenation of the given
// parts, without copying them. The parts must not change until it returns. It
// blocks while the log is at its disk cap, until space is reclaimed or ctx is
// done. After an error the record is not in the log, and unless the error is
// ErrSyncFailed or ErrClosed the log remains usable.
func (l *Log) Append(ctx context.Context, h Header, payload ...[]byte) (Location, error) {
	if err := ctx.Err(); err != nil {
		return Location{}, err
	}
	r := &record{hdr: h}
	for _, p := range payload {
		r.len += int64(len(p))
		r.crc = crc32.Update(r.crc, castagnoli, p)
	}
	if r.frameSize() > l.segSize-segHeaderSize {
		return Location{}, fmt.Errorf("%w: %d bytes, limit %d", ErrTooLarge, r.len, l.MaxPayload())
	}
	if err := l.reserve(ctx, r.frameSize()); err != nil {
		return Location{}, err
	}
	loc, err := l.write(r, payload)
	if err != nil {
		l.unreserve(r.frameSize())
		return Location{}, err
	}
	return loc, nil
}

// MaxPayload is the largest payload Append accepts.
func (l *Log) MaxPayload() int64 { return l.segSize - segHeaderSize - frameHeaderSize }

// write appends r's frame to the active segment. A record with a Seq already set
// is a relocated copy: it counts as live but is not yet what the index points to.
func (l *Log) write(r *record, payload [][]byte) (Location, error) {
	l.wmu.Lock()
	defer l.wmu.Unlock()
	if err := l.usable(); err != nil {
		return Location{}, err
	}
	if err := l.cleanTail(); err != nil {
		return Location{}, err
	}
	if l.active == nil || l.active.size+r.frameSize() > l.segSize {
		if err := l.rotate(); err != nil {
			return Location{}, err
		}
	}
	seg := l.active
	relocated := r.seq != 0
	r.lsn, r.seg, r.off = l.next, seg, seg.size+frameHeaderSize
	if !relocated {
		r.seq = r.lsn
	}
	l.mu.Lock()
	synced := l.synced
	l.mu.Unlock()
	fh := frameHeader{
		lsn: r.lsn, seq: r.seq, synced: synced, length: uint32(r.len),
		payloadCRC: r.crc, hdr: r.hdr, logID: l.logID,
	}
	fh.encode(l.hdrBuf[:])
	bufs := make([][]byte, 0, 1+len(payload))
	bufs = append(append(bufs, l.hdrBuf[:]), payload...)
	if err := writeFull(seg.f, seg.size, bufs...); err != nil {
		l.dirtyTail = true
		// If this fails too, the next append retries it before writing.
		_ = l.cleanTail()
		return Location{}, fmt.Errorf("wal: append: %w", err)
	}
	l.next++

	l.mu.Lock()
	defer l.mu.Unlock()
	seg.size += r.frameSize()
	seg.records++
	seg.live++
	seg.liveBytes += r.frameSize()
	l.appended, l.issued = r.lsn, r.lsn
	if !relocated {
		l.index[r.seq] = r
	}
	return r.location(), nil
}

// cleanTail removes what a failed write left behind. Needs wmu.
func (l *Log) cleanTail() error {
	if !l.dirtyTail {
		return nil
	}
	if err := l.active.f.Truncate(l.active.size); err != nil {
		return fmt.Errorf("wal: remove partial record: %w", err)
	}
	l.dirtyTail = false
	return nil
}

// rotate seals the active segment and starts a new one. Needs wmu.
//
// The old segment is synced first, so a torn record can only ever be in the
// newest segment. The new one is durable, directory entries included, before
// anything is written to it, so Sync never has to think about directories.
func (l *Log) rotate() error {
	if err := l.cleanTail(); err != nil {
		return err
	}
	l.syncSem <- struct{}{}
	err := l.flush()
	<-l.syncSem
	if err != nil {
		return err
	}

	l.mu.Lock()
	h := segHeader{
		logID: l.logID, id: l.nextSegID, first: l.next, prevLast: l.appended, low: l.nextSegID,
	}
	for id := range l.segs {
		h.low = min(h.low, id)
	}
	l.mu.Unlock()

	seg := &segment{
		id: h.id, hdr: h, size: segHeaderSize, refs: 1,
		path:    filepath.Join(l.dir, segName(h.id)),
		relPath: filepath.Join(l.dir, relName(h.id)),
	}
	if seg.rel, err = l.createFile(seg.relPath, relInitial(h)); err != nil {
		return fmt.Errorf("wal: new segment: %w", err)
	}
	seg.relOff = segHeaderSize + relSlotSize
	if seg.f, err = l.createFile(seg.path, h.encode(segMagic)); err != nil {
		seg.rel.Close()
		_ = l.fs.Remove(seg.relPath) // if it stays, the retry replaces it
		return fmt.Errorf("wal: new segment: %w", err)
	}
	if err := l.fs.SyncDir(l.dir); err != nil {
		seg.rel.Close()
		seg.f.Close()
		return l.fail(err)
	}
	l.nextSegID++

	l.mu.Lock()
	l.segs[seg.id] = seg
	l.active, l.newest = seg, seg
	l.used += segHeaderSize
	var prune []uint64
	keep := l.tombs[:0]
	for _, id := range l.tombs {
		if id < h.low {
			prune = append(prune, id)
		} else {
			keep = append(keep, id)
		}
	}
	l.tombs = keep
	l.mu.Unlock()
	// The new header's low bound now explains these absences. Leftovers are
	// removed by the next Open.
	for _, id := range prune {
		_ = l.fs.Remove(filepath.Join(l.dir, relName(id)))
	}
	return nil
}

func relInitial(h segHeader) []byte {
	b := make([]byte, relInitialSize)
	copy(b, h.encode(relMagic))
	return b
}

// createFile makes a file appear under path with durable contents. The caller
// syncs the directory.
func (l *Log) createFile(path string, content []byte) (file, error) {
	tmp := path + ".tmp"
	f, err := l.fs.OpenFile(tmp, os.O_RDWR|os.O_CREATE|os.O_TRUNC)
	if err != nil {
		return nil, err
	}
	err = writeFull(f, 0, content)
	if err == nil {
		err = f.Sync()
	}
	if err == nil {
		err = l.fs.Rename(tmp, path)
	}
	if err != nil {
		f.Close()
		_ = l.fs.Remove(tmp)
		return nil, err
	}
	return f, nil
}

// Sync returns once every record appended before the call is durable.
// Cancelling ctx abandons the wait, not a disk sync that is already running.
func (l *Log) Sync(ctx context.Context) error {
	l.mu.Lock()
	target, closed := l.appended, l.closed
	l.mu.Unlock()
	if closed {
		return ErrClosed
	}
	if done, err := l.syncedTo(target); done || err != nil {
		return err
	}
	select {
	case l.syncSem <- struct{}{}:
	case <-ctx.Done():
		return ctx.Err()
	}
	defer func() { <-l.syncSem }()
	// Whoever held the semaphore before us may have covered our records. That
	// is the group commit: one flush serves everyone who queued behind it.
	if done, err := l.syncedTo(target); done || err != nil {
		return err
	}
	return l.flush()
}

func (l *Log) syncedTo(lsn uint64) (bool, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.failed != nil {
		return false, l.failed
	}
	if l.synced >= lsn {
		return true, nil
	}
	if l.closed {
		return false, ErrClosed
	}
	return false, nil
}

// flush syncs the active segment. Needs syncSem: the kernel reports a writeback
// error to only one of several concurrent fsyncs on a file, so two overlapping
// syncs could disagree about whether the data is safe.
func (l *Log) flush() error {
	l.mu.Lock()
	if l.failed != nil {
		defer l.mu.Unlock()
		return l.failed
	}
	seg, lsn := l.active, l.appended
	if l.synced >= lsn {
		l.mu.Unlock()
		return nil
	}
	seg.refs++
	l.mu.Unlock()

	err := seg.f.Sync()
	l.unref(seg)
	if err != nil {
		return l.fail(err)
	}
	l.mu.Lock()
	l.synced = lsn
	l.syncs++
	l.mu.Unlock()
	// Only a hint for the next Open, so a failure here is harmless.
	_ = writeFull(l.syncedFile, 0, encodeSynced(l.logID, lsn))
	return nil
}

// fail puts the log in its permanent failed state and returns that error.
func (l *Log) fail(cause error) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.failed == nil {
		l.failed = fmt.Errorf("%w: %w", ErrSyncFailed, cause)
		l.failWaiters(l.failed)
	}
	return l.failed
}

func (l *Log) usable() error {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.closed {
		return ErrClosed
	}
	return l.failed
}

func (l *Log) unref(seg *segment) {
	l.mu.Lock()
	seg.refs--
	last := seg.refs == 0
	l.mu.Unlock()
	if last {
		seg.f.Close()
	}
}

// reserve takes n bytes of the disk cap, first come first served.
func (l *Log) reserve(ctx context.Context, n int64) error {
	l.mu.Lock()
	if l.closed || l.failed != nil {
		defer l.mu.Unlock()
		if l.closed {
			return ErrClosed
		}
		return l.failed
	}
	if len(l.waiters) == 0 && l.used+n <= l.maxBytes {
		l.used += n
		l.mu.Unlock()
		return nil
	}
	w := &waiter{need: n, ready: make(chan struct{})}
	l.waiters = append(l.waiters, w)
	l.mu.Unlock()

	// Everything may already be released, with nobody left to trigger reclaim.
	l.relMu.Lock()
	err := l.makeRoom()
	l.relMu.Unlock()
	if err == nil {
		select {
		case <-w.ready:
		case <-ctx.Done():
			err = ctx.Err()
		}
	}

	l.mu.Lock()
	defer l.mu.Unlock()
	if w.granted {
		return nil
	}
	if w.err != nil {
		return w.err
	}
	for i, o := range l.waiters {
		if o == w {
			l.waiters = append(l.waiters[:i], l.waiters[i+1:]...)
			break
		}
	}
	l.grant() // a smaller request behind us may fit now
	return err
}

func (l *Log) unreserve(n int64) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.used -= n
	l.grant()
}

// grant admits waiting appends in order. Needs mu.
func (l *Log) grant() {
	for len(l.waiters) > 0 {
		w := l.waiters[0]
		if l.used+w.need > l.maxBytes {
			return
		}
		l.used += w.need
		l.waiters = l.waiters[1:]
		w.granted = true
		close(w.ready)
	}
}

// failWaiters ends every wait with err. Needs mu.
func (l *Log) failWaiters(err error) {
	for _, w := range l.waiters {
		w.err = err
		close(w.ready)
	}
	l.waiters = nil
}

// Stats is a snapshot of the log's state.
type Stats struct {
	Segments    int
	UsedBytes   int64 // segment files, counted against MaxBytes
	MaxBytes    int64
	LiveBytes   int64 // the part of UsedBytes still needed
	LiveRecords int
	Blocked     int    // appends waiting for space
	Syncs       uint64 // disk syncs done for Sync and rotation
	TornBytes   int64  // unsynced, incomplete tail dropped by Open
}

func (l *Log) Stats() Stats {
	l.mu.Lock()
	defer l.mu.Unlock()
	s := Stats{
		Segments: len(l.segs), UsedBytes: l.used, MaxBytes: l.maxBytes,
		LiveRecords: len(l.index), Blocked: len(l.waiters), Syncs: l.syncs, TornBytes: l.torn,
	}
	for _, seg := range l.segs {
		s.LiveBytes += seg.liveBytes
	}
	return s
}

// Close syncs the log and releases the directory. Its error, if any, is that of
// the final sync. Unreleased records are replayed by the next Open.
func (l *Log) Close() error {
	l.mu.Lock()
	if l.closed {
		l.mu.Unlock()
		return ErrClosed
	}
	l.closed = true
	l.failWaiters(ErrClosed)
	l.mu.Unlock()

	// Wait for running operations; new ones see closed.
	l.compactMu.Lock()
	defer l.compactMu.Unlock()
	l.relMu.Lock()
	defer l.relMu.Unlock()
	l.wmu.Lock()
	defer l.wmu.Unlock()
	l.syncSem <- struct{}{}
	defer func() { <-l.syncSem }()

	err := l.flush()
	return errors.Join(err, l.closeFiles())
}

func (l *Log) closeFiles() error {
	segs := l.segments()
	l.mu.Lock()
	l.segs = nil
	l.mu.Unlock()
	for _, seg := range segs {
		if seg.rel != nil {
			_ = l.flushMarks(seg)
			_ = seg.rel.Sync() // losing marks is allowed; this just makes it rare
			seg.rel.Close()
		}
		if seg.f != nil {
			l.unref(seg)
		}
	}
	if l.syncedFile != nil {
		l.syncedFile.Close()
	}
	return l.lock.Close()
}
