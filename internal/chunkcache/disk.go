package chunkcache

import (
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"
)

const (
	blockSize = 4096
	// diskReserve is set aside from the budget for the directory and lock file.
	diskReserve = 64 << 10
	// segmentOverhead is charged per file for filesystem metadata.
	segmentOverhead = blockSize

	defaultSegment = 64 << 20
	// maxSurvivors bounds how much one eviction may copy, and so how long an
	// insert can be held up by it.
	maxSurvivors = 64 << 20

	writeBuffer = 1 << 20   // records are gathered into writes of about this size
	directWrite = 256 << 10 // payloads this large skip the buffer

	minBackoff = time.Second
	maxBackoff = time.Minute
)

var (
	errNoRoom = errors.New("chunkcache: no room in disk budget")
	errMoved  = errors.New("chunkcache: chunk moved or dropped")
)

// diskTier is a log-structured store: records are appended to segment files and
// space is reclaimed by deleting whole segments, oldest first. There is one log
// per S3-FIFO queue. Chunks worth keeping are copied to the main log before
// their segment is deleted.
//
// Lock order: wmu, then segment.mu, then an index shard. Readers take only the
// last two and never wait for a writer, except for the moment a segment closes.
type diskTier struct {
	dir     string
	fs      fileSystem
	lock    io.Closer
	segSize int64
	limit   int64 // most bytes that may ever be charged
	maxCopy int64 // see maxSurvivors; tests lower it

	idx  *index
	segs atomic.Pointer[map[uint32]*segment] // copy-on-write; written under wmu

	wmu     sync.Mutex
	closed  bool
	nextID  uint32
	active  [numKinds]*segment
	sealed  [numKinds][]*segment // oldest first
	charged int64
	zombies []zombie // files that could not be deleted, still charged
	unread  []zombie // files that could not be read at startup, still charged
	ghost   ghost
	failed  time.Duration // current backoff; 0 when healthy

	firstBackoff time.Duration
	retryAt      atomic.Int64 // unix nanos before which writes are skipped; 0 if healthy
	usedBytes    atomic.Int64 // mirrors charged for Stats

	verifyMu [64]sync.Mutex // one first-read check per chunk at a time

	evictions, corrupt, ioErrors, rewritten atomic.Int64
}

type zombie struct {
	path   string
	charge int64
}

// segmentSizeFor picks the segment size for a budget. Bigger segments mean fewer
// open files, smaller ones finer eviction. Small budgets still get segments that
// can hold a chunk of maximum size where possible.
func segmentSizeFor(limit int64) int64 {
	n := min(defaultSegment, limit/32)
	n = max(n, min(limit/8, 2*MaxChunkSize))
	n = max(n, min(limit/512, maxSegment))
	return n / blockSize * blockSize
}

func openDisk(dir string, budget, segSize int64, fs fileSystem, backoff time.Duration) (*diskTier, error) {
	d := &diskTier{
		dir: dir, fs: fs, limit: budget - diskReserve, segSize: segSize, idx: newIndex(), maxCopy: maxSurvivors,
		nextID: 1, firstBackoff: backoff,
	}
	if d.segSize == 0 {
		d.segSize = segmentSizeFor(d.limit)
	}
	d.ghost = newGhost(d.limit)
	d.segs.Store(&map[uint32]*segment{})

	if err := os.MkdirAll(dir, 0o700); err != nil {
		return nil, fmt.Errorf("chunkcache: create dir: %w", err)
	}
	lock, err := lockDir(filepath.Join(dir, "LOCK"))
	if err != nil {
		return nil, err
	}
	d.lock = lock
	if err := d.load(); err != nil {
		d.close()
		return nil, err
	}
	return d, nil
}

// segCost is what an open segment is charged: its full size, up front.
func (d *diskTier) segCost() int64 { return d.segSize + segmentOverhead }

func sealedCost(size int64) int64 {
	return (size+blockSize-1)/blockSize*blockSize + segmentOverhead
}

func (d *diskTier) charge(n int64) {
	d.charged += n
	d.usedBytes.Store(d.charged)
}

// ---- startup ----

type loaded struct {
	seg    *segment
	recs   []record
	size   int64
	footer bool
	err    error
}

func (d *diskTier) load() error {
	names, err := os.ReadDir(d.dir)
	if err != nil {
		return fmt.Errorf("chunkcache: read dir: %w", err)
	}
	var found []*loaded
	for _, de := range names {
		if !de.Type().IsRegular() {
			continue
		}
		hex := strings.TrimSuffix(strings.TrimPrefix(de.Name(), segPrefix), segSuffix)
		id, err := strconv.ParseUint(hex, 16, 32)
		if err != nil || segPath(d.dir, uint32(id)) != filepath.Join(d.dir, de.Name()) {
			continue
		}
		d.nextID = max(d.nextID, uint32(id)+1)
		found = append(found, &loaded{
			seg: &segment{id: uint32(id), path: filepath.Join(d.dir, de.Name())},
		})
	}
	slices.SortFunc(found, func(a, b *loaded) int { return int(int64(a.seg.id) - int64(b.seg.id)) })

	var wg sync.WaitGroup
	slots := make(chan struct{}, 4)
	for _, l := range found {
		wg.Add(1)
		slots <- struct{}{}
		go func() {
			defer func() { <-slots; wg.Done() }()
			l.err = d.loadSegment(l)
		}()
	}
	wg.Wait()

	table := map[uint32]*segment{}
	for _, l := range found {
		if l.err == nil {
			table[l.seg.id] = l.seg
		}
	}
	d.segs.Store(&table) // from here on close() closes the files
	newest := [numKinds]*loaded{}
	recs := map[*segment]*loaded{}
	for _, l := range found {
		s, cost := l.seg, sealedCost(l.size)
		switch {
		case l.err == nil:
		case errors.Is(l.err, errBadFormat):
			d.charge(cost)
			d.unlink(s.path, cost)
			continue
		case l.size < 0, errors.Is(l.err, syscall.EMFILE), errors.Is(l.err, syscall.ENFILE):
			// Out of descriptors says nothing about the file: let the caller decide.
			return fmt.Errorf("chunkcache: load segment: %w", l.err)
		default:
			// Perhaps a passing problem. Keep the file for the next start, unless
			// evictOne needs the space.
			d.ioErrors.Add(1)
			d.charge(cost)
			d.unread = append(d.unread, zombie{s.path, cost})
			continue
		}
		if !l.footer {
			s.records = l.recs
		}
		s.charge = cost
		d.charge(cost)
		d.sealed[s.kind] = append(d.sealed[s.kind], s)
		newest[s.kind], recs[s] = l, l
	}

	// The budget may have been lowered since the last run.
	for d.charged > d.limit && d.evictOne(keepNone) {
	}
	for kind, l := range newest {
		if l != nil {
			d.resume(segKind(kind), l)
		}
	}
	// The segments for unread chunks were left short as well. They are in probation now;
	// unless they are used again, each start would leave two more.
	for _, kind := range []segKind{kindAhead, kindSaved} {
		for _, s := range slices.Backward(d.sealed[kindProbation]) {
			if d.resume(kind, recs[s]); d.active[kind] != nil {
				break
			}
		}
	}
	// Give segments left open by a crash a footer, so they are walked only once.
	for _, list := range d.sealed {
		for _, s := range list {
			if s.records != nil {
				d.writeFooter(s)
			}
		}
	}
	return nil
}

// loadSegment opens a segment and indexes its records. Only errBadFormat means
// that the file is worthless. l.size is negative if it could not be determined.
func (d *diskTier) loadSegment(l *loaded) (err error) {
	s := l.seg
	l.size = -1
	st, err := os.Stat(s.path)
	if err != nil {
		return err
	}
	l.size = st.Size()
	f, err := d.fs.Open(s.path)
	if err != nil {
		return err
	}
	defer func() {
		if err != nil {
			f.Close()
		}
	}()
	if l.size < segHeaderSize || l.size > maxSegment {
		return errBadFormat
	}
	var hdr [segHeaderSize]byte
	if err := readFull(f, hdr[:], 0); err != nil {
		return err
	}
	if s.kind, err = parseSegHeader(hdr[:], s.id); err != nil {
		return err
	}
	l.recs, s.end, err = readFooter(f, s.id, l.size)
	if l.footer = err == nil; errors.Is(err, errBadFormat) {
		l.recs, s.end, err = scanRecords(f, s.id, l.size)
	}
	if err != nil {
		return err
	}
	if len(l.recs) == 0 {
		return errBadFormat
	}
	s.f = f
	for i := range l.recs {
		r := &l.recs[i]
		// Not marked verified: the first read checks the hash.
		d.idx.insert(&r.hash, entry{location: location{s.id, r.off}, meta: r.size})
	}
	return nil
}

// resume reopens a segment for appending as one of the given kind, so that restarts do
// not leave a trail of part-filled files.
func (d *diskTier) resume(kind segKind, l *loaded) {
	s, from := l.seg, l.seg.kind
	i := slices.Index(d.sealed[from], s)
	if i < 0 { // evicted meanwhile
		return
	}
	s.records = l.recs
	if !s.fits(int(d.segSize/8), d.segSize) || d.charged-s.charge+2*d.segCost() > d.limit ||
		s.f.Truncate(s.end) != nil {
		if l.footer {
			s.records = nil
		}
		return
	}
	d.sealed[from] = slices.Delete(d.sealed[from], i, i+1)
	d.active[kind], s.kind = s, kind
	d.charge(d.segCost() - s.charge)
	s.charge = d.segCost()
}

// ---- reading ----

// read copies the chunk's bytes at off into p and reports how many. ok is false
// on a miss, which includes I/O errors, failed verification, and an entry whose
// length differs from size (size < 0 accepts any). When touch is false the read
// is not recorded for eviction.
func (d *diskTier) read(h *Hash, size int64, p []byte, off int64, touch bool) (n int, total int64, reused, ok bool) {
	if d == nil {
		return 0, 0, false, false
	}
	// Retry when eviction moves the chunk between the lookup and the read.
	for range 4 {
		var e entry
		var again bool
		if touch {
			e, again, ok = d.idx.touch(h, off, int64(len(p)), false)
			reused, touch = again, false
		} else {
			e, ok = d.idx.get(h)
		}
		if !ok || (size >= 0 && e.size() != size) {
			return 0, 0, false, false
		}
		s := (*d.segs.Load())[e.seg]
		if s == nil {
			continue
		}
		s.mu.RLock()
		if s.dead {
			s.mu.RUnlock()
			continue
		}
		want := max(min(int64(len(p)), e.size()-off), 0)
		e, err := d.verify(h, e, s)
		if err == nil {
			err = s.read(&e, p[:want], off)
		}
		s.mu.RUnlock()
		if err == errMoved {
			continue
		}
		if err != nil {
			if err == errCorrupt {
				d.corrupt.Add(1)
			} else {
				d.ioErrors.Add(1)
			}
			d.idx.remove(h, e.location)
			return 0, 0, false, false
		}
		return int(want), e.size(), reused, true
	}
	return 0, 0, false, false
}

var hashBuffers = sync.Pool{New: func() any { b := make([]byte, 128<<10); return &b }}

// verify checks a chunk's hash on its first read since startup, and records the
// block checksums that every read is checked against. Chunks written by this
// process were hashed in memory and have them already. It returns the up-to-date
// entry. The caller holds s.mu shared.
func (d *diskTier) verify(h *Hash, e entry, s *segment) (entry, error) {
	if e.verified() {
		return e, nil
	}
	mu := &d.verifyMu[int(h[2])%len(d.verifyMu)]
	mu.Lock()
	defer mu.Unlock()
	if now, ok := d.idx.get(h); !ok || now.location != e.location {
		return e, errMoved
	} else if now.verified() {
		return now, nil
	}
	buf := hashBuffers.Get().(*[]byte)
	defer hashBuffers.Put(buf)
	sha := sha256.New()
	var sums []uint32
	for off := int64(0); off < e.size(); {
		b := (*buf)[:min(int64(len(*buf)), e.size()-off)] // whole blocks
		if err := readFull(s.f, b, int64(e.off)+off); err != nil {
			return e, err
		}
		sha.Write(b)
		sums = appendSums(sums, b)
		off += int64(len(b))
	}
	if Hash(sha.Sum(nil)) != *h {
		return e, errCorrupt
	}
	e.setVerified(s.addSums(sums))
	d.idx.update(h, e.location, func(now *entry) { now.setVerified(e.sum) })
	return e, nil
}

// ---- writing ----

// put stores chunks whose hashes were already checked and reports whether all of
// them are now on disk. Failures are absorbed: the cache just stays colder.
func (d *diskTier) put(chunks []Chunk) bool { return d.putAs(kindProbation, chunks) }

func (d *diskTier) putAs(as segKind, chunks []Chunk) bool {
	if d == nil {
		return false
	}
	missing := false
	for i := range chunks {
		if _, ok := d.idx.get(&chunks[i].Hash); !ok {
			missing = true
			break
		}
	}
	if !missing {
		return true
	}
	if at := d.retryAt.Load(); at != 0 && time.Now().UnixNano() < at {
		return false
	}

	d.wmu.Lock()
	defer d.wmu.Unlock()
	if d.closed {
		return false
	}
	all := true
	for i := range chunks {
		c := &chunks[i]
		if _, ok := d.idx.get(&c.Hash); ok {
			continue
		}
		kind := as
		if kind == kindProbation && d.ghost.take(&c.Hash) {
			kind = kindMain
		}
		err := d.append(kind, pendingRecord{record: record{hash: c.Hash}}, c.Data, false)
		if errors.Is(err, errNoRoom) {
			all = false // too big for a segment, or nothing left to evict
			continue
		}
		if err != nil {
			d.writeFailed(err)
			return false
		}
	}
	for _, s := range d.active {
		if s == nil {
			continue
		}
		if err := d.flush(s); err != nil {
			d.writeFailed(err)
			return false
		}
	}
	d.failed = 0
	d.retryAt.Store(0)
	return all
}

// writeFailed pauses writes for a growing interval. On a full disk it also gives
// back one segment, so the cache shrinks while others need the space.
func (d *diskTier) writeFailed(err error) {
	d.ioErrors.Add(1)
	if errors.Is(err, syscall.ENOSPC) || errors.Is(err, syscall.EDQUOT) {
		d.evictOne(keepNone)
	}
	d.failed = min(max(2*d.failed, d.firstBackoff), maxBackoff)
	d.retryAt.Store(time.Now().Add(d.failed).UnixNano())
}

// append queues one record on the kind's active segment. It becomes visible once
// flushed. evicting is set for copies made by evictOne.
func (d *diskTier) append(kind segKind, p pendingRecord, data []byte, evicting bool) error {
	s, err := d.segmentFor(kind, len(data), evicting)
	if err != nil {
		return err
	}
	p.size = uint32(len(data))
	p.sum = s.addSums(appendSums(nil, data))
	if len(data) >= directWrite {
		if err := d.flush(s); err != nil {
			return err
		}
		if err := writeFull(s.f, data, s.end+recHeaderSize); err != nil {
			return err
		}
		if err := writeFull(s.f, appendRecHeader(nil, s.id, &p.hash, len(data)), s.end); err != nil {
			return err
		}
		p.off = uint32(s.end + recHeaderSize)
		s.end += recHeaderSize + int64(len(data))
		d.publish(s, &p)
		return nil
	}
	s.buf = appendRecHeader(s.buf, s.id, &p.hash, len(data))
	p.off = uint32(s.end + int64(len(s.buf)))
	s.buf = append(s.buf, data...)
	s.pending = append(s.pending, p)
	if len(s.buf) >= writeBuffer {
		return d.flush(s)
	}
	return nil
}

// flush writes the queued records and makes them visible. If the write fails
// they are forgotten, and the next write reuses their place in the file.
func (d *diskTier) flush(s *segment) error {
	if len(s.pending) == 0 {
		return nil
	}
	err := writeFull(s.f, s.buf, s.end)
	if err == nil {
		s.end += int64(len(s.buf))
		for i := range s.pending {
			d.publish(s, &s.pending[i])
		}
	}
	s.buf, s.pending = s.buf[:0], s.pending[:0]
	return err
}

func writeFull(f file, p []byte, off int64) error {
	n, err := f.WriteAt(p, off)
	if err == nil && n != len(p) {
		err = io.ErrShortWrite
	}
	return err
}

func (d *diskTier) publish(s *segment, p *pendingRecord) {
	s.records = append(s.records, p.record)
	loc := location{s.id, p.off}
	if !p.moved {
		e := entry{location: loc, meta: p.size}
		e.setVerified(p.sum)
		d.idx.insert(&p.hash, e)
		return
	}
	d.idx.update(&p.hash, p.from, func(e *entry) {
		e.location = loc
		e.setVerified(p.sum)
		e.decay()
	})
	d.rewritten.Add(int64(p.size))
}

// segmentFor returns an active segment with room for n payload bytes, sealing
// the full one, evicting, and creating a new one as needed. One segment's worth
// of budget is held back for the copies an eviction makes.
func (d *diskTier) segmentFor(kind segKind, n int, evicting bool) (*segment, error) {
	if empty := (&segment{end: segHeaderSize}); !empty.fits(n, d.segSize) {
		return nil, errNoRoom
	}
	for {
		if s := d.active[kind]; s != nil {
			if s.fits(n, d.segSize) {
				return s, nil
			}
			if err := d.seal(kind); err != nil {
				return nil, err
			}
		}
		if evicting {
			if d.charged+d.segCost() > d.limit {
				return nil, errNoRoom
			}
			return d.create(kind)
		}
		for i := 0; d.charged+2*d.segCost() > d.limit; i++ {
			mode := keepAll
			if i >= maxRequeues {
				mode = keepHalf
			}
			if !d.evictFor(kind, mode) {
				return nil, errNoRoom
			}
		}
		if d.active[kind] == nil { // else evictOne opened one to copy into
			return d.create(kind)
		}
	}
}

func (d *diskTier) create(kind segKind) (*segment, error) {
	s := &segment{id: d.nextID, kind: kind, path: segPath(d.dir, d.nextID), end: segHeaderSize}
	d.nextID++
	f, err := d.fs.Create(s.path)
	if err != nil {
		return nil, err
	}
	s.f, s.charge = f, d.segCost()
	d.charge(s.charge)
	if err := writeFull(f, appendSegHeader(nil, s.id, kind.stored()), 0); err != nil {
		f.Close()
		d.unlink(s.path, s.charge)
		return nil, err
	}
	d.editTable(func(t map[uint32]*segment) { t[s.id] = s })
	d.active[kind] = s
	return s, nil
}

func (d *diskTier) editTable(edit func(map[uint32]*segment)) {
	next := make(map[uint32]*segment, len(*d.segs.Load())+1)
	for id, s := range *d.segs.Load() {
		next[id] = s
	}
	edit(next)
	d.segs.Store(&next)
}

// seal retires the kind's active segment to its queue. It fails only if records
// still queued in memory could not be written; the segment is retired anyway.
func (d *diskTier) seal(kind segKind) error {
	s := d.active[kind]
	err := d.flush(s)
	d.active[kind] = nil
	s.buf, s.pending = nil, nil
	d.sealed[kind] = append(d.sealed[kind], s)
	d.writeFooter(s)
	return err
}

// writeFooter writes the footer and lowers the segment's charge to its real
// size. On failure the record list just stays in memory, and the next start
// walks the file.
func (d *diskTier) writeFooter(s *segment) {
	foot := appendFooter(nil, s.id, s.records, s.end)
	size := s.end + int64(len(foot))
	if grow := sealedCost(size) - s.charge; grow > 0 && d.charged+grow > d.limit {
		return // only possible at startup, for a segment recovered after a crash
	}
	// The truncate cuts off remains of failed writes beyond the footer.
	if err := errors.Join(writeFull(s.f, foot, s.end), s.f.Truncate(size)); err != nil {
		d.ioErrors.Add(1)
		return
	}
	s.records = nil
	d.charge(sealedCost(size) - s.charge)
	s.charge = sealedCost(size)
}

// ---- eviction ----

// keepMode says what evictOne does with chunks that were re-used.
type keepMode int

const (
	keepNone keepMode = iota
	keepHalf          // copy them to the main queue, up to survivorQuota
	keepAll           // same, but if they exceed the quota, requeue the segment as is
)

// maxRequeues bounds the segments one insert may requeue before it must free one.
const maxRequeues = 16

// evictOne processes the oldest sealed segment of the queue that is over its
// share, normally deleting it. It reports false when there is no segment left.
// Files that could not be read at startup go first: they serve nobody, and may
// stay unreadable for good.
func (d *diskTier) evictOne(mode keepMode) bool { return d.evictFor(kindProbation, mode) }

// evictFor is evictOne to make room for a chunk of the given kind.
func (d *diskTier) evictFor(want segKind, mode keepMode) bool {
	d.retryZombies()
	if len(d.unread) > 0 {
		z := d.unread[0]
		d.unread = d.unread[1:]
		d.unlink(z.path, z.charge)
		return true
	}
	kind := d.overShare(want)
	if len(d.sealed[kind]) == 0 {
		return false
	}
	v := d.sealed[kind][0]
	d.sealed[kind] = slices.Delete(d.sealed[kind], 0, 1)

	recs := v.records
	if recs == nil {
		size, err := v.f.Size()
		if err == nil {
			recs, _, err = readFooter(v.f, v.id, size)
		}
		if err != nil {
			d.ioErrors.Add(1)
			recs = nil
		}
	}
	if mode != keepNone && recs != nil {
		var picks [maxFreq + 1][]record // by frequency
		var reused, read int64
		for _, r := range recs {
			e, ok := d.idx.get(&r.hash)
			u := e.usage()
			f := u.freq
			if !ok || e.location != (location{v.id, r.off}) || f == 0 && !(kind.unread() && u.wasRead()) {
				continue
			}
			picks[f] = append(picks[f], r)
			read += int64(r.size) + recHeaderSize
			if f > 0 {
				reused += int64(r.size) + recHeaderSize
			}
		}
		if mode == keepAll && reused > d.survivorQuota(v) {
			d.requeue(v, recs)
			return true
		}
		if mode == keepAll && read > d.survivorQuota(v) { // they are normal chunks now
			v.kind = kindProbation
			d.sealed[kindProbation] = append(d.sealed[kindProbation], v)
			return true
		}
		d.copySurvivors(v, picks)
	}
	if recs == nil {
		d.evictions.Add(d.idx.removeSegment(v.id))
	}
	for i := range recs {
		e, ok := d.idx.remove(&recs[i].hash, location{v.id, recs[i].off})
		if !ok {
			continue // moved, or dropped earlier as corrupt
		}
		d.evictions.Add(1)
		if u := e.usage(); kind == kindProbation || kind.unread() && u.wasRead() {
			d.ghost.drop(&recs[i].hash, e.size(), u.wasRead())
		}
	}
	d.editTable(func(t map[uint32]*segment) { delete(t, v.id) })
	v.mu.Lock()
	v.dead = true
	v.f.Close()
	v.mu.Unlock()
	d.unlink(v.path, v.charge)
	return true
}

// overShare returns the kind whose oldest segment goes next to make room for want.
// Unread chunks go before all others, but do not push out more than their share.
func (d *diskTier) overShare(want segKind) segKind {
	unread := unreadLimit(d.limit)
	if len(d.sealed[kindAhead]) > 0 && (want != kindAhead || d.held(kindAhead) > unread) {
		return kindAhead
	}
	if len(d.sealed[kindSaved]) > 0 && d.held(kindSaved) > unread {
		return kindSaved
	}
	var probation int64
	for _, s := range d.sealed[kindProbation] {
		probation += s.charge
	}
	switch {
	case len(d.sealed[kindMain]) > 0 && probation <= d.limit/probationShare:
		return kindMain
	case len(d.sealed[kindProbation]) > 0:
		return kindProbation
	case len(d.sealed[kindSaved]) > 0:
		return kindSaved
	}
	return kindAhead
}

// held is how much a kind has on disk.
func (d *diskTier) held(kind segKind) (n int64) {
	for _, s := range d.sealed[kind] {
		n += s.charge
	}
	if s := d.active[kind]; s != nil {
		n += s.end
	}
	return n
}

// requeue moves a segment with many re-used chunks to the back of the main queue without
// rewriting it. Lowering the frequencies ensures it does not go round for ever.
func (d *diskTier) requeue(v *segment, recs []record) {
	for i := range recs {
		d.idx.update(&recs[i].hash, location{v.id, recs[i].off}, (*entry).decay)
	}
	if v.kind != kindMain {
		v.kind = kindMain
		if err := writeFull(v.f, appendSegHeader(nil, v.id, kindMain), 0); err != nil {
			d.ioErrors.Add(1) // the next start sees it in its old queue, or drops it
		}
	}
	d.sealed[kindMain] = append(d.sealed[kindMain], v)
}

// survivorQuota is how much of a segment may be copied when it is evicted: half,
// so that the eviction makes progress, and no more than maxCopy.
func (d *diskTier) survivorQuota(v *segment) int64 { return min(v.end/2, d.maxCopy) }

// copySurvivors moves chunks to the main queue, most used first, up to the quota.
// Those read once, which are given only for a segment of unread ones, go to probation.
// Any failure just leaves the remaining chunks to be evicted.
func (d *diskTier) copySurvivors(v *segment, picks [maxFreq + 1][]record) {
	quota := d.survivorQuota(v)
	var buf []byte
	for f := maxFreq; f >= 0; f-- {
		to := kindMain
		if f == 0 {
			to = kindProbation
		}
		for _, r := range picks[f] {
			if quota -= int64(r.size) + recHeaderSize; quota < 0 {
				break
			}
			buf = slices.Grow(buf[:0], int(r.size))[:r.size]
			if err := readFull(v.f, buf, int64(r.off)); err != nil {
				d.ioErrors.Add(1)
				continue
			}
			if sha256.Sum256(buf) != r.hash {
				d.corrupt.Add(1)
				continue
			}
			p := pendingRecord{record: record{hash: r.hash}, moved: true, from: location{v.id, r.off}}
			if d.append(to, p, buf, true) != nil {
				return
			}
		}
	}
	for _, kind := range []segKind{kindMain, kindProbation} {
		if s := d.active[kind]; s != nil && d.flush(s) != nil {
			d.ioErrors.Add(1)
		}
	}
}

// unlink deletes a file and returns its charge to the budget. If the file will
// not go away its bytes stay charged and the delete is retried later.
func (d *diskTier) unlink(path string, charge int64) {
	if err := d.fs.Remove(path); err != nil && !errors.Is(err, os.ErrNotExist) {
		d.ioErrors.Add(1)
		d.zombies = append(d.zombies, zombie{path, charge})
		return
	}
	d.charge(-charge)
}

func (d *diskTier) retryZombies() {
	old := d.zombies
	d.zombies = nil
	for _, z := range old {
		d.unlink(z.path, z.charge)
	}
}

// close seals the active segments for a fast restart and releases the directory.
func (d *diskTier) close() {
	if d == nil {
		return
	}
	d.wmu.Lock()
	defer d.wmu.Unlock()
	if d.closed {
		return
	}
	d.closed = true
	for kind, s := range d.active {
		if s != nil {
			_ = d.seal(segKind(kind)) // unwritten records are only lost cache
		}
	}
	for _, s := range *d.segs.Load() {
		s.mu.Lock()
		s.dead = true
		s.f.Close()
		s.mu.Unlock()
	}
	d.segs.Store(&map[uint32]*segment{})
	d.lock.Close()
}
