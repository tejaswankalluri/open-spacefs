// Package chunkcache is a local cache of immutable chunks keyed by their SHA-256
// (ADR-020 §12), shared by all files and versions. It has a RAM tier for small
// chunks and a disk tier for everything, each with a hard byte budget and a
// scan-resistant S3-FIFO eviction policy (policy.go).
//
// # Integrity
//
// Bytes enter the cache only after their hash was checked, and every disk read is
// checked again. CRC-32Cs of each chunk's 4 KiB blocks are taken from the hashed
// bytes and kept in RAM only. Nothing is fsynced, so after a crash the disk may
// hold torn or stale data: a chunk found at startup is hashed on its first read,
// which also yields its CRCs. Bytes that fail a check are a miss, never an error,
// and are not copied to RAM.
//
// # Failure
//
// The disk is an optimisation. Read errors count as misses, write errors pause
// caching for a while, and in both cases reads are served from the fill. Filled
// chunks are written after their readers were served, through a bounded queue.
// When it is full readers wait for room, but not for long: a disk that hangs costs
// the caching, not the read.
//
// There is no pinning: a read holds its segment open while copying, so eviction
// cannot pull bytes from under it.
package chunkcache

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"sync"
	"sync/atomic"
	"time"

	"golang.org/x/sync/semaphore"
)

// Hash is a chunk's SHA-256.
type Hash = [32]byte

const (
	// MaxChunkSize is the largest chunk accepted; the smallest is 1 byte.
	MaxChunkSize = 4 << 20

	DefaultDiskBytes   = 20 << 30
	DefaultRAMBytes    = 128 << 20
	DefaultRAMMaxChunk = 256 << 10 // FastCDC's minimum: exactly the whole small files

	// MinDiskBytes is the smallest usable disk budget.
	MinDiskBytes = 1 << 20

	// Disk hits up to this size are always copied to RAM; larger ones only once
	// re-used, because that means reading the rest of the chunk.
	promoteAlways = 64 << 10
)

var (
	// ErrNotCached is returned by ReadAt for an absent chunk.
	ErrNotCached = errors.New("chunkcache: chunk not cached")
	// ErrClosed is returned by calls made after Close.
	ErrClosed = errors.New("chunkcache: closed")
	// ErrLocked is returned by Open when another process uses the directory.
	ErrLocked = errors.New("chunkcache: directory is in use")
	// ErrIntegrity matches every *IntegrityError with errors.Is.
	ErrIntegrity = errors.New("chunkcache: chunk does not match its hash")
	// ErrSize is returned for a chunk length outside 1..MaxChunkSize.
	ErrSize = errors.New("chunkcache: invalid chunk size")
)

// IntegrityError reports bytes that do not match the chunk they were given as.
// They are neither cached nor returned.
type IntegrityError struct {
	Want, Got         Hash
	WantSize, GotSize int64
}

func (e *IntegrityError) Error() string {
	return fmt.Sprintf("chunkcache: chunk %x (%d bytes): got %x (%d bytes)", e.Want, e.WantSize, e.Got, e.GotSize)
}

func (e *IntegrityError) Is(target error) bool { return target == ErrIntegrity }

// Options configures Open. Zero values select the defaults.
type Options struct {
	Dir       string // disk tier directory, used by one process at a time; "" for RAM only
	DiskBytes int64  // hard cap on the directory's size, overhead included
	// RAMBytes is the RAM tier's budget; negative disables the tier. Without it, a
	// chunk that a slow or failing disk did not take is kept nowhere, and is fetched
	// again for every piece read from it.
	RAMBytes    int64
	RAMMaxChunk int64 // largest chunk normally kept in RAM

	// Test hooks.
	segmentBytes int64
	fs           fileSystem
	backoff      time.Duration
}

// Chunk is a chunk to insert.
type Chunk struct {
	Hash Hash
	Data []byte
}

// FillFunc fetches a chunk's bytes. The cache copies them as soon as fill returns,
// so the result may be a piece of a larger buffer without keeping that alive. The
// buffer may be reused once the call that supplied fill has returned its data; if
// that call was cancelled, it must be left alone. Reuse that comes too early can
// fail reads with an IntegrityError, but nothing wrong is served or cached.
//
// If several fills cut their pieces from one shared range read, its buffer is free
// only after every call that supplied one of them has returned its data, and never
// if one was cancelled. The simplest rule is not to pool such buffers.
//
// ctx carries the first caller's values and is cancelled when no caller is waiting
// any more.
type FillFunc func(ctx context.Context) ([]byte, error)

// Cache is safe for concurrent use.
type Cache struct {
	ram         *ramTier
	disk        *diskTier
	ramMaxChunk int64
	ramBytes    int64
	diskBytes   int64
	closed      atomic.Bool

	flightMu  sync.Mutex // also held to set closed
	flights   map[flightKey]*flight
	inserting map[Hash]*flight // done, but not yet in the tiers
	inserts   sync.WaitGroup   // counts the flights in inserting

	// Room in the insert queue, in bytes. Small chunks have their own, so that a
	// bulk read does not hold up small files.
	bigQueue, smallQueue *semaphore.Weighted
	queueWait            time.Duration
	queueStuck           atomic.Int64 // unix nanos until which nobody waits for room

	ramHits, diskHits, misses, shared, fills, fillErrors, rejected, diskSkipped atomic.Int64
}

// Open opens the cache, creating Dir if needed and picking up what an earlier
// run left there. It fails if the directory is locked or unusable; the caller
// may then retry with Dir "" to run on RAM alone.
func Open(o Options) (*Cache, error) {
	if o.DiskBytes == 0 {
		o.DiskBytes = DefaultDiskBytes
	}
	if o.RAMBytes == 0 {
		o.RAMBytes = DefaultRAMBytes
	}
	if o.RAMMaxChunk == 0 {
		o.RAMMaxChunk = DefaultRAMMaxChunk
	}
	if o.fs == nil {
		o.fs = osFS{}
	}
	if o.backoff == 0 {
		o.backoff = minBackoff
	}
	c := &Cache{
		ramMaxChunk: o.RAMMaxChunk,
		bigQueue:    semaphore.NewWeighted(bigQueueBytes),
		smallQueue:  semaphore.NewWeighted(smallQueueBytes),
		queueWait:   maxQueueWait,
		flights:     map[flightKey]*flight{},
		inserting:   map[Hash]*flight{},
	}
	if o.RAMBytes > 0 {
		c.ram, c.ramBytes = newRAMTier(o.RAMBytes), o.RAMBytes
	}
	if o.Dir != "" {
		if o.DiskBytes < MinDiskBytes {
			return nil, fmt.Errorf("chunkcache: disk budget %d is below the minimum %d", o.DiskBytes, MinDiskBytes)
		}
		d, err := openDisk(o.Dir, o.DiskBytes, o.segmentBytes, o.fs, o.backoff)
		if err != nil {
			return nil, err
		}
		c.disk, c.diskBytes = d, o.DiskBytes
	}
	return c, nil
}

// Close finishes queued inserts and releases the directory. Reads already waiting
// for a fill still complete, uncached; later calls return ErrClosed. Close is
// idempotent. It waits for the disk without a time limit, so it blocks for as long
// as a hanging disk does.
func (c *Cache) Close() error {
	c.flightMu.Lock()
	c.closed.Store(true) // under the lock, so that inserts cannot grow any more
	c.flightMu.Unlock()
	c.inserts.Wait()
	c.disk.close()
	return nil
}

// Contains reports whether h is cached, without counting as a use. A chunk left
// by an earlier run may still fail its first-read check.
func (c *Cache) Contains(h Hash) bool {
	if c.closed.Load() {
		return false
	}
	for range 2 { // see lookup
		if c.ram.contains(&h) {
			return true
		}
		if c.disk != nil {
			if _, ok := c.disk.idx.get(&h); ok {
				return true
			}
		}
		if c.insertingFlight(&h) != nil {
			return true
		}
	}
	return false
}

func (c *Cache) insertingFlight(h *Hash) *flight {
	c.flightMu.Lock()
	defer c.flightMu.Unlock()
	return c.inserting[*h]
}

// ReadAt reads len(p) bytes of chunk h starting at off, with io.ReaderAt
// semantics: a read reaching past the end returns the bytes there are and
// io.EOF. It returns ErrNotCached if the chunk is absent.
func (c *Cache) ReadAt(h Hash, p []byte, off int64) (int, error) {
	if c.closed.Load() {
		return 0, ErrClosed
	}
	if off < 0 {
		return 0, fmt.Errorf("chunkcache: negative offset %d", off)
	}
	n, _, ok := c.lookup(&h, -1, p, off)
	if !ok {
		c.misses.Add(1)
		return 0, ErrNotCached
	}
	return n, eof(n, len(p))
}

func eof(n, want int) error {
	if n < want {
		return io.EOF
	}
	return nil
}

// lookup serves a read from the tiers or from a finished fill that is still on its
// way there. It looks twice, as that insert may complete between the two checks.
func (c *Cache) lookup(h *Hash, size int64, p []byte, off int64) (n int, total int64, ok bool) {
	for range 2 {
		if n, total, ok = c.lookupTiers(h, size, p, off); ok {
			return n, total, true
		}
		f := c.insertingFlight(h)
		if f != nil && (size < 0 || int64(len(f.data)) == size) {
			c.ramHits.Add(1)
			c.recordRead(h, f, off, int64(len(p)))
			if off < int64(len(f.data)) {
				n = copy(p, f.data[off:])
			}
			return n, int64(len(f.data)), true
		}
	}
	return 0, 0, false
}

// recordRead records a read that was served from a flight's data.
func (c *Cache) recordRead(h *Hash, f *flight, off, n int64) {
	c.flightMu.Lock()
	if !f.inserted {
		f.usage.note(int64(len(f.data)), off, n)
		c.flightMu.Unlock()
		return
	}
	c.flightMu.Unlock()
	c.ram.get(h, off, n)
	if c.disk != nil {
		c.disk.idx.touch(h, off, n, false)
	}
}

func (c *Cache) lookupTiers(h *Hash, size int64, p []byte, off int64) (n int, total int64, ok bool) {
	data, first, reused := c.ram.get(h, off, int64(len(p)))
	if data != nil && (size < 0 || int64(len(data)) == size) {
		c.ramHits.Add(1)
		if c.disk != nil && (first || reused) {
			c.disk.idx.touch(h, off, int64(len(p)), reused)
		}
		if off < int64(len(data)) {
			n = copy(p, data[off:])
		}
		return n, int64(len(data)), true
	}

	n, total, reused, ok = c.disk.read(h, size, p, off, true)
	if !ok {
		return 0, 0, false
	}
	c.diskHits.Add(1)
	if c.ram != nil && total <= c.ramMaxChunk && (total <= promoteAlways || reused || int64(n) == total) {
		whole := p[:n]
		if int64(n) != total {
			whole = make([]byte, total)
			if _, _, _, got := c.disk.read(h, total, whole, 0, false); !got {
				return n, total, true
			}
		}
		c.ram.put(h, whole)
		c.ram.get(h, off, int64(len(p))) // carry this read over to the new entry
	}
	return n, total, true
}

// Put checks data against h and caches it. data is not retained, but must not be
// modified during the call. The only errors are bad input and ErrClosed: failing to
// store is not an error.
//
// Put waits for the disk without a time limit. Do not call it where a reader waits
// for the outcome; ReadOrFill stores what it fetched after serving its readers.
func (c *Cache) Put(h Hash, data []byte) error {
	return c.PutBatch([]Chunk{{h, data}})
}

// PutBatch inserts many chunks with few writes, for the neighbours that arrive
// with one ranged GET. Chunks that fail their check are skipped and reported in
// the joined error; the others are cached. Like Put it may wait for the disk
// without limit, so a fill must not call it before returning its own chunk; do it
// in a separate goroutine.
func (c *Cache) PutBatch(chunks []Chunk) error { return c.putBatch(chunks, c.insert) }

// PutAhead is PutBatch for chunks that nobody has asked for. As long as there is free
// space they take what they like. In a full cache they push out only chunks of their
// own kind once they have a tenth of it (or 16 MiB if that is more), and all others
// push them out first. A chunk that was read by the time its turn comes stays, as a
// normal one. See TakesUnread for when nothing is stored.
//
// Which chunks are unread is not known after a restart. They are in probation then.
func (c *Cache) PutAhead(chunks []Chunk) error { return c.putUnread(kindAhead, chunks) }

// PutSaved is PutBatch for chunks that were written here and may be read later. They
// have a share like that of PutAhead, so that a large upload does not empty the cache,
// but within it they are not the first to go.
func (c *Cache) PutSaved(chunks []Chunk) error { return c.putUnread(kindSaved, chunks) }

func (c *Cache) putUnread(kind segKind, chunks []Chunk) error {
	if !c.TakesUnread() {
		return nil
	}
	return c.putBatch(chunks, func(good []Chunk) {
		if c.disk != nil {
			c.disk.putAs(kind, good)
			return
		}
		for i := range good {
			c.ram.putAs(&good[i].Hash, good[i].Data, true)
		}
	})
}

// TakesUnread reports whether the cache is large enough for chunks that nobody has
// read, and its disk works.
func (c *Cache) TakesUnread() bool {
	if c.disk != nil {
		return c.diskBytes >= minUnread && c.disk.retryAt.Load() <= time.Now().UnixNano()
	}
	return c.ramBytes >= minUnread
}

func (c *Cache) putBatch(chunks []Chunk, insert func([]Chunk)) error {
	if c.closed.Load() {
		return ErrClosed
	}
	var errs []error
	good := make([]Chunk, 0, len(chunks))
	for _, ch := range chunks {
		if err := c.check(&ch.Hash, int64(len(ch.Data)), ch.Data); err != nil {
			errs = append(errs, err)
			continue
		}
		good = append(good, ch)
	}
	insert(good)
	return errors.Join(errs...)
}

func (c *Cache) check(h *Hash, size int64, data []byte) error {
	if size < 1 || size > MaxChunkSize {
		return fmt.Errorf("%w: %d", ErrSize, size)
	}
	if got := sha256.Sum256(data); got != *h || int64(len(data)) != size {
		c.rejected.Add(1)
		return &IntegrityError{Want: *h, Got: got, WantSize: size, GotSize: int64(len(data))}
	}
	return nil
}

// insert stores verified chunks in both tiers.
func (c *Cache) insert(chunks []Chunk) {
	c.insertRAM(chunks, c.disk.put(chunks))
}

// insertRAM stores verified chunks in RAM. Chunks the disk did not take go there
// whatever their size, or a reader would fetch them again for every piece.
func (c *Cache) insertRAM(chunks []Chunk, onDisk bool) {
	for i := range chunks {
		if ch := &chunks[i]; !onDisk || int64(len(ch.Data)) <= c.ramMaxChunk {
			c.ram.put(&ch.Hash, ch.Data)
		}
	}
}

// GetOrFill returns the whole chunk of the given size in a new slice, calling
// fill on a miss. See ReadOrFill.
func (c *Cache) GetOrFill(ctx context.Context, h Hash, size int64, fill FillFunc) ([]byte, error) {
	if size < 1 || size > MaxChunkSize {
		return nil, fmt.Errorf("%w: %d", ErrSize, size)
	}
	p := make([]byte, size)
	if _, err := c.ReadOrFill(ctx, h, size, p, 0, fill); err != nil {
		return nil, err
	}
	return p, nil
}

// ReadOrFill reads part of chunk h, whose full length is size, into p, with the
// semantics of ReadAt. On a miss fill supplies the whole chunk, which is checked,
// cached and used to serve the read. Concurrent misses share one fill. A caller
// whose ctx ends stops waiting without disturbing the others; the fill itself is
// cancelled once nobody waits. Fill errors reach every waiter and are not cached.
func (c *Cache) ReadOrFill(ctx context.Context, h Hash, size int64, p []byte, off int64, fill FillFunc) (int, error) {
	switch {
	case c.closed.Load():
		return 0, ErrClosed
	case size < 1 || size > MaxChunkSize:
		return 0, fmt.Errorf("%w: %d", ErrSize, size)
	case off < 0:
		return 0, fmt.Errorf("chunkcache: negative offset %d", off)
	}
	if n, _, ok := c.lookup(&h, size, p, off); ok {
		return n, eof(n, len(p))
	}
	c.misses.Add(1)
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	f, err := c.fly(ctx, flightKey{h, size}, fill)
	if err != nil {
		return 0, err
	}
	c.recordRead(&h, f, off, int64(len(p)))
	n := 0
	if off < size {
		n = copy(p, f.data[off:])
	}
	return n, eof(n, len(p))
}

// flightKey includes the size so that a caller with wrong metadata cannot fail
// the fill of one with the right size.
type flightKey struct {
	hash Hash
	size int64
}

type flight struct {
	ctx    context.Context
	cancel context.CancelFunc
	done   chan struct{}
	data   []byte // data and err are set before done is closed
	err    error

	// Guarded by Cache.flightMu.
	waiters  int
	inserted bool  // the tiers have had the data offered
	usage    usage // reads served from data before that
}

const (
	// The insert queue holds fetched data that is not on disk yet.
	bigQueueBytes   = 32 << 20
	smallQueueBytes = 16 << 20
	smallFlight     = 256 << 10 // largest chunk in the small queue
	// maxQueueWait is how long readers wait for room in the queue before the chunk
	// is kept off the disk. After one such timeout nobody waits for a while.
	maxQueueWait = time.Second
	// flightOverhead is charged per queued flight on top of its data.
	flightOverhead = 4 << 10
)

// fly returns the successful flight for k, joining or starting one.
func (c *Cache) fly(ctx context.Context, k flightKey, fill FillFunc) (*flight, error) {
	c.flightMu.Lock()
	if f := c.inserting[k.hash]; f != nil && int64(len(f.data)) == k.size {
		c.shared.Add(1)
		c.flightMu.Unlock()
		return f, nil
	}
	f := c.flights[k]
	if f == nil {
		f = &flight{done: make(chan struct{}), err: errors.New("chunkcache: fill did not return")}
		f.ctx, f.cancel = context.WithCancel(context.WithoutCancel(ctx))
		c.flights[k] = f
		go c.runFlight(k, f, fill)
	} else {
		c.shared.Add(1)
	}
	f.waiters++
	c.flightMu.Unlock()

	select {
	case <-f.done:
		return f, f.err
	case <-ctx.Done():
	}
	c.flightMu.Lock()
	defer c.flightMu.Unlock()
	if f.waiters--; f.waiters == 0 {
		f.cancel()
		if c.flights[k] == f { // a later caller must not join a cancelled fill
			delete(c.flights, k)
		}
	}
	return nil, ctx.Err()
}

func (c *Cache) runFlight(k flightKey, f *flight, fill FillFunc) {
	released := false
	// release lets the waiters go. The caller holds flightMu.
	release := func() {
		if c.flights[k] == f {
			delete(c.flights, k)
		}
		close(f.done)
		released = true
	}
	defer func() { // also runs if fill ends the goroutine
		f.cancel()
		if !released {
			if f.err != nil {
				c.fillErrors.Add(1)
			}
			c.flightMu.Lock()
			release()
			c.flightMu.Unlock()
		}
	}()

	// An earlier flight may have finished between this caller's miss and now.
	if data, ok := c.whole(&k.hash, k.size); ok {
		f.data, f.err, f.inserted = data, nil, true
		return
	}
	c.fills.Add(1)
	data, err := callFill(f.ctx, fill)
	if err == nil {
		if int64(len(data)) == k.size {
			data = bytes.Clone(data) // the caller's buffer may be reused; see FillFunc
		}
		err = c.check(&k.hash, k.size, data)
	}
	if err != nil {
		f.err = err
		return
	}
	f.data, f.err = data, nil
	chunk := []Chunk{{k.hash, data}}

	// Get room in the queue. This gives up early once nobody waits for the chunk,
	// so a hanging disk cannot make abandoned flights pile up.
	queue, cost := c.bigQueue, k.size+flightOverhead
	if k.size <= smallFlight {
		queue = c.smallQueue
	}
	queued := c.disk != nil && queue.TryAcquire(cost)
	if !queued && c.disk != nil && time.Now().UnixNano() >= c.queueStuck.Load() {
		ctx, cancel := context.WithTimeout(f.ctx, c.queueWait)
		queued = queue.Acquire(ctx, cost) == nil
		cancel()
		if !queued && f.ctx.Err() == nil {
			c.queueStuck.Store(time.Now().Add(maxBackoff).UnixNano())
		}
	}
	if queued {
		defer func() {
			queue.Release(cost)
			if queued {
				c.inserts.Done() // last: Wait means that everything is released
			}
		}()
		c.flightMu.Lock()
		if queued = !c.closed.Load(); queued {
			c.inserts.Add(1)
			c.inserting[k.hash] = f
			release()
		}
		c.flightMu.Unlock()
	} else if c.disk != nil {
		c.diskSkipped.Add(1)
	}
	if !queued {
		c.insertRAM(chunk, false)
		f.inserted = true
		return
	}

	// The readers are served; now store the chunk.
	c.insert(chunk)
	c.flightMu.Lock()
	f.inserted = true
	early := f.usage
	if c.inserting[k.hash] == f {
		delete(c.inserting, k.hash)
	}
	c.flightMu.Unlock()
	c.ram.absorb(&k.hash, early)
	c.disk.idx.absorb(&k.hash, early)
}

func callFill(ctx context.Context, fill FillFunc) (data []byte, err error) {
	defer func() {
		if r := recover(); r != nil {
			data, err = nil, fmt.Errorf("chunkcache: fill panicked: %v", r)
		}
	}()
	return fill(ctx)
}

// whole returns a cached chunk without recording a read.
func (c *Cache) whole(h *Hash, size int64) ([]byte, bool) {
	if data, _, _ := c.ram.get(h, 0, 0); int64(len(data)) == size {
		return data, true
	}
	if c.disk == nil {
		return nil, false
	}
	if _, ok := c.disk.idx.get(h); !ok {
		return nil, false
	}
	buf := make([]byte, size)
	_, _, _, ok := c.disk.read(h, size, buf, 0, false)
	return buf, ok
}

// Stats is a snapshot of counters since Open and current usage.
type Stats struct {
	RAMHits    int64
	DiskHits   int64
	Misses     int64 // reads that neither tier could serve
	Shared     int64 // misses that joined another caller's fill
	Fills      int64
	FillErrors int64
	Rejected   int64 // chunks refused because their hash did not match

	RAMEntries, RAMBytes, RAMBudget    int64 // bytes include overhead
	DiskEntries, DiskBytes, DiskBudget int64 // bytes include reserved segment space
	RAMEvictions, DiskEvictions        int64 // in chunks

	DiskRewritten int64 // payload bytes copied to keep re-used chunks
	DiskCorrupt   int64 // chunks dropped by verification
	DiskSkipped   int64 // chunks not stored because the insert queue stayed full
	DiskErrors    int64
	DiskPaused    bool // caching to disk is suspended after a write error
}

// Stats takes a brief lock per shard; it is meant for status output.
func (c *Cache) Stats() Stats {
	s := Stats{
		RAMHits: c.ramHits.Load(), DiskHits: c.diskHits.Load(), Misses: c.misses.Load(),
		Shared: c.shared.Load(), Fills: c.fills.Load(), FillErrors: c.fillErrors.Load(),
		Rejected: c.rejected.Load(), DiskSkipped: c.diskSkipped.Load(), RAMBudget: c.ramBytes, DiskBudget: c.diskBytes,
	}
	if c.ram != nil {
		s.RAMEntries, s.RAMBytes = c.ram.usage()
		s.RAMEvictions = c.ram.evictions.Load()
	}
	if d := c.disk; d != nil {
		s.DiskEntries = d.idx.len()
		s.DiskBytes = d.usedBytes.Load() + diskReserve
		s.DiskEvictions = d.evictions.Load()
		s.DiskRewritten = d.rewritten.Load()
		s.DiskCorrupt = d.corrupt.Load()
		s.DiskErrors = d.ioErrors.Load()
		s.DiskPaused = d.retryAt.Load() > time.Now().UnixNano()
	}
	return s
}
