// Package readpath turns "read these bytes of this file version" into bytes
// (ADR-020): from memory, then the chunk cache, then as few range GETs as
// sensible. It reads metalog contents; it knows nothing of names or folders.
//
// One Fetcher serves a mount. A File is one open handle on one file version.
//
// # How a read is served
//
// The Fetcher has a table of the chunks somebody wants right now. A chunk in it
// is being fetched, or has arrived and is kept because a reader, a readahead
// window or the queue to the chunk cache holds it. A read looks there, then in
// the cache, and puts the rest into the table. New chunks are resolved to where
// they are now, grouped by pack.Plan, and fetched. Two readers of one chunk
// share the fetch. When nobody holds a chunk any more it leaves the table, and a
// fetch without wanted chunks is cancelled, so an interrupted read disturbs only
// itself.
//
// A range is processed while it arrives: every chunk has a buffer of its own, is
// checked against its hash and handed out as soon as it is complete. The first
// chunk of an 8 MiB range does not wait for the last one, and holding one chunk
// does not keep the memory of its neighbours.
//
// Chunks go to the cache in the background, after their readers were served. The
// queue is bounded and gives up its oldest chunks when the disk is too slow.
//
// # Small files
//
// A folder of small files is mostly in one pack, but a program reads one file after
// the other. The first miss in a pack fetches just what is wanted. The second one
// within some seconds starts a sweep: one GET for the whole pack, whose chunks all
// go to the cache, as chunks that nobody has asked for (chunkcache.PutAhead). Readers whose bytes will come soon wait for it and get them on
// arrival; the others send their own GET. A sweep that fails harms nobody.
//
// There is at most one sweep for a pack and two in total, and none if the cache is
// small, the line is slow, or nearly nothing of what was swept before
// was read. See sweep.go.
//
// # Errors
//
// Every byte returned was checked against the hash in the file record. Otherwise
// the read fails, and ReadAt reports how much before the bad place is good.
//
//   - The connection breaks in the middle of a body, or neither an answer nor data
//     comes for stallTimeout: the missing rest is requested again, a few times. No
//     other layer does this.
//   - The request itself fails: the store client has repeated it already, for some
//     seconds. If the store cannot be reached and a reader waits, it is repeated
//     until Options.Outage is over or the reader gives up.
//   - A chunk does not match its hash: it is read once more. If that does not
//     help, this chunk fails with pack.ErrCorrupt; its neighbours do not.
//   - The pack is gone: garbage collection may have moved the chunk. The Locator
//     catches up with the log and the chunk is read from its new place. Without
//     one the read fails with ErrDeleted if the log says that the pack was deleted, and
//     with ErrMissing otherwise. Both also match store.ErrNotFound.
//   - The backend or the Locator panics: the reads that need it fail.
//
// The next read tries again. Only looking for a missing pack costs a request to
// the log each time, so that is not repeated for a second.
//
// # Limits
//
// All limits hold for the whole mount; see Options. At most Fetches GETs run, a
// quarter of them reserved for data a reader waits for, so readahead of a big
// copy cannot keep small reads waiting. A background fetch that a reader starts
// to wait for moves to the front queue.
package readpath

import (
	"container/list"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"runtime/debug"
	"sync"
	"sync/atomic"
	"time"

	lru "github.com/hashicorp/golang-lru/v2"
	"github.com/hashicorp/golang-lru/v2/simplelru"

	"github.com/tejaswankalluri/open-spacefs/internal/chunkcache"
	"github.com/tejaswankalluri/open-spacefs/internal/metalog"
	"github.com/tejaswankalluri/open-spacefs/internal/pack"
	"github.com/tejaswankalluri/open-spacefs/internal/store"
)

const (
	// DefaultFetches is enough for the largest window of four streams with room
	// for other reads.
	DefaultFetches = 32
	// DefaultFetchBytes bounds what running GETs may have asked for.
	DefaultFetchBytes = 256 << 20
	// DefaultReadahead is the memory for readahead of all files together.
	DefaultReadahead = 256 << 20
	// DefaultStreamReadahead is the most one file reads ahead. With 450 ms per
	// GET it allows about 140 MB/s.
	DefaultStreamReadahead = 64 << 20
	// DefaultInsertQueue is the memory for chunks on their way to the cache.
	DefaultInsertQueue = 64 << 20
)

const (
	maxGap   = pack.DefaultMaxGap
	maxRange = pack.DefaultMaxRange

	// A GET that breaks off is resumed until maxDrops attempts in a row made
	// little progress, or maxResumes in total.
	// Silence takes stallTimeout each time, so it gets fewer attempts.
	maxDrops   = 5
	maxResumes = 20
	maxStalls  = 3
	progress   = 256 << 10
	// outagePause is between two attempts to reach the store, see Options.Outage.
	outagePause = 500 * time.Millisecond
	// maxMoves is how often one fetch follows a chunk to another pack. It only ends
	// what would go on for ever: a chunk that keeps moving does exist.
	maxMoves = 64

	keptPages   = 128 << 20 // bytes of decoded chunk list pages, up to 4 MiB each
	keptSplit   = 1 << 12   // large legacy chunks whose pieces are known
	keptMissing = 1 << 10   // packs that were not found
)

var (
	// ErrClosed is returned after Close of the File or the Fetcher.
	ErrClosed = errors.New("readpath: closed")
	// ErrMissing means an object is gone although the log says that it is there, or the
	// log could not be asked. In the first case the drive is damaged.
	ErrMissing = errors.New("readpath: object is missing")
	// ErrDeleted means the garbage collector has deleted an object, and the log knows no
	// other place for the data. It happens to a content that is not the last one, some
	// time after it was replaced. Trying again is no use.
	ErrDeleted = errors.New("readpath: the data was deleted for good, as no file used it any more")
	// ErrInvalid means the file record contradicts itself.
	ErrInvalid = errors.New("readpath: invalid content")
)

// Options configures New. Zero values select the defaults.
type Options struct {
	Space   string
	Backend store.Backend
	Cache   *chunkcache.Cache
	// Locator finds chunks that garbage collection moved. Without one, chunks
	// are only looked for where the file record says.
	Locator Locator

	Fetches         int   // most GETs at the same time, at least 2
	FetchBytes      int64 // most bytes they may ask for together
	Readahead       int64 // most bytes read ahead for all files
	StreamReadahead int64 // most bytes read ahead for one file
	InsertQueue     int64 // most bytes waiting for the cache

	// Outage is how long a request that a reader waits for is repeated while the
	// store cannot be reached. The read can end it earlier. 0 means not at all: then
	// only the store client repeats it.
	Outage time.Duration

	// Test hooks.
	stallTimeout time.Duration
	retryDelay   time.Duration
	idleAfter    time.Duration
	catchUpLimit time.Duration // for one catch-up
	catchUpPause time.Duration // after one that failed
	missingFor   time.Duration // how long the log is not asked again for a missing pack
	warmWait     time.Duration
	beforeInsert func()           // called where the cache may hang
	sweeps       int              // -1: none, 1: whatever the limits say
	reuse        func([]byte)     // called for each pack buffer that is given back
	now          func() time.Time // the clock of the readahead
}

func setDefault[T int | int64 | time.Duration](v *T, def T) {
	if *v <= 0 {
		*v = def
	}
}

// Fetcher reads chunks for all files of a mount. It is safe for concurrent use.
type Fetcher struct {
	o      Options
	ctx    context.Context // ends with Close
	cancel context.CancelFunc
	wg     sync.WaitGroup // fetches and plans; Add only under mu while not closed

	warm chan struct{} // held by a running WarmUp

	pages   pageCache
	pieces  *lru.Cache[legacyKey, []pack.Hash] // see splitLegacy
	missing *lru.Cache[pack.ID, lostPack]      // packs that were not found

	// See sweep.go.
	misses    *lru.Cache[section, time.Time] // the last one in a section
	sections  *lru.Cache[section, *sweptSection]
	sweptUsed atomic.Int64  // bytes read from them, each once
	keeps     chan struct{} // held by running Keeps
	keepStuck atomic.Bool   // one of them has taken too long, and still runs

	mu     sync.Mutex
	closed bool
	table  map[pack.Ref]*chunk // by the place in the file record

	// See follow.
	catching   *catchUp  // the running one
	caughtUp   time.Time // start of the last one that succeeded
	catchError error     // of the last one that failed
	catchAgain time.Time // before that nobody tries again

	loads map[metalog.Page]*pageLoad // see loadPage

	sweeps sweeps // see sweep.go

	// Scheduler, see fetch.go.
	urgent, background  list.List // of *fetch
	running, runningBG  int
	runBytes, runBytesB int64
	latency             time.Duration // of a GET up to its first byte

	// Readahead, see readahead.go.
	runs    map[*run]struct{} // that hold chunks
	aheadBy int64             // bytes they hold
	loading chan struct{}     // held while a chunk is loaded, see load

	// Cache inserts, see insert.go.
	inserts     list.List // of *chunk, oldest first
	insertBytes int64
	marks       []pack.Ref
	wake        chan struct{} // capacity 1
	room        chan struct{} // closed and replaced when inserts shrink
	fetched     chan struct{} // closed once no fetch runs any more
	inserterEnd chan struct{}

	stats Stats
}

// Stats counts since New. The last three are current levels.
type Stats struct {
	Gets        int64 // range GETs sent, resumed ones included
	Resumed     int64 // GETs that continued one that broke off
	Reread      int64 // chunks read again because they did not match their hash
	Moved       int64 // chunks looked up again because their pack was gone
	Failed      int64 // chunks that could not be read
	BytesWanted int64 // of chunks that arrived
	NotCached   int64 // chunks that the cache was too slow to take
	Sweeps      int64 // whole packs fetched, see sweep.go

	Fetching    int   // GETs running
	Queued      int   // GETs waiting for their turn
	AheadBytes  int64 // held by readahead
	InsertBytes int64 // waiting for the cache
}

// New returns a Fetcher. The caller keeps ownership of the backend and the
// cache, and closes them only after the Fetcher.
func New(o Options) (*Fetcher, error) {
	if o.Space == "" || o.Backend == nil || o.Cache == nil {
		return nil, errors.New("readpath: space, backend and cache are required")
	}
	setDefault(&o.Fetches, DefaultFetches)
	o.Fetches = max(o.Fetches, 2)
	setDefault(&o.FetchBytes, DefaultFetchBytes)
	setDefault(&o.Readahead, DefaultReadahead)
	setDefault(&o.StreamReadahead, DefaultStreamReadahead)
	setDefault(&o.InsertQueue, DefaultInsertQueue)
	setDefault(&o.stallTimeout, 30*time.Second)
	setDefault(&o.retryDelay, 100*time.Millisecond)
	setDefault(&o.idleAfter, time.Second)
	setDefault(&o.catchUpLimit, 15*time.Second)
	setDefault(&o.catchUpPause, 5*time.Second)
	setDefault(&o.missingFor, time.Second)
	setDefault(&o.warmWait, 2*time.Second)
	if o.now == nil {
		o.now = time.Now
	}

	r := &Fetcher{
		o:           o,
		warm:        make(chan struct{}, 1),
		loading:     make(chan struct{}, maxLoads),
		table:       map[pack.Ref]*chunk{},
		loads:       map[metalog.Page]*pageLoad{},
		runs:        map[*run]struct{}{},
		sweeps:      sweeps{running: map[section]*sweep{}},
		keeps:       make(chan struct{}, maxKeeps),
		wake:        make(chan struct{}, 1),
		room:        make(chan struct{}),
		fetched:     make(chan struct{}),
		inserterEnd: make(chan struct{}),
	}
	// These fail only for a size below 1.
	r.pages.lru, _ = simplelru.NewLRU[metalog.Page, *page](math.MaxInt, nil)
	r.pieces, _ = lru.New[legacyKey, []pack.Hash](keptSplit)
	r.missing, _ = lru.New[pack.ID, lostPack](keptMissing)
	r.misses, _ = lru.New[section, time.Time](keptSections)
	r.sections, _ = lru.New[section, *sweptSection](keptSections)
	r.ctx, r.cancel = context.WithCancel(context.Background())
	go r.inserter()
	return r, nil
}

// Close cancels all fetches and fails the reads that wait for them. It then
// writes the queued chunks to the cache, which takes as long as the disk does.
func (r *Fetcher) Close() error {
	r.mu.Lock()
	first := !r.closed
	r.closed = true
	r.mu.Unlock()
	r.cancel()
	r.wg.Wait()
	if first {
		close(r.fetched)
	}
	<-r.inserterEnd
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.sweeps.drop != nil { // it would keep all of r in memory for some time
		r.sweeps.drop.Stop()
	}
	r.sweeps.spare = nil
	return nil
}

// Stats returns a snapshot.
func (r *Fetcher) Stats() Stats {
	r.mu.Lock()
	defer r.mu.Unlock()
	s := r.stats
	s.Fetching = r.running
	s.Queued = r.urgent.Len() + r.background.Len()
	s.AheadBytes = r.aheadBy
	s.InsertBytes = r.insertBytes
	return s
}

// Locator knows where chunks are now. Its methods are called concurrently.
type Locator interface {
	// Resolve replaces every ref by the present place of the same chunk, as far
	// as the local state knows. It does no network access.
	Resolve(ctx context.Context, refs []pack.Ref) error
	// Deleted reports whether the local state has this pack as deleted, or barred, or
	// does not have it any more. It is asked only right after CatchUp and Resolve, about
	// a pack that the store does not have.
	Deleted(ctx context.Context, id pack.ID) (bool, error)
	// CatchUp brings the local state to the end of the log. It must return soon
	// after ctx ends, which happens after catchUpLimit or when no reader waits any
	// more. Otherwise it goes on beside the next one, and Close waits for it.
	CatchUp(ctx context.Context) error
}

// LogLocator returns the Locator for a metalog state. catchUp is normally
// Log.CatchUp of the log that feeds the state.
func LogLocator(state metalog.State, catchUp func(context.Context) error) Locator {
	return logLocator{state, catchUp}
}

type logLocator struct {
	state   metalog.State
	catchUp func(context.Context) error
}

func (l logLocator) CatchUp(ctx context.Context) error { return l.catchUp(ctx) }

func (l logLocator) Resolve(ctx context.Context, refs []pack.Ref) error {
	return l.state.View(ctx, func(v metalog.View) error {
		for i := range refs {
			to, err := metalog.ResolveRef(v, refs[i])
			if err != nil {
				return err
			}
			refs[i] = to
		}
		return nil
	})
}

func (l logLocator) Deleted(ctx context.Context, id pack.ID) (deleted bool, err error) {
	err = l.state.View(ctx, func(v metalog.View) error {
		p, err := v.Pack(id)
		// A content cannot get into the log before its packs. So one that the log does not
		// know was there once, and is forgotten.
		deleted = p == nil || p.State >= metalog.PackDeleted
		return err
	})
	return deleted && err == nil, err
}

// refOf returns the place of a chunk that is not inline. A legacy chunk is a Ref
// without a pack.
func refOf(c *metalog.Chunk) (pack.Ref, error) {
	switch c.Kind {
	case metalog.ChunkPacked:
		ref, _ := c.Ref()
		if err := ref.Validate(); err != nil {
			return ref, chunkError(ref, err)
		}
		return ref, nil
	case metalog.ChunkLegacy:
		ref := pack.Ref{Hash: c.Hash, Len: c.Len, StoredLen: c.Len}
		if c.Len > metalog.MaxLegacyChunk {
			return ref, chunkError(ref, fmt.Errorf("%w: length %d", metalog.ErrUnsupported, c.Len))
		}
		return ref, nil
	}
	return pack.Ref{}, fmt.Errorf("%w: chunk kind %d", metalog.ErrUnsupported, c.Kind)
}

// guard turns a panic in foreign code into an error, so that it fails the reads
// that need the result and not the whole mount.
func guard(what string, f func() error) (err error) {
	defer func() {
		if p := recover(); p != nil {
			slog.Error("panic in the read path", "in", what, "panic", p, "stack", string(debug.Stack()))
			err = fmt.Errorf("readpath: panic in the %s: %v", what, p)
		}
	}()
	return f()
}

func isLegacy(ref pack.Ref) bool { return ref.Pack.IsZero() }

func chunkError(ref pack.Ref, err error) error {
	if isLegacy(ref) {
		return fmt.Errorf("readpath: block %s: %w", ref.Hash, err)
	}
	return fmt.Errorf("readpath: chunk %s in pack %s at %d: %w", ref.Hash, ref.Pack, ref.Off, err)
}
