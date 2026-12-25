package metalog

import (
	"container/heap"
	"container/list"
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"golang.org/x/sync/errgroup"
	"golang.org/x/sync/semaphore"

	"github.com/tejaswankalluri/open-spacefs/internal/store"
)

const (
	// RootMaxAge is how long a Log trusts the ROOT it has read. It is a promise to
	// every other build: a later one may use less, but never more, and can only
	// count on what the oldest build in use does. See "Newer formats" in the
	// package doc.
	RootMaxAge = 10 * time.Minute
	// listMaxAge is how long CatchUp goes without a LIST. That costs much more than
	// reading ROOT, and only bounds how late a lost segment is noticed.
	listMaxAge = time.Hour
	// TruncateGrace is how long segments must be kept after ROOT.LogFloor was
	// raised above them. It has to be much longer than RootMaxAge; see "Log
	// truncation" in the package doc.
	TruncateGrace = 48 * time.Hour

	// A batch is closed once its body has this size. More makes the PUT slower
	// for everyone in it.
	defaultBatchBytes = 4 << 20

	listPage        = 1000
	chaseAhead      = 4
	fetchParallel   = 32
	fetchBytes      = 32 << 20 // stored bytes of segments fetched but not applied
	fetchTimeout    = 2 * time.Minute
	maxFloorsPerSeg = 1000
	maxMissing      = 256    // loaded at once
	maxLoads        = 10_000 // without getting past a transaction
)

// Config says which log to open and where the local state is.
type Config struct {
	Backend store.Backend
	Space   string // already validated
	Host    string // used in the names of conflict copies
	State   State  // used by this Log only, except for View
	// RootMaxAge replaces the constant if it is not 0. It is for tests, and can
	// only be less.
	RootMaxAge time.Duration
}

// Log is a client of the log of one space. It is safe for concurrent use. A
// process should have one per space, so that commits are grouped.
type Log struct {
	b      store.Backend
	space  string
	host   string
	state  State
	writer ID // of this instance, never used again

	retry      retry
	batchBytes int
	clock      func() stamp
	rootMaxAge time.Duration

	// lane is held by whoever moves the state forward or writes segments. It
	// guards the fields below. root, rootAt and pending are also only changed
	// under mu, so that either one is enough to read them.
	lane   chan struct{}
	root   *StoredRoot
	rootAt stamp // when the request for root was sent
	listed stamp // when a listing last showed no gap after the position
	// gap is the first segment that was lost, or 0. Nothing may be committed then:
	// nobody who is past the gap would ever read it.
	gap     uint64
	pos     Position
	pending *pending
	turns   turns

	given numbers // has its own lock

	mu      sync.Mutex
	queue   list.List // of *Ticket
	streams map[ID]*stream
	settled map[ID]uint64
	closed  bool

	wake   chan struct{}
	ctx    context.Context
	cancel context.CancelFunc
	done   chan struct{}
}

// pending is a segment whose PUT was started. Until its fate is known no other
// segment may be written: its transactions could otherwise land twice.
type pending struct {
	seg  *Segment
	ids  map[TxnID]bool // of seg
	body []byte
	open bool // it may be in the log, or arrive there later
}

func newPending(seg *Segment, body []byte) *pending {
	p := &pending{seg: seg, body: body, ids: make(map[TxnID]bool, len(seg.Txns))}
	for i := range seg.Txns {
		p.ids[seg.Txns[i].ID] = true
	}
	return p
}

func (p *pending) has(id TxnID) bool { return p != nil && p.ids[id] }

// stream is what the Log knows about the transactions of one TxnID.Stream.
type stream struct {
	queued list.List // of *Ticket, those in Log.queue
	// failed has the numbers that ended without an outcome and were not
	// submitted again yet. Nothing above the first one may go ahead.
	failed failures
}

// Request is a transaction to commit: all of Ops or nothing.
type Request struct {
	ID  TxnID
	Ops []Op
	// Resubmit says that this ID was submitted before, by this process or an
	// earlier one, and that the outcome is not known. Without it a failure would
	// be reported as definite although the earlier attempt may have landed or
	// still be on its way. It makes refusals more expensive.
	Resubmit bool
}

// Result describes a committed transaction.
type Result struct {
	Seq uint64
	// Duplicate is set if an earlier submission of the same ID had landed. This
	// one changed nothing and Effects is nil.
	Duplicate bool
	// Effects has one entry per operation.
	Effects []Effect
}

// Ticket is a submitted transaction.
type Ticket struct {
	l     *Log
	req   Request
	taken bool // was part of a batch; guarded by l.mu
	// Places in Log.queue and stream.queued.
	inQueue, inStream *list.Element
	done              chan struct{}
	res               Result
	err               error
}

func (t *Ticket) finish(res Result, err error) {
	t.res, t.err = res, err
	close(t.done)
}

// Open connects state to the log of a space. It reads ROOT (one GET) but does
// not catch up. An empty state is initialised. It returns ErrNoLog if the space
// has no log, ErrNeedCheckpoint if state is behind the truncated log, and
// ErrForked if state belongs to another log.
func Open(ctx context.Context, cfg Config) (*Log, error) { return open(ctx, cfg, nil) }

func open(ctx context.Context, cfg Config, tune func(*Log)) (*Log, error) {
	if cfg.RootMaxAge == 0 {
		cfg.RootMaxAge = RootMaxAge
	}
	if cfg.RootMaxAge < 0 || cfg.RootMaxAge > RootMaxAge {
		return nil, fmt.Errorf("metalog: ROOT cannot be trusted for %v, at most %v", cfg.RootMaxAge, RootMaxAge)
	}
	l := &Log{
		b: cfg.Backend, space: cfg.Space, host: cleanHost(cfg.Host), state: cfg.State, writer: NewID(),
		retry: defaultRetry, batchBytes: defaultBatchBytes, clock: now, rootMaxAge: cfg.RootMaxAge,
		lane: make(chan struct{}, 1), wake: make(chan struct{}, 1), done: make(chan struct{}),
		streams: map[ID]*stream{}, settled: map[ID]uint64{}, given: numbers{keep: keepNumbers},
	}
	if tune != nil {
		tune(l)
	}
	var err error
	if l.pos, err = l.Position(ctx); err != nil {
		return nil, err
	}
	l.rootAt = l.clock()
	if l.root, err = LoadRoot(ctx, l.b, l.space); err != nil {
		return nil, err
	}
	if l.pos == (Position{}) {
		if err := l.state.Init(ctx, l.root.LogID); err != nil {
			return nil, err
		}
		if l.pos, err = l.Position(ctx); err != nil {
			return nil, err
		}
	}
	if l.pos.LogID != l.root.LogID {
		return nil, fmt.Errorf("%w: state is of log %s, the space has %s", ErrForked, l.pos.LogID, l.root.LogID)
	}
	if err := l.checkRoot(ctx, l.pos.Seq+1, time.Time{}); err != nil {
		return nil, err
	}
	l.ctx, l.cancel = context.WithCancel(context.Background())
	go l.run()
	return l, nil
}

// Close stops the Log. It waits for submitted transactions until ctx ends;
// those still open then get ErrOutcomeUnknown or ErrClosed.
func (l *Log) Close(ctx context.Context) error {
	l.mu.Lock()
	l.closed = true
	l.mu.Unlock()
	l.kick()
	select {
	case <-l.done:
		return nil
	case <-ctx.Done():
	}
	l.cancel()
	<-l.done
	return ctx.Err()
}

// Commit submits a transaction and waits for its outcome.
//
//   - nil: it is in the log and in the local state.
//   - *RejectError: refused; it is not in the log and will not be.
//   - ErrTxnSettled: its stream was marked as settled beyond it, see Settled.
//     Somebody has noted its outcome, which may be that it landed. This call
//     changed nothing.
//   - ErrOutcomeUnknown: it may be in the log or arrive there later. Submit the
//     same ID again, with Resubmit, to find out.
//   - any other error: it is not in the log and will not be, unless it is
//     submitted again.
//
// Exactly one of these holds. The first three are outcomes. The others leave the
// transaction to be submitted again, see Submit. If ctx ends first, the error
// also wraps ctx.Err(), and the commit goes on in the background if it had
// started.
func (l *Log) Commit(ctx context.Context, req Request) (Result, error) {
	return l.Submit(req).Wait(ctx)
}

// Submit queues a transaction. Transactions take effect in the order of their
// Submit calls, and those queued while a segment is being written share the
// next one.
//
// A transaction may build on earlier ones of its stream that have no outcome
// yet, so it must never land without them. If one ends without an outcome,
// because the commit failed or its caller gave up waiting, then all later ones
// of the stream fail too. New ones with a higher N get ErrOutOfOrder until the
// failed ones have been submitted again, in the order of N. A caller that wants
// to drop a failed one for good says so with Settled, or uses a new stream. There
// is no such rule between streams.
func (l *Log) Submit(req Request) *Ticket {
	t := &Ticket{l: l, req: req, done: make(chan struct{})}
	if req.ID.Stream.IsZero() {
		t.finish(Result{}, &RejectError{-1, fmt.Errorf("%w: zero stream id", ErrInvalid)})
		return t
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.closed {
		t.finish(Result{}, unsure(req.Resubmit || l.pending.has(req.ID), ErrClosed))
		return t
	}
	s := l.streams[req.ID.Stream]
	if s == nil {
		s = &stream{}
		l.streams[req.ID.Stream] = s
	}
	if n, ok := s.failed.first(); ok && n < req.ID.N {
		l.fail(t, fmt.Errorf("%w: %d failed and has to come before %s", ErrOutOfOrder, n, req.ID))
		return t
	} else if ok && n == req.ID.N {
		s.failed.dropFirst()
	}
	t.inQueue, t.inStream = l.queue.PushBack(t), s.queued.PushBack(t)
	l.kick()
	return t
}

// Wait returns the outcome, see Commit.
func (t *Ticket) Wait(ctx context.Context) (Result, error) {
	select {
	case <-t.done:
		return t.res, t.err
	case <-ctx.Done():
	}
	l := t.l
	l.mu.Lock()
	defer l.mu.Unlock()
	select {
	case <-t.done:
		return t.res, t.err
	default:
	}
	err := fmt.Errorf("metalog: commit: %w", ctx.Err())
	if t.taken {
		return Result{}, unsure(true, err)
	}
	// What was queued behind t may build on it. None of that is in a batch yet,
	// as batches are made from the front.
	for e := t.inStream.Next(); e != nil; {
		o := e.Value.(*Ticket)
		e = e.Next()
		if o.req.ID.N > t.req.ID.N {
			l.fail(o, fmt.Errorf("%w: %s, which came before %s, was withdrawn", ErrOutOfOrder, t.req.ID, o.req.ID))
		}
	}
	l.fail(t, err)
	return t.res, t.err
}

// fail finishes t without an outcome, so that nothing after it in its stream may
// go ahead. l.mu is held.
func (l *Log) fail(t *Ticket, err error) {
	l.drop(t)
	s := l.streams[t.req.ID.Stream]
	if s == nil {
		s = &stream{}
		l.streams[t.req.ID.Stream] = s
	}
	s.failed.add(t.req.ID.N)
	t.finish(Result{}, unsure(t.req.Resubmit || l.pending.has(t.req.ID), err))
}

// drop takes t off the queue if it is there. l.mu is held.
func (l *Log) drop(t *Ticket) {
	if t.inQueue == nil {
		return
	}
	l.queue.Remove(t.inQueue)
	l.streams[t.req.ID.Stream].queued.Remove(t.inStream)
	t.inQueue, t.inStream = nil, nil
	l.forget(t.req.ID.Stream)
}

// forget removes a stream there is nothing to remember about. l.mu is held.
func (l *Log) forget(id ID) {
	if s := l.streams[id]; s != nil && s.queued.Len() == 0 && len(s.failed.heap) == 0 {
		delete(l.streams, id)
	}
}

// failures is a set of transaction numbers that gives the lowest one first. A
// whole queue may fail in any order, so adding must not cost more the more there
// are.
type failures struct {
	heap minHeap
	has  map[uint64]bool
}

func (f *failures) first() (n uint64, ok bool) {
	if len(f.heap) == 0 {
		return 0, false
	}
	return f.heap[0], true
}

func (f *failures) add(n uint64) {
	if !f.has[n] {
		set(&f.has, n, true)
		heap.Push(&f.heap, n)
	}
}

func (f *failures) dropFirst() { delete(f.has, heap.Pop(&f.heap).(uint64)) }

type minHeap []uint64

func (h minHeap) Len() int           { return len(h) }
func (h minHeap) Less(i, j int) bool { return h[i] < h[j] }
func (h minHeap) Swap(i, j int)      { h[i], h[j] = h[j], h[i] }
func (h *minHeap) Push(n any)        { *h = append(*h, n.(uint64)) }
func (h *minHeap) Pop() any {
	n := (*h)[len(*h)-1]
	*h = (*h)[:len(*h)-1]
	return n
}

// Settled tells the log that the caller has durably noted the outcome of every
// transaction of stream below n and will never submit one of them again. The
// next segment carries this, and all states then forget those transactions.
// Transactions that failed and are below n no longer hold up later ones.
func (l *Log) Settled(stream ID, n uint64) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if !stream.IsZero() && n > l.settled[stream] {
		l.settled[stream] = n
	}
	if s := l.streams[stream]; s != nil {
		for first, ok := s.failed.first(); ok && first < n; first, ok = s.failed.first() {
			s.failed.dropFirst()
		}
		l.forget(stream)
	}
}

// Position returns how far the state is. It asks only the state and never waits
// for a commit.
func (l *Log) Position(ctx context.Context) (pos Position, err error) {
	err = l.state.View(ctx, func(v View) (err error) {
		pos, err = v.Position()
		return err
	})
	return pos, err
}

// HasNew reports whether the log has segments the state lacks, which may be one
// that a running commit is about to apply. It costs one HEAD request. Only when
// ROOT has to be read again, every RootMaxAge, does it wait for a running commit.
// It returns ErrNeedCheckpoint if the state is too far behind.
func (l *Log) HasNew(ctx context.Context) (bool, error) {
	pos, err := l.Position(ctx)
	if err != nil {
		return false, err
	}
	l.mu.Lock()
	root, at := l.root, l.rootAt
	l.mu.Unlock()
	if l.fresh(root, at, time.Time{}) && pos.LogID == root.LogID {
		if err := aboveFloor(root, pos.Seq+1); err != nil {
			return false, err
		}
		found, date, err := l.exists(ctx, pos.Seq+1)
		if err != nil || l.fresh(root, at, date) {
			return found, err
		}
	}
	if err := l.enter(ctx); err != nil {
		return false, err
	}
	defer l.leave()
	if err := l.refresh(ctx); err != nil {
		return false, err
	}
	return l.hasNew(ctx)
}

// CatchUp applies all segments the state lacks. It costs one GET if there are
// none, and up to four more than there are segments if a few are new; see "Costs"
// in the package doc for the rest. It waits for a running commit, which takes
// minutes while the network is down. After an error the state holds a prefix of the
// log, and calling CatchUp again continues from there.
func (l *Log) CatchUp(ctx context.Context) error {
	if err := l.enter(ctx); err != nil {
		return err
	}
	defer l.leave()
	if err := l.refresh(ctx); err != nil {
		return err
	}
	return l.catchUp(ctx)
}

// refresh takes over the position of the state if that is ahead of what the Log
// knows. This is so after a checkpoint was loaded into it, and after an Apply
// that reported an error although it had committed.
func (l *Log) refresh(ctx context.Context) error {
	pos, err := l.Position(ctx)
	switch {
	case err != nil:
		return err
	case pos == l.pos:
		return nil
	case pos.LogID != l.pos.LogID || pos.Seq <= l.pos.Seq:
		return fmt.Errorf("%w: state is at %+v, the log client at %+v", ErrForked, pos, l.pos)
	}
	l.given.clear() // nobody has seen what is in the segments between
	l.moved(pos)
	return nil
}

// moved notes that the state is at pos now. A pending segment up to there has
// lost or won its place, and the state knows which.
func (l *Log) moved(pos Position) {
	l.pos = pos
	if l.pending != nil && l.pending.seg.Seq <= pos.Seq {
		l.setPending(nil)
	}
}

func (l *Log) setPending(p *pending) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.pending = p
}

func (l *Log) enter(ctx context.Context) error {
	select {
	case l.lane <- struct{}{}:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (l *Log) leave() { <-l.lane }

func (l *Log) kick() {
	select {
	case l.wake <- struct{}{}:
	default:
	}
}

// run commits whatever is queued, one segment at a time.
func (l *Log) run() {
	defer close(l.done)
	defer l.cancel()
	for {
		l.mu.Lock()
		waiting, closed := l.queue.Len(), l.closed
		l.mu.Unlock()
		if waiting == 0 {
			if closed {
				return
			}
			// Look at the queue again either way: when Close cancels ctx, something
			// may have been submitted just before.
			select {
			case <-l.wake:
			case <-l.ctx.Done():
			}
			continue
		}
		// Without the lane while waiting, so that readers are not held up.
		if l.enter(l.ctx) == nil {
			pause := l.turns.pause(time.Now())
			linger := l.turns.linger()
			l.leave()
			_ = sleep(l.ctx, max(pause, linger))
			if l.enter(l.ctx) == nil {
				l.round(pause > 0)
				l.leave()
				continue
			}
		}
		l.failAll(ErrClosed)
	}
}

// round makes one attempt to commit what is queued. If another writer is
// faster, the transactions stay queued for the next round.
func (l *Log) round(paused bool) {
	b, done, err := l.commit(l.ctx, paused)
	switch {
	case err != nil:
		if l.ctx.Err() != nil {
			err = fmt.Errorf("%w: %w", ErrClosed, err)
		}
		// Also those that were not in the batch: they may build on it, and must
		// not overtake it while its callers decide to submit it again.
		l.failAll(err)
	case done:
		l.finish(b)
	}
}

// failAll ends everything that is queued without an outcome.
func (l *Log) failAll(err error) {
	err = fmt.Errorf("metalog: commit: %w", err)
	l.mu.Lock()
	defer l.mu.Unlock()
	for e := l.queue.Front(); e != nil; e = l.queue.Front() {
		l.fail(e.Value.(*Ticket), err)
	}
}

// finish hands out the outcomes of a batch.
func (l *Log) finish(b *batch) {
	l.mu.Lock()
	defer l.mu.Unlock()
	for i, t := range b.tickets {
		l.drop(t)
		t.finish(b.outcomes[i].res, b.outcomes[i].err)
	}
}

type outcome struct {
	res Result
	err error
}

// batch is a prefix of the queue and what became of it, provided that seg is
// the next segment of the log, or, without seg, that the state is up to date.
type batch struct {
	tickets  []*Ticket
	outcomes []outcome
	refused  bool // some outcomes are refusals
	next     *pending
	judged   int // how many transactions came before the first that lacks something
}

// commit makes a batch out of the queue and tries to get it into the log. The
// outcomes of the batch are final if done. If err is not nil, l.pending says
// which transactions may still land.
func (l *Log) commit(ctx context.Context, paused bool) (b *batch, done bool, err error) {
	if err := l.refresh(ctx); err != nil {
		return nil, false, err
	}
	if l.gap != 0 {
		if err := l.catchUp(ctx); err != nil { // unless it was repaired
			return nil, false, err
		}
	}
	if l.pending != nil {
		if _, err := l.settle(ctx); err != nil {
			return nil, false, err
		}
	}
	if paused { // others had time to write
		if err := l.chase(ctx); err != nil {
			return nil, false, err
		}
	}
	if err := l.checkRoot(ctx, l.pos.Seq+1, time.Time{}); err != nil {
		return nil, false, err
	}
	if b, err = l.buildLoaded(ctx); err != nil {
		if errors.Is(err, errMoved) { // a checkpoint was loaded this moment
			err = l.refresh(ctx)
		}
		return nil, false, err
	}
	if b.next != nil {
		l.setPending(b.next)
		done, err = l.settle(ctx)
		return b, done, err
	}
	if !b.refused {
		return b, true, nil
	}
	// Do not refuse anything because of an old state.
	judged := l.pos
	err = l.catchUp(ctx)
	return b, l.pos == judged, err
}

// chase catches up when a few segments are probably missing. It asks for the next
// ones at once, which takes half the time of looking first.
func (l *Log) chase(ctx context.Context) error {
	if end, err := l.walk(ctx, chaseAhead); end || err != nil {
		return err
	}
	return l.readRest(ctx)
}

// walk reads the segments after the position without a listing, in rounds of the
// given sizes, and applies them. It stops at the first that does not exist; end
// says that the log has no more. Otherwise readRest has to go on.
//
// A segment is only applied once the answer for the one after it is there, see
// continues. The last one of the last round is therefore left for readRest.
func (l *Log) walk(ctx context.Context, rounds ...int) (end bool, err error) {
	if err := l.checkRoot(ctx, l.pos.Seq+1, time.Time{}); err != nil {
		return false, err
	}
	var held *fetched // decoded, but not applied
	apply := func() error {
		if held == nil {
			return nil
		}
		f := *held
		held = nil
		if err := l.advance(ctx, f); err != nil {
			return err
		}
		l.turns.landed(f.seg.Seq, f.seg.Writer, f.seg.Writer == l.writer, time.Now())
		return nil
	}
	for _, n := range rounds {
		first := l.pos.Seq + 1
		if held != nil {
			first++
		}
		got := l.read(ctx, first, n)
		for i := range got {
			f := &got[i]
			switch {
			case errors.Is(f.err, errNoRoom):
				return false, nil
			case store.IsNotFound(f.err):
				if err := apply(); err != nil {
					return false, err
				}
				// Or it was deleted. ROOT says so long before that happens.
				if err := l.checkRoot(ctx, l.pos.Seq+1, f.at); err != nil {
					return false, err
				}
				if slices.ContainsFunc(got[i+1:], fetched.exists) {
					// Lost, or both appeared while the answers were under way.
					l.listed = stamp{}
					return true, l.readRest(ctx)
				}
				return true, nil
			case f.err != nil && !f.exists():
				return false, f.err
			}
			if held != nil && !f.continues(held.seg) {
				return false, l.foundGap(ctx, held.seg.Seq)
			}
			if err := apply(); err != nil {
				return false, err
			}
			// One at a time, because a segment can be far larger when decoded.
			if f.decode(); f.err != nil {
				return false, f.err
			}
			held = f
		}
	}
	return false, nil
}

// buildLoaded is build for a state that may lack parts. Nothing is judged
// without them: it loads what is missing and starts again. That ends, because a
// state must keep what it was asked to load. If it does not know that much
// later, it never will. The limit is for a transaction that always needs something
// else, and not for a long queue, which needs many rounds but gets on.
func (l *Log) buildLoaded(ctx context.Context) (*batch, error) {
	asked := map[NotLoadedError]bool{}
	judged := 0 // the furthest that any round came
	for rounds := 0; ; rounds++ {
		b, missing, err := l.build(ctx)
		if err != nil || len(missing) == 0 {
			return b, err
		}
		loader, ok := l.state.(Loader)
		if !ok {
			return nil, missing[0]
		}
		if b.judged > judged {
			rounds, judged = 0, b.judged
		}
		if asked[*missing[0]] || rounds == maxLoads {
			return nil, fmt.Errorf("metalog: loading gets nowhere: %w", missing[0])
		}
		for _, m := range missing {
			asked[*m] = true
		}
		if err := loader.Load(ctx, missing); err != nil {
			return nil, fmt.Errorf("metalog: load: %w", err)
		}
	}
}

var errMoved = errors.New("metalog: the state moved during a commit")

// build resolves queued transactions against the state and encodes the next
// segment. It changes nothing but the taken marks. If missing is not empty, there
// is no batch until the state has loaded that.
func (l *Log) build(ctx context.Context) (b *batch, missing []*NotLoadedError, err error) {
	l.mu.Lock()
	queue, settled := make([]*Ticket, 0, l.queue.Len()), maps.Clone(l.settled)
	for e := l.queue.Front(); e != nil; e = e.Next() {
		queue = append(queue, e.Value.(*Ticket))
	}
	l.mu.Unlock()

	b = &batch{}
	err = l.state.View(ctx, func(v View) error {
		pos, err := v.Position()
		if err != nil {
			return err
		}
		if pos != l.pos {
			return errMoved
		}
		seq := pos.Seq + 1
		state := &layer{base: v}
		enc := newEncoder()
		floors, err := l.newFloors(state, settled)
		if err != nil {
			return err
		}
		if err := enc.floors(floors); err != nil {
			return err
		}
		publish := false
		for _, t := range queue {
			if enc.bodyLen() >= l.batchBytes {
				break
			}
			if !l.take(t) {
				continue
			}
			out, fits, err := l.admit(state, enc, t.req, seq)
			var m *NotLoadedError
			if errors.As(err, &m) {
				// See what the others need, to load it all at once. Now and then that is
				// an inode that a transaction before it would have made. Asking for it
				// is a waste, but one load for each would take far longer.
				if len(missing) == 0 {
					b.judged = len(b.tickets)
				}
				missing = appendMissing(missing, m)
				missing = l.appendNumbers(missing, state, t.req.Ops)
				if len(missing) >= maxMissing {
					return nil
				}
				continue
			}
			if err != nil {
				return err
			}
			if !fits {
				break
			}
			b.tickets, b.outcomes = append(b.tickets, t), append(b.outcomes, out)
			if out.err != nil {
				b.refused = true
				// An earlier process may have a segment with this transaction on
				// its way to seq. Taking seq is the only way to rule that out.
				publish = publish || t.req.Resubmit
			}
		}
		if len(missing) > 0 || enc.txns == 0 && !publish {
			return nil
		}
		h := Header{Seq: seq, Created: time.Now().UnixMilli(), Writer: l.writer, Nonce: NewID(), Prev: pos.Nonce}
		body, err := enc.seal(h)
		if err != nil {
			return err
		}
		// Use what a reader will see, and find out before publishing if a
		// reader could not.
		seg, err := DecodeSegment(body, seq)
		if err != nil {
			return fmt.Errorf("metalog: own segment does not decode: %v", err)
		}
		b.next = newPending(seg, body)
		return nil
	})
	return b, missing, err
}

// appendNumbers adds the inodes that ops create to missing if nobody can say
// whether they exist. After a restart there may be thousands, too many to load one
// by one.
func (l *Log) appendNumbers(missing []*NotLoadedError, v View, ops []Op) []*NotLoadedError {
	for _, op := range ops {
		c, ok := op.(*Create)
		if !ok || len(missing) >= maxMissing || l.given.has(c.Inode.Ino) {
			continue
		}
		var m *NotLoadedError
		if _, err := v.Inode(c.Inode.Ino); errors.As(err, &m) {
			missing = appendMissing(missing, m)
		}
	}
	return missing
}

func appendMissing(missing []*NotLoadedError, m *NotLoadedError) []*NotLoadedError {
	if slices.ContainsFunc(missing, func(o *NotLoadedError) bool { return *o == *m }) {
		return missing
	}
	return append(missing, m)
}

// take marks t as sent, so that its caller can no longer withdraw it. It
// returns false if that has happened already. This has to come before anything
// of t goes into a segment.
func (l *Log) take(t *Ticket) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	select {
	case <-t.done:
		return false
	default:
		t.taken = true
		return true
	}
}

// newFloors applies the settled marks the state does not have yet.
func (l *Log) newFloors(state *layer, settled map[ID]uint64) ([]Floor, error) {
	var floors []Floor
	for stream, n := range settled {
		cur, err := state.Floor(stream)
		if err != nil {
			return nil, err
		}
		if n <= cur {
			l.mu.Lock()
			if l.settled[stream] <= cur {
				delete(l.settled, stream)
			}
			l.mu.Unlock()
		} else if len(floors) < maxFloorsPerSeg {
			floors = append(floors, Floor{stream, n})
			if err := state.SetFloor(stream, n); err != nil {
				return nil, err
			}
		}
	}
	return floors, nil
}

// admit adds one transaction to the batch. fits is false if it has to wait for
// the next segment. An error means the state could not be read.
func (l *Log) admit(state *layer, enc *encoder, req Request, seq uint64) (out outcome, fits bool, err error) {
	refuse := func(err error) (outcome, bool, error) {
		var r *RejectError
		if !errors.As(err, &r) {
			r = &RejectError{-1, err}
		}
		return outcome{err: r}, true, nil
	}
	floor, err := state.Floor(req.ID.Stream)
	if err != nil {
		return out, false, err
	}
	if req.ID.N < floor {
		// Not a refusal: the transaction may have landed before it was settled. As
		// every segment from here on builds on the floor, it cannot land any more.
		return outcome{err: fmt.Errorf("%w: %s", ErrTxnSettled, req.ID)}, true, nil
	}
	old, err := state.TxnSeq(req.ID)
	if err != nil {
		return out, false, err
	}
	if old != 0 {
		return outcome{res: Result{Seq: old, Duplicate: true}}, true, nil
	}
	r := newResolver(l.host, time.Now(), state)
	r.unused = l.given.has
	effects, err := r.run(req.Ops)
	if err != nil {
		var rej *RejectError
		if errors.As(err, &rej) {
			return refuse(err)
		}
		return out, false, err
	}
	first := enc.txns == 0
	if err := enc.txn(&Txn{ID: req.ID, Records: r.recs}); err != nil {
		if errors.Is(err, ErrTooLarge) && !first {
			return out, false, nil
		}
		return refuse(err)
	}
	r.tx.mergeInto(state)
	if err := state.PutTxn(req.ID, seq); err != nil {
		return out, false, err
	}
	return outcome{res: Result{Seq: seq, Effects: effects}}, true, nil
}

// settle finds out what becomes of l.pending, and moves the state over the
// segment that is stored at its place. won says whether that is the pending
// one. After an error l.pending is still set if it may land.
func (l *Log) settle(ctx context.Context) (won bool, err error) {
	p := l.pending
	key := SegmentKey(l.space, p.seg.Seq)
	stop := func() {} // the request beside the PUT; it does not outlive this call
	defer func() { stop() }()
	for n := 1; ; n++ {
		var sent time.Time // the last attempt: an outage says nothing about the usual time
		var ahead chan fetched
		_, at, open, err := putDecided(ctx, l.retry, func(pctx context.Context) (string, error) {
			stop()
			// Hours may lie between two attempts, and the drive may have been removed
			// or made again since. Our segment would then be a stray one, which can
			// make a new drive unreadable. An error here says nothing about earlier
			// attempts, so p stays pending if it was open.
			if err := l.checkRoot(pctx, p.seg.Seq, time.Time{}); err != nil {
				return "", err
			}
			// If the segment that belongs here was lost, the PUT succeeds, but nobody
			// who has read the log further will see ours. The segment after it shows
			// that. It was there before, so it can be asked for at the same time. Each
			// attempt asks again.
			actx, cancel := context.WithCancel(ctx)
			answer, ended := make(chan fetched, 1), make(chan struct{})
			ahead, stop = answer, func() { cancel(); <-ended }
			go func() {
				defer close(ended)
				answer <- l.fetchRaw(actx, p.seg.Seq+1, nil)
			}()
			sent = time.Now()
			return l.b.PutIfAbsent(pctx, key, p.body)
		})
		p.open = p.open || open
		f := fetched{seg: p.seg, head: p.seg.Header, at: at}
		var after fetched // the segment behind it
		switch {
		case err == nil:
			l.turns.put(time.Since(sent))
			after = <-ahead
		case store.IsPreconditionFailed(err):
			// Something is there. It may be ours: from an attempt whose answer
			// was lost, or from a request that was repeated on the way.
			start := time.Now()
			// A loser is often further behind than one segment. Look at the next
			// one too, or it would run after the others and never win.
			peek := make(chan fetched, 1)
			go func() { peek <- l.fetchRaw(ctx, p.seg.Seq+1, nil) }()
			f = l.fetch(ctx, p.seg.Seq)
			after = <-peek
			if err := f.err; err != nil {
				if h := f.head; h.Nonce != (ID{}) && !(h.Nonce == p.seg.Nonce && h.Writer == p.seg.Writer) {
					l.setPending(nil) // another's, in a format we cannot read
					return false, err
				}
				p.open = true
				if errors.Is(err, ErrCorrupt) || errors.Is(err, ErrUnsupported) {
					return false, err
				}
				if store.IsNotFound(err) { // deleted since? then ROOT says so
					if err := l.reloadRoot(ctx, p.seg.Seq); err != nil {
						return false, err
					}
				}
				if l.retry.wait(ctx, n) {
					continue
				}
				return false, err
			}
			l.turns.get(time.Since(start))
		default:
			if !p.open {
				l.setPending(nil)
			}
			return false, err
		}
		if !after.exists() && !store.IsNotFound(after.err) {
			after = l.fetchRaw(ctx, p.seg.Seq+1, nil)
		}
		seg := f.seg
		won := seg.Nonce == p.seg.Nonce && seg.Writer == p.seg.Writer
		p.open = p.open || won
		if !after.continues(seg) {
			err := l.foundGap(ctx, seg.Seq)
			if !p.open {
				l.setPending(nil)
			}
			return false, err
		}
		if after.head.Nonce == (ID{}) && !store.IsNotFound(after.err) && (won || !after.exists()) {
			// Not known, so this is not done. Ask again as after a lost answer.
			// Another's segment is not applied either: it may be in a gap, and it may
			// be ours from before a restart, which would then count as done.
			if !after.exists() && l.retry.wait(ctx, n) {
				continue
			}
			if !p.open {
				l.setPending(nil)
			}
			return false, after.err
		}
		if !l.fresh(l.root, l.rootAt, after.at) {
			f.at = after.at // there may be none because it was truncated since
		}
		if err := l.advance(ctx, f); err != nil {
			return won, err
		}
		l.turns.landed(seg.Seq, seg.Writer, won, time.Now())
		if after.exists() {
			// Nothing is pending any more, so if this fails the next round will
			// find out.
			_ = l.chase(ctx)
		}
		return won, nil
	}
}

// advance applies the segment after the current position. Every segment goes
// through here, the Log's own included.
func (l *Log) advance(ctx context.Context, f fetched) error {
	seg := f.seg
	mine := seg.Writer == l.writer
	if mine && (l.pending == nil || l.pending.seg.Nonce != seg.Nonce) {
		return fmt.Errorf("%w: segment %d", ErrWriterReused, seg.Seq)
	}
	// A segment is part of the history only if it was not created in the place
	// of a deleted one. This also covers the Log's own PUT, because here it is
	// already done.
	if err := l.checkRoot(ctx, seg.Seq, f.at); err != nil {
		return err
	}
	if err := l.state.Apply(ctx, seg); err != nil {
		return fmt.Errorf("metalog: apply segment %d: %w", seg.Seq, err)
	}
	l.given.used(seg)
	l.moved(Position{LogID: l.pos.LogID, Seq: seg.Seq, Nonce: seg.Nonce})
	return nil
}

// checkRoot returns ErrNeedCheckpoint if segment seq may have been deleted. It
// reads ROOT again if the known one is too old to say. at is the server's time of
// the answer that the caller wants to rely on, or zero if there is none. ROOT is
// read only once here: a server whose time makes no sense costs one request more
// for each answer, but holds up nothing.
func (l *Log) checkRoot(ctx context.Context, seq uint64, at time.Time) error {
	if !l.fresh(l.root, l.rootAt, at) {
		return l.reloadRoot(ctx, seq)
	}
	return aboveFloor(l.root, seq)
}

// fresh reports whether root, which was requested at sent, says what an answer
// from the server at the time at is worth. No clock may see rootMaxAge between
// them. The local ones can all stand still, in a virtual machine that is paused.
// The server's cannot, but it may not have told.
func (l *Log) fresh(root *StoredRoot, sent stamp, at time.Time) bool {
	age, ok := l.clock().since(sent)
	if !ok || age >= l.rootMaxAge {
		return false
	}
	if at.IsZero() || root.At.IsZero() {
		return true
	}
	age = at.Sub(root.At)
	return age > -backwards && age < l.rootMaxAge
}

func aboveFloor(root *StoredRoot, seq uint64) error {
	if root.LogFloor > seq {
		return fmt.Errorf("%w: segment %d is below the floor %d", ErrNeedCheckpoint, seq, root.LogFloor)
	}
	return nil
}

// reloadRoot reads ROOT. If that fails, or if it is not one for this Log, the known
// one is not trusted any more either: on a machine whose clocks stand still it would
// seem new for ever, and each call could send another segment.
func (l *Log) reloadRoot(ctx context.Context, seq uint64) error {
	at := l.clock()
	root, err := LoadRoot(ctx, l.b, l.space)
	if err == nil && root.LogID != l.pos.LogID {
		err = fmt.Errorf("%w: the space now has log %s", ErrForked, root.LogID)
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	if err != nil {
		l.rootAt = stamp{}
		return err
	}
	l.root, l.rootAt = root, at
	return aboveFloor(root, seq)
}

func (l *Log) hasNew(ctx context.Context) (bool, error) {
	if err := l.checkRoot(ctx, l.pos.Seq+1, time.Time{}); err != nil {
		return false, err
	}
	found, at, err := l.exists(ctx, l.pos.Seq+1)
	if err != nil {
		return false, err
	}
	if err := l.checkRoot(ctx, l.pos.Seq+1, at); err != nil {
		return false, err
	}
	return found, nil
}

func (l *Log) exists(ctx context.Context, seq uint64) (found bool, at time.Time, err error) {
	var date store.ServerTime
	_, err = l.b.Stat(store.WithServerTime(ctx, &date), SegmentKey(l.space, seq))
	if store.IsNotFound(err) {
		return false, date.Time(), nil
	}
	return err == nil, date.Time(), err
}

// fetched is the answer to the request for a segment.
type fetched struct {
	seq  uint64
	raw  []byte
	seg  *Segment  // nil until decode
	head Header    // set if the frame is intact, even if the rest cannot be decoded
	at   time.Time // the server's, or zero
	err  error
}

// exists reports whether there is an object, readable or not.
func (f fetched) exists() bool {
	return f.err == nil || errors.Is(f.err, errNoRoom) || errors.Is(f.err, ErrCorrupt) || errors.Is(f.err, ErrUnsupported)
}

// continues reports whether f can be the segment after seg. If not, seg is in the
// place of another one that was lost. Without a readable f there is no telling.
func (f fetched) continues(seg *Segment) bool {
	return f.head.Nonce == (ID{}) || f.head.Prev == seg.Nonce
}

func (f *fetched) decode() {
	if f.err == nil {
		f.seg, f.err = DecodeSegment(f.raw, f.seq)
		f.raw = nil
	}
}

// fetch reads one segment.
func (l *Log) fetch(ctx context.Context, seq uint64) fetched {
	f := l.fetchRaw(ctx, seq, nil)
	f.decode()
	return f
}

// fetchRaw is fetch without decoding more than the header. room may refuse to
// have the segment read because of its size; nil does not.
func (l *Log) fetchRaw(ctx context.Context, seq uint64, room func(int64) bool) fetched {
	ctx, cancel := context.WithTimeout(ctx, fetchTimeout)
	defer cancel()
	if room == nil {
		room = func(int64) bool { return true }
	}
	var date store.ServerTime
	raw, _, err := readObjectIf(store.WithServerTime(ctx, &date), l.b, SegmentKey(l.space, seq), maxObject, room)
	f := fetched{seq: seq, raw: raw, at: date.Time(), err: err}
	if err == nil {
		if f.head, err = DecodeHeader(raw); err != nil {
			f.err = fmt.Errorf("segment %d: %w", seq, err)
		}
	}
	return f
}

// read asks for n segments at once. Those that would take more than fetchBytes
// together are not read, except the first.
func (l *Log) read(ctx context.Context, first uint64, n int) []fetched {
	got := make([]fetched, n)
	var used atomic.Int64
	var wg sync.WaitGroup
	for i := range got {
		wg.Go(func() {
			got[i] = l.fetchRaw(ctx, first+uint64(i), func(size int64) bool {
				return used.Add(size) <= fetchBytes || i == 0
			})
		})
	}
	wg.Wait()
	return got
}

// foundGap is called when segment seq, the next one, is missing or in the place of
// another although later ones exist. ROOT may say that it was truncated. If not,
// the result is ErrGap, and nothing is committed until that is repaired.
func (l *Log) foundGap(ctx context.Context, seq uint64) error {
	l.listed = stamp{} // the next catch-up must not take this for the end
	if err := l.reloadRoot(ctx, seq); err != nil {
		return err
	}
	l.gap = seq
	return fmt.Errorf("%w: segment %d was lost, there are later ones", ErrGap, seq)
}

// checkGap returns ErrGap if the known gap is still there. It costs no LIST.
func (l *Log) checkGap(ctx context.Context) error {
	if l.gap == l.pos.Seq+1 {
		// ROOT may have a better reason to stop than what is found here.
		if err := l.checkRoot(ctx, l.gap, time.Time{}); err != nil {
			return err
		}
		got := l.read(ctx, l.gap, 2)
		seg, after := got[0], got[1]
		switch {
		case store.IsNotFound(seg.err),
			seg.err == nil && !after.continues(&Segment{Header: seg.head}):
			return l.foundGap(ctx, l.gap)
		case seg.err != nil:
			return seg.err
		case !after.exists() && !store.IsNotFound(after.err):
			return after.err
		}
	}
	l.gap = 0 // repaired, or a checkpoint from behind it was loaded
	return nil
}

// catchUp applies what is new. LIST is far scarcer than GET where requests are
// limited, and only worth it if there is a lot to read. But a GET that finds
// nothing cannot tell the end of the log from a segment that was lost. So the log
// is also listed the first time and then every listMaxAge.
func (l *Log) catchUp(ctx context.Context) error {
	if l.gap != 0 {
		if err := l.checkGap(ctx); err != nil {
			return err
		}
	}
	if age, ok := l.clock().since(l.listed); ok && age < listMaxAge {
		if end, err := l.walk(ctx, 1, 2, chaseAhead); end || err != nil {
			return err
		}
	}
	return l.readRest(ctx)
}

// readRest lists the segments after the position and applies them.
func (l *Log) readRest(ctx context.Context) error {
	prefix := LogPrefix(l.space)
	for {
		if err := l.checkRoot(ctx, l.pos.Seq+1, time.Time{}); err != nil {
			return err
		}
		start := l.clock()
		objs, err := l.b.ListAfter(ctx, prefix, SegmentKey(l.space, l.pos.Seq), listPage)
		if err != nil {
			return fmt.Errorf("metalog: list segments: %w", err)
		}
		if len(objs) == 0 {
			l.listed = start
			return nil // and not truncated, or there would be later ones
		}
		n := 0
		for ; n < len(objs); n++ {
			seq, err := parseSeq(strings.TrimPrefix(objs[n].Key, prefix))
			if err != nil {
				return err
			}
			if seq != l.pos.Seq+1+uint64(n) {
				break
			}
		}
		if n == 0 {
			// A listing is not a snapshot: it can miss a segment and show the
			// next if both appear while it runs. Ask for the segment itself.
			f := l.fetch(ctx, l.pos.Seq+1)
			if store.IsNotFound(f.err) {
				return l.foundGap(ctx, l.pos.Seq+1)
			}
			if f.err != nil {
				return f.err
			}
			if after := l.fetchRaw(ctx, f.seq+1, nil); !after.continues(f.seg) {
				return l.foundGap(ctx, f.seq)
			} else if !after.exists() && !store.IsNotFound(after.err) {
				return after.err
			}
			if err := l.advance(ctx, f); err != nil {
				return err
			}
			continue
		}
		if n == len(objs) {
			// Now, and not when all is applied. A Log that cannot get past a segment
			// would otherwise list again each time.
			l.listed = start
		}
		full := n == listPage
		if err := l.applyRange(ctx, objs[:n], full); err != nil {
			return err
		}
		if n == len(objs) && !full {
			return nil
		}
	}
}

// parseSeq accepts exactly what SegmentKey produces.
func parseSeq(s string) (uint64, error) {
	seq, err := strconv.ParseUint(s, 16, 64)
	if err != nil || fmt.Sprintf("%016x", seq) != s {
		return 0, fmt.Errorf("%w: unexpected object %q among the segments", ErrUnsupported, s)
	}
	return seq, nil
}

// applyRange fetches consecutive segments in parallel and applies them in
// order. Slots and bytes are handed out in order too, so the segment that is
// needed next always has its share. As in walk, each is only applied when the one
// after it was seen. If there are more than objs, the last one is not.
func (l *Log) applyRange(ctx context.Context, objs []store.ObjectInfo, more bool) error {
	type job struct {
		weight int64
		out    chan fetched
	}
	g, ctx := errgroup.WithContext(ctx)
	bytes := semaphore.NewWeighted(fetchBytes)
	jobs := make(chan job, fetchParallel-1)
	first := l.pos.Seq + 1

	g.Go(func() error {
		defer close(jobs)
		for i, o := range objs {
			j := job{min(max(o.Size, 1), fetchBytes), make(chan fetched, 1)}
			if err := bytes.Acquire(ctx, j.weight); err != nil {
				return err
			}
			select {
			case jobs <- j:
			case <-ctx.Done():
				return ctx.Err()
			}
			g.Go(func() error {
				j.out <- l.fetch(ctx, first+uint64(i))
				return nil // the applier reports it, in order
			})
		}
		return nil
	})
	g.Go(func() error {
		var held *fetched
		apply := func() error {
			if held == nil {
				return nil
			}
			seg := held.seg
			if err := l.advance(ctx, *held); err != nil {
				return err
			}
			if len(objs) <= fetchParallel { // more than that is history
				l.turns.landed(seg.Seq, seg.Writer, seg.Writer == l.writer, time.Now())
			}
			return nil
		}
		for j := range jobs {
			var f fetched
			select {
			case f = <-j.out:
			case <-ctx.Done():
				return ctx.Err()
			}
			if f.err != nil && !f.exists() && !store.IsNotFound(f.err) {
				return f.err
			}
			if held != nil && !f.continues(held.seg) {
				return l.foundGap(ctx, held.seq)
			}
			if err := apply(); err != nil {
				return err
			}
			if store.IsNotFound(f.err) { // deleted since the listing
				return l.foundGap(ctx, f.seq)
			}
			if f.err != nil {
				return f.err
			}
			held = &f
			// Before it is applied, or a large one would keep out the next.
			bytes.Release(j.weight)
		}
		if more {
			return nil
		}
		return apply()
	})
	return g.Wait()
}
