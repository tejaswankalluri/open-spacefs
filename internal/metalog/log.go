package metalog

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"golang.org/x/sync/errgroup"
	"golang.org/x/sync/semaphore"

	"github.com/tejaswankalluri/open-spacefs/internal/store"
)

const (
	// RootMaxAge is how long a Log trusts the ROOT it has read.
	RootMaxAge = time.Hour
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
)

// Config says which log to open and where the local state is.
type Config struct {
	Backend store.Backend
	Space   string // already validated
	Host    string // used in the names of conflict copies
	State   State  // used by this Log only, except for View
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

	// lane is held by whoever moves the state forward or writes segments. It
	// guards the fields below. pending is also only changed under mu, so that
	// either one is enough to read it.
	lane    chan struct{}
	root    *StoredRoot
	rootAt  stamp // when the request for root was sent
	pos     Position
	pending *pending
	turns   turns

	mu      sync.Mutex
	queue   []*Ticket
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
	body []byte
	open bool // it may be in the log, or arrive there later
}

func (p *pending) has(id TxnID) bool {
	return p != nil && slices.ContainsFunc(p.seg.Txns, func(t Txn) bool { return t.ID == id })
}

// Request is a transaction to commit: all of Ops or nothing.
type Request struct {
	ID  TxnID
	Ops []Op
	// Resubmit says that this ID was submitted before, by this process or an
	// earlier one, and that the outcome is not known. Without it a failure would
	// be reported as definite although the earlier attempt may have landed or
	// still be on its way. It makes only refusals more expensive.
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
	done  chan struct{}
	res   Result
	err   error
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
	l := &Log{
		b: cfg.Backend, space: cfg.Space, host: cleanHost(cfg.Host), state: cfg.State, writer: NewID(),
		retry: defaultRetry, batchBytes: defaultBatchBytes, clock: now,
		lane: make(chan struct{}, 1), wake: make(chan struct{}, 1), done: make(chan struct{}),
		settled: map[ID]uint64{},
	}
	if tune != nil {
		tune(l)
	}
	position := func() error {
		return l.state.View(ctx, func(v View) (err error) {
			l.pos, err = v.Position()
			return err
		})
	}
	if err := position(); err != nil {
		return nil, err
	}
	var err error
	l.rootAt = l.clock()
	if l.root, err = LoadRoot(ctx, l.b, l.space); err != nil {
		return nil, err
	}
	if l.pos == (Position{}) {
		if err := l.state.Init(ctx, l.root.LogID); err != nil {
			return nil, err
		}
		if err := position(); err != nil {
			return nil, err
		}
	}
	if l.pos.LogID != l.root.LogID {
		return nil, fmt.Errorf("%w: state is of log %s, the space has %s", ErrForked, l.pos.LogID, l.root.LogID)
	}
	if err := l.checkRoot(ctx, l.pos.Seq+1); err != nil {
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
//   - ErrOutcomeUnknown: it may be in the log or arrive there later. Submit the
//     same ID again, with Resubmit, to find out.
//   - any other error: it is not in the log and will not be.
//
// Exactly one of these holds. If ctx ends first, the error also wraps
// ctx.Err(), and the commit goes on in the background if it had started.
func (l *Log) Commit(ctx context.Context, req Request) (Result, error) {
	return l.Submit(req).Wait(ctx)
}

// Submit queues a transaction. Transactions take effect in the order of their
// Submit calls, and those queued while a segment is being written share the
// next one. If one fails with anything but a *RejectError, all that were queued
// behind it fail too; submit them again in the same order.
func (l *Log) Submit(req Request) *Ticket {
	t := &Ticket{l: l, req: req, done: make(chan struct{})}
	if req.ID.Stream.IsZero() {
		t.finish(Result{}, &RejectError{-1, fmt.Errorf("%w: zero stream id", ErrInvalid)})
		return t
	}
	l.mu.Lock()
	closed, open := l.closed, req.Resubmit || l.pending.has(req.ID)
	if !closed {
		l.queue = append(l.queue, t)
	}
	l.mu.Unlock()
	if closed {
		t.finish(Result{}, unsure(open, ErrClosed))
		return t
	}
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
	l.queue = slices.DeleteFunc(l.queue, func(o *Ticket) bool { return o == t })
	t.finish(Result{}, unsure(t.req.Resubmit || l.pending.has(t.req.ID), err))
	return t.res, t.err
}

// Settled tells the log that the caller has durably noted the outcome of every
// transaction of stream below n and will never submit one of them again. The
// next segment carries this, and all states then forget those transactions.
func (l *Log) Settled(stream ID, n uint64) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if !stream.IsZero() && n > l.settled[stream] {
		l.settled[stream] = n
	}
}

// Position returns how far the state is.
func (l *Log) Position(ctx context.Context) (Position, error) {
	if err := l.enter(ctx); err != nil {
		return Position{}, err
	}
	defer l.leave()
	return l.pos, nil
}

// HasNew reports whether the log has segments the state lacks. It costs one
// HEAD request, plus a GET of ROOT every RootMaxAge, and waits for a running
// commit. It returns ErrNeedCheckpoint if the state is too far behind.
func (l *Log) HasNew(ctx context.Context) (bool, error) {
	if err := l.enter(ctx); err != nil {
		return false, err
	}
	defer l.leave()
	return l.hasNew(ctx)
}

// CatchUp applies all segments the state lacks. It costs one LIST per 1000
// segments and one GET per segment. After an error the state holds a prefix of
// the log, and calling CatchUp again continues from there.
func (l *Log) CatchUp(ctx context.Context) error {
	if err := l.enter(ctx); err != nil {
		return err
	}
	defer l.leave()
	return l.catchUp(ctx)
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
		waiting, closed := len(l.queue), l.closed
		l.mu.Unlock()
		if waiting == 0 {
			if closed {
				return
			}
			select {
			case <-l.wake:
			case <-l.ctx.Done():
				return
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
		l.finish(l.snapshot(), nil, ErrClosed)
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
		l.finish(l.snapshot(), nil, err)
	case done:
		l.finish(b.tickets, b.outcomes, nil)
	}
}

func (l *Log) snapshot() []*Ticket {
	l.mu.Lock()
	defer l.mu.Unlock()
	return slices.Clone(l.queue)
}

// finish hands out results and takes the tickets off the queue. If err is not
// nil the batch failed as a whole.
func (l *Log) finish(tickets []*Ticket, outcomes []outcome, err error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	gone := make(map[*Ticket]bool, len(tickets))
	for i, t := range tickets {
		gone[t] = true
		select {
		case <-t.done: // withdrawn
			continue
		default:
		}
		if err != nil {
			t.finish(Result{}, unsure(t.req.Resubmit || l.pending.has(t.req.ID), fmt.Errorf("metalog: commit: %w", err)))
		} else {
			t.finish(outcomes[i].res, outcomes[i].err)
		}
	}
	l.queue = slices.DeleteFunc(l.queue, func(t *Ticket) bool { return gone[t] })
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
}

// commit makes a batch out of the queue and tries to get it into the log. The
// outcomes of the batch are final if done. If err is not nil, l.pending says
// which transactions may still land.
func (l *Log) commit(ctx context.Context, paused bool) (b *batch, done bool, err error) {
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
	if err := l.checkRoot(ctx, l.pos.Seq+1); err != nil {
		return nil, false, err
	}
	if b, err = l.build(ctx); err != nil {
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
	newer, err := l.hasNew(ctx)
	if newer {
		err = l.catchUp(ctx)
	}
	return b, !newer, err
}

// chase catches up when at most a few segments can be missing. It reads the
// next ones at once, which takes half the time of listing first.
func (l *Log) chase(ctx context.Context) error {
	if err := l.checkRoot(ctx, l.pos.Seq+1); err != nil {
		return err
	}
	var segs [chaseAhead]*Segment
	var errs [chaseAhead]error
	var wg sync.WaitGroup
	for i := range segs {
		seq := l.pos.Seq + 1 + uint64(i)
		wg.Go(func() { segs[i], _, errs[i] = l.fetch(ctx, seq) })
	}
	wg.Wait()
	for i, seg := range segs {
		if store.IsNotFound(errs[i]) {
			return nil
		}
		if errs[i] != nil {
			return errs[i]
		}
		if err := l.advance(ctx, seg); err != nil {
			return err
		}
		l.turns.landed(seg.Seq, seg.Writer, seg.Writer == l.writer, time.Now())
	}
	return l.catchUp(ctx)
}

// build resolves queued transactions against the state and encodes the next
// segment. It changes nothing but the taken marks.
func (l *Log) build(ctx context.Context) (*batch, error) {
	l.mu.Lock()
	queue, settled := slices.Clone(l.queue), maps.Clone(l.settled)
	l.mu.Unlock()

	b := &batch{}
	err := l.state.View(ctx, func(v View) error {
		pos, err := v.Position()
		if err != nil {
			return err
		}
		if pos != l.pos {
			return fmt.Errorf("%w: state is at %+v, the log client at %+v", ErrForked, pos, l.pos)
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
		if enc.txns == 0 && !publish {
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
		b.next = &pending{seg: seg, body: body}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return b, nil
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
		return refuse(fmt.Errorf("%w: %s", ErrTxnSettled, req.ID))
	}
	old, err := state.TxnSeq(req.ID)
	if err != nil {
		return out, false, err
	}
	if old != 0 {
		return outcome{res: Result{Seq: old, Duplicate: true}}, true, nil
	}
	r := newResolver(l.host, time.Now(), state)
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
	more := false
	for n := 1; ; n++ {
		start := time.Now()
		_, open, err := putDecided(ctx, l.retry, func(ctx context.Context) (string, error) {
			return l.b.PutIfAbsent(ctx, key, p.body)
		})
		p.open = p.open || open
		seg := p.seg
		switch {
		case err == nil:
			l.turns.put(time.Since(start))
		case store.IsPreconditionFailed(err):
			// Something is there. It may be ours: from an attempt whose answer
			// was lost, or from a request that was repeated on the way.
			var h Header
			start := time.Now()
			// A loser is often further behind than one segment. Look at the next
			// one too, or it would run after the others and never win.
			peek := make(chan bool, 1)
			go func() { _, _, err := l.fetch(ctx, p.seg.Seq+1); peek <- err == nil }()
			seg, h, err = l.fetch(ctx, p.seg.Seq)
			more = <-peek
			if err != nil {
				if h.Nonce != (ID{}) && !(h.Nonce == p.seg.Nonce && h.Writer == p.seg.Writer) {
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
		won := seg.Nonce == p.seg.Nonce && seg.Writer == p.seg.Writer
		p.open = p.open || won
		if err := l.advance(ctx, seg); err != nil {
			return won, err
		}
		l.turns.landed(seg.Seq, seg.Writer, won, time.Now())
		if more {
			// Nothing is pending any more, so if this fails the next round will
			// find out.
			_ = l.chase(ctx)
		}
		return won, nil
	}
}

// advance applies the segment after the current position. Every segment goes
// through here, the Log's own included.
func (l *Log) advance(ctx context.Context, seg *Segment) error {
	mine := seg.Writer == l.writer
	if mine && (l.pending == nil || l.pending.seg.Nonce != seg.Nonce) {
		return fmt.Errorf("%w: segment %d", ErrWriterReused, seg.Seq)
	}
	// A segment is part of the history only if it was not created in the place
	// of a deleted one. This also covers the Log's own PUT, because here it is
	// already done.
	if err := l.checkRoot(ctx, seg.Seq); err != nil {
		return err
	}
	if err := l.state.Apply(ctx, seg); err != nil {
		return fmt.Errorf("metalog: apply segment %d: %w", seg.Seq, err)
	}
	l.pos.Seq, l.pos.Nonce = seg.Seq, seg.Nonce
	if l.pending != nil && l.pending.seg.Seq <= seg.Seq {
		l.setPending(nil)
	}
	return nil
}

// checkRoot returns ErrNeedCheckpoint if segment seq may have been deleted. It
// reads ROOT again if the known one is too old to say.
func (l *Log) checkRoot(ctx context.Context, seq uint64) error {
	if age, ok := l.clock().since(l.rootAt); !ok || age >= RootMaxAge {
		return l.reloadRoot(ctx, seq)
	}
	if l.root.LogFloor > seq {
		return fmt.Errorf("%w: segment %d is below the floor %d", ErrNeedCheckpoint, seq, l.root.LogFloor)
	}
	return nil
}

func (l *Log) reloadRoot(ctx context.Context, seq uint64) error {
	at := l.clock()
	root, err := LoadRoot(ctx, l.b, l.space)
	if err != nil {
		return err
	}
	if root.LogID != l.pos.LogID {
		return fmt.Errorf("%w: the space now has log %s", ErrForked, root.LogID)
	}
	l.root, l.rootAt = root, at
	if root.LogFloor > seq {
		return fmt.Errorf("%w: segment %d is below the floor %d", ErrNeedCheckpoint, seq, root.LogFloor)
	}
	return nil
}

func (l *Log) hasNew(ctx context.Context) (bool, error) {
	if err := l.checkRoot(ctx, l.pos.Seq+1); err != nil {
		return false, err
	}
	_, err := l.b.Stat(ctx, SegmentKey(l.space, l.pos.Seq+1))
	if store.IsNotFound(err) {
		return false, nil
	}
	return err == nil, err
}

// fetch reads one segment. If it cannot be decoded, the header is still set
// when the frame is intact.
func (l *Log) fetch(ctx context.Context, seq uint64) (*Segment, Header, error) {
	ctx, cancel := context.WithTimeout(ctx, fetchTimeout)
	defer cancel()
	b, _, err := readObject(ctx, l.b, SegmentKey(l.space, seq), maxObject)
	if err != nil {
		return nil, Header{}, err
	}
	seg, err := DecodeSegment(b, seq)
	if err != nil {
		h, _ := DecodeHeader(b)
		return nil, h, err
	}
	return seg, seg.Header, nil
}

func (l *Log) catchUp(ctx context.Context) error {
	prefix := LogPrefix(l.space)
	for {
		if err := l.checkRoot(ctx, l.pos.Seq+1); err != nil {
			return err
		}
		objs, err := l.b.ListAfter(ctx, prefix, SegmentKey(l.space, l.pos.Seq), listPage)
		if err != nil {
			return fmt.Errorf("metalog: list segments: %w", err)
		}
		if len(objs) == 0 {
			return nil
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
			seg, _, err := l.fetch(ctx, l.pos.Seq+1)
			if store.IsNotFound(err) {
				if err := l.reloadRoot(ctx, l.pos.Seq+1); err != nil {
					return err
				}
				return fmt.Errorf("%w: segment %d is missing, %s exists", ErrGap, l.pos.Seq+1, objs[0].Key)
			}
			if err != nil {
				return err
			}
			if err := l.advance(ctx, seg); err != nil {
				return err
			}
			continue
		}
		if err := l.applyRange(ctx, objs[:n]); err != nil {
			return err
		}
		if n == len(objs) && len(objs) < listPage {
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
// needed next always has its share.
func (l *Log) applyRange(ctx context.Context, objs []store.ObjectInfo) error {
	type fetched struct {
		seg *Segment
		err error
	}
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
				seg, _, err := l.fetch(ctx, first+uint64(i))
				j.out <- fetched{seg, err}
				return nil // the applier reports it, in order
			})
		}
		return nil
	})
	g.Go(func() error {
		for j := range jobs {
			var f fetched
			select {
			case f = <-j.out:
			case <-ctx.Done():
				return ctx.Err()
			}
			if f.err != nil {
				return f.err
			}
			if err := l.advance(ctx, f.seg); err != nil {
				return err
			}
			if len(objs) <= fetchParallel { // more than that is history
				l.turns.landed(f.seg.Seq, f.seg.Writer, f.seg.Writer == l.writer, time.Now())
			}
			bytes.Release(j.weight)
		}
		return nil
	})
	return g.Wait()
}
