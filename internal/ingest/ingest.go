package ingest

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"sync"
	"sync/atomic"
	"time"

	"github.com/tejaswankalluri/open-spacefs/internal/chunker"
	"github.com/tejaswankalluri/open-spacefs/internal/metalog"
	"github.com/tejaswankalluri/open-spacefs/internal/pack"
	"github.com/tejaswankalluri/open-spacefs/internal/wal"
)

// Ingest saves changes in the local write log and uploads them in the
// background. It is safe for concurrent use. There must be one per WAL.
type Ingest struct {
	cfg     Config
	chunker *chunker.Chunker
	data    *packer // of file content
	meta    *packer // of the chunk lists of very long files
	credit  credit

	ctx    context.Context
	cancel context.CancelFunc
	wg     sync.WaitGroup

	plan, commit, resume chan struct{} // wake-up calls, one waiting at most

	// mu guards everything below. It is held while a record is appended, so that
	// the order of the changes in memory is the order of their records, and a done
	// record knows every record before it. It is never taken inside State.View.
	mu     sync.Mutex
	closed bool
	walErr error         // a failed sync, permanent
	room   chan struct{} // closed and replaced when records were released
	// pressure is set while a change waits for room: everything is uploaded then.
	pressure bool

	nodes       map[uint64]*node // by their number in the log
	steps       []*step          // all pending ones in order, and some settled
	pending     int
	parked      int
	why         map[*step]error // of those that are parked
	names       map[uint64]map[string][]nameEdit
	dirs        map[uint64]*dirUse
	lastDirMove *step
	left        map[*step][]metalog.Place // where files were before they were sent
	// creates has the transactions in the WAL that create an inode. It is what
	// keeps two from publishing the same number, see intend.
	creates map[uint64]createTxn

	live     []uint64           // records that a restart needs, ascending
	finished []uint64           // no longer needed, but not yet in a done record
	rebased  map[*node]struct{} // whose base is newer than its record
	lastDone uint64
	opened   uint64 // the last record of earlier processes
	// sent and late are those of doneRec. unsaved is set until a done record has
	// them. Nothing may be changed or sent before that.
	sent    uint64
	late    map[uint64]struct{}
	unsaved bool
	// aside counts the inodes that were set aside by Open. asideErr says why.
	aside     int
	asides    []*asideFile
	asideSize demand
	asideErr  error

	// moved leads from numbers that something here had once to those in the log.
	// untold are those that the caller still uses, as it was not told yet, callers
	// leads back to them, and taken are those that belong to others. See tellNumbers.
	moved         map[uint64]movedIno
	callers       map[uint64]uint64
	untold, taken map[uint64]bool
	telling       sync.Mutex // held while the caller is told; comes before mu
	// inside is moved for the numbers in records, and is stored in the done records.
	// before is 0 until one has it. An entry is needed as long as there may be a
	// record from before it, so Open drops them all once nothing is pending. There are
	// hardly ever any: only a number that is taken or spent, or a merged folder, makes
	// one.
	inside map[uint64]movedIno
	// repeat are those of processes before. Open tells the caller of them.
	repeat []movedIno
	// repeated says that a change was sent several times and did not land.
	repeated error

	stream    metalog.ID // zero until its first use
	streamSeq uint64     // of its record
	nextN     uint64
	old       []oldStream
	open      []*txn // submitted, or about to be, without an outcome
	// landing is closed when open has an outcome, nil if nobody waits for that.
	landing chan struct{}
	flushTo uint64 // upload everything up to this record now
	// flushing counts the calls of Flush that wait.
	flushing int
	notices  []notice

	building int
	rawBytes int64 // of small files that wait in memory for a commit
	lastErr  error
	stopErr  error
	// While the upload is stopped, or about to be because of haltErr, resumed is
	// closed by its end.
	haltErr error
	resumed chan struct{}

	replaying    bool
	replayIntent uint64 // see step.intent; 0 except during Open
	// replayFold is what the commit of the record says about it, if it has one.
	replayFold fold

	doneMu sync.Mutex // one done record at a time; taken before mu

	circle  bool          // see checkCircle
	numbers atomic.Uint64 // see Numbers; changed with mu held
}

type createTxn struct {
	id  metalog.TxnID
	seq uint64 // of the intent
}

type oldStream struct {
	id  metalog.ID
	seq uint64 // of its record
	// ended: the log knows that nothing of it is open, so the record can go.
	ended bool
}

// Open replays the write log and starts the upload. It makes no requests, so it
// works without a network.
func Open(cfg Config) (*Ingest, error) {
	if err := cfg.setDefaults(); err != nil {
		return nil, err
	}
	st := cfg.WAL.Stats()
	if tooSmall(cfg.WAL, st) {
		return nil, fmt.Errorf("%w: it holds %d bytes in %d records, its limits are %d and %d, and the upload needs room too", ErrSmallWAL, st.LiveBytes, st.LiveRecords, st.MaxBytes, st.MaxRecords)
	}
	if st.TornBytes > 0 {
		cfg.Logger.Warn("write log: dropped an incomplete tail that was never synced", "bytes", st.TornBytes)
	}
	g := newIngest(cfg)
	if err := g.replay(); err != nil {
		g.cancel()
		return nil, err
	}
	g.stepped()
	for _, x := range g.repeat {
		cfg.OnNumber(x.from, x.to)
	}
	g.repeat = nil
	if g.unsaved {
		// If there is no room now, commitLoop goes on trying, and changes wait.
		if err := g.saveDone(); err != nil {
			g.failed("store what was set aside", err)
		}
	}
	g.tellNumbers()
	if !g.hasRoom(0) {
		cfg.Logger.Warn("ingest: the write log holds more than it may, so everything is uploaded now and new changes wait", "bytes", st.UsedBytes, "limit", g.most(st))
	}
	g.wg.Go(g.planLoop)
	g.wg.Go(g.commitLoop)
	g.kick()
	return g, nil
}

func newIngest(cfg Config) *Ingest {
	g := &Ingest{
		cfg: cfg, chunker: mustChunker(),
		credit: credit{size: cfg.Credit, every: cfg.CreditEvery},
		plan:   make(chan struct{}, 1), commit: make(chan struct{}, 1), resume: make(chan struct{}, 1), room: make(chan struct{}),
		inside: map[uint64]movedIno{}, late: map[uint64]struct{}{}, nextN: 1,
	}
	g.ctx, g.cancel = context.WithCancel(context.Background())
	g.numbers.Store(rand.Uint64())
	g.data = newPacker(g, pack.KindData, cfg.Uploads+1)
	g.meta = newPacker(g, pack.KindMeta, 2)
	return g
}

// tooSmall reports whether the limits of w leave no room to upload what it holds.
// They must have been made smaller since: append and intend keep more free.
func tooSmall(w WAL, st wal.Stats) bool {
	live := w.Live()
	changes, n := st.LiveBytes, len(live)
	for _, r := range live {
		if r.Type == recIntent || r.Type == recNext || r.Type == recDone {
			changes -= r.Length
			n--
		}
	}
	// A commit has its content twice, in the intent and in the new base. If one is
	// open, there must be a done record for it.
	return changes+w.MaxPayload() > st.MaxBytes || n+8 > st.MaxRecords ||
		st.LiveBytes+4<<10+4*int64(len(live)) > st.MaxBytes || st.LiveRecords+2 > st.MaxRecords
}

// reset empties the pending state.
func (g *Ingest) reset() {
	g.nodes, g.steps, g.pending = map[uint64]*node{}, nil, 0
	g.names, g.dirs, g.lastDirMove, g.left = map[uint64]map[string][]nameEdit{}, map[uint64]*dirUse{}, nil, map[*step][]metalog.Place{}
	g.creates, g.rebased = map[uint64]createTxn{}, map[*node]struct{}{}
	g.moved, g.callers = map[uint64]movedIno{}, map[uint64]uint64{}
	g.untold, g.taken = map[uint64]bool{}, map[uint64]bool{}
	g.why = map[*step]error{}
}

// Close stops the upload at once and waits until it has ended. What is pending
// stays in the WAL and goes on after the next Open; call Flush before to wait
// for it. Close does not close anything of Config.
func (g *Ingest) Close() error {
	g.mu.Lock()
	if g.closed {
		g.mu.Unlock()
		return ErrClosed
	}
	g.closed = true
	g.mu.Unlock()
	g.cancel()
	g.data.stop()
	g.meta.stop()
	g.wg.Wait()
	return nil
}

// Sync makes everything saved so far survive a power loss.
func (g *Ingest) Sync(ctx context.Context) error {
	return g.noteWAL(g.cfg.WAL.Sync(ctx))
}

// noteWAL remembers a failed disk sync: no change is accepted after it.
func (g *Ingest) noteWAL(err error) error {
	if errors.Is(err, wal.ErrSyncFailed) {
		g.mu.Lock()
		g.walErr = err
		g.mu.Unlock()
	}
	return err
}

// Flush uploads everything that was saved before the call, also of open files,
// and waits until it is committed. It returns ErrStopped if the upload cannot go
// on, or the reason if a change is parked or was set aside by Open.
func (g *Ingest) Flush(ctx context.Context) error {
	g.mu.Lock()
	if len(g.live) > 0 {
		g.flushTo = max(g.flushTo, g.live[len(g.live)-1])
	}
	to := g.flushTo
	g.flushing++
	g.mu.Unlock()
	defer func() {
		g.mu.Lock()
		g.flushing--
		g.mu.Unlock()
	}()
	for {
		g.kick()
		g.mu.Lock()
		g.replaceParked(time.Now()) // by what was saved just before
		left, err := 0, g.stopErr
		var why error
		for _, s := range g.steps {
			if s.state != stepSettled && len(s.seqs) > 0 && s.seqs[0] <= to {
				left++
				why = cmp.Or(why, g.why[s])
			}
		}
		if err == nil && left > 0 && g.parked > 0 && left <= len(g.blocked(func(*step) bool { return false })) {
			err = fmt.Errorf("ingest: %d changes are parked: %w", g.parked, cmp.Or(why, g.lastErr, ErrWaits))
		}
		if g.closed {
			err = ErrClosed
		}
		if err == nil && left == 0 {
			err = g.asideErr
		}
		room := g.room
		g.mu.Unlock()
		if left == 0 || err != nil {
			return err
		}
		select {
		case <-room:
		case <-time.After(g.cfg.Interval):
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}

// blocked returns the changes that are parked, or for which bad is true, and all
// that wait for one of these. g.mu is held.
func (g *Ingest) blocked(bad func(*step) bool) map[*step]struct{} {
	all := map[*step]struct{}{}
	in := func(s *step) bool { _, ok := all[s]; return ok }
	stuck := func(s *step) bool { return s.state == stepParked || bad(s) }
	for _, s := range g.steps {
		if s.state == stepSettled {
			continue
		}
		first := s.kind == stepCreate && len(s.node.steps) > 1 && s.node.steps[1].kind == stepWrite && stuck(s.node.steps[1]) // goes with its content
		if first || stuck(s) || !s.before(func(d *step) bool { return !in(d) }) {
			all[s] = struct{}{}
		}
	}
	for _, s := range g.steps {
		if s.held != nil && in(s.held) {
			all[s] = struct{}{}
		}
	}
	return all
}

// Resume tries again at once after the upload has stopped or while it waits after
// a failure. Call it after the cause was repaired, such as once a checkpoint was
// loaded into the State. If the metalog.Log or the WAL has to be opened again,
// close the Ingest and open a new one instead.
func (g *Ingest) Resume() {
	select {
	case g.resume <- struct{}{}:
	default:
	}
}

// Stats is a snapshot.
type Stats struct {
	// Pending counts changes without an outcome. An inode that Open has set aside
	// counts as one.
	Pending int
	Parked  int // of these, the ones that need a restart, see Parked
	// Stopped says why the upload has stopped, see Resume. It wraps ErrStopped.
	Stopped error
	// LastErr is the latest failure of the upload, nil after a commit.
	LastErr error
	// WALErr is set once the WAL refuses changes, until it is opened again.
	WALErr error
	WAL    wal.Stats
}

func (g *Ingest) Stats() Stats {
	g.mu.Lock()
	defer g.mu.Unlock()
	return Stats{Pending: g.pending + g.aside, Parked: g.parked + g.aside, Stopped: g.stopErr, LastErr: g.lastErr, WALErr: g.walErr, WAL: g.cfg.WAL.Stats()}
}

func kick(c chan struct{}) {
	select {
	case c <- struct{}{}:
	default:
	}
}

func (g *Ingest) kick() {
	kick(g.plan)
	kick(g.commit)
}

// errNoRoom is internal: try again once there is room.
var errNoRoom = errors.New("ingest: no room")

// append stores a record. g.mu is held, so it must not wait: whoever makes room
// needs g.mu too.
func (g *Ingest) append(h wal.Header, payload ...[]byte) (wal.Location, error) {
	if g.walErr != nil {
		return wal.Location{}, g.walErr
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	loc, err := g.cfg.WAL.Append(ctx, h, payload...)
	switch {
	case err == nil:
		g.live = append(g.live, loc.Seq)
	case errors.Is(err, context.DeadlineExceeded):
		err = errNoRoom
	case errors.Is(err, wal.ErrSyncFailed):
		g.walErr = err
	}
	return loc, err
}

// afterStep is called with g.mu held whenever something has changed the pending
// state. It is nil but in tests, see checkBases.
var afterStep func(*Ingest)

func (g *Ingest) stepped() {
	if afterStep != nil {
		afterStep(g)
	}
}

// change runs fn, which appends about n bytes, once the WAL has room for them.
// fn is called with g.mu held and may be called again after errNoRoom.
func (g *Ingest) change(ctx context.Context, n int64, fn func() error) error {
	var timeout <-chan time.Time
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		g.mu.Lock()
		err := errNoRoom
		switch {
		case g.closed:
			err = ErrClosed
		case g.walErr != nil:
			err = g.walErr
		case !g.unsaved && g.hasRoom(n):
			err = fn()
			g.stepped()
		}
		if !errors.Is(err, errNoRoom) {
			if err == nil {
				g.pressure = false
			}
			g.mu.Unlock()
			return err
		}
		g.pressure = true
		room := g.room
		g.mu.Unlock()
		g.kick()
		if g.cfg.FullWait < 0 {
			return g.full()
		}
		if timeout == nil {
			t := time.NewTimer(g.cfg.FullWait)
			defer t.Stop()
			timeout = t.C
		}
		select {
		case <-room:
		case <-timeout:
			return g.full()
		case <-ctx.Done():
			return ctx.Err()
		case <-g.ctx.Done():
			return ErrClosed
		}
	}
}

// most is how many bytes of the WAL changes may use. The rest is for the upload.
func (g *Ingest) most(st wal.Stats) int64 {
	return min(g.cfg.MaxBytes, st.MaxBytes-max(st.MaxBytes/8, 2*g.cfg.WAL.MaxPayload()))
}

// hasRoom reports whether a change of n bytes may be saved now. g.mu is held.
func (g *Ingest) hasRoom(n int64) bool {
	st := g.cfg.WAL.Stats()
	return st.UsedBytes+n+1024 <= g.most(st) && st.LiveRecords < st.MaxRecords-st.MaxRecords/8 && g.pending < g.cfg.MaxPending
}

// nearlyFull reports whether changes will soon have to wait. g.mu is held.
func (g *Ingest) nearlyFull() bool {
	st := g.cfg.WAL.Stats()
	return st.LiveBytes > g.most(st)/4*3 || st.LiveRecords > st.MaxRecords/4*3 || g.pending > g.cfg.MaxPending/4*3
}

func (g *Ingest) full() error {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.lastErr != nil {
		return fmt.Errorf("%w: %w", ErrFull, g.lastErr)
	}
	return ErrFull
}
