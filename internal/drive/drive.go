package drive

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"time"

	"github.com/tejaswankalluri/open-spacefs/internal/checkpoint"
	"github.com/tejaswankalluri/open-spacefs/internal/chunkcache"
	"github.com/tejaswankalluri/open-spacefs/internal/collector"
	"github.com/tejaswankalluri/open-spacefs/internal/ingest"
	"github.com/tejaswankalluri/open-spacefs/internal/metalog"
	"github.com/tejaswankalluri/open-spacefs/internal/nsdb"
	"github.com/tejaswankalluri/open-spacefs/internal/readpath"
	"github.com/tejaswankalluri/open-spacefs/internal/store"
	"github.com/tejaswankalluri/open-spacefs/internal/wal"
)

// Config says which space to open and where to keep its local state. The zero
// value of everything but the first four fields is a good default.
type Config struct {
	Backend store.Backend // the caller closes it, after Close
	Space   string        // already validated
	Host    string        // used in the names of conflict copies
	// Dir is the local directory of this space, used by one Drive at a time. It
	// holds changes that are not uploaded yet, so it must not be a cache directory
	// that somebody cleans.
	Dir string
	// CacheDir has the chunk cache, which can be deleted at any time. Dir/cache.
	CacheDir string
	// Admit is asked whether this drive may be used, each time the log has caught up
	// for the first time after the local state was opened, and before anything that is
	// pending is sent. v is the namespace, to be read only. After that the log catches
	// up once more. If it returns an error at the start, Open fails with a StartError.
	// Later, as after a start without network, the drive can only be read: nothing is
	// sent, the write log stays, and Admit is asked again from time to time. An error
	// of the network (store.IsTransient, net.Error) counts as having no network.
	Admit func(ctx context.Context, v metalog.State) error

	// AdmitLimit is how long Admit may take. 5 minutes.
	AdmitLimit time.Duration

	// Offline goes with Admit. Open asks it whether the drive may be used although Admit could not
	// be asked, because the store does not answer. log is the ID of the log that the
	// local state follows. So Admit can note for which one it has agreed. If Offline
	// is nil and Admit is not, the answer is no. An error makes Open fail with a
	// StartError. Admit is still asked as soon as the store answers.
	Offline func(log metalog.ID) error

	// OnEvent is told about conflicts and changes that were refused. It must not
	// block, and an event may come twice.
	OnEvent func(ingest.Event)
	// OnChange is told what the caller has to forget. It must not block.
	OnChange func([]Change)
	Logger   *slog.Logger

	Cache chunkcache.Options // Dir is ignored
	WAL   wal.Options
	Read  readpath.Options // only the limits
	// Ingest can change the settings of ingest.
	Ingest func(*ingest.Config)
	// Collector does the same for the collector.
	Collector func(*collector.Options)
	// Namespace opens the local copy of the namespace in a directory. If it is not
	// set that is a checkpoint.State.
	Namespace func(ctx context.Context, dir string) (Namespace, error)
	// Policy says when to make a checkpoint. checkpoint.DefaultPolicy.
	Policy checkpoint.Policy
	// Upkeep is how often to look whether one is due. 15 s.
	Upkeep time.Duration

	// Poll is how often to ask for changes of others while the drive is used, and
	// PollIdle while it is not. 2 s and 30 s.
	Poll, PollIdle time.Duration
	// ReadTimeout bounds one read. 60 s.
	ReadTimeout time.Duration
	// FlushLimit is how long Flush and Close wait for uploads at most, whatever their
	// context says. While they wait, ingest does not save requests. 5 min.
	FlushLimit time.Duration
	// RepairWait is how long a call waits while the engine is replaced. 30 s.
	RepairWait time.Duration
	// StartWait is how long Open waits for the store if it can do without. 10 s.
	StartWait time.Duration
}

func (c *Config) defaults() {
	set := func(d *time.Duration, v time.Duration) {
		if *d == 0 {
			*d = v
		}
	}
	set(&c.Poll, 2*time.Second)
	set(&c.PollIdle, 30*time.Second)
	set(&c.ReadTimeout, time.Minute)
	set(&c.RepairWait, 30*time.Second)
	set(&c.FlushLimit, 5*time.Minute)
	set(&c.StartWait, 10*time.Second)
	set(&c.AdmitLimit, 5*time.Minute)
	set(&c.Upkeep, 15*time.Second)
	if c.Policy == (checkpoint.Policy{}) {
		c.Policy = checkpoint.DefaultPolicy
	}
	if c.CacheDir == "" {
		c.CacheDir = filepath.Join(c.Dir, "cache")
	}
	if c.Logger == nil {
		c.Logger = slog.New(slog.DiscardHandler)
	}
}

// Drive is an open space. It is safe for concurrent use.
type Drive struct {
	cfg   Config
	cache *chunkcache.Cache
	fetch *readpath.Fetcher

	names sync.Mutex // see "Locks"

	ctx    context.Context // of the goroutines
	cancel context.CancelFunc
	wg     sync.WaitGroup
	wake   chan struct{} // for poll
	keep   chan struct{} // for keeper
	wanted chan wanted   // for maintain

	version atomic.Uint64
	lastUse atomic.Int64 // Unix nanoseconds

	mu     sync.Mutex
	eng    *engine       // nil during a repair
	last   *engine       // what Close still uploads with, see locator
	ready  chan struct{} // closed when there is an engine again
	closed bool
	// halt is why the log cannot be followed. Nothing can be changed then, except
	// after an isNewer error: changes are kept in the write log until the update.
	halt error
	// stuck is set if halt cannot go away before the next Open.
	stuck     bool
	flow      chan struct{} // closed while halt is not held
	logID     metalog.ID    // of the local state, zero until it is known
	repairing error         // why there is no engine
	broken    time.Time     // since when
	// noCheckpoints is why no more are made until the next Open.
	noCheckpoints error
	checked       Checked
	// parked is what Status has named last. It says so again while there is no engine.
	parked []Parked
	// attached counts attempts in a row to get from a start without network to a
	// whole namespace, and attachAt is when the next one may begin.
	attached int
	attachAt time.Time
	// rebuilt counts rebuilds that follow each other closely.
	rebuilt   int
	rebuiltAt time.Time

	ids  map[uint64]*node // by ID
	inos map[uint64]*node // by number in the log
	// twins are more nodes of the same folder, see each.
	twins map[uint64][]*node
	// leftover are files of retired IDs, see closeLeftover, and retired counts those IDs.
	leftover []*file
	retired  int
	// What ingest may know more about, see "What is touched".
	gen    uint64
	dirty  map[uint64]uint64 // inode to gen
	busy   map[uint64]int    // changes of these inodes that are under way, see begin
	places marks
	// under are the nodes that were seen last in a folder, by its number.
	under  map[uint64]map[*node]bool
	unsure bool // everything
	// streams are those of our own transactions.
	streams map[metalog.ID]bool
	// copies are the open files that go on with a conflict copy, by its number, as long as
	// their nodes are not there, see goOn.
	copies map[uint64][]*file
	// renamed has the numbers that onNumber was told of.
	renamed map[uint64]uint64
	moves   atomic.Uint64 // see numbers.go
	// told are the versions that onLanded was told last, and before that.
	told, toldBefore map[uint64]bool
	// numberRead is for tests: called after the number of a node was looked up that is
	// going to be used, or with nil when one was found in the namespace or by ingest.
	numberRead atomic.Pointer[func(context.Context, *node)]
	// looking is for tests: called by look, after it has read what is known and before
	// it asks ingest.
	looking atomic.Pointer[func(open bool)]
	// settling is one too: called by the keeper after it has found that nothing is
	// pending for an inode, and before it draws a conclusion.
	settling atomic.Pointer[func()] // once
	// landWait is the constant, but in tests.
	landWait atomic.Int64
	landings atomic.Int64 // how often a call waited so
	// times has when the entries of a folder changed last, as the log has no such
	// time.
	times map[uint64]int64
}

// maxParked is how many parked changes Status names.
const maxParked = 1000

// engine is what is replaced as a whole when one of its parts breaks.
type engine struct {
	// ctx ends when the engine is about to be closed, so that nobody holds it while
	// waiting for the network.
	ctx    context.Context
	cancel context.CancelFunc

	wal *wal.Log
	ns  Namespace     // loads what it lacks
	db  Namespace     // the same, but never asks the store
	st  metalog.State // ns, watched
	// bare is why the namespace was opened without its checkpoint. It then shows
	// what it has, and is opened again once the store answers.
	bare    error
	own     *ownLog
	ing     *ingest.Ingest
	coll    *collector.Collector // nil if there is none, collErr says why
	collErr error

	lock   chan struct{}              // held while connecting for the first time
	log    *metalog.Log               // does not change once caught is set
	caught atomic.Bool                // the log has caught up, and we may use it
	open   chan struct{}              // closed then
	entry  chan struct{}              // held while that is decided, as this can take long
	writer atomic.Pointer[metalog.ID] // who we are in the log, once that is known

	checked bool // for maintain

	// For commit.
	stream metalog.ID
	next   uint64

	// Guarded by Drive.mu.
	refs int
	idle chan struct{} // closed when refs is 0, set by who waits for that
}

// Open opens a space, see "Life cycle" in the package doc.
func Open(ctx context.Context, cfg Config) (_ *Drive, err error) {
	cfg.defaults()
	d := &Drive{
		cfg: cfg, wake: make(chan struct{}, 1), keep: make(chan struct{}, 1), wanted: make(chan wanted),
		ids: map[uint64]*node{}, inos: map[uint64]*node{},
		dirty: map[uint64]uint64{}, busy: map[uint64]int{}, under: map[uint64]map[*node]bool{}, unsure: true,
		streams: map[metalog.ID]bool{}, copies: map[uint64][]*file{}, twins: map[uint64][]*node{}, renamed: map[uint64]uint64{}, times: map[uint64]int64{}, flow: make(chan struct{}), ready: make(chan struct{}),
	}
	close(d.flow)
	d.landWait.Store(int64(landWait))
	d.ctx, d.cancel = context.WithCancel(context.Background())
	root := &node{id: RootID, ino: metalog.RootIno, typ: metalog.TypeDir, refs: 1}
	d.ids[RootID], d.inos[root.ino] = root, root
	if err := os.MkdirAll(cfg.Dir, 0o700); err != nil {
		return nil, err
	}
	if err := checkFormat(cfg.Dir, oldestFormat, stateFormat); err != nil {
		return nil, err
	}

	if err := d.loadID(); err != nil {
		return nil, err
	}

	o := cfg.Cache
	o.Dir = cfg.CacheDir
	if d.cache, err = chunkcache.Open(o); err != nil {
		cfg.Logger.Warn("drive: chunk cache is only in memory", "err", err)
		o.Dir = ""
		if d.cache, err = chunkcache.Open(o); err != nil {
			return nil, err
		}
	}
	defer func() {
		if err != nil {
			d.cancel()
			if d.fetch != nil {
				_ = d.fetch.Close()
			}
			_ = d.cache.Close()
		}
	}()
	r := cfg.Read
	r.Space, r.Backend, r.Cache, r.Locator = cfg.Space, cfg.Backend, d.cache, locator{d}
	r.Outage = cfg.ReadTimeout
	if d.fetch, err = readpath.New(r); err != nil {
		return nil, err
	}
	e, err := d.openEngine(ctx, cfg.StartWait)
	if err != nil {
		if notOurs(err) {
			err = &StartError{d.problem(err, -1), err}
		}
		return nil, err
	}
	// The upload has begun already, and may wait for the engine to ask where a chunk is. It
	// can also find that a repair is needed, which then waits until Open has done with e.
	d.mu.Lock()
	d.eng, e.refs = e, 1
	close(d.ready)
	d.mu.Unlock()
	why := e.bare
	if h := d.halted(); errors.Is(h, ErrNotAdmitted) {
		why = h
	}
	if cfg.Admit != nil && !e.caught.Load() && !errors.Is(why, ErrOtherDrive) && !errors.Is(why, ErrNotAdmitted) {
		if err := d.offline(ctx, e); err != nil {
			why = err
		}
	}
	if errors.Is(why, ErrOtherDrive) || errors.Is(why, ErrNotAdmitted) {
		n := e.ing.Stats().Pending
		d.refuse(e)
		return nil, &StartError{d.problem(why, n), why}
	}
	d.release(e)
	d.lastUse.Store(time.Now().UnixNano())
	d.wg.Go(d.poll)
	d.wg.Go(d.keeper)
	d.wg.Go(d.maintain)
	return d, nil
}

// refuse closes e, which Open holds, if the space must not be used after all.
func (d *Drive) refuse(e *engine) {
	d.mu.Lock()
	mine := d.eng == e // else a repair closes it
	d.closed, d.eng = true, nil
	d.mu.Unlock()
	d.release(e)
	d.cancel()
	if mine {
		d.drain(e)
		d.shut(e, nil)
	}
	d.wg.Wait()
}

// newMark is a file that is there until a new namespace has caught up for the
// first time. Without it, a start without network could show half of the drive.
const newMark = "namespace-incomplete"

// openNamespace opens ns, db and st of e. It reports whether nothing may be shown
// before the log has caught up. If the store does not answer within wait, a
// namespace that has caught up once is opened without its checkpoint.
func (d *Drive) openNamespace(ctx context.Context, e *engine, wait time.Duration) (isNew bool, err error) {
	dir, mark := filepath.Join(d.cfg.Dir, "ns"), filepath.Join(d.cfg.Dir, newMark)
	// Look first whether there is one, or if it was given up. Later it is not to be
	// seen that it began from a checkpoint.
	db, err := nsdb.Open(dir)
	if err != nil {
		return false, err
	}
	pos, err := db.Position(ctx)
	if err == nil && pos == (metalog.Position{}) {
		err = os.WriteFile(mark, nil, 0o600)
	}
	_, merr := os.Stat(mark)
	isNew = merr == nil
	if err == nil && pos != (metalog.Position{}) && d.logID.IsZero() && !isNew {
		err = d.noteID(pos.LogID) // a folder of the first build
	}
	if err = errors.Join(err, db.Close()); err != nil {
		return false, err
	}

	open := d.cfg.Namespace
	if open == nil {
		open = d.openState
	}
	cctx, cancel := ctx, context.CancelFunc(func() {})
	if !isNew {
		cctx, cancel = context.WithTimeout(ctx, wait)
	}
	defer cancel()
	ns, err := open(cctx, dir)
	if err != nil {
		act, jerr := d.judge(cctx, err)
		if err = jerr; isNew || ctx.Err() != nil || act == Rebuild {
			return isNew, err
		}
		if db, derr := nsdb.Open(dir); derr != nil {
			return isNew, errors.Join(err, derr)
		} else {
			ns, e.bare = db, err
		}
	}
	e.ns, e.db, e.st = ns, ns, d.watch(ns, e)
	if p, ok := ns.(partial); ok {
		e.db = p.Local()
	}
	if pos, err = e.db.Position(ctx); err != nil {
		return isNew, err
	}
	return isNew, nil
}

// openEngine opens the four parts. It waits for the store only if it has to, and
// then not longer than wait.
func (d *Drive) openEngine(ctx context.Context, wait time.Duration) (_ *engine, err error) {
	e := &engine{own: newOwnLog(d), lock: make(chan struct{}, 1), entry: make(chan struct{}, 1), open: make(chan struct{})}
	e.ctx, e.cancel = context.WithCancel(context.Background())
	defer func() {
		if err != nil {
			d.shut(e, nil)
		}
	}()
	if e.wal, err = wal.Open(filepath.Join(d.cfg.Dir, "wal"), d.cfg.WAL); err != nil {
		return nil, fmt.Errorf("open write log: %w", err)
	}
	for rebuilds := 0; ; rebuilds++ {
		isNew, err := d.openNamespace(ctx, e, wait)
		if err == nil && e.bare != nil {
			err = e.bare
		} else if err == nil {
			limit := wait
			if isNew {
				limit = 0
			}
			err = d.connect(ctx, e, limit)
		} else if e.ns == nil && Classify(err) != Rebuild {
			return nil, fmt.Errorf("open namespace: %w", err)
		}
		if err == nil {
			if held(d.halted()) { // the store may be used again
				d.setHalt(nil)
			}
			break
		}
		act := Classify(err)
		if act == Rebuild && e.ns != nil {
			act, err = d.examine(ctx, e, err)
		}
		d.cfg.Logger.Warn("drive: the log cannot be read at the start", "err", err, "action", act.String())
		if act == Rebuild && rebuilds < 2 {
			if err := d.condemn(ctx, e, err); err != nil {
				return nil, err
			}
			continue
		}
		if isNew || ctx.Err() != nil || e.ns == nil {
			return nil, err
		}
		if act != Retry && act != Reopen {
			d.setHalt(err)
		}
		break
	}

	c := ingest.Config{
		WAL: e.wal, Log: e.own, State: e.st, Index: e.ns, Reader: chunkReader{d.fetch}, Backend: gate{d.cfg.Backend, d, e}, Space: d.cfg.Space,
		OnEvent: d.event, OnNumber: d.onNumber, OnLanded: d.onLanded, InUse: d.inUse, OnStored: d.fetch.Keep,
		Damaged: func(err error) bool { return errors.Is(err, checkpoint.ErrCorrupt) },
		Fatal:   func(err error) bool { return Classify(err) > Retry }, Logger: d.cfg.Logger,
	}
	if d.cfg.Ingest != nil {
		d.cfg.Ingest(&c)
	}
	// What is pending may be about folders that are not loaded, if the namespace has
	// just been made from a checkpoint.
	err = e.load(ctx, func(ctx context.Context) error { e.ing, err = ingest.Open(c); return err })
	if err != nil {
		e.ing = nil
		return nil, err
	}
	d.openCollector(e)
	return e, nil
}

func (d *Drive) condemn(ctx context.Context, e *engine, why error) error {
	if e.log != nil {
		_ = e.log.Close(ctx)
		e.log = nil
	}
	d.cfg.Logger.Error("drive: the local namespace is built again", "err", why)
	if e.ns == nil { // it could not be opened with the checkpoint
		db, err := nsdb.Open(filepath.Join(d.cfg.Dir, "ns"))
		if err != nil {
			return err
		}
		e.ns = db
	}
	err := errors.Join(e.ns.Condemn(why), e.ns.Close())
	e.ns, e.db, e.st, e.bare = nil, nil, nil, nil
	return err
}

// follow opens the log if that was not possible before, and catches up. It sends
// nothing and lets nothing be sent.
func (d *Drive) follow(ctx context.Context, e *engine) error {
	if e.caught.Load() {
		return e.log.CatchUp(ctx)
	}
	if e.bare != nil { // a log could not load what it needs to know
		return e.bare
	}
	select {
	case e.lock <- struct{}{}:
	case <-ctx.Done():
		return ctx.Err()
	}
	defer func() { <-e.lock }()
	for reloaded := false; ; {
		err := d.catchUp(ctx, e)
		if err == nil {
			return nil
		}
		r, ok := e.ns.(Reloader)
		if !ok || reloaded || e.caught.Load() || !errors.Is(err, metalog.ErrNeedCheckpoint) {
			return err
		}
		reloaded = true
		if e.log != nil {
			_ = e.log.Close(ctx)
			e.log = nil
		}
		if err := r.Reload(ctx); err != nil {
			return fmt.Errorf("load checkpoint: %w", err)
		}
		d.changedAll()
	}
}

// connect catches up, for at most limit if that is not 0. The first time it also
// finds out whether this drive may be used. Only then may ingest send anything. The
// limit does not count for Config.Admit, which has its own.
func (d *Drive) connect(ctx context.Context, e *engine, limit time.Duration) error {
	follow := func() error {
		fctx, cancel := ctx, context.CancelFunc(func() {})
		if limit > 0 {
			fctx, cancel = context.WithTimeout(ctx, limit)
		}
		defer cancel()
		return d.follow(fctx, e)
	}
	if err := follow(); err != nil || e.caught.Load() {
		return err
	}
	select {
	case e.entry <- struct{}{}:
	case <-ctx.Done():
		return ctx.Err()
	}
	defer func() { <-e.entry }()
	if e.caught.Load() {
		return nil
	}
	same := func() error {
		pos, err := e.db.Position(ctx)
		if err != nil {
			return err
		}
		return d.sameDrive(pos.LogID)
	}
	if err := same(); err != nil {
		return err
	}
	if d.cfg.Admit != nil {
		if err := d.admit(ctx, e); err != nil {
			return err
		}
		// That may have taken long, or written something.
		if err := follow(); err != nil {
			return err
		}
		if err := same(); err != nil {
			return err
		}
	}
	// Not before: a folder of a drive that was refused has to stay one that was never
	// used, and belongs to no drive.
	pos, err := e.db.Position(ctx)
	if err == nil {
		err = d.noteID(pos.LogID)
	}
	if err != nil {
		return err
	}
	if err := os.Remove(filepath.Join(d.cfg.Dir, newMark)); err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	select {
	case e.lock <- struct{}{}: // follow changes e.log
	case <-ctx.Done():
		return ctx.Err()
	}
	defer func() { <-e.lock }()
	e.caught.Store(true)
	close(e.open)
	e.own.set(e.log)
	return nil
}

func (d *Drive) catchUp(ctx context.Context, e *engine) error {
	if e.log == nil {
		l, err := metalog.Open(ctx, metalog.Config{Backend: d.cfg.Backend, Space: d.cfg.Space, Host: d.cfg.Host, State: e.st})
		if err != nil {
			return err
		}
		e.log = l
	}
	return e.log.CatchUp(ctx)
}

// shut closes what is open of e, which nobody uses any more. If why is set the
// namespace is given up.
func (d *Drive) shut(e *engine, why error) {
	report := func(what string, err error) {
		if err != nil {
			d.cfg.Logger.Warn("drive: close "+what, "err", err)
		}
	}
	e.own.close() // or Submit would wait for ever
	if e.ing != nil {
		report("ingest", e.ing.Close())
		if why == nil {
			// It still knows about numbers that have changed. Do not ask the store now.
			ns := e.ns
			e.ns = e.db
			d.settle(context.Background(), e)
			e.ns = ns
		}
	}
	if e.log != nil {
		// Whoever waited for a commit has gone. What is on its way is sent again.
		ctx, cancel := context.WithTimeout(context.Background(), time.Second/2)
		report("log", e.log.Close(ctx))
		cancel()
	}
	if e.ns != nil {
		if why != nil {
			report("namespace", e.ns.Condemn(why))
		}
		report("namespace", e.ns.Close())
	}
	if e.wal != nil {
		report("write log", e.wal.Close())
	}
}

// acquire returns the engine, which stays until release. Do not call it twice: a
// repair may have begun in between, and would wait for the first.
func (d *Drive) acquire(ctx context.Context) (*engine, error) {
	if now := time.Now().UnixNano(); now-d.lastUse.Swap(now) > int64(useWindow) {
		kick(d.wake)
	}
	var limit <-chan time.Time
	for {
		d.mu.Lock()
		if d.closed {
			d.mu.Unlock()
			return nil, ErrClosed
		}
		if e := d.eng; e != nil {
			e.refs++
			d.mu.Unlock()
			return e, nil
		}
		ready, why := d.ready, d.repairing
		d.mu.Unlock()
		if Classify(why) == Stop { // it can take days
			return nil, fmt.Errorf("%w: %w", ErrRepairing, why)
		}
		if limit == nil {
			t := time.NewTimer(d.cfg.RepairWait)
			defer t.Stop()
			limit = t.C
		}
		select {
		case <-ready:
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-d.ctx.Done():
			return nil, ErrClosed
		case <-limit:
			return nil, fmt.Errorf("%w: %v", ErrRepairing, why)
		}
	}
}

func (d *Drive) release(e *engine) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if e.refs--; e.refs == 0 && e.idle != nil {
		close(e.idle)
		e.idle = nil
	}
}

// drain waits until nobody uses e, which is not Drive.eng any more.
func (d *Drive) drain(e *engine) {
	e.cancel()
	d.mu.Lock()
	if e.refs == 0 {
		d.mu.Unlock()
		return
	}
	idle := make(chan struct{})
	e.idle = idle
	d.mu.Unlock()
	<-idle
}

// do runs fn with the engine. It loads what a partly loaded namespace lacks, and
// has the engine repaired if fn finds it broken. fn is then called again, so it
// must not have changed anything if it returns an error.
func (d *Drive) do(ctx context.Context, fn func(context.Context, *engine) error) error {
	for repairs := 0; ; {
		e, err := d.acquire(ctx)
		if err != nil {
			return err
		}
		ectx, done := e.within(ctx)
		err = e.load(ectx, func(ectx context.Context) error { return fn(ectx, e) })
		done()
		if errors.Is(err, checkpoint.ErrUnsupported) { // while loading a folder
			d.setHalt(err)
		}
		act := Classify(err)
		if act == Reopen || act == Rebuild {
			d.repair(e, err)
			repairs++
		} else if errors.Is(err, context.Canceled) && ctx.Err() == nil && e.ctx.Err() != nil {
			act = Reopen // somebody else has begun a repair, or Close
		}
		d.release(e)
		if act != Reopen && act != Rebuild || repairs > 2 {
			return err
		}
	}
}

// load calls fn until the namespace lacks nothing that it needs.
func (e *engine) load(ctx context.Context, fn func(context.Context) error) error {
	d, moves := e.own.d, 0
	var until time.Time // see waitLanded
	for loads := 0; ; loads++ {
		err := fn(d.numbered(ctx, e))
		if errors.Is(err, ingest.ErrNumbers) && moves < maxMoves && ctx.Err() == nil {
			moves++
			loads--
			continue
		}
		var landing *ingest.LandingError
		if errors.As(err, &landing) {
			if w, _ := ctx.Value(waitedKey{}).(*atomic.Bool); w != nil {
				w.Store(true)
			}
			d.landings.Add(1)
			if until.IsZero() {
				until = time.Now().Add(time.Duration(d.landWait.Load()))
			}
			if err := waitLanded(ctx, landing, until); err != nil {
				return err
			}
			loads--
			continue
		}
		var need *metalog.NotLoadedError
		l, ok := e.ns.(metalog.Loader)
		if !ok || loads >= 100 || !errors.As(err, &need) {
			return err
		}
		if err := l.Load(ctx, []*metalog.NotLoadedError{need}); err != nil {
			return err
		}
	}
}

// landWait bounds how long one call waits for the outcome of a change of ours. That
// mostly takes milliseconds.
const landWait = 10 * time.Second

// waitLanded waits until ingest knows of the conflict copy that a change from here has
// just become, so that it can be changed. No lock may be held here, or everybody else
// would wait too. It ends at a repair, at Close, and when the program is interrupted, as
// ctx does. The call has done nothing yet, so it can be made again.
func waitLanded(ctx context.Context, l *ingest.LandingError, until time.Time) error {
	wait, cancel := context.WithDeadline(ctx, until)
	defer cancel()
	err := l.Wait(wait)
	if errors.Is(err, context.DeadlineExceeded) && ctx.Err() == nil {
		return ErrLanding
	}
	return err
}

// within returns ctx, but it also ends when e is about to be closed.
func (e *engine) within(ctx context.Context) (context.Context, func()) {
	out, cancel := context.WithCancel(ctx)
	stop := context.AfterFunc(e.ctx, cancel)
	return out, func() { stop(); cancel() }
}

// change is do for something that changes the drive.
func (d *Drive) change(ctx context.Context, fn func(context.Context, *engine) error) error {
	return d.do(ctx, func(ctx context.Context, e *engine) error {
		d.mu.Lock()
		err := d.halt
		d.mu.Unlock()
		if err != nil && !isNewer(err) {
			return halted(err)
		}
		return fn(ctx, e)
	})
}

func (d *Drive) halted() error {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.halt
}

// setHalt notes that the log cannot be followed any more, or with nil that it can.
func (d *Drive) setHalt(err error) {
	d.mu.Lock()
	if d.stuck {
		d.mu.Unlock()
		return
	}
	was := d.halt
	d.halt = err
	// If it is a page, ROOT may be good, and there is no way to ask again.
	d.stuck = errors.Is(err, checkpoint.ErrUnsupported)
	if held(was) != held(err) {
		if held(err) {
			d.flow = make(chan struct{})
		} else {
			close(d.flow)
		}
	}
	d.mu.Unlock()
	if (was == nil) != (err == nil) {
		if err != nil {
			d.cfg.Logger.Error("drive: the log cannot be followed, nothing is uploaded", "err", err)
		} else {
			d.cfg.Logger.Info("drive: changes are possible again")
		}
	}
}

// repair starts to replace e, unless that has begun. The caller still holds e.
func (d *Drive) repair(e *engine, why error) {
	now := time.Now()
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.eng != e || d.closed {
		return
	}
	d.eng, d.ready, d.repairing, d.broken = nil, make(chan struct{}), why, now
	d.wg.Go(func() {
		d.cfg.Logger.Warn("drive: local state is opened again", "err", why)
		d.replace(e, why)
	})
}

func (d *Drive) replace(e *engine, why error) {
	d.drain(e)
	act, why := d.examine(d.ctx, e, why)
	rebuild := act == Rebuild
	if rebuild {
		d.mu.Lock()
		if time.Since(d.rebuiltAt) > time.Hour {
			d.rebuilt = 0
		}
		d.rebuilt++
		d.rebuiltAt = time.Now()
		again := d.rebuilt > 2
		d.mu.Unlock()
		if again { // it does not help
			d.setHalt(why)
			rebuild = false
		}
	}
	d.detach()
	if rebuild {
		d.shut(e, why)
	} else {
		d.shut(e, nil)
	}
	patience := d.cfg.StartWait
	if e.bare != nil { // the store has just answered
		patience = max(patience, attachWait)
	}
	for wait := time.Second / 4; ; wait = min(2*wait, time.Minute) {
		n, err := d.openEngine(d.ctx, patience)
		if err == nil {
			d.mu.Lock()
			closed := d.closed
			if !closed {
				d.eng, d.repairing, d.unsure = n, nil, true
				if n.bare == nil {
					d.attached, d.attachAt = 0, time.Time{}
				}
			}
			close(d.ready)
			d.mu.Unlock()
			if closed {
				d.shut(n, nil)
				return
			}
			d.changedAll()
			kick(d.wake)
			kick(d.keep)
			return
		}
		d.cfg.Logger.Warn("drive: open local state again", "err", err)
		if Classify(err) == Stop {
			d.setHalt(err)
		}
		d.mu.Lock()
		d.repairing = err
		if Classify(err) == Stop { // whoever waits need not go on
			close(d.ready)
			d.ready = make(chan struct{})
		}
		d.mu.Unlock()
		select {
		case <-time.After(wait):
		case <-d.ctx.Done():
			return
		}
	}
}

// changedAll says that nothing known before can be trusted.
func (d *Drive) changedAll() {
	d.mu.Lock()
	for _, n := range d.ids {
		n.seq++
		if n.file != nil {
			n.file.stale.Store(true)
		}
	}
	d.version.Add(1)
	d.mu.Unlock()
	d.tell([]Change{{All: true}})
}

// Sync makes everything saved so far survive a power loss.
func (d *Drive) Sync(ctx context.Context) error {
	return d.do(ctx, func(ctx context.Context, e *engine) error { return e.ing.Sync(ctx) })
}

// Flush waits until everything saved before the call is uploaded, but not longer
// than Config.FlushLimit. Nothing in this package calls it. It is for people who are
// about to switch the machine off, not for programs that call fsync.
func (d *Drive) Flush(ctx context.Context) error {
	ctx, cancel := context.WithTimeout(ctx, d.cfg.FlushLimit)
	defer cancel()
	if err := d.halted(); held(err) {
		return fmt.Errorf("%w: %w", ErrNotUploaded, err)
	}
	return d.do(ctx, func(ctx context.Context, e *engine) error { return d.flush(ctx, e) })
}

// flush is Flush for one engine. If the upload has stopped for a reason that Drive.halt
// does not have, or not any more, it is asked to try again first, as ask does: that
// clears the halt before the upload hears of it.
func (d *Drive) flush(ctx context.Context, e *engine) error {
	err := e.ing.Flush(ctx)
	if !errors.Is(err, ingest.ErrStopped) || Classify(err) != Stop || held(d.halted()) {
		return err
	}
	was := e.ing.Stats().Stopped
	e.ing.Resume()
	for end := time.Now().Add(time.Second); was != nil && e.ing.Stats().Stopped == was && time.Now().Before(end); {
		select {
		case <-time.After(time.Millisecond):
		case <-ctx.Done():
			return err
		}
	}
	return e.ing.Flush(ctx)
}

// Close closes the Drive. It waits for the upload of what is pending until ctx
// ends, at most Config.FlushLimit, and returns ErrNotUploaded if that was not
// enough. The Drive is closed in any case.
func (d *Drive) Close(ctx context.Context) error {
	ctx, cancel := context.WithTimeout(ctx, d.cfg.FlushLimit)
	defer cancel()
	d.mu.Lock()
	if d.closed {
		d.mu.Unlock()
		return ErrClosed
	}
	d.closed = true
	e := d.eng
	d.eng = nil
	d.mu.Unlock()

	var err error
	if e == nil { // the local state is just being opened again
		err = fmt.Errorf("%w: their number is not known", ErrNotUploaded)
	} else {
		d.drain(e)
		// The upload has to find chunks that ingest does not have.
		e.ctx, e.cancel = context.WithCancel(ctx)
		d.mu.Lock()
		d.last = e
		d.mu.Unlock()
		d.detach() // so that nothing waits for the end of an open file
		if ferr := d.finish(ctx, e); ferr != nil {
			if n := e.ing.Stats().Pending; n > 0 {
				err = fmt.Errorf("%w: %d: %w", ErrNotUploaded, n, ferr)
			}
		}
	}
	d.cancel()
	d.wg.Wait()
	if e != nil {
		d.mu.Lock()
		d.last = nil
		d.mu.Unlock()
		d.drain(e)
		d.shut(e, nil)
	}
	return errors.Join(err, d.fetch.Close(), d.cache.Close())
}

// finish uploads what is pending in the end, if that is allowed. Nobody else tries to
// connect any more.
func (d *Drive) finish(ctx context.Context, e *engine) error {
	if err := d.halted(); held(err) {
		return err
	}
	for !e.caught.Load() && e.ing.Stats().Pending > 0 {
		err := d.connect(ctx, e, 0)
		if err == nil {
			break
		}
		if e.bare != nil || Classify(err) != Retry {
			return err
		}
		select {
		case <-ctx.Done():
			return err
		case <-time.After(min(d.cfg.Poll, time.Second)):
		}
	}
	return d.flush(ctx, e)
}

// Status says how the drive is, for people.
type Status struct {
	// Problem tells the user what is wrong, "" if nothing is.
	Problem string
	// ReadOnly is why nothing can be changed, or nil. The drive looks again from
	// time to time whether the reason has gone.
	ReadOnly error
	// Newer is set if a newer build has changed the drive. Nothing is uploaded then,
	// and changes of others do not show. Changes made here stay in the write log
	// until this build is replaced.
	Newer error
	// Parked names changes that cannot be uploaded and stay in the write log. There
	// may be more, see Upload.Parked. The next Open tries them again.
	Parked []Parked
	// Repairing is why the local state is being opened again, or nil.
	Repairing error
	// Connected is false until the log was read once since the start.
	Connected bool
	// NoCheckpoints is why this machine makes no more checkpoints until the next
	// Open, or nil. Files are not in danger, but mounting gets slower and slower.
	NoCheckpoints error
	Checkpoint    checkpoint.Status
	// Checked is the last full check of the local database since the start.
	Checked  Checked
	Position metalog.Position
	// Counted says that Upload is there. While the local state is being opened again, and
	// after Close, nobody knows what is pending.
	Counted bool
	Upload  ingest.Stats
	Read    readpath.Stats
	Cache   chunkcache.Stats
}

// Parked is what is kept of a file and cannot be uploaded. See Parked, SaveParked and
// DiscardParked.
type Parked struct {
	ingest.Kept
	// Path is where the file is, from the top folder and without a slash at the
	// start. It begins with ".../" if a folder above is not known here, and is empty
	// if nothing is known about where it was.
	Path string
}

// Checked is the outcome of a check. At is zero if there was none yet.
type Checked struct {
	At  time.Time
	Err error // the database was built again because of it
}

// Status returns a snapshot. It does not wait for anything but the local disk.
func (d *Drive) Status(ctx context.Context) Status {
	d.mu.Lock()
	s := Status{Repairing: d.repairing, NoCheckpoints: d.noCheckpoints, Checked: d.checked}
	why, broken := d.halt, d.broken
	if isNewer(why) {
		s.Newer = why
	} else {
		s.ReadOnly = why
	}
	e := d.eng
	if e != nil {
		e.refs++
	}
	s.Parked = d.parked
	d.mu.Unlock()
	pending := -1
	if e != nil {
		s.Parked = d.parkedIn(ctx, e)
		s.Parked = s.Parked[:min(len(s.Parked), maxParked)]
		d.mu.Lock()
		d.parked = s.Parked
		d.mu.Unlock()
		s.Connected = e.caught.Load()
		s.Upload, s.Counted = e.ing.Stats(), true
		pending = s.Upload.Pending
		s.Position, _ = e.db.Position(ctx)
		if c, ok := e.ns.(checkpointer); ok {
			s.Checkpoint = c.Status()
		}
		d.release(e)
	}
	s.Problem = d.problem(why, pending)
	if s.Problem == "" && e == nil && s.Repairing != nil && time.Since(broken) > d.cfg.RepairWait {
		// Whoever has waited got an error by now.
		s.Problem = "What this computer has stored about the space cannot be opened, so its files cannot be used. ospacefs keeps trying. The reason: " + s.Repairing.Error()
	}
	s.Read, s.Cache = d.fetch.Stats(), d.cache.Stats()
	return s
}

// PathOf returns the path of what an Event is about, from its Parent and Name, like
// Parked.Path. It asks the local disk, so OnEvent must not call it.
func (d *Drive) PathOf(ctx context.Context, parent uint64, name string) string {
	d.mu.Lock()
	e := d.eng
	if e != nil {
		e.refs++
	}
	d.mu.Unlock()
	if e == nil {
		return ".../" + name
	}
	defer d.release(e)
	return e.path(d.numbered(ctx, e), metalog.Place{Parent: parent, Name: name})
}

// PathOfFile is like PathOf for the file with an ID, as far as it is known where that is.
func (d *Drive) PathOfFile(ctx context.Context, id uint64) string {
	d.mu.Lock()
	n := d.ids[id]
	if n == nil {
		d.mu.Unlock()
		return ""
	}
	p := n.place
	d.mu.Unlock()
	if p.Name == "" {
		return ""
	}
	return d.PathOf(ctx, p.Parent, p.Name)
}

func kick(c chan struct{}) {
	select {
	case c <- struct{}{}:
	default:
	}
}
