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

	"github.com/tejaswankalluri/open-spacefs/internal/chunkcache"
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
	// Create makes the log of the space if there is none.
	Create bool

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
	// Namespace opens the local copy of the namespace in a directory. nsdb.Open.
	Namespace func(ctx context.Context, dir string) (Namespace, error)

	// Poll is how often to ask for changes of others while the drive is used, and
	// PollIdle while it is not. 2 s and 30 s.
	Poll, PollIdle time.Duration
	// ReadTimeout bounds one read. 60 s.
	ReadTimeout time.Duration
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
	set(&c.StartWait, 10*time.Second)
	if c.CacheDir == "" {
		c.CacheDir = filepath.Join(c.Dir, "cache")
	}
	if c.Logger == nil {
		c.Logger = slog.New(slog.DiscardHandler)
	}
	if c.Namespace == nil {
		c.Namespace = func(_ context.Context, dir string) (Namespace, error) { return nsdb.Open(dir) }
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

	version atomic.Uint64
	lastUse atomic.Int64 // Unix nanoseconds

	mu        sync.Mutex
	eng       *engine       // nil during a repair
	ready     chan struct{} // closed when there is an engine again
	closed    bool
	halt      error // why nothing can be changed
	repairing error // why there is no engine
	// rebuilt counts rebuilds that follow each other closely.
	rebuilt   int
	rebuiltAt time.Time

	ids  map[uint64]*node // by ID
	inos map[uint64]*node // by number in the log
	// What ingest may know more about, see "What is touched".
	gen    uint64
	dirty  map[uint64]uint64 // inode to gen
	places map[metalog.Place]*touch
	unsure bool // everything
	// streams are those of our own transactions.
	streams map[metalog.ID]bool
	// times has when the entries of a folder changed last, as the log has no such
	// time.
	times map[uint64]int64
}

// engine is what is replaced as a whole when one of its parts breaks.
type engine struct {
	// ctx ends when the engine is about to be closed, so that nobody holds it while
	// waiting for the network.
	ctx    context.Context
	cancel context.CancelFunc

	wal *wal.Log
	ns  Namespace
	st  metalog.State // ns, watched
	own *ownLog
	ing *ingest.Ingest

	lock   chan struct{} // held while connecting for the first time
	log    *metalog.Log  // does not change once caught is set
	caught atomic.Bool   // the log has caught up at least once

	// Guarded by Drive.mu.
	refs int
	idle chan struct{} // closed when refs is 0, set by who waits for that
}

// Open opens a space, see "Life cycle" in the package doc.
func Open(ctx context.Context, cfg Config) (_ *Drive, err error) {
	cfg.defaults()
	d := &Drive{
		cfg: cfg, wake: make(chan struct{}, 1), keep: make(chan struct{}, 1),
		ids: map[uint64]*node{}, inos: map[uint64]*node{},
		dirty: map[uint64]uint64{}, places: map[metalog.Place]*touch{}, unsure: true,
		streams: map[metalog.ID]bool{}, times: map[uint64]int64{},
	}
	d.ctx, d.cancel = context.WithCancel(context.Background())
	root := &node{id: RootID, ino: metalog.RootIno, typ: metalog.TypeDir, refs: 1}
	d.ids[RootID], d.inos[root.ino] = root, root
	if err := os.MkdirAll(cfg.Dir, 0o700); err != nil {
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
	if d.fetch, err = readpath.New(r); err != nil {
		return nil, err
	}
	if cfg.Create {
		if _, err := metalog.LoadRoot(ctx, cfg.Backend, cfg.Space); errors.Is(err, metalog.ErrNoLog) {
			if _, err := metalog.CreateRoot(ctx, cfg.Backend, cfg.Space); err != nil {
				return nil, err
			}
		}
	}
	if d.eng, err = d.openEngine(ctx); err != nil {
		return nil, err
	}
	d.lastUse.Store(time.Now().UnixNano())
	d.wg.Go(d.poll)
	d.wg.Go(d.keeper)
	return d, nil
}

// newMark is a file that is there until a new namespace has caught up for the
// first time. Without it, a start without network could show half of the drive.
const newMark = "namespace-incomplete"

// openEngine opens the four parts. It waits for the store only if it has to.
func (d *Drive) openEngine(ctx context.Context) (_ *engine, err error) {
	e := &engine{own: newOwnLog(d), lock: make(chan struct{}, 1)}
	e.ctx, e.cancel = context.WithCancel(context.Background())
	defer func() {
		if err != nil {
			d.shut(e, nil)
		}
	}()
	if e.wal, err = wal.Open(filepath.Join(d.cfg.Dir, "wal"), d.cfg.WAL); err != nil {
		return nil, fmt.Errorf("open write log: %w", err)
	}
	mark := filepath.Join(d.cfg.Dir, newMark)
	for rebuilds := 0; ; rebuilds++ {
		if e.ns, err = d.cfg.Namespace(ctx, filepath.Join(d.cfg.Dir, "ns")); err != nil {
			return nil, fmt.Errorf("open namespace: %w", err)
		}
		pos, err := e.ns.Position(ctx)
		if err != nil {
			return nil, err
		}
		if pos == (metalog.Position{}) {
			if err := os.WriteFile(mark, nil, 0o600); err != nil {
				return nil, err
			}
		}
		_, err = os.Stat(mark)
		isNew := err == nil
		e.st = d.watch(e.ns)
		cctx, cancel := ctx, context.CancelFunc(func() {})
		if !isNew {
			cctx, cancel = context.WithTimeout(ctx, d.cfg.StartWait)
		}
		err = d.connect(cctx, e)
		cancel()
		if err == nil {
			break
		}
		act := Classify(err)
		d.cfg.Logger.Warn("drive: the log cannot be read at the start", "err", err, "action", act.String())
		if act == Rebuild && rebuilds < 2 {
			if err := d.condemn(ctx, e, err); err != nil {
				return nil, err
			}
			continue
		}
		if isNew || ctx.Err() != nil {
			return nil, err
		}
		if act != Retry {
			d.setHalt(err)
		}
		break
	}

	c := ingest.Config{
		WAL: e.wal, Log: e.own, State: e.st, Index: e.ns, Reader: chunkReader{d.fetch}, Backend: d.cfg.Backend, Space: d.cfg.Space,
		OnEvent: d.event, Fatal: func(err error) bool { return Classify(err) > Retry }, Logger: d.cfg.Logger,
	}
	if d.cfg.Ingest != nil {
		d.cfg.Ingest(&c)
	}
	if e.ing, err = ingest.Open(c); err != nil {
		return nil, err
	}
	return e, nil
}

func (d *Drive) condemn(ctx context.Context, e *engine, why error) error {
	if e.log != nil {
		_ = e.log.Close(ctx)
		e.log = nil
	}
	d.cfg.Logger.Error("drive: the local namespace is built again", "err", why)
	err := errors.Join(e.ns.Condemn(why), e.ns.Close())
	e.ns = nil
	return err
}

// connect opens the log if that was not possible before, and catches up. Only then
// may ingest use it.
func (d *Drive) connect(ctx context.Context, e *engine) error {
	if e.caught.Load() {
		return e.log.CatchUp(ctx)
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
			break
		}
		r, ok := e.ns.(Reloader)
		if !ok || reloaded || !errors.Is(err, metalog.ErrNeedCheckpoint) {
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
	if !e.caught.Load() {
		if err := os.Remove(filepath.Join(d.cfg.Dir, newMark)); err != nil && !errors.Is(err, os.ErrNotExist) {
			return err
		}
		e.caught.Store(true)
		e.own.set(e.log)
	}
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
	if l, err := closedLog(); err == nil {
		e.own.set(l) // or Submit would wait for ever
	}
	if e.ing != nil {
		report("ingest", e.ing.Close())
		if why == nil {
			d.settle(e) // it still knows about numbers that have changed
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
		if limit == nil {
			t := time.NewTimer(d.cfg.RepairWait)
			defer t.Stop()
			limit = t.C
		}
		select {
		case <-ready:
		case <-ctx.Done():
			return nil, ctx.Err()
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
		for loads := 0; ; loads++ {
			err = fn(ectx, e)
			var need *metalog.NotLoadedError
			l, ok := e.ns.(metalog.Loader)
			if !ok || loads >= 100 || !errors.As(err, &need) {
				break
			}
			if err = l.Load(ectx, []*metalog.NotLoadedError{need}); err != nil {
				break
			}
		}
		done()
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
		if err != nil {
			return halted(err)
		}
		return fn(ctx, e)
	})
}

// setHalt notes that nothing may be changed any more, or with nil that it may.
func (d *Drive) setHalt(err error) {
	d.mu.Lock()
	was := d.halt
	d.halt = err
	d.mu.Unlock()
	if (was == nil) != (err == nil) {
		if err != nil {
			d.cfg.Logger.Error("drive: read only from now on", "err", err)
		} else {
			d.cfg.Logger.Info("drive: changes are possible again")
		}
	}
}

// repair starts to replace e, unless that has begun. The caller still holds e.
func (d *Drive) repair(e *engine, why error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.eng != e || d.closed {
		return
	}
	d.cfg.Logger.Warn("drive: local state is opened again", "err", why)
	d.eng, d.ready, d.repairing = nil, make(chan struct{}), why
	d.wg.Go(func() { d.replace(e, why) })
}

func (d *Drive) replace(e *engine, why error) {
	d.drain(e)
	rebuild := Classify(why) == Rebuild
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
	for wait := time.Second / 4; ; wait = min(2*wait, time.Minute) {
		n, err := d.openEngine(d.ctx)
		if err == nil {
			d.mu.Lock()
			closed := d.closed
			if !closed {
				d.eng, d.repairing, d.unsure = n, nil, true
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
		d.mu.Lock()
		d.repairing = err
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

// Flush waits until everything saved before the call is uploaded.
func (d *Drive) Flush(ctx context.Context) error {
	return d.do(ctx, func(ctx context.Context, e *engine) error { return e.ing.Flush(ctx) })
}

// Close closes the Drive. It waits for the upload of what is pending until ctx
// ends, and returns ErrNotUploaded if that was not enough. The Drive is closed in
// any case.
func (d *Drive) Close(ctx context.Context) error {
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
	if e != nil {
		d.drain(e)
		d.detach() // so that nothing waits for the end of an open file
		if !e.caught.Load() {
			_ = d.connect(ctx, e)
		}
		if ferr := e.ing.Flush(ctx); ferr != nil {
			if n := e.ing.Stats().Pending; n > 0 {
				err = fmt.Errorf("%w: %d: %w", ErrNotUploaded, n, ferr)
			}
		}
	}
	d.cancel()
	d.wg.Wait()
	if e != nil {
		d.shut(e, nil)
	}
	return errors.Join(err, d.fetch.Close(), d.cache.Close())
}

// Status says how the drive is, for people.
type Status struct {
	// ReadOnly is why nothing can be changed, or nil. The drive looks again from
	// time to time whether the reason has gone.
	ReadOnly error
	// Repairing is why the local state is being opened again, or nil.
	Repairing error
	// Connected is false until the log was read once since the start.
	Connected bool
	Position  metalog.Position
	Upload    ingest.Stats
	Read      readpath.Stats
	Cache     chunkcache.Stats
}

// Status returns a snapshot. It does not wait for anything but the local disk.
func (d *Drive) Status(ctx context.Context) Status {
	d.mu.Lock()
	s := Status{ReadOnly: d.halt, Repairing: d.repairing}
	e := d.eng
	if e != nil {
		e.refs++
	}
	d.mu.Unlock()
	if e != nil {
		s.Connected = e.caught.Load()
		s.Upload = e.ing.Stats()
		s.Position, _ = e.ns.Position(ctx)
		d.release(e)
	}
	s.Read, s.Cache = d.fetch.Stats(), d.cache.Stats()
	return s
}

func kick(c chan struct{}) {
	select {
	case c <- struct{}{}:
	default:
	}
}
