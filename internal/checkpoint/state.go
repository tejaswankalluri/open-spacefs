package checkpoint

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"golang.org/x/sync/errgroup"

	"github.com/tejaswankalluri/open-spacefs/internal/metalog"
	"github.com/tejaswankalluri/open-spacefs/internal/nsdb"
)

const (
	// maxReplay is how many segments Open rather applies than drop a local state
	// that is older than the checkpoint, with all folders it has loaded.
	maxReplay = 512
	// loadParallel is how many folders are loaded at once.
	loadParallel = 8
	// aheadDirs and aheadBytes bound what is read ahead after a folder was opened.
	aheadDirs  = 64
	aheadBytes = 4 << 20
	// maxRounds bounds how often a load may find that it needs something else.
	maxRounds = 10_000
	// checkEvery is how often Checkpoint runs the full Check of the DB.
	checkEvery = 24 * time.Hour
)

// Config is for Open and Mount.
type Config struct {
	Store
	// Dir is where the local database is, see nsdb.Open.
	Dir string
	// Host is used in the names of conflict copies.
	Host string
	// Cache is how many bytes of pages to keep, 0 means DefaultCache.
	Cache int64
}

// State is the local state of a mount: an nsdb.DB that loads from the checkpoint
// what it lacks. It is a metalog.State and a metalog.Loader. Its Lookup, Stat,
// Inode, ReadDir and Resolve load by themselves; all other methods are those of
// the DB.
type State struct {
	*nsdb.DB
	st Store
	c  *client

	ctx  context.Context // ends with Close
	stop context.CancelFunc
	bg   sync.WaitGroup

	mu      sync.Mutex
	src     *Reader // nil if the DB was made from the log alone
	loading map[uint64]*loading
	ahead   bool // something is being read ahead
	status  Status
	checked time.Time // when Checkpoint last ran the full Check
}

// loading is a folder that is being loaded.
type loading struct {
	done chan struct{}
	err  error
}

// ErrBehind means that the checkpoint in use was deleted, and that the local state
// is older than the new one. Catch up with the log and try again.
var ErrBehind = errors.New("checkpoint: the local state is behind the checkpoint")

var (
	_ metalog.State  = (*State)(nil)
	_ metalog.Loader = (*State)(nil)
)

// Open opens the local state of a space. An empty one starts from the checkpoint
// that ROOT names, with only the top folder loaded. One that is older than the
// checkpoint is brought up to it, or replaced if that would take long. If nsdb
// has moved a damaged database aside, this rebuilds it; see DB.MovedAside.
//
// Uploads that are still open are not part of the State. After Open their
// transactions are submitted again as after any restart.
func Open(ctx context.Context, cfg Config) (s *State, err error) {
	err = again(ctx, cfg.Store, func(root *metalog.StoredRoot) error {
		var pos metalog.Position
		if s, pos, err = newState(ctx, cfg); err != nil {
			return err
		}
		if err := s.attach(ctx, root, pos); err != nil {
			err = errors.Join(err, s.Close())
			s = nil
			return err
		}
		return nil
	})
	return s, err
}

func newState(ctx context.Context, cfg Config) (*State, metalog.Position, error) {
	db, err := nsdb.Open(cfg.Dir)
	if err != nil {
		return nil, metalog.Position{}, err
	}
	s := &State{DB: db, st: cfg.Store, c: newClient(cfg.Backend, cfg.Space, cfg.Cache), loading: map[uint64]*loading{}}
	s.ctx, s.stop = context.WithCancel(context.Background())
	pos, err := db.Position(ctx)
	if err != nil {
		return nil, pos, errors.Join(err, s.Close())
	}
	s.status = Status{Position: pos.Seq, LastCommit: time.Now()}
	return s, pos, nil
}

// attach connects the DB, which is at pos, to the checkpoint of root.
func (s *State) attach(ctx context.Context, root *metalog.StoredRoot, pos metalog.Position) error {
	if pos != (metalog.Position{}) && pos.LogID != root.LogID {
		return fmt.Errorf("%w: the local state is of log %s, the space has %s", metalog.ErrForked, pos.LogID, root.LogID)
	}
	ck := root.Checkpoint
	if ck == nil {
		return nil
	}
	r, err := s.c.open(ctx, root.LogID, *ck)
	if err != nil {
		return err
	}
	if pos.Seq < ck.Seq {
		if pos.Seq == 0 || ck.Seq-pos.Seq > maxReplay || pos.Seq+1 < root.LogFloor {
			return s.replace(ctx, r)
		}
		// If the machine slept since it has read ROOT, some of these segments may be
		// deleted. Then this fails, or they do not lead to the checkpoint, which is
		// checked below; and Open tries again with the new ROOT.
		if err := s.c.segments(ctx, pos.Seq, ck.Seq, func(segs []*metalog.Segment) error {
			for _, seg := range segs {
				if err := s.DB.Apply(ctx, seg); err != nil {
					return err
				}
			}
			return nil
		}); err != nil {
			return err
		}
		if pos, err = s.DB.Position(ctx); err != nil {
			return err
		}
	}
	if pos.Seq == ck.Seq && pos != r.top.pos {
		return fmt.Errorf("%w: the local state is at %+v, the checkpoint at %+v", metalog.ErrForked, pos, r.top.pos)
	}
	return s.move(ctx, r)
}

// move makes r the checkpoint that is loaded from.
func (s *State) move(ctx context.Context, r *Reader) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	err := s.DB.Rebase(ctx, r.at.Seq)
	if err == nil {
		s.setSource(r)
	}
	return err
}

// setSource needs s.mu.
func (s *State) setSource(r *Reader) {
	s.src = r
	s.status.Checkpoint, s.status.CheckpointAt, s.status.Records = r.at.Seq, time.UnixMilli(r.top.created), 0
	s.status.Position, s.status.Files = max(s.status.Position, r.at.Seq), r.Files()
}

func (s *State) source() *Reader {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.src
}

// replace puts the checkpoint in the place of all that the DB holds.
func (s *State) replace(ctx context.Context, r *Reader) error {
	g, gctx := errgroup.WithContext(ctx)
	var glob *globals
	g.Go(func() (err error) { glob, err = r.loadGlobals(gctx); return err })
	var top []*metalog.Inode
	g.Go(func() (err error) {
		top, err = r.inodes(gctx, map[uint64]metalog.Place{metalog.RootIno: {}})
		return err
	})
	g.Go(func() error { // its entries are going to be needed
		lo, hi := inodeKeys(metalog.RootIno)
		return r.prefetch(gctx, r.leaves(lo, hi), aheadBytes)
	})
	if err := g.Wait(); err != nil {
		return err
	}
	// Loads that are under way must not see the new DB with the old checkpoint.
	s.mu.Lock()
	err := s.DB.Replace(ctx, r.top.pos, func(b *nsdb.Base) error { return fill(b, top[0], glob) })
	if err == nil {
		s.setSource(r)
	}
	s.mu.Unlock()
	if err != nil {
		return err
	}
	return s.loadFolder(ctx, metalog.RootIno)
}

func fill(b *nsdb.Base, top *metalog.Inode, g *globals) error {
	if err := b.Root(top); err != nil {
		return err
	}
	for k, ino := range g.copies {
		if err := b.Copy(k.origin, k.ver, ino); err != nil {
			return err
		}
	}
	for ino, to := range g.aliases {
		if err := b.Alias(ino, to); err != nil {
			return err
		}
	}
	for _, p := range g.packs {
		if err := b.Pack(&p); err != nil {
			return err
		}
	}
	for from, m := range g.remaps {
		for _, to := range m {
			if err := b.Remap(from, to); err != nil {
				return err
			}
		}
	}
	for stream, n := range g.floors {
		if err := b.Floor(stream, n); err != nil {
			return err
		}
	}
	for stream, runs := range g.txns {
		for _, x := range runs {
			for i := range x.last - x.first + 1 {
				if err := b.Txn(metalog.TxnID{Stream: stream, N: x.first + i}, x.seq); err != nil {
					return err
				}
			}
		}
	}
	return nil
}

// Close stops reading ahead and closes the DB. Close the metalog.Log first.
func (s *State) Close() error {
	s.stop()
	s.bg.Wait()
	return s.DB.Close()
}

// Apply implements metalog.State.
func (s *State) Apply(ctx context.Context, seg *metalog.Segment) error {
	if err := s.DB.Apply(ctx, seg); err != nil {
		return err
	}
	records := 0
	for i := range seg.Txns {
		records += len(seg.Txns[i].Records)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.status.Position, s.status.LastCommit, s.status.LastWriter = seg.Seq, time.Now(), seg.Writer
	s.status.Records += records
	return nil
}

// Status is what a Policy decides on.
func (s *State) Status() Status {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.status
}

// Reload replaces all that the DB holds with the checkpoint that ROOT names now.
// It is for metalog.ErrNeedCheckpoint. Close the Log, call Reload, open the Log
// again, and submit what had no outcome, with Resubmit: the checkpoint has the
// ids of all transactions that landed and were not settled.
func (s *State) Reload(ctx context.Context) error {
	root, err := metalog.LoadRoot(ctx, s.st.Backend, s.st.Space)
	if err != nil {
		return err
	}
	if root.Checkpoint == nil {
		return ErrNone
	}
	pos, err := s.DB.Position(ctx)
	if err != nil {
		return err
	}
	if pos.LogID != root.LogID && pos != (metalog.Position{}) {
		return fmt.Errorf("%w: the space now has log %s", metalog.ErrForked, root.LogID)
	}
	if pos.Seq > root.Checkpoint.Seq {
		return fmt.Errorf("checkpoint: the local state is at segment %d, after checkpoint %d", pos.Seq, root.Checkpoint.Seq)
	}
	r, err := s.c.open(ctx, root.LogID, *root.Checkpoint)
	if err != nil {
		return err
	}
	return s.replace(ctx, r)
}

// Advance goes over to the checkpoint that ROOT names if it is newer and the
// local state has got that far. Call it at least once a day, because the pages of
// old checkpoints are deleted some time after they were replaced, and after each
// Write. It reports whether the State is on the newest checkpoint now.
func (s *State) Advance(ctx context.Context) (bool, error) {
	root, err := metalog.LoadRoot(ctx, s.st.Backend, s.st.Space)
	if err != nil {
		return false, err
	}
	return s.advance(ctx, root)
}

func (s *State) advance(ctx context.Context, root *metalog.StoredRoot) (bool, error) {
	pos, err := s.DB.Position(ctx)
	if err != nil {
		return false, err
	}
	if pos.LogID != root.LogID && !pos.LogID.IsZero() {
		return false, fmt.Errorf("%w: the space now has log %s", metalog.ErrForked, root.LogID)
	}
	ck, src := root.Checkpoint, s.source()
	// This ROOT may be a little older than the one that another call has read.
	if ck == nil || src != nil && src.at.Seq >= ck.Seq {
		return true, nil
	}
	if pos.Seq < ck.Seq {
		return false, nil
	}
	r, err := s.c.open(ctx, root.LogID, *ck)
	if err != nil {
		return false, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.src != src { // someone else was here
		return s.src.at.Seq >= ck.Seq, nil
	}
	if err := s.DB.Rebase(ctx, ck.Seq); err != nil {
		return false, err
	}
	s.setSource(r)
	return true, nil
}

// Checkpoint calls Write with the DB and goes over to the new checkpoint. After
// ErrSuperseded it goes over to that of the other machine, if it can.
//
// The first one after Open, and then one a day, runs the full Check of the DB
// before. It takes seconds for a million files, and Write compares all that it
// publishes in any case. That also covers a stop that was not clean, as a new
// process follows on it.
func (s *State) Checkpoint(ctx context.Context, commit func(context.Context, []metalog.Op) error) (*Stats, error) {
	s.mu.Lock()
	checked := s.checked
	s.mu.Unlock()
	if checked.IsZero() || longerThan(checked, checkEvery) {
		if err := s.fullCheck(ctx); err != nil {
			return nil, err
		}
	}
	root, stats, err := Write(ctx, s.st, WriteOptions{DB: s.DB, Commit: commit, Cache: s.c.most})
	if errors.Is(err, ErrSuperseded) {
		_, aerr := s.Advance(ctx)
		return nil, errors.Join(err, aerr)
	}
	if err != nil {
		return nil, err
	}
	_, err = s.advance(ctx, root)
	return stats, err
}

func (s *State) fullCheck(ctx context.Context) error {
	start := time.Now()
	if err := s.DB.Check(ctx); err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.checked = start
	return nil
}

// Load implements metalog.Loader.
func (s *State) Load(ctx context.Context, need []*metalog.NotLoadedError) error {
	inos, dirs := map[uint64]bool{}, map[uint64]bool{}
	for _, n := range need {
		if n.Entries {
			dirs[n.Ino] = true
		} else {
			inos[n.Ino] = true
		}
	}
	g, ctx := errgroup.WithContext(ctx)
	g.SetLimit(loadParallel)
	if len(inos) > 0 {
		g.Go(func() error {
			var missing []nsdb.Missing
			for ino := range inos {
				missing = append(missing, nsdb.Missing{Ino: ino})
			}
			return s.retry(ctx, func(r *Reader) error {
				part, err := r.part(ctx, missing)
				if err == nil {
					_, err = s.DB.Fill(ctx, r.at.Seq, part)
				}
				return err
			})
		})
	}
	for dir := range dirs {
		g.Go(func() error { return s.loadFolder(ctx, dir) })
	}
	return g.Wait()
}

// retry calls fn with the checkpoint, and again if the State went over to
// another one meanwhile.
func (s *State) retry(ctx context.Context, fn func(*Reader) error) error {
	for {
		r := s.source()
		if r == nil {
			return errors.New("checkpoint: something is not loaded, but there is no checkpoint to load it from")
		}
		err := fn(r)
		if err == nil || ctx.Err() != nil {
			return err
		}
		if errors.Is(err, ErrGone) && s.source() == r {
			// Too old? Then there is a newer one.
			if ok, aerr := s.Advance(ctx); aerr != nil {
				return errors.Join(err, aerr)
			} else if !ok {
				return fmt.Errorf("%w: %v", ErrBehind, err)
			}
		}
		if s.source() == r {
			return err
		}
	}
}

// part gets the inodes in question from the checkpoint.
func (r *Reader) part(ctx context.Context, missing []nsdb.Missing) (nsdb.Part, error) {
	at := map[uint64]metalog.Place{}
	var ask []uint64
	for _, m := range missing {
		if m.At == (metalog.Place{}) && m.Ino != metalog.RootIno {
			ask = append(ask, m.Ino)
		} else {
			at[m.Ino] = m.At
		}
	}
	var p nsdb.Part
	if len(ask) > 0 {
		places, err := r.places(ctx, ask)
		if err != nil {
			return p, err
		}
		for _, ino := range ask {
			if pl, ok := places[ino]; ok {
				at[ino] = pl
			} else {
				p.Absent = append(p.Absent, ino)
			}
		}
	}
	var err error
	p.Inodes, err = r.inodes(ctx, at)
	return p, err
}

// loadFolder makes sure that a folder and all its entries are loaded.
func (s *State) loadFolder(ctx context.Context, dir uint64) error {
	for {
		s.mu.Lock()
		l := s.loading[dir]
		if l == nil {
			l = &loading{done: make(chan struct{})}
			s.loading[dir] = l
			s.mu.Unlock()
			l.err = s.retry(ctx, func(r *Reader) error { return s.fillFolder(ctx, r, dir) })
			s.mu.Lock()
			delete(s.loading, dir)
			s.mu.Unlock()
			close(l.done)
			return l.err
		}
		s.mu.Unlock()
		select {
		case <-l.done:
		case <-ctx.Done():
			return ctx.Err()
		}
		// That the other caller gave up says nothing to this one.
		if !errors.Is(l.err, context.Canceled) && !errors.Is(l.err, context.DeadlineExceeded) {
			return l.err
		}
	}
}

// fillFolder gives the entries to the DB. Only the last call names the folder:
// until then nobody takes the entries for all of them. All of them come from one
// checkpoint, because after a Rebase the DB has forgotten what changed before.
func (s *State) fillFolder(ctx context.Context, r *Reader, dir uint64) error {
	if err := r.folder(ctx, dir, func(inodes []*metalog.Inode) error {
		_, err := s.DB.Fill(ctx, r.at.Seq, nsdb.Part{Inodes: inodes})
		return err
	}); err != nil {
		return err
	}
	part := nsdb.Part{Folders: []uint64{dir}}
	for range maxRounds {
		// The folder itself, and what has moved there since the checkpoint.
		missing, err := s.DB.Fill(ctx, r.at.Seq, part)
		if err != nil || len(missing) == 0 {
			return err
		}
		if part, err = r.part(ctx, missing); err != nil {
			return err
		}
		part.Folders = []uint64{dir}
	}
	return fmt.Errorf("checkpoint: folder %d does not get complete", dir)
}

// leaves returns the pages with the keys from lo to before hi of the entries and
// contents.
func (r *Reader) leaves(lo, hi string) (out []*leaf) {
	for _, id := range []tableID{tEntries, tContents} {
		for _, run := range r.tables[id].runs {
			out = append(out, overlap(run, lo, hi)...)
		}
	}
	return out
}

// prefetch gets pages into the cache, up to most bytes.
func (r *Reader) prefetch(ctx context.Context, leaves []*leaf, most int64) error {
	var want []*leaf
	seen := map[*leaf]bool{}
	for _, l := range leaves {
		if most -= l.size(); most < 0 {
			break
		}
		if !seen[l] {
			want, seen[l] = append(want, l), true
		}
	}
	_, err := r.c.load(ctx, want)
	return err
}

// readAhead gets the pages of the folders in a listing, because whoever walks a
// tree opens them next.
func (s *State) readAhead(es []nsdb.Entry) {
	r := s.source()
	if r == nil {
		return
	}
	var leaves []*leaf
	n := 0
	for _, e := range es {
		if e.Type == metalog.TypeDir && n < aheadDirs {
			lo, hi := inodeKeys(e.Ino)
			leaves = append(leaves, r.leaves(lo, hi)...)
			n++
		}
	}
	if n == 0 {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.ahead || s.ctx.Err() != nil {
		return
	}
	s.ahead = true
	s.bg.Go(func() {
		_ = r.prefetch(s.ctx, leaves, min(aheadBytes, s.c.most/4))
		s.mu.Lock()
		defer s.mu.Unlock()
		s.ahead = false
	})
}

// loaded calls fn until it lacks nothing any more.
func loaded[T any](ctx context.Context, s *State, fn func() (T, error)) (T, error) {
	for range maxRounds {
		v, err := fn()
		var need *metalog.NotLoadedError
		if !errors.As(err, &need) {
			return v, err
		}
		if err := s.Load(ctx, []*metalog.NotLoadedError{need}); err != nil {
			return v, err
		}
	}
	var none T
	return none, errors.New("checkpoint: loading gets nowhere")
}

// Lookup is nsdb.DB.Lookup. Like the others below it loads what it needs.
func (s *State) Lookup(ctx context.Context, dir uint64, name string) (nsdb.Entry, error) {
	return loaded(ctx, s, func() (nsdb.Entry, error) { return s.DB.Lookup(ctx, dir, name) })
}

// Stat is nsdb.DB.Stat.
func (s *State) Stat(ctx context.Context, ino uint64) (nsdb.Entry, error) {
	return loaded(ctx, s, func() (nsdb.Entry, error) { return s.DB.Stat(ctx, ino) })
}

// Inode is nsdb.DB.Inode.
func (s *State) Inode(ctx context.Context, ino uint64) (*metalog.Inode, error) {
	return loaded(ctx, s, func() (*metalog.Inode, error) { return s.DB.Inode(ctx, ino) })
}

// ReadDir is nsdb.DB.ReadDir. If the folder had to be loaded, the folders in it
// are read ahead.
func (s *State) ReadDir(ctx context.Context, dir uint64, after string, limit int) ([]nsdb.Entry, error) {
	es, err := s.DB.ReadDir(ctx, dir, after, limit)
	if !errors.Is(err, metalog.ErrNotLoaded) {
		return es, err
	}
	es, err = loaded(ctx, s, func() ([]nsdb.Entry, error) { return s.DB.ReadDir(ctx, dir, after, limit) })
	if err == nil {
		s.readAhead(es)
	}
	return es, err
}

// Resolve is nsdb.DB.Resolve.
func (s *State) Resolve(ctx context.Context, path string) (nsdb.Entry, error) {
	return loaded(ctx, s, func() (nsdb.Entry, error) { return s.DB.Resolve(ctx, path) })
}

// Action is what to do about an error.
type Action int

const (
	// Retry means that the same call may work later.
	Retry Action = iota
	// Reload means: close the Log, call State.Reload, open the Log again and submit
	// what is open again.
	Reload
	// Rebuild means: close the Log and the State, and open both again. nsdb starts
	// from empty then, and Open loads the checkpoint. Uploads are not lost, as they
	// are in the write-ahead log.
	Rebuild
	// Stop means that the log or the checkpoint is at fault. Nothing that is done
	// locally helps, and nothing may be skipped. Tell the user.
	Stop
	// NoCheckpoints means: keep the mount, but make no more checkpoints, and tell the
	// user. The log has to be repaired. If it is unusable for the mount as well, the
	// Log says so itself.
	NoCheckpoints
)

// Examine is Recovery for an error that this State, its Log or its Checkpoint
// returned, and prepares what it says. ErrMismatch, and ErrDiverged from the Log,
// are a suspicion against the local database. (From Checkpoint, ErrDiverged comes
// with ErrBadLog and is none.) So before it is given up, Examine runs the full
// Check, which tells whether it is damaged; the result is part of the error, for
// the user and the log file. Then it is condemned, so that the next Open rebuilds
// it, even if the Check has found nothing: it still does not agree with the log. If
// the same error comes back after that, the log is at fault. Then stop.
//
// The action is Retry if the Check could not run.
func (s *State) Examine(ctx context.Context, err error) (Action, error) {
	a := Recovery(err)
	if a != Rebuild || errors.Is(err, nsdb.ErrDamaged) || errors.Is(err, metalog.ErrForked) {
		return a, err
	}
	switch cerr := s.fullCheck(ctx); {
	case errors.Is(cerr, nsdb.ErrDamaged):
		return a, errors.Join(err, cerr) // which has condemned it
	case cerr != nil:
		return Retry, errors.Join(err, cerr)
	}
	return a, errors.Join(fmt.Errorf("checkpoint: the local database is intact, but: %w", err), s.DB.Condemn(err))
}

// Recovery says what to do about an error of a Log, a State or Write. If it says
// Rebuild and there is a State, call State.Examine first. If the same error comes
// back after a rebuild, stop.
func Recovery(err error) Action {
	switch {
	case errors.Is(err, ErrBadLog): // first, as it has the cause in it
		return NoCheckpoints
	case errors.Is(err, metalog.ErrNeedCheckpoint):
		return Reload
	case errors.Is(err, nsdb.ErrBadSegment):
		return Stop
	case errors.Is(err, nsdb.ErrDamaged), errors.Is(err, ErrMismatch), errors.Is(err, metalog.ErrDiverged), errors.Is(err, metalog.ErrForked):
		return Rebuild
	case errors.Is(err, ErrCorrupt), errors.Is(err, ErrUnsupported), errors.Is(err, ErrGone),
		errors.Is(err, metalog.ErrCorrupt), errors.Is(err, metalog.ErrUnsupported), errors.Is(err, metalog.ErrGap):
		return Stop
	}
	return Retry
}
