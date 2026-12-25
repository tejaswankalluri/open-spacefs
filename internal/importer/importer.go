package importer

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"golang.org/x/sync/errgroup"

	"github.com/tejaswankalluri/open-spacefs/internal/metalog"
	"github.com/tejaswankalluri/open-spacefs/internal/pack"
	"github.com/tejaswankalluri/open-spacefs/internal/store"
)

const (
	// GuardName is a symlink in the top folder of a drive whose import is not
	// finished.
	GuardName = ".ospacefs-import-unfinished"
)

// guardTarget is the target of the guard that an import makes. It is a message for
// people, and names the import.
func guardTarget(stream metalog.ID) string {
	return fmt.Sprintf("The import of the old drive is not finished. Run it again. (%s)", stream)
}

// Stream is the stream of the two transactions that every import of a space has
// in common. Never call Settled for it and never drop it: they are the record that
// the drive is complete. It is the same in all spaces.
var Stream = metalog.ID([]byte("ospacefs-import1"))

// startSeq is the segment of startTxn. An import must be the first to write to a
// drive, else that was in use before.
const startSeq = 1

// importPrefix begins the stream of every run, so that a segment shows by itself
// whether an import wrote it.
const importPrefix = "osimport"

func newStream() metalog.ID {
	id := metalog.NewID()
	copy(id[:], importPrefix)
	return id
}

func isImport(id metalog.ID) bool {
	return id == Stream || string(id[:len(importPrefix)]) == importPrefix
}

var (
	startTxn  = metalog.TxnID{Stream: Stream, N: 1} // creates the guard
	finishTxn = metalog.TxnID{Stream: Stream, N: 2} // removes it
)

var (
	// ErrProblems means that everything possible was imported, but the report has
	// problems, so the import is not finished.
	ErrProblems = errors.New("importer: the old drive has problems")
	// ErrFinished means the space was imported before. Nothing was changed.
	ErrFinished = errors.New("importer: the import is already finished")
	// ErrUnfinished means the new drive is not complete. Do not use it.
	ErrUnfinished = errors.New("importer: the import is not finished")
	// ErrNotImported means the space has an old drive that was not imported.
	ErrNotImported = errors.New("importer: the old drive was not imported")
	// ErrInUse means that the new drive has been in use. It may have the only copy of
	// files. Never delete anything below v3/ then.
	ErrInUse = errors.New("importer: the new drive is or was in use, do not delete it")
	// ErrOldFiles means that the new drive is in use without an import, and there
	// are files that only old clients show, see Ready.
	ErrOldFiles = errors.New("importer: the bucket has files of an old version of ospacefs that the new drive does not show")
	// ErrGoingBack means that GoBack was interrupted. Call it again.
	ErrGoingBack = errors.New("importer: going back to the old version was interrupted, do it again")
	// ErrReopened means that GoBack has given the old drive back to the old version,
	// and must be called once more before another import.
	ErrReopened = errors.New("importer: the drive went back to the old version, go back once more to clean up before you move again")
	// ErrNotLocked means that there is no fence, see FenceKey.
	ErrNotLocked = errors.New("importer: old versions of ospacefs are not locked out of this drive")
	// ErrDebris means that there are parts of a new drive, but not its beginning.
	// GoBack names them and can remove them.
	ErrDebris = errors.New("importer: there are parts of a removed new drive, go back to the old one first")
	// ErrStray means that the log of the new drive is broken. Either it has a segment
	// that does not belong to it, for instance from a computer that slept while an
	// earlier new drive was removed. Then GoBack names it and can remove it together
	// with the drive. Or a segment is lost. If people have used the drive, GoBack
	// refuses with ErrInUse.
	ErrStray = errors.New("importer: the log of the new drive is broken. Do not use it. Going back ({go-back}) says whether you can move again")
	// ErrOnlyCopy means that the old drive has lost, damaged or changed files which the
	// new one still has as they were. CopyOut saves them.
	ErrOnlyCopy = errors.New("importer: the old drive does not have some files as the new one has them")
	// ErrOldEmpty means that only the new drive still knows the files.
	ErrOldEmpty = errors.New("importer: the old drive has no files any more, the new one has the only list of them")
	// ErrNothing means the space has no old drive.
	ErrNothing = errors.New("importer: there are no files of an old drive")
	// ErrSuperseded means another import of the space has taken over.
	ErrSuperseded = errors.New("importer: another import has taken over")
	// ErrForeign means that something else than an import wrote to the new drive
	// before it was finished. The import stops when it sees that, but what it had
	// sent already may still land, also the removal of a file that it had made, is
	// not in the old drive any more, and was renamed by somebody at this moment.
	// CopyOut saves what others wrote, GoBack removes the unfinished drive.
	ErrForeign = errors.New("importer: the new drive has changes that no import made")
	// ErrChanging means the old drive changed each time it was read.
	ErrChanging = errors.New("importer: the old drive keeps changing, unmount it everywhere")
	// ErrMismatch means the new drive differs from the old one after everything was
	// written. The import is not finished.
	ErrMismatch = errors.New("importer: the new drive is not equal to the old one")
)

// Options configures an import. Space and Backend are required.
type Options struct {
	Space   string
	Backend store.Backend
	Host    string // see metalog.Config

	// Parallel is how many manifests are read at the same time, 32 by default.
	Parallel int
	// Rounds is how often the old drive is read again if it changed meanwhile, 5
	// by default.
	Rounds int
	// Accept finishes an import in spite of problems, if they are exactly those of
	// the report whose ProblemsID this is. The files named there are then missing
	// in the new drive.
	Accept string
	// Progress, if set, is called often, but never by two goroutines at once. It
	// must return soon.
	Progress func(Progress)

	// Test hooks.
	retryDelay time.Duration
	step       func(string)
	now        func() time.Time     // wall clock
	mono       func() time.Duration // as time.Since: it stands still in sleep, and nobody can set it
	grace      time.Duration        // see deleteGrace
	unfenced   bool                 // import without a fence
	txnOps     int
	queueBytes int
}

func (o *Options) prepare() (*counted, error) {
	s := o.Space
	if s == "" || s == "." || s == ".." || strings.ContainsAny(s, "/\\\x00") {
		return nil, fmt.Errorf("importer: invalid space name %q", s)
	}
	if o.Backend == nil {
		return nil, errors.New("importer: no backend")
	}
	if o.Parallel <= 0 {
		o.Parallel = 32
	}
	if o.Rounds <= 0 {
		o.Rounds = 5
	}
	if o.retryDelay <= 0 {
		o.retryDelay = 500 * time.Millisecond
	}
	if o.Progress == nil {
		o.Progress = func(Progress) {}
	}
	if o.txnOps <= 0 {
		o.txnOps, o.queueBytes = txnOps, queueBytes
	}
	if o.now == nil {
		// Without the monotonic reading, which stands still while a machine sleeps.
		o.now = func() time.Time { return time.Now().Round(0) }
	}
	if o.mono == nil {
		start := time.Now()
		o.mono = func() time.Duration { return time.Since(start) }
	}
	if o.grace <= 0 {
		o.grace = deleteGrace
	}
	if o.step == nil {
		o.step = func(string) {}
	}
	return &counted{Backend: o.Backend}, nil
}

func (o *Options) old(b store.Backend) *oldDrive {
	return &oldDrive{
		b: b, space: o.Space, parallel: o.Parallel, delay: o.retryDelay, now: o.now,
		progress: func(phase string, done, total int) { o.Progress(Progress{phase, done, total}) },
	}
}

// Import makes the new drive of a space equal to its old one and marks it as
// finished. It can be interrupted at any moment and called again, on any
// machine. If two run at the same time, the one that began first ends with
// ErrSuperseded. Do not call it in a loop on several machines.
//
// The report is not nil if the old drive could be read, whatever the error.
func Import(ctx context.Context, o Options) (*Report, error) {
	b, err := o.prepare()
	if err != nil {
		return nil, err
	}
	return (&importer{o: o, b: b, old: o.old(b), state: newState()}).run(ctx, false)
}

// DryRun reads the same as Import and reports the same, but writes nothing.
func DryRun(ctx context.Context, o Options) (*Report, error) {
	b, err := o.prepare()
	if err != nil {
		return nil, err
	}
	return (&importer{o: o, b: b, old: o.old(b), state: newState()}).run(ctx, true)
}

type importer struct {
	o     Options
	b     *counted
	old   *oldDrive
	state *state
	log   *metalog.Log // nil if a dry run found no log

	stream metalog.ID // of this call
	n      uint64
	guard  uint64
	packs  int
}

func (im *importer) run(ctx context.Context, dry bool) (rep *Report, err error) {
	start := time.Now()
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	defer func() {
		if rep != nil {
			rep.Used, rep.Elapsed = im.b.used(), time.Since(start)
		}
	}()

	im.o.Progress(Progress{Phase: "list"})
	list, err := im.old.list(ctx)
	if err != nil {
		return nil, err
	}
	// The log comes first, to find out early that there is nothing to do.
	if err := im.open(ctx, !dry && len(list.objs) > 0 && (list.fenced || im.o.unfenced)); err != nil {
		return nil, err
	}
	if im.log != nil {
		defer func() {
			// After an error there may be transactions left that nobody waits for.
			cctx, ccancel := context.WithCancel(context.WithoutCancel(ctx))
			defer ccancel()
			if err != nil {
				ccancel()
			}
			_ = im.log.Close(cctx)
		}()
	}
	resumed, err := im.usable()
	if err != nil {
		return nil, err
	}
	if !resumed && len(list.objs) == 0 {
		return nil, fmt.Errorf("%w in space %q", ErrNothing, im.o.Space)
	}
	if !dry && !list.fenced && !im.o.unfenced {
		return nil, ErrNotLocked
	}

	rep = &Report{Space: im.o.Space, DryRun: dry, Resumed: resumed}
	logged := 0
	for rep.Rounds = 1; ; rep.Rounds++ {
		var t *tree
		var problems []Problem
		if t, problems, err = look(ctx, im.old, list, rep); err != nil {
			return rep, err
		}
		if !dry {
			if im.guard == 0 {
				if err := im.claim(ctx); err != nil {
					return rep, err
				}
			}
			// Another import may have done some of the work since.
			if err := im.check(ctx); err != nil {
				return rep, err
			}
		}
		var diff *comparison
		if diff, err = im.state.compare(t, unclear(problems)); err != nil {
			return rep, err
		}
		if t.kept, _, err = im.old.leftovers(ctx, diff); err != nil {
			return rep, err
		}
		rep.Problems = explain(problems, diff.problems)
		sortProblems(rep.Problems)
		if dry {
			rep.Created, rep.Updated, rep.Removed = 0, 0, 0
		}
		logged = im.count(rep, t, diff)
		if !dry {
			if err := im.write(ctx, t, diff); err != nil {
				return rep, err
			}
			if err := im.mine(); err != nil { // the writes brought the state up to date
				return rep, err
			}
			if diff, err = im.state.compare(t, unclear(problems)); err != nil {
				return rep, err
			}
			if len(diff.changes) > 0 {
				return rep, fmt.Errorf("%w: %d differences, the first is %s",
					ErrMismatch, len(diff.changes), im.state.describe(t, diff.changes[0]))
			}
		}
		im.o.step("written")

		// Is this still the old drive?
		var changed []Problem
		if list, changed, err = im.settle(ctx, t, rep); err != nil || len(changed) == 0 {
			break
		}
		rep.Notices = append(rep.Notices, changed...)
		if rep.Rounds == im.o.Rounds {
			err = fmt.Errorf("%w (%d changes in the last round)", ErrChanging, len(changed))
			break
		}
	}
	sortProblems(rep.Notices)
	rep.Notices = slices.Compact(rep.Notices)
	if err == nil && dry {
		im.estimate(rep, logged)
	}
	return rep, err
}

// maxPause is how old the last look at the old drive may be at the finish.
const maxPause = time.Minute

// settle ends an import, unless the old drive has changed: then it returns the new
// listing and the changes. For a dry run it only looks.
func (im *importer) settle(ctx context.Context, t *tree, rep *Report) (*listing, []Problem, error) {
	for range 5 {
		wall, mono := im.o.now(), im.o.mono()
		list, changed, err := im.confirm(ctx, t)
		looked := im.o.now()
		if err != nil || len(changed) > 0 || rep.DryRun {
			return list, changed, err
		}
		if !list.fenced && !im.o.unfenced {
			return nil, nil, ErrNotLocked
		}
		// The look itself may take long, but must not contain a pause: while the
		// machine sleeps, only the wall clock goes on.
		paused := func() bool {
			now := im.o.now()
			return now.Sub(looked) > maxPause || (now.Sub(wall)-(im.o.mono()-mono)).Abs() > maxPause
		}
		if id := rep.ProblemsID(); id != "" && id != im.o.Accept {
			return nil, nil, fmt.Errorf("%w: %d, see the report", ErrProblems, len(rep.Problems))
		}
		im.o.step("finishing")
		if err := im.check(ctx); err != nil {
			return nil, nil, err
		}
		if err := im.strays(ctx); err != nil {
			return nil, nil, err
		}
		if paused() {
			continue
		}
		if err := im.finish(ctx); err != nil {
			return nil, nil, err
		}
		if err := im.strays(ctx); err != nil {
			return nil, nil, err
		}
		rep.Finished = true
		if paused() {
			rep.Warnings = append(rep.Warnings, WarnLate)
		}
		im.state.mu.RLock()
		defer im.state.mu.RUnlock()
		if im.state.foreign != "" {
			rep.Warnings = append(rep.Warnings, WarnForeign)
		}
		return nil, nil, nil
	}
	return nil, nil, fmt.Errorf("%w: more than %v passed after each look at it", ErrChanging, maxPause)
}

// strays returns ErrStray if there are segments that no client can read. Those that
// arrive later are found by Verify, and by every computer that mounts the drive,
// when it catches up.
func (im *importer) strays(ctx context.Context) error {
	objs, err := im.b.List(ctx, metalog.LogPrefix(im.o.Space))
	if err != nil {
		return fmt.Errorf("importer: %w", err)
	}
	if err := im.log.CatchUp(ctx); err != nil {
		return openError(ctx, im.b, im.o.Space, err)
	}
	im.state.mu.RLock()
	defer im.state.mu.RUnlock()
	if n := len(objs); n > 0 && objs[n-1].Key > metalog.SegmentKey(im.o.Space, im.state.pos.Seq) {
		return fmt.Errorf("%w: %s", ErrStray, objs[n-1].Key)
	}
	return nil
}

// check brings the state up to date and returns an error if something else than an
// import wrote to the drive, or another import took over.
func (im *importer) check(ctx context.Context) error {
	if err := im.log.CatchUp(ctx); err != nil {
		return openError(ctx, im.b, im.o.Space, err)
	}
	return im.mine()
}

// mine is check for what the state knows already.
func (im *importer) mine() error {
	if _, err := im.usable(); err != nil {
		return err
	}
	im.state.mu.RLock()
	defer im.state.mu.RUnlock()
	if im.state.guard != im.guard {
		return ErrSuperseded
	}
	return nil
}

// unclear reports whether there are manifests that may be about any file. Then a
// file that is only in the new drive may be one of them, even if a path could be
// recovered: the file may have been renamed.
func unclear(problems []Problem) bool {
	return slices.ContainsFunc(problems, func(p Problem) bool {
		switch p.Kind {
		case Unreadable, Damaged, Newer, WrongID, BadPath, TooLarge, Emptied:
			return true
		}
		return false
	})
}

// openError explains why a new drive cannot be opened or read.
func openError(ctx context.Context, b store.Backend, space string, err error) error {
	if errors.Is(err, metalog.ErrUnsupported) || errors.Is(err, metalog.ErrGap) {
		if back := Removed(ctx, b, space); errors.Is(back, ErrGoingBack) || errors.Is(back, ErrReopened) {
			return back
		}
	}
	if errors.Is(err, metalog.ErrGap) || errors.Is(err, metalog.ErrForked) {
		return fmt.Errorf("%w: %w", ErrStray, err)
	}
	if errors.Is(err, metalog.ErrNeedCheckpoint) { // only a drive in use loses the start of its log
		return fmt.Errorf("%w: %w", ErrInUse, err)
	}
	return fmt.Errorf("importer: read the new drive: %w", err)
}

// open connects to the log of the space. It starts one only with create.
func (im *importer) open(ctx context.Context, create bool) error {
	cfg := metalog.Config{Backend: im.b, Space: im.o.Space, Host: im.o.Host, State: im.state}
	log, err := metalog.Open(ctx, cfg)
	if errors.Is(err, metalog.ErrNoLog) {
		if !create {
			return im.state.Init(ctx, metalog.NewID())
		}
		var objs []store.ObjectInfo
		if objs, err = im.b.ListAfter(ctx, metalog.Prefix(im.o.Space), "", 1); err != nil {
			return fmt.Errorf("importer: %w", err)
		}
		if len(objs) == 0 {
			if _, err := metalog.CreateRoot(ctx, im.b, im.o.Space); err != nil {
				return openError(ctx, im.b, im.o.Space, err)
			}
		} // else another import has just begun, or this is debris
		if log, err = metalog.Open(ctx, cfg); errors.Is(err, metalog.ErrNoLog) {
			return ErrDebris
		}
	}
	if err != nil {
		return openError(ctx, im.b, im.o.Space, err)
	}
	im.log = log
	if err := log.CatchUp(ctx); err != nil {
		cctx, cancel := context.WithCancel(ctx)
		cancel()
		_ = log.Close(cctx)
		return openError(ctx, im.b, im.o.Space, err)
	}
	return nil
}

// usable reports whether an import has begun, or why there can be none.
func (im *importer) usable() (started bool, err error) {
	s := im.state
	s.mu.RLock()
	defer s.mu.RUnlock()
	switch {
	case s.broken != nil:
		return false, s.broken
	case s.finished:
		return true, ErrFinished
	case s.inUse:
		return false, ErrInUse
	case s.foreign != "":
		return s.started, fmt.Errorf("%w: %s", ErrForeign, s.foreign)
	case s.started && s.guard == 0:
		return true, fmt.Errorf("%w: %s is gone", ErrForeign, GuardName)
	}
	return s.started, nil
}

// look reads the old drive and builds the tree it should become.
func look(ctx context.Context, old *oldDrive, list *listing, rep *Report) (*tree, []Problem, error) {
	if err := old.read(ctx, list); err != nil {
		return nil, nil, err
	}
	old.progress("check", 0, 0)
	sizes, err := old.blockSizes(ctx)
	if err != nil {
		return nil, nil, err
	}
	t, problems := old.build(sizes)
	if len(list.objs) == 0 {
		problems = append(problems, Problem{Kind: Emptied})
	}
	rep.Fenced, rep.Manifests = old.fenced, len(old.manifests)
	rep.Warnings = old.warnings()
	rep.Files, rep.Folders, rep.Bytes, rep.Blocks = len(t.files), len(t.folders), t.bytes, len(sizes)
	rep.Notices = slices.DeleteFunc(rep.Notices, func(p Problem) bool { return p.Kind != Changed })
	rep.Notices = append(rep.Notices, old.strays...)
	for _, m := range old.manifests {
		rep.Notices = append(rep.Notices, m.notices...)
	}
	return t, problems, nil
}

// confirm lists the old drive again. It returns what is not as it was read. An
// empty result means: when the listings began, every manifest was the one that
// was imported, and every block was there.
func (im *importer) confirm(ctx context.Context, t *tree) (*listing, []Problem, error) {
	im.o.Progress(Progress{Phase: "confirm"})
	var list *listing
	g, gctx := errgroup.WithContext(ctx)
	g.Go(func() (err error) {
		list, err = im.old.list(gctx)
		return err
	})
	left := map[pack.Hash]int64{}
	for _, f := range t.files {
		for _, b := range f.blocks {
			left[b.hash] = int64(b.size)
		}
	}
	for h, size := range t.kept {
		left[h] = size
	}
	g.Go(func() error {
		return im.old.eachBlock(gctx, func(h pack.Hash, size int64) {
			if left[h] == size {
				delete(left, h)
			}
		})
	})
	if err := g.Wait(); err != nil {
		return nil, nil, err
	}
	changed := im.old.changes(list)
	for h := range left {
		changed = append(changed, Problem{Kind: Changed, Key: blocksPrefix(im.o.Space) + h.String(), Detail: "block deleted"})
	}
	return list, changed, nil
}

// count adds the changes to the report and returns about how many bytes of log
// they are.
func (im *importer) count(rep *Report, t *tree, c *comparison) (bytes int) {
	for _, ch := range c.changes {
		switch ch.act {
		case actRemove:
			rep.Removed++
			rep.Notices = append(rep.Notices, Problem{
				Kind: Changed, Path: im.state.lockedPath(ch.ino), Detail: "imported earlier, not in the old drive any more",
			})
		case actMkdir, actCreate:
			rep.Created++
		default:
			rep.Updated++
		}
		bytes += logBytes(t, ch)
	}
	return bytes
}

func (s *state) lockedPath(ino uint64) string {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.path(ino)
}

// logBytes is about how much a change takes in the log.
func logBytes(t *tree, c change) int {
	n := 64
	switch {
	case c.act == actMkdir:
		n += len(t.folders[c.dir].name)
	case c.file != nil:
		n += len(baseName(c.file.path))
		if p := pageCount(c.file); p > 0 {
			n += 100 * p
		} else {
			n += 37 * len(c.file.blocks)
		}
	}
	return n
}

// estimate says what an import costs that finds the drive as this dry run did.
func (im *importer) estimate(rep *Report, bytes int) {
	const segment = 4 << 20 // the Log closes a batch at this size
	e := im.b.used()
	// The first listings, the reads and the last listings are the same. The log
	// takes the start, the finish and the changes between. Before the changes and
	// around the finish, a few requests look for segments and at ROOT.
	e.A += 4 + int64(bytes/segment) + 1
	e.B += 9 + int64(bytes/segment)
	if im.log == nil { // the import looks for debris, makes ROOT, reads it again, and lists the segments
		e.A += 3
		e.B++
	}
	rep.Estimate = e
	for _, m := range im.old.manifests {
		if m.file != nil {
			if n := pageCount(m.file); n > 0 {
				rep.Estimate.A += 1 + int64(n)/12
			}
		}
	}
}

// claim makes this import the only one that can write, see doc.go.
func (im *importer) claim(ctx context.Context) error {
	im.stream = newStream()
	for range 10 {
		started, err := im.usable()
		if err != nil {
			return err
		}
		guard := &metalog.Create{Inode: metalog.Inode{
			Ino: metalog.NewIno(), Parent: metalog.RootIno, Name: GuardName, Type: metalog.TypeSymlink,
			Mode: 0o777, Mtime: time.Now().UnixNano(), Target: guardTarget(im.stream),
		}}
		req := metalog.Request{ID: startTxn, Ops: []metalog.Op{guard}}
		if started {
			im.state.mu.RLock()
			old := im.state.guard
			im.state.mu.RUnlock()
			im.n++
			req = metalog.Request{
				ID:  metalog.TxnID{Stream: im.stream, N: im.n},
				Ops: append(im.release(old), guard),
			}
		}
		res, err := im.log.Commit(ctx, req)
		var refused *metalog.RejectError
		switch {
		case errors.As(err, &refused) && started && refused.Op == 0 && errors.Is(err, metalog.ErrNotFound):
			continue // another import has replaced the guard, or finished
		case err != nil:
			return im.commitError(ctx, err)
		case res.Duplicate:
			continue // another import has begun
		}
		if _, err := im.usable(); errors.Is(err, ErrInUse) {
			// Somebody began to use the drive this moment. The start does not count
			// then, see StatusOf. Take the guard away again.
			_, _ = im.log.Commit(ctx, metalog.Request{ID: metalog.TxnID{Stream: im.stream, N: im.n + 1}, Ops: im.release(guard.Inode.Ino)})
			return err
		}
		im.guard = guard.Inode.Ino
		im.o.step("claimed")
		return nil
	}
	return fmt.Errorf("%w several times", ErrSuperseded)
}

// commitError explains the refusal of a transaction that began with the guard.
func (im *importer) commitError(ctx context.Context, err error) error {
	if _, no := im.usable(); no != nil && !errors.Is(no, ErrFinished) {
		return no
	}
	var refused *metalog.RejectError
	if errors.As(err, &refused) && refused.Op == 0 && errors.Is(err, metalog.ErrNotFound) {
		return ErrSuperseded
	}
	err = openError(ctx, im.b, im.o.Space, err)
	if errors.Is(err, ErrGoingBack) || errors.Is(err, ErrReopened) || errors.Is(err, ErrStray) || errors.Is(err, ErrInUse) {
		return err
	}
	return fmt.Errorf("importer: write the new drive: %w", errors.Unwrap(err))
}

const (
	txnBytes = 512 << 10
	txnOps   = 4000
	// queueBytes is how much is handed to the log before the first of it has
	// landed.
	queueBytes = 16 << 20
)

// writer groups operations into transactions.
type writer struct {
	im    *importer
	ctx   context.Context
	ops   []metalog.Op
	bytes int
	done  int // changes in ops

	queue  []queued
	queued int // bytes
	landed int // changes
	total  int
}

type queued struct {
	t           *metalog.Ticket
	bytes, done int
}

// write makes the changes of c.
func (im *importer) write(ctx context.Context, t *tree, c *comparison) error {
	w := &writer{im: im, ctx: ctx, total: len(c.changes)}
	parent := func(dir int32) (uint64, string) {
		if dir < 0 {
			return metalog.RootIno, ""
		}
		return c.dirs[dir], t.folders[dir].name
	}
	for _, ch := range c.changes {
		var ops []metalog.Op
		switch ch.act {
		case actRemove:
			im.state.mu.RLock()
			_, made := im.state.made[ch.ino]
			im.state.mu.RUnlock()
			if !made { // check should have found this
				return fmt.Errorf("%w: %q", ErrForeign, im.state.lockedPath(ch.ino))
			}
			ops = append(ops, &metalog.Remove{Ino: ch.ino, Seen: ch.ver})
		case actMkdir:
			d := t.folders[ch.dir]
			ino := metalog.NewIno()
			up, name := parent(d.parent)
			c.dirs[ch.dir] = ino
			ops = append(ops, &metalog.Create{ParentName: name, Inode: metalog.Inode{
				Ino: ino, Parent: up, Name: d.name, Type: metalog.TypeDir, Mode: folderMode, Mtime: d.mtime,
			}})
		case actCreate, actWrite:
			f := ch.file
			content, add, err := im.content(ctx, f)
			if err != nil {
				return err
			}
			ops = append(ops, add...)
			up, name := parent(ch.dir)
			if ch.act == actCreate {
				ops = append(ops, &metalog.Create{ParentName: name, Inode: metalog.Inode{
					Ino: metalog.NewIno(), Parent: up, Name: baseName(f.path), Type: metalog.TypeFile,
					Mode: fileMode, Mtime: f.mtime, Ver: metalog.NewVersion(), Content: content,
				}})
			} else {
				ops = append(ops, &metalog.Write{
					Ino: ch.ino, Base: ch.ver, Ver: metalog.NewVersion(), Mtime: f.mtime, Content: content,
					Parent: up, Name: baseName(f.path), ParentName: name, Mode: fileMode,
				})
			}
		case actAttr:
			ops = append(ops, &metalog.SetAttr{Ino: ch.ino, Seen: ch.ver, SeenInLog: true, Mode: &ch.mode, Mtime: &ch.mtime})
		}
		if err := w.add(ops, logBytes(t, ch)); err != nil {
			return err
		}
	}
	if err := w.flush(); err != nil {
		return err
	}
	return w.wait(0)
}

// add adds operations that must go into one transaction.
func (w *writer) add(ops []metalog.Op, bytes int) error {
	if len(w.ops) > 0 && (w.bytes+bytes > txnBytes || len(w.ops)+len(ops) > w.im.o.txnOps) {
		if err := w.flush(); err != nil {
			return err
		}
	}
	w.ops, w.bytes, w.done = append(w.ops, ops...), w.bytes+bytes, w.done+1
	return nil
}

func (w *writer) flush() error {
	if len(w.ops) == 0 {
		return nil
	}
	if err := w.im.mine(); err != nil {
		return err
	}
	w.queue = append(w.queue, queued{w.im.submit(w.ops), w.bytes, w.done})
	w.queued += w.bytes
	w.ops, w.bytes, w.done = nil, 0, 0
	w.im.o.step("submitted")
	return w.wait(w.im.o.queueBytes)
}

// wait waits until at most limit bytes are under way.
func (w *writer) wait(limit int) error {
	for len(w.queue) > 0 && (w.queued > limit || limit == 0) {
		q := w.queue[0]
		if _, err := q.t.Wait(w.ctx); err != nil {
			return w.im.commitError(w.ctx, err)
		}
		w.queue = w.queue[1:]
		w.queued -= q.bytes
		w.landed += q.done
		w.im.o.Progress(Progress{"write", w.landed, w.total})
	}
	return nil
}

// hold is the first operation of every transaction but the start. The transaction
// is refused as a whole if the guard is not there any more, because another import
// has replaced it or the import is finished. The time shows that the import is
// alive.
func (im *importer) hold(guard uint64) metalog.Op {
	now := time.Now().UnixNano()
	return &metalog.SetAttr{Ino: guard, Mtime: &now}
}

// release removes a guard. Remove alone would not do: removing what is gone is no
// error.
func (im *importer) release(guard uint64) []metalog.Op {
	return []metalog.Op{im.hold(guard), &metalog.Remove{Ino: guard}}
}

// submit hands a transaction to the log. It is refused if this import does not
// hold the guard any more.
func (im *importer) submit(ops []metalog.Op) *metalog.Ticket {
	im.n++
	return im.log.Submit(metalog.Request{
		ID:  metalog.TxnID{Stream: im.stream, N: im.n},
		Ops: append([]metalog.Op{im.hold(im.guard)}, ops...),
	})
}

// content returns the new content of f. A block list that is too long for the
// file record is stored in packs, which the returned operations announce.
func (im *importer) content(ctx context.Context, f *oldFile) (metalog.Content, []metalog.Op, error) {
	n := pageCount(f)
	if n == 0 {
		return metalog.NewContent(f.chunks(0, len(f.blocks))...), nil, nil
	}
	var ops []metalog.Op
	pages := make([]metalog.Page, 0, n)
	b, err := pack.NewBuilder(pack.KindMeta)
	if err != nil {
		return metalog.Content{}, nil, fmt.Errorf("importer: %w", err)
	}
	seal := func() error {
		obj, err := b.Seal()
		if err != nil {
			return fmt.Errorf("importer: %w", err)
		}
		// The key is new and random, so repeating this PUT is harmless.
		err = im.old.retry(ctx, func(ctx context.Context) error {
			return im.b.Put(ctx, pack.Key(im.o.Space, b.ID()), bytes.NewReader(obj), int64(len(obj)))
		})
		if err != nil {
			return fmt.Errorf("importer: store the block list of %s: %w", f.key, err)
		}
		ops = append(ops, &metalog.AddPack{Pack: b.ID(), Size: int64(len(obj)), Kind: pack.KindMeta})
		im.o.step("packed")
		return nil
	}
	for i := range n {
		data, size, err := encodePage(f, i)
		if err != nil {
			return metalog.Content{}, nil, err
		}
		if b.Count() > 0 && !b.Fits(len(data)) {
			if err := seal(); err != nil {
				return metalog.Content{}, nil, err
			}
			b.Reset()
		}
		ref, err := b.Add(data)
		if err != nil {
			return metalog.Content{}, nil, fmt.Errorf("importer: %w", err)
		}
		pages = append(pages, metalog.Page{Ref: ref, Len: size})
	}
	if err := seal(); err != nil {
		return metalog.Content{}, nil, err
	}
	return metalog.Content{Size: f.size, Pages: pages}, ops, nil
}

// finish records that the drive is complete.
func (im *importer) finish(ctx context.Context) error {
	// Nobody submits the transactions of this stream again. The state need not
	// remember them.
	im.log.Settled(im.stream, im.n+1)
	res, err := im.log.Commit(ctx, metalog.Request{ID: finishTxn, Ops: im.release(im.guard)})
	if err != nil {
		return im.commitError(ctx, err)
	}
	if res.Duplicate { // another import took over and finished
		return ErrFinished
	}
	// The Log trusts its ROOT for a long time. GoBack may have removed the drive.
	root, err := metalog.LoadRoot(ctx, im.b, im.o.Space)
	if errors.Is(err, metalog.ErrNoLog) || err == nil && root.LogID != im.state.logID() {
		return ErrGoingBack
	}
	if err != nil {
		return openError(ctx, im.b, im.o.Space, err)
	}
	return nil
}
