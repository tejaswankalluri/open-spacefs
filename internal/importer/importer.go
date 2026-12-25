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

	guardTarget = "The import of the old drive is not finished. Run it again."
)

// Stream is the stream of the two transactions that every import of a space has
// in common. Never call Settled for it and never drop it: they are the record that
// the drive is complete. It is the same in all spaces.
var Stream = metalog.ID([]byte("ospacefs-import1"))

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
	// ErrNothing means the space has no old drive.
	ErrNothing = errors.New("importer: there are no files of an old drive")
	// ErrSuperseded means another import of the space has taken over.
	ErrSuperseded = errors.New("importer: another import has taken over")
	// ErrForeign means that the new drive was changed by something else than an
	// import before it was finished.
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
	if o.step == nil {
		o.step = func(string) {}
	}
	return &counted{Backend: o.Backend}, nil
}

func (o *Options) old(b store.Backend) *oldDrive {
	return &oldDrive{
		b: b, space: o.Space, parallel: o.Parallel, delay: o.retryDelay,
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
	if len(list.objs) == 0 {
		return nil, fmt.Errorf("%w in space %q", ErrNothing, im.o.Space)
	}
	// The log comes first, to find out early that there is nothing to do.
	if err := im.open(ctx, dry); err != nil {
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

	rep = &Report{Space: im.o.Space, DryRun: dry, Resumed: resumed}
	logged := 0
	for rep.Rounds = 1; ; rep.Rounds++ {
		t, problems, err := im.look(ctx, list, rep)
		if err != nil {
			return rep, err
		}
		diff, err := im.state.compare(t, unclear(problems))
		if err != nil {
			return rep, err
		}
		rep.Problems = append(problems, diff.problems...)
		sortProblems(rep.Problems)
		if dry {
			rep.Created, rep.Updated, rep.Removed = 0, 0, 0
		}
		logged = im.count(rep, t, diff)

		if !dry {
			if im.guard == 0 {
				if err := im.claim(ctx); err != nil {
					return rep, err
				}
				// Another import may have done some of the work since.
				if diff, err = im.state.compare(t, unclear(problems)); err != nil {
					return rep, err
				}
			}
			if err := im.write(ctx, t, diff); err != nil {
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
		if list, changed, err = im.confirm(ctx, t); err != nil {
			return rep, err
		}
		if len(changed) == 0 {
			break
		}
		rep.Notices = append(rep.Notices, changed...)
		if rep.Rounds == im.o.Rounds {
			return rep, fmt.Errorf("%w (%d changes in the last round)", ErrChanging, len(changed))
		}
	}
	sortProblems(rep.Notices)
	rep.Notices = slices.Compact(rep.Notices)
	if dry {
		im.estimate(rep, logged)
		return rep, nil
	}
	if id := rep.ProblemsID(); id != "" && id != im.o.Accept {
		return rep, fmt.Errorf("%w: %d, see the report", ErrProblems, len(rep.Problems))
	}
	im.o.step("finishing")
	if err := im.finish(ctx); err != nil {
		return rep, err
	}
	rep.Finished = true
	return rep, nil
}

// unclear reports whether there are manifests that do not say which file they
// are about. Then a file that is only in the new drive may be one of them.
func unclear(problems []Problem) bool {
	return slices.ContainsFunc(problems, func(p Problem) bool {
		return p.Kind == Unreadable || p.Path == ""
	})
}

// open connects to the log of the space. Only a real import starts one.
func (im *importer) open(ctx context.Context, dry bool) error {
	cfg := metalog.Config{Backend: im.b, Space: im.o.Space, Host: im.o.Host, State: im.state}
	log, err := metalog.Open(ctx, cfg)
	if errors.Is(err, metalog.ErrNoLog) {
		if dry {
			return im.state.Init(ctx, metalog.NewID())
		}
		if _, err := metalog.CreateRoot(ctx, im.b, im.o.Space); err != nil {
			return fmt.Errorf("importer: %w", err)
		}
		log, err = metalog.Open(ctx, cfg)
	}
	if err != nil {
		// Among others ErrNeedCheckpoint: this drive has been in use for long.
		return fmt.Errorf("importer: open the new drive: %w", err)
	}
	im.log = log
	if err := log.CatchUp(ctx); err != nil {
		cctx, cancel := context.WithCancel(ctx)
		cancel()
		_ = log.Close(cctx)
		return fmt.Errorf("importer: read the new drive: %w", err)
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
	case s.foreign != "":
		return s.started, fmt.Errorf("%w: %s", ErrForeign, s.foreign)
	case s.started && s.guard == 0:
		return true, fmt.Errorf("%w: %s is gone", ErrForeign, GuardName)
	}
	return s.started, nil
}

// look reads the old drive and builds the tree it should become.
func (im *importer) look(ctx context.Context, list *listing, rep *Report) (*tree, []Problem, error) {
	return look(ctx, im.old, list, rep)
}

func look(ctx context.Context, old *oldDrive, list *listing, rep *Report) (*tree, []Problem, error) {
	if len(list.objs) == 0 { // since the first look
		return nil, nil, ErrNothing
	}
	if err := old.read(ctx, list); err != nil {
		return nil, nil, err
	}
	old.progress("check", 0, 0)
	sizes, err := old.blockSizes(ctx)
	if err != nil {
		return nil, nil, err
	}
	t, problems := old.build(sizes)
	rep.Fenced, rep.Manifests = old.fenced, len(old.manifests)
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
	// takes the start, the finish and the changes between.
	e.A += 2 + int64(bytes/segment) + 1
	if im.log == nil { // the import makes ROOT, reads it again, and lists the segments
		e.A += 2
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
	im.stream = metalog.NewID()
	for range 10 {
		started, err := im.usable()
		if err != nil {
			return err
		}
		guard := &metalog.Create{Inode: metalog.Inode{
			Ino: metalog.NewIno(), Parent: metalog.RootIno, Name: GuardName, Type: metalog.TypeSymlink,
			Mode: 0o777, Mtime: time.Now().UnixNano(), Target: guardTarget,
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
			return fmt.Errorf("importer: begin: %w", err)
		case res.Duplicate:
			continue // another import has begun
		}
		im.guard = guard.Inode.Ino
		im.o.step("claimed")
		_, err = im.usable()
		return err
	}
	return fmt.Errorf("%w several times", ErrSuperseded)
}

// commitError explains the refusal of a transaction that began with the guard.
func commitError(err error) error {
	var refused *metalog.RejectError
	if errors.As(err, &refused) && refused.Op == 0 && errors.Is(err, metalog.ErrNotFound) {
		return ErrSuperseded
	}
	return fmt.Errorf("importer: write the new drive: %w", err)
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
			return commitError(err)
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
		return commitError(err)
	}
	if res.Duplicate { // cannot happen: the finish removes the guard this one needs
		return ErrFinished
	}
	return nil
}
