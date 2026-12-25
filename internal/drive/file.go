package drive

import (
	"context"
	"errors"
	"io"
	"sync"
	"sync/atomic"
	"time"

	"github.com/tejaswankalluri/open-spacefs/internal/ingest"
	"github.com/tejaswankalluri/open-spacefs/internal/metalog"
	"github.com/tejaswankalluri/open-spacefs/internal/readpath"
)

// file is what all handles of an inode share, see "Open files".
type file struct {
	d *Drive
	n *node
	// Guarded by Drive.mu. The file is gone from the node once refs is 0.
	refs, writers int
	// goes is the number of the conflict copy with which it goes on, until its node is
	// there too. Also guarded by Drive.mu. See Drive.copies.
	goes uint64

	// stale: the content in the log has changed since it was loaded.
	stale atomic.Bool
	// retired: its ID is, see move.
	retired atomic.Bool

	mu sync.RWMutex // see "Locks"
	// At most one of these is set. If none is and have is not set either, the
	// content is in ingest and is opened there for each read.
	ing  *ingest.File
	kept *kept
	// detached: ing was closed by a repair, with changes that are not in the log.
	detached bool
	// content is a committed version, if have is set.
	content metalog.Content
	have    bool
	ver     uint64 // that of content
	last    info
	// seen is what programs here have read last, or could have read from the cache of
	// the kernel, see "Writing over what was not seen". It is nil if nobody has read
	// anything. While ing is set and seen is a version, ing is based on something that
	// they have not seen.
	seen atomic.Pointer[seen]
	// own is the last version of ours that came into the log since seen is local, or
	// nil if there was none or it may have been missed.
	own  atomic.Pointer[landing]
	news atomic.Uint64 // counts how often own was set by onLanded
	// base is what own was before the content was looked up that is shown now.
	base *landing
	lost bool // removed while there was no handle
}

type version struct {
	ver     uint64
	content metalog.Content
}

type landing struct {
	version
	ino uint64 // where it is, another one if it became a conflict copy; 0 if not known
}

type seen struct {
	version
	// local: it is what is pending here, or was and has landed since. There is no
	// version then; own is that if there is one.
	local bool
}

func (s *seen) is(ver uint64) bool { return s != nil && !s.local && s.ver == ver }

// saw notes that a program gets content now. f.mu is held.
func (f *file) saw() {
	if f.kept != nil {
		return
	}
	s := f.seen.Load()
	if f.ing == nil && f.have {
		if !s.is(f.ver) {
			f.seen.Store(&seen{version: version{f.ver, f.content}})
		}
	} else if s == nil || !s.local {
		f.local()
	}
}

// local notes that programs have seen what is pending. A version of ours that came into
// the log since that was looked up counts for it. f.mu is held.
func (f *file) local() {
	f.own.CompareAndSwap(f.base, nil)
	f.seen.Store(&seen{local: true})
}

// landed notes that the local content is in the log now, and what it is. f.mu is held
// for writing. i is what the namespace has, or nil.
func (f *file) landed(c metalog.Content, i *metalog.Inode) {
	if s := f.seen.Load(); s == nil || !s.local {
		return
	}
	// If somebody else has saved the file since, the number of our version may not be
	// known. One that no version has does as well: the content is what counts.
	v := version{metalog.NewVersion(), c}
	if own := f.own.Load(); own != nil && sameContent(&own.content, &c) {
		v = own.version
	}
	if i != nil && sameContent(&i.Content, &c) {
		v = version{i.Ver, i.Content}
	}
	f.seen.Store(&seen{version: v})
}

// hold returns the file of n. writer says that it is going to be changed.
func (d *Drive) hold(n *node, writer bool) *file {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.holdLocked(n, writer)
}

func (d *Drive) holdLocked(n *node, writer bool) *file {
	if n.file == nil {
		n.file = &file{d: d, n: n}
		n.file.lost = n.gone
	}
	n.file.refs++
	if writer {
		n.file.writers++
	}
	return n.file
}

func (d *Drive) unhold(f *file, writer bool) {
	d.mu.Lock()
	f.refs--
	if writer {
		f.writers--
	}
	written := writer && f.writers == 0
	last := f.refs == 0
	if last {
		f.n.file = nil
		d.drop(f.n)
		d.goOn(f, 0)
	}
	d.mu.Unlock()
	if !written && !last {
		return
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	d.mu.Lock()
	written = f.writers == 0
	d.mu.Unlock()
	if f.ing != nil && written {
		_ = f.ing.Close() // the upload begins
		f.ing, f.have = nil, false
		kick(d.keep)
	}
	if last && f.kept != nil {
		f.kept.close()
	}
}

// detach closes everything of the engine that open files hold.
func (d *Drive) detach() {
	d.mu.Lock()
	var fs []*file
	for _, n := range d.ids {
		if n.file != nil {
			fs = append(fs, n.file)
		}
	}
	d.mu.Unlock()
	for _, f := range fs {
		f.mu.Lock()
		if f.ing != nil {
			st := f.ing.Stat() // first, as it may land before the next line
			d.sameNumber(f, &st)
			if f.detached = unsent(&st); !f.detached {
				if _, below, _, err := f.ing.ReadAt(nil, 0); err == nil {
					f.landed(below, nil)
				}
			}
			_ = f.ing.Close()
			f.ing, f.have = nil, false
		}
		f.stale.Store(true)
		f.mu.Unlock()
	}
}

// reattach opens in e, which nobody else has yet, what detach has closed with changes that are
// not in the log. So ingest knows that the file is in use, and lets nobody change the
// conflict copy that it may just have become, see "Locks". It asks no network. If it fails,
// the file is opened when it is used next, as any other.
func (d *Drive) reattach(e *engine) {
	d.mu.Lock()
	var fs []*file
	for _, n := range d.ids {
		if n.file != nil {
			fs = append(fs, n.file)
		}
	}
	d.mu.Unlock()
	for _, f := range fs {
		f.mu.Lock()
		d.mu.Lock()
		again := f.detached && f.writers > 0
		d.mu.Unlock()
		f.detached = false
		if again && f.ing == nil && f.kept == nil && !f.lost && !f.retired.Load() {
			ctx := d.numbered(d.ctx, e)
			if v, err := f.look(ctx, e, e.opens(ctx)); err == nil && v.pending {
				f.take(&v)
			} else if err == nil {
				_ = v.x.Close()
			}
		}
		f.mu.Unlock()
	}
}

// load finds out where the content is. f.mu is held for writing, and neither ing
// nor kept is set.
func (f *file) load(ctx context.Context, e *engine) error {
	if f.lost || f.retired.Load() {
		return ErrStale
	}
	f.stale.Store(false) // before reading, so that no change is missed
	v, err := f.look(ctx, e, nil)
	if err != nil {
		f.stale.Store(true)
		return err
	}
	f.base, f.last = v.own, v.last
	switch i := v.inode; {
	case v.pending:
		f.have = false
	case i != nil:
		f.content, f.ver, f.have = i.Content, i.Ver, true
	case !f.have:
		return ErrStale
	}
	return nil // if it is gone, what was open stays
}

// view is what look has found.
type view struct {
	own     *landing // f.own before ingest was asked
	ino     uint64
	x       *ingest.File   // what open has opened
	pending bool           // content is not in the log yet
	last    info           // if x is nil
	inode   *metalog.Inode // if nothing is pending and x is nil; nil if it was removed
}

// look says where the content of the file is, and of which version it is. Everything
// that needs both has to ask here. f.mu is held for writing, and f.ing and f.kept are
// nil. open is nil, or opens view.ino in ingest; the caller closes view.x.
//
// The content is in the log, or pending in ingest, and what is pending comes into the
// log at any time, under this number or as a conflict copy with another one. Ingest
// tells the drive before anybody else can hear that it is not pending any more
// (onLanded). So:
//
//   - What the drive knows is read first, and then ingest is asked once. That answer
//     alone says whether something is pending. With open it is the ingest.File, which
//     goes on with its content whatever happens later, and keeps the version that it is
//     based on (ingest.OpenBase).
//   - If something of ours has landed meanwhile (news), this begins again. Nobody adds
//     a change while f.mu is held, so that ends.
//   - If nothing is pending any more, and the last version of ours went to another
//     number, that is where the content is that programs here have seen. The file goes
//     on there.
//
// What others save does not matter for this, or a machine that saves the file all the
// time could keep it going.
func (f *file) look(ctx context.Context, e *engine, open func(*view) error) (view, error) {
	d := f.d
	for {
		news := f.news.Load()
		v := view{own: f.own.Load(), ino: d.number(ctx, f.n)}
		if fn := d.looking.Load(); fn != nil {
			(*fn)(open != nil)
		}
		err := f.ask(ctx, e, &v, open)
		s := f.seen.Load()
		again := f.news.Load() != news || d.ino(f.n) != v.ino
		if !again && !v.pending && (err == nil || isGone(err)) && s != nil && s.local && v.own != nil && v.own.ino != 0 && v.own.ino != v.ino {
			d.touchIno(v.own.ino)
			d.renumber(f.n, v.own.ino)
			f.have, again = false, true
		}
		if !again && err == nil {
			return v, nil
		}
		if v.x != nil {
			if cerr := v.x.Close(); cerr != nil && err == nil {
				err = cerr
			}
		}
		if !again || ctx.Err() != nil {
			if err = errors.Join(err, ctx.Err()); open != nil {
				err = stale(err)
			}
			return view{}, err
		}
	}
}

// unsent reports whether content is not in the log yet, not only attributes.
func unsent(s *ingest.Stat) bool { return s.Pending && (s.Written || s.Ver == 0) }

// ask is the one question to ingest that look is about, and if it has nothing pending
// the one to the namespace.
func (f *file) ask(ctx context.Context, e *engine, v *view, open func(*view) error) error {
	d := f.d
	if open != nil {
		d.touchIno(v.ino)
		if err := open(v); err != nil {
			return err
		}
		s := v.x.Stat()
		v.pending = unsent(&s)
		return nil
	}
	ino, known := v.ino, false
	if d.isDirty(ino) {
		s, err := e.ing.Stat(ctx, ino)
		if err != nil && !isGone(err) {
			return err
		}
		if known = err == nil; known {
			v.last, v.pending = d.ofStat(&s), unsent(&s)
			if v.pending {
				return nil
			}
			ino = s.LogIno
		}
	}
	i, err := e.names().Inode(ctx, ino)
	if isGone(err) {
		return nil
	} else if err != nil {
		return err
	}
	v.inode = i
	if !known || !v.last.pending { // else attributes are pending
		v.last = info{ino: v.ino, typ: i.Type, mode: i.Mode, mtime: i.Mtime}
	}
	v.last.size = i.Content.Size
	return nil
}

// letGo closes the ingest.File once all of it is in the log. It reports whether
// none is open.
func (d *Drive) letGo(ctx context.Context, e *engine, f *file) (bool, error) {
	if !f.mu.TryLock() {
		return false, nil
	}
	defer f.mu.Unlock()
	if f.kept != nil {
		return true, nil
	}
	if f.ing == nil {
		// So that a handle still has the content if somebody removes the file.
		var err error
		if !f.have {
			err = f.load(ctx, e)
		}
		return err == nil && f.have || f.lost, err
	}
	st := f.ing.Stat()
	d.sameNumber(f, &st)
	if st.Pending {
		return false, nil
	}
	_, below, _, err := f.ing.ReadAt(nil, 0)
	if err != nil {
		return false, err
	}
	_ = f.ing.Close()
	f.ing, f.content, f.have = nil, below, true
	f.last = info{ino: st.Ino, typ: st.Type, mode: st.Mode, mtime: st.Mtime, size: st.Size}

	// While it was open, changes of others did not show. The caller was told, but may
	// have asked again and got the old answer.
	f.stale.Store(false)
	ino := d.ino(f.n)
	if i, err := e.names().Inode(ctx, ino); err == nil {
		same := sameContent(&i.Content, &below)
		if !same || i.Mode != st.Mode || i.Mtime != st.Mtime {
			var c changes
			c.inode(ino, !same)
			defer d.changed(&c)
		}
		f.content, f.ver = i.Content, i.Ver
		f.landed(below, i)
	} else {
		f.landed(below, nil)
		if !isGone(err) {
			f.stale.Store(true)
		}
	}
	return true, nil
}

func sameContent(a, b *metalog.Content) bool {
	if identical(a, b) {
		return true
	}
	if a.Size != b.Size || len(a.Chunks) != len(b.Chunks) || len(a.Pages) != len(b.Pages) {
		return false
	}
	for i := range a.Chunks {
		if a.Chunks[i].Hash != b.Chunks[i].Hash {
			return false
		}
	}
	for i := range a.Pages {
		if a.Pages[i].Ref.Hash != b.Pages[i].Ref.Hash {
			return false
		}
	}
	return true
}

// errKept says that a file was removed, so that its changes stay here.
var errKept = errors.New("drive: file was removed")

// modify runs fn with an open ingest.File. If alone is set nobody else reads or
// writes meanwhile. reader says that the change is made by somebody who may have
// read the file, see "Writing over what was not seen".
func (f *file) modify(ctx context.Context, e *engine, alone, reader bool, fn func(*ingest.File) error) error {
	for {
		lock, unlock := f.mu.RLock, f.mu.RUnlock
		if alone {
			lock, unlock = f.mu.Lock, f.mu.Unlock
		}
		lock()
		if f.retired.Load() { // ing may be open still, see closeLeftover
			unlock()
			return ErrStale
		}
		if f.kept != nil {
			unlock()
			return errKept
		}
		if x := f.ing; x != nil {
			var err error
			if s := f.seen.Load(); reader && s != nil && !s.local {
				err = ErrStale
			} else {
				err = fn(x)
			}
			unlock()
			return err
		}
		unlock()

		f.mu.Lock()
		if err := f.openIngest(ctx, e, reader); err != nil {
			f.mu.Unlock()
			return err
		}
		f.mu.Unlock()
	}
}

// openIngest makes ingest the source. f.mu is held for writing. reader is as in
// modify.
//
// Ingest fixes at Open which version the changes are based on. After that only a
// change of ours that lands moves it. look makes sure that what was known about the log
// before is still true then.
func (f *file) openIngest(ctx context.Context, e *engine, reader bool) error {
	if f.ing != nil || f.kept != nil {
		return nil
	}
	if f.lost || f.retired.Load() {
		return ErrStale
	}
	was := f.seen.Load()
	// v is what programs here have seen, or nil if that is not known: it was ours, and is
	// not pending, but ingest has not said where it is, as if the write log is damaged.
	var v *version
	l, err := f.look(ctx, e, func(l *view) (err error) {
		v = nil
		if was != nil && !was.local {
			v = &was.version
		} else if was != nil && l.own != nil {
			v = &l.own.version
		}
		l.x, err = f.openBase(ctx, e, l.ino, v, reader && was != nil)
		return err
	})
	if err != nil {
		return err
	}
	if was == nil {
		f.take(&l)
		return nil
	}
	_, below, _, err := l.x.ReadAt(nil, 0)
	if err != nil {
		_ = l.x.Close()
		return stale(err)
	}
	same := v != nil && sameContent(&v.content, &below)
	switch {
	case was.local && (same || reader || v == nil && l.pending):
		f.take(&l)
	case same:
		f.take(&l)
		f.local()
	case reader: // something is pending here that is based on another version
		_ = l.x.Close()
		return ErrStale
	case v == nil:
		f.take(&l)
		f.seen.Store(&seen{version: version{metalog.NewVersion(), below}})
	default:
		f.take(&l)
		f.seen.Store(&seen{version: *v})
	}
	return nil
}

// sameNumber takes over the number of the open ingest.File, which st is of, if it went
// on as a conflict copy. f.mu is held.
func (d *Drive) sameNumber(f *file, st *ingest.Stat) {
	if own := f.own.Load(); own != nil && own.ino == st.Ino && own.ino != d.ino(f.n) {
		d.touchIno(own.ino)
		d.renumber(f.n, own.ino)
	}
}

// take makes what look has opened the source. f.mu is held for writing.
func (f *file) take(v *view) {
	f.ing, f.have, f.base = v.x, false, v.own
	d, s := f.d, f.seen.Load()
	stays := s == nil || !s.local // nobody has seen a copy that ours became
	d.mu.Lock()
	if own := f.own.Load(); stays && own == v.own { // else another one landed since look
		d.goOn(f, 0)
	}
	d.mu.Unlock()
	kick(d.keep)
}

// openBase opens a file for a change. If base is set, that is based on v, or if v is
// nil on what is there, but under a number that no version has, so that it becomes a
// copy.
func (f *file) openBase(ctx context.Context, e *engine, ino uint64, v *version, base bool) (*ingest.File, error) {
	if !base {
		return e.ing.Open(ctx, ino)
	}
	i, err := e.names().Inode(ctx, ino)
	switch {
	case isGone(err) && v == nil: // it is only here, or was removed
		return e.ing.Open(ctx, ino)
	case isGone(err):
	case err != nil:
		return nil, err
	case v == nil:
		v = &version{metalog.NewVersion(), i.Content}
	case sameContent(&v.content, &i.Content):
		v = &version{i.Ver, i.Content}
	}
	return e.ing.OpenBase(ctx, ino, v.ver, v.content)
}

// unchanged returns ErrStale if x has another content than what was read of f. A page of a
// mapped file has more in it than what the program has written, and would undo a change that
// was made through another ID.
func (f *file) unchanged(x *ingest.File) error {
	st := x.Stat()
	_, below, _, err := x.ReadAt(nil, 0)
	if err != nil {
		return stale(err)
	}
	if s := f.seen.Load(); unsent(&st) || s == nil || s.local || !sameContent(&s.content, &below) {
		return ErrStale
	}
	return nil
}

func (f *file) truncate(ctx context.Context, size int64, reader bool) error {
	ctx = withWaited(ctx)
	err := f.truncateOne(ctx, size, reader)
	if errors.Is(err, ErrStale) {
		if to := f.d.heir(ctx, f.n); to != nil {
			defer f.d.unhold(to, true)
			if err = to.truncateOne(ctx, size, reader); err == nil {
				var c changes
				c.inode(f.d.ino(to.n), true)
				f.d.changed(&c)
			}
		}
	}
	return err
}

func (f *file) truncateOne(ctx context.Context, size int64, reader bool) error {
	now := time.Now().UnixNano()
	err := f.d.changeFile(ctx, f, func(ctx context.Context, e *engine) error {
		return f.modify(ctx, e, false, reader, func(x *ingest.File) error {
			err := x.Truncate(ctx, size, now)
			if s := f.seen.Load(); err == nil && size == 0 && s != nil && !s.local {
				f.local() // nothing of another version is left
			}
			return err
		})
	})
	if err == nil {
		f.d.mu.Lock()
		f.n.told, f.n.olds = size, nil
		f.d.mu.Unlock()
	}
	if !errors.Is(err, errKept) {
		return err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.kept.truncate(size, now)
}

// changeFile is change, but a file that was removed can be changed in any case.
func (d *Drive) changeFile(ctx context.Context, f *file, fn func(context.Context, *engine) error) error {
	if f.retired.Load() {
		return ErrStale
	}
	f.mu.RLock()
	k := f.kept
	f.mu.RUnlock()
	if k != nil {
		return errKept
	}
	return d.change(ctx, fn)
}

// Flags say what a Handle is for.
type Flags struct {
	Write     bool
	WriteOnly bool // nothing is going to be read; Write has to be set as well
	Append    bool // writes go to the end, wherever that is by now
	Excl      bool // Create fails if the name exists
	Trunc     bool // Create empties a file that exists
}

// Handle is an open file. It is safe for concurrent use.
type Handle struct {
	f     *file
	flags Flags

	mu     sync.Mutex
	closed bool
	// rd reads the version of.
	rd *readpath.File
	of metalog.Content
}

// OpenFile opens a file. No reference to the ID is needed as long as the Handle is
// open.
func (d *Drive) OpenFile(ctx context.Context, id uint64, flags Flags) (*Handle, error) {
	n, err := d.node(id)
	if err != nil {
		return nil, err
	}
	if n.typ == metalog.TypeDir {
		return nil, ingest.ErrIsDir
	}
	if n.typ != metalog.TypeFile {
		return nil, ingest.ErrInvalid
	}
	f := d.hold(n, flags.Write)
	f.mu.RLock()
	ok := f.kept != nil || f.ing != nil || f.have && !f.stale.Load()
	if ok && !flags.WriteOnly {
		f.saw() // the kernel may have it, and not ask when it is read
	}
	f.mu.RUnlock()
	if !ok {
		err = d.do(ctx, func(ctx context.Context, e *engine) error {
			f.mu.Lock()
			defer f.mu.Unlock()
			if f.kept != nil || f.ing != nil {
				return nil
			}
			if err := f.load(ctx, e); err != nil || flags.WriteOnly {
				return err
			}
			f.saw()
			if flags.Write && !f.have {
				// Ingest follows it into the log, and knows which version it becomes.
				v, err := f.look(ctx, e, e.opens(ctx))
				if err != nil {
					return err
				}
				if !v.pending { // it just came into the log
					return stale(v.x.Close())
				}
				f.take(&v)
			}
			return nil
		})
	}
	if err != nil {
		d.unhold(f, flags.Write)
		return nil, err
	}
	return &Handle{f: f, flags: flags}, nil
}

// Create makes a file and opens it. If the name exists and flags.Excl is not set,
// it opens what is there. The caller gets a reference to the ID and a Handle.
func (d *Drive) Create(ctx context.Context, dir uint64, name string, mode uint32, flags Flags) (a Attr, h *Handle, err error) {
	if err := tooLong(name); err != nil {
		return a, nil, err
	}
	flags.Write = true
	err = d.change(ctx, func(ctx context.Context, e *engine) error {
		parent, err := d.folder(ctx, dir)
		if err != nil {
			return err
		}
		at := metalog.Place{Parent: parent, Name: name}
		defer d.begin(nil, at)()
		now := time.Now().UnixNano()
		x, err := e.ing.Create(ctx, parent, name, mode, now)
		if err != nil {
			return err
		}
		ino := x.Ino() // not with d.mu held
		d.mu.Lock()
		ino = d.now(ino)
		d.mu.Unlock()
		d.touchIno(ino)
		d.touchPlace(at, ino)
		d.entered(parent)
		d.mu.Lock()
		ino = d.now(ino)
		n := d.know(ino, metalog.TypeFile, at)
		n.refs++
		a = d.attr(n, &info{ino: ino, mode: mode, mtime: now})
		// Somebody else can only have looked it up just now, and has no ingest.File.
		f := d.holdLocked(n, true)
		h = &Handle{f: f, flags: flags}
		alone := f.refs == 1
		if alone {
			f.ing = x
		}
		d.mu.Unlock()
		if !alone {
			_ = x.Close()
		}
		return nil
	})
	kick(d.keep)
	if err == nil && !flags.WriteOnly {
		h.f.mu.RLock()
		h.f.saw() // the program knows what it writes
		h.f.mu.RUnlock()
	}
	if err == nil || flags.Excl || !errors.Is(err, ingest.ErrExist) {
		return a, h, err
	}
	if a, err = d.Lookup(ctx, dir, name); err != nil {
		return a, nil, err
	}
	if h, err = d.OpenFile(ctx, a.ID, flags); err == nil && flags.Trunc && a.Size > 0 {
		if err = h.Truncate(ctx, 0); err != nil {
			_ = h.Close()
		}
		a.Size = 0
	}
	if err != nil {
		d.Forget(a.ID, 1)
		return Attr{}, nil, err
	}
	return a, h, nil
}

// ID returns the ID of the file.
func (h *Handle) ID() uint64 { return h.f.n.id }

// Err returns ErrStale if a program that has written should hear at the end that the
// Handle does not work any more, because its ID was given up. What was written before that
// is not lost, see "Numbers" in the package doc.
func (h *Handle) Err() error {
	if h.flags.Write && h.f.retired.Load() {
		return ErrStale
	}
	return nil
}

// Close closes the Handle. What was written is safe from a crash of the process
// already, and is uploaded in the background.
func (h *Handle) Close() error {
	h.mu.Lock()
	if h.closed {
		h.mu.Unlock()
		return ErrClosed
	}
	h.closed = true
	if h.rd != nil {
		_ = h.rd.Close()
		h.rd = nil
	}
	h.mu.Unlock()
	h.f.d.unhold(h.f, h.flags.Write)
	return nil
}

// Sync makes the file, its name and all other changes so far survive a power loss.
func (h *Handle) Sync(ctx context.Context) error {
	if h.f.retired.Load() {
		return ErrStale
	}
	h.f.mu.RLock()
	k := h.f.kept
	h.f.mu.RUnlock()
	if k != nil {
		return nil
	}
	return h.f.d.Sync(ctx)
}

// Truncate sets the size.
func (h *Handle) Truncate(ctx context.Context, size int64) error {
	if !h.flags.Write {
		return ErrNotWritable
	}
	return h.f.truncate(ctx, size, !h.flags.WriteOnly)
}

// WriteAt writes p at off. For a Handle that appends, off is where the caller
// believes the end to be; if somebody else has changed the length, p goes to the real
// end. Any other off counts as it is, as a program can end appending without opening
// the file again. After an error nothing of p counts as written.
func (h *Handle) WriteAt(ctx context.Context, p []byte, off int64) (int, error) {
	return h.write(ctx, p, off, false)
}

// WriteBack is WriteAt for a page of a mapped file, or if that is what it may be. Such
// a page can come through any Handle that can write, not only through the one by which
// the program has mapped the file. It stays where it is, and is based on what was read.
func (h *Handle) WriteBack(ctx context.Context, p []byte, off int64) (int, error) {
	return h.write(ctx, p, off, true)
}

func (h *Handle) write(ctx context.Context, p []byte, off int64, page bool) (int, error) {
	if !h.flags.Write {
		return 0, ErrNotWritable
	}
	f, n, d := h.f, h.f.n, h.f.d
	now := time.Now().UnixNano()
	atEnd, placed := false, false
	if h.flags.Append {
		d.mu.Lock()
		atEnd = off == n.told || !page && n.maybeEnd(off)
		d.mu.Unlock()
	}
	reader := !atEnd && (page || !h.flags.WriteOnly)
	asked := off
	ctx = withWaited(ctx)
	write := func(f *file, may func(*ingest.File) error) error {
		err := d.changeFile(ctx, f, func(ctx context.Context, e *engine) error {
			if page && may == nil && hasWaited(ctx) {
				if err := d.shared(ctx, e, f.n); err != nil { // before f knows of it, see unchanged
					return err
				}
			}
			return f.modify(ctx, e, atEnd || may != nil, reader, func(x *ingest.File) error {
				if may != nil {
					if err := may(x); err != nil {
						return err
					}
				}
				if atEnd && !placed { // not again if a part was written and this is tried again
					off, placed = x.Stat().Size, true
				}
				_, err := x.WriteAt(ctx, p, off, now)
				return err
			})
		})
		if errors.Is(err, errKept) {
			f.mu.Lock()
			err = f.kept.write(p, off, now)
			f.mu.Unlock()
		}
		return err
	}
	err := write(f, nil)
	moved := false
	if errors.Is(err, ErrStale) {
		if page && hasWaited(ctx) {
			d.come(info{ino: d.ino(n)}) // then n has an heir
		}
		if to := d.heir(ctx, n); to != nil {
			var may func(*ingest.File) error
			if page {
				may = f.unchanged
			}
			err, moved = write(to, may), true
			f = to
			defer d.unhold(to, true)
		}
	}
	if err != nil {
		return 0, err
	}
	d.mu.Lock()
	n.wrote(asked+int64(len(p)), atEnd)
	ino := f.n.ino
	d.mu.Unlock()
	if off != asked || moved {
		var c changes
		c.inode(ino, true)
		d.changed(&c)
	}
	return len(p), nil
}

// ReadAt reads len(p) bytes at off with the semantics of io.ReaderAt. It never
// returns fewer without an error.
func (h *Handle) ReadAt(ctx context.Context, p []byte, off int64) (int, error) {
	if off < 0 {
		return 0, ingest.ErrInvalid
	}
	ctx, cancel := context.WithTimeout(ctx, h.f.d.cfg.ReadTimeout)
	defer cancel()
	f := h.f
	if f.retired.Load() {
		return 0, ErrStale
	}
	var s source
	f.mu.RLock()
	// This works also while the engine is replaced.
	ok, err := f.quick(&s, p, off)
	f.mu.RUnlock()
	if !ok {
		err = f.d.do(ctx, func(ctx context.Context, e *engine) error { return f.read(ctx, e, &s, p, off) })
	}
	if err != nil {
		return 0, err
	}
	for _, g := range s.gaps {
		if err := h.fill(ctx, &s.below, p[g.Off-off:][:g.Len], g.Off); err != nil {
			return 0, err
		}
	}
	if s.n < len(p) {
		return s.n, io.EOF
	}
	return s.n, nil
}

// source is the outcome of a read: n bytes, of which gaps are in below.
type source struct {
	n     int
	below metalog.Content
	gaps  []ingest.Range
}

func (s *source) committed(c *metalog.Content, p []byte, off int64) {
	s.n = int(max(0, min(int64(len(p)), c.Size-off)))
	s.below, s.gaps = *c, nil
	if s.n > 0 {
		s.gaps = []ingest.Range{{Off: off, Len: int64(s.n)}}
	}
}

func (s *source) ingest(x *ingest.File, p []byte, off int64) (err error) {
	s.n, s.below, s.gaps, err = x.ReadAt(p, off)
	if errors.Is(err, io.EOF) {
		err = nil
	}
	return err
}

// quick reads what needs no engine. f.mu is held.
func (f *file) quick(s *source, p []byte, off int64) (ok bool, err error) {
	switch {
	case f.kept != nil:
		return true, f.kept.read(s, p, off)
	case f.ing == nil && f.have && !f.stale.Load():
		f.saw()
		s.committed(&f.content, p, off)
		return true, nil
	}
	return false, nil
}

func (f *file) read(ctx context.Context, e *engine, s *source, p []byte, off int64) error {
	f.mu.RLock()
	if f.ing != nil {
		defer f.mu.RUnlock()
		f.saw()
		return s.ingest(f.ing, p, off)
	}
	f.mu.RUnlock()

	f.mu.Lock()
	defer f.mu.Unlock()
	if f.ing != nil {
		f.saw()
		return s.ingest(f.ing, p, off)
	}
	if ok, err := f.quick(s, p, off); ok {
		return err
	}
	for {
		if err := f.load(ctx, e); err != nil {
			return err
		}
		if f.have {
			f.saw()
			s.committed(&f.content, p, off)
			return nil
		}
		// Something is pending, but nobody writes. An ingest.File that stays open would
		// delay the upload.
		v, err := f.look(ctx, e, e.opens(ctx))
		if err != nil {
			return err
		}
		if !v.pending { // it just came into the log
			if err := v.x.Close(); err != nil {
				return stale(err)
			}
			continue
		}
		f.base = v.own
		f.saw()
		err = s.ingest(v.x, p, off)
		_ = v.x.Close()
		return err
	}
}

// opens is for look.
func (e *engine) opens(ctx context.Context) func(*view) error {
	return func(v *view) (err error) {
		v.x, err = e.ing.Open(ctx, v.ino)
		return err
	}
}

// fill reads all of p from a committed version.
func (h *Handle) fill(ctx context.Context, c *metalog.Content, p []byte, off int64) error {
	h.mu.Lock()
	if h.closed {
		h.mu.Unlock()
		return ErrClosed
	}
	if h.rd == nil || !identical(&h.of, c) {
		rd, err := h.f.d.fetch.Open(*c)
		if err != nil {
			h.mu.Unlock()
			return err
		}
		if h.rd != nil {
			_ = h.rd.Close() // reads that run are not disturbed
		}
		h.rd, h.of = rd, *c
	}
	rd := h.rd
	h.mu.Unlock()
	n, err := rd.ReadAt(ctx, p, off)
	if n == len(p) {
		return nil
	}
	if errors.Is(err, readpath.ErrClosed) { // another version arrived meanwhile
		if rd, err = h.f.d.fetch.Open(*c); err != nil {
			return err
		}
		defer rd.Close()
		if n, err = rd.ReadAt(ctx, p, off); n == len(p) {
			return nil
		}
	}
	if err == nil || errors.Is(err, io.EOF) {
		err = io.ErrUnexpectedEOF // the version says there is more
	}
	return err
}

// identical reports whether a and b are the same version in memory. Contents never
// change, so two that share their list are equal.
func identical(a, b *metalog.Content) bool {
	if a.Size != b.Size || len(a.Chunks) != len(b.Chunks) || len(a.Pages) != len(b.Pages) {
		return false
	}
	return (len(a.Chunks) == 0 || &a.Chunks[0] == &b.Chunks[0]) && (len(a.Pages) == 0 || &a.Pages[0] == &b.Pages[0])
}
