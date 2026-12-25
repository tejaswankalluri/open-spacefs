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

	// stale: the content in the log has changed since it was loaded.
	stale atomic.Bool

	mu sync.RWMutex // see "Locks"
	// At most one of these is set. If none is and have is not set either, the
	// content is in ingest and is opened there for each read.
	ing  *ingest.File
	kept *kept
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
	own atomic.Pointer[landing]
	// before is what own was before the content that saw is about was read.
	before *landing
	// theirs counts the versions of others that came into the log. at is what it was
	// before the content was looked up that is shown now; it is guarded by mu.
	theirs atomic.Uint64
	at     uint64
	lost   bool // removed while there was no handle

	// mappers is how many handles can read and write. Only these can be mapped so that
	// a write to the memory changes the file.
	mappers atomic.Int32
}

type version struct {
	ver     uint64
	content metalog.Content
}

type landing struct {
	version
	ino uint64 // where it is, another one if it became a conflict copy
}

type seen struct {
	version
	// local: it is what is pending here, or was and has landed since. There is no
	// version then, but at.
	local bool
	at    uint64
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
		at := f.at
		f.d.mu.Lock()
		m, ok := f.d.moved[f.n.ino]
		doubt := ok && m.ino == 0 || f.d.blur
		if !ok || doubt {
			f.own.CompareAndSwap(f.before, nil)
		} else {
			f.own.CompareAndSwap(f.before, &m)
		}
		f.d.mu.Unlock()
		if doubt {
			at-- // so that what is there after a repair does not count as this
		}
		f.seen.Store(&seen{local: true, at: at})
	}
}

// noted says that ingest has no change of the file that may be in the log already.
func (d *Drive) noted(ino uint64) {
	d.mu.Lock()
	defer d.mu.Unlock()
	delete(d.moved, ino)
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
		for i, c := range d.copies {
			if c == f {
				delete(d.copies, i)
			}
		}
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
func (d *Drive) detach(ctx context.Context, e *engine) {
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
			if err := d.sameNumber(ctx, e, f, &st); err != nil && ctx.Err() == nil {
				d.cfg.Logger.Warn("drive: open file", "ino", st.Ino, "err", err)
			}
			if !st.Pending {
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

// load finds out where the content is. f.mu is held for writing, and neither ing
// nor kept is set.
func (f *file) load(ctx context.Context, e *engine) error {
	d := f.d
	if f.lost {
		return ErrStale
	}
	if err := f.follow(ctx, e); err != nil {
		return err
	}
	f.stale.Store(false) // before reading, so that no change is missed
	f.at, f.before = f.theirs.Load(), f.own.Load()
	ino := d.ino(f.n)
	if d.isDirty(ino) {
		s, err := e.ing.Stat(ctx, ino)
		if err == nil {
			i, err := d.ofStat(ctx, e, &s)
			if err != nil {
				f.stale.Store(true)
				return err
			}
			if f.last = i; i.pending {
				f.have = false
				return nil
			}
			d.noted(ino)
			ino = i.ino
		} else if !isGone(err) {
			f.stale.Store(true)
			return err
		}
	}
	i, err := e.ns.Inode(ctx, ino)
	switch {
	case err == nil:
		f.content, f.ver, f.have = i.Content, i.Ver, true
		f.last = info{ino: ino, typ: i.Type, mode: i.Mode, mtime: i.Mtime, size: i.Content.Size}
	case !isGone(err):
		f.stale.Store(true)
		return err
	case !f.have:
		return ErrStale
	}
	return nil // if it is gone, what was open stays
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
		err := f.follow(ctx, e)
		// So that a handle still has the content if somebody removes the file.
		if err == nil && !f.have {
			err = f.load(ctx, e)
		}
		return err == nil && f.have || f.lost, err
	}
	st := f.ing.Stat()
	if err := d.sameNumber(ctx, e, f, &st); err != nil {
		return false, err
	}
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
	if i, err := e.ns.Inode(ctx, ino); err == nil {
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

// pageSize is the smallest page there is. What the kernel writes back begins at one.
const pageSize = 4096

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
// change of ours that lands moves it. So what was known about the log before has to
// be true still after Open, or this begins again:
//
//   - A version of ours came in. Then what was pending may not be so any more, and x is
//     based on something older than what programs here have seen. While f.mu is held
//     nobody adds a change, so that can happen only as often as there were some.
//   - A version of others came in, and x is based on whatever is there, as nothing
//     else had come in since programs here read the file. That is so at most once.
//   - The file got another number, because somebody else has the one that it was made
//     with. That is so at most once, too.
//
// A machine that saves the file all the time cannot keep this going.
func (f *file) openIngest(ctx context.Context, e *engine, reader bool) error {
	if f.ing != nil || f.kept != nil {
		return nil
	}
	if f.lost {
		return ErrStale
	}
	for {
		if err := f.follow(ctx, e); err != nil {
			return err
		}
		x, again, err := f.tryIngest(ctx, e, reader)
		if err != nil || !again {
			return err
		}
		if err := x.Close(); err != nil {
			return stale(err)
		}
	}
}

// tryIngest is one attempt of openIngest. If it has to be made again, x is to be
// closed.
func (f *file) tryIngest(ctx context.Context, e *engine, reader bool) (x *ingest.File, again bool, err error) {
	ino := f.d.ino(f.n)
	f.d.touchIno(ino)
	own, at := f.own.Load(), f.theirs.Load()
	was := f.seen.Load()
	// v is what programs here have seen, or nil if that is not known: it was ours, and
	// came into the log unnoticed, as when the local database was made anew.
	var v *version
	pure := was == nil // whatever is there now, they know it
	switch {
	case was == nil:
	case was.local:
		if own != nil {
			v = &own.version
		}
		pure = own == nil && was.at == at
	default:
		v = &was.version
	}
	if f.d.opening != nil {
		f.d.opening()
	}
	if x, err = f.openBase(ctx, e, ino, v, reader && !pure); err != nil {
		return nil, false, stale(err)
	}
	if was != nil && was.local {
		moved := own != nil && own.ino != ino && !x.Stat().Pending // see follow
		if moved || f.d.ino(f.n) != ino || f.own.Load() != own || pure && f.theirs.Load() != at {
			return x, true, nil
		}
	}
	if !pure {
		_, below, _, err := x.ReadAt(nil, 0)
		if err != nil {
			_ = x.Close()
			return nil, false, stale(err)
		}
		same := v != nil && sameContent(&v.content, &below)
		switch {
		case was.local && (same || reader || v == nil && x.Stat().Pending):
		case same:
			f.own.CompareAndSwap(own, nil)
			f.seen.Store(&seen{local: true, at: at})
		case reader: // something is pending here that is based on another version
			_ = x.Close()
			return nil, false, ErrStale
		case v == nil:
			f.seen.Store(&seen{version: version{metalog.NewVersion(), below}})
		default:
			f.seen.Store(&seen{version: *v})
		}
	}
	if !x.Stat().Pending {
		f.d.noted(ino)
	}
	f.take(x, at)
	f.before = own
	return x, false, nil
}

// follow goes on with another number, if what programs here have seen went there while
// there was no ingest.File, as during a repair: a conflict copy. Only the segments
// say so (Drive.versions). They come in order, and before anybody can read what is in
// them; the event of ingest comes later. f.mu is held for writing.
func (f *file) follow(ctx context.Context, e *engine) error {
	s, own, ino := f.seen.Load(), f.own.Load(), f.d.ino(f.n)
	if f.ing != nil || f.kept != nil || s == nil || !s.local || own == nil || own.ino == ino {
		return nil
	}
	// Until ingest hears about it too, it has what came after that version under the
	// old number.
	if s, err := e.ing.Stat(ctx, ino); err == nil && s.Pending {
		return nil
	} else if err != nil && !isGone(err) {
		return err
	}
	f.d.touchIno(own.ino)
	f.d.renumber(f.n, own.ino)
	f.have = false
	return nil
}

// sameNumber takes over the number of the open ingest.File, which st is of, if it went
// on as a conflict copy or was made again. f.mu is held for writing.
func (d *Drive) sameNumber(ctx context.Context, e *engine, f *file, st *ingest.Stat) error {
	s, err := e.ing.Stat(ctx, d.ino(f.n))
	if err == nil && s.Ino == st.Ino || err != nil && !isGone(err) {
		return nil
	}
	to := st.Ino
	if !st.Pending {
		if to, err = d.canon(ctx, e, st); err != nil {
			return err
		}
	}
	d.touchIno(to)
	d.renumber(f.n, to)
	return nil
}

// take makes x the source. f.mu is held for writing.
func (f *file) take(x *ingest.File, at uint64) {
	f.ing, f.have, f.at = x, false, at
	kick(f.d.keep)
}

// openBase opens a file for a change. If base is set, that is based on v, or if v is
// nil on what is there, but under a number that no version has, so that it becomes a
// copy.
func (f *file) openBase(ctx context.Context, e *engine, ino uint64, v *version, base bool) (*ingest.File, error) {
	if !base {
		return e.ing.Open(ctx, ino)
	}
	i, err := e.ns.Inode(ctx, ino)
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

func (f *file) truncate(ctx context.Context, size int64, reader bool) error {
	now := time.Now().UnixNano()
	err := f.d.changeFile(ctx, f, func(ctx context.Context, e *engine) error {
		return f.modify(ctx, e, false, reader, func(x *ingest.File) error {
			err := x.Truncate(ctx, size, now)
			if s := f.seen.Load(); err == nil && size == 0 && s != nil && !s.local {
				// Nothing of another version is left.
				f.own.Store(nil)
				f.seen.Store(&seen{local: true, at: f.theirs.Load()})
			}
			return err
		})
	})
	if !errors.Is(err, errKept) {
		return err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.kept.truncate(size, now)
}

// changeFile is change, but a file that was removed can be changed in any case.
func (d *Drive) changeFile(ctx context.Context, f *file, fn func(context.Context, *engine) error) error {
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

// canMap reports whether a program can write to the file through memory.
func (f *Flags) canMap() bool { return f.Write && !f.WriteOnly }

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
				f.d.touchIno(f.d.ino(f.n))
				x, err := e.ing.Open(ctx, f.d.ino(f.n))
				if err != nil {
					return stale(err)
				}
				if !x.Stat().Pending { // it just came into the log
					return stale(x.Close())
				}
				f.take(x, f.at)
			}
			return nil
		})
	}
	if err != nil {
		d.unhold(f, flags.Write)
		return nil, err
	}
	if flags.canMap() {
		f.mappers.Add(1)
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
		parent, err := d.folder(dir)
		if err != nil {
			return err
		}
		at := metalog.Place{Parent: parent, Name: name}
		d.touchPlace(at)
		now := time.Now().UnixNano()
		x, err := e.ing.Create(ctx, parent, name, mode, now)
		if err != nil {
			return err
		}
		ino := x.Ino()
		d.touchIno(ino)
		d.touchPlace(at, ino)
		d.entered(parent)
		d.mu.Lock()
		defer d.mu.Unlock()
		n := d.know(ino, metalog.TypeFile, at)
		n.refs++
		a = d.attr(n, &info{ino: ino, mode: mode, mtime: now})
		// Somebody else can only have looked it up just now, and has no ingest.File.
		f := d.holdLocked(n, true)
		if flags.canMap() {
			f.mappers.Add(1)
		}
		h = &Handle{f: f, flags: flags}
		if f.refs == 1 {
			f.ing = x
			return nil
		}
		_ = x.Close()
		return nil
	})
	kick(d.keep)
	if err == nil && flags.canMap() {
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
	if h.flags.canMap() {
		h.f.mappers.Add(-1)
	}
	h.f.d.unhold(h.f, h.flags.Write)
	return nil
}

// Sync makes the file, its name and all other changes so far survive a power loss.
func (h *Handle) Sync(ctx context.Context) error {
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
// end. After an error nothing of p counts as written.
func (h *Handle) WriteAt(ctx context.Context, p []byte, off int64) (int, error) {
	if !h.flags.Write {
		return 0, ErrNotWritable
	}
	f, d := h.f, h.f.d
	now := time.Now().UnixNano()
	atEnd, placed := false, false
	if h.flags.Append {
		// Only a write to where the caller was told the end is. A page of a mapped file
		// that is written back also comes through such a Handle.
		d.mu.Lock()
		atEnd = off == f.n.told
		d.mu.Unlock()
	}
	// The kernel writes a page of a mapped file back through any handle that can write.
	reader := !atEnd && (!h.flags.WriteOnly || off%pageSize == 0 && f.mappers.Load() > 0)
	asked := off
	err := d.changeFile(ctx, f, func(ctx context.Context, e *engine) error {
		return f.modify(ctx, e, atEnd, reader, func(x *ingest.File) error {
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
	if err != nil {
		return 0, err
	}
	d.mu.Lock()
	f.n.told = max(f.n.told, asked+int64(len(p)))
	ino := f.n.ino
	d.mu.Unlock()
	if off != asked {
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
		f.saw()
		own, ino := f.own.Load(), f.d.ino(f.n)
		if f.have {
			s.committed(&f.content, p, off)
			return nil
		}
		// Something is pending, but nobody writes. An ingest.File that stays open would
		// delay the upload.
		x, err := e.ing.Open(ctx, ino)
		if err != nil {
			return stale(err)
		}
		if !x.Stat().Pending || f.own.Load() != own || f.theirs.Load() != f.at || f.d.ino(f.n) != ino { // see openIngest
			_ = x.Close()
			continue
		}
		err = s.ingest(x, p, off)
		_ = x.Close()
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
