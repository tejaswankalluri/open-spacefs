package ingest

import (
	"context"
	"errors"
	"fmt"
	"io"
	"strings"
	"time"

	"github.com/tejaswankalluri/open-spacefs/internal/metalog"
	"github.com/tejaswankalluri/open-spacefs/internal/wal"
)

// Stat describes an inode as this machine sees it: the State with everything
// pending on top.
type Stat struct {
	Ino    uint64
	Parent uint64
	Name   string
	Type   metalog.FileType
	Mode   uint32
	Mtime  int64 // Unix nanoseconds
	Size   int64
	Target string // of a symlink
	// Pending is set while something about it is not in the log yet.
	Pending bool
	// New is set while it is not known to be in the log. What the State has under LogIno
	// is not this one then, but of somebody else who has taken the number, or it is this
	// one that has just landed. So do not list a new directory from the State.
	New bool
	// Written is set while a write or a new size is not in the log yet.
	Written bool
	// Ver is the version that the content is based on, 0 if the log does not have
	// the file.
	Ver uint64
	// LogIno is the number that the log has for the inode at the moment. It differs
	// from Ino only until Config.OnNumber was called.
	LogIno uint64
}

// Numbers changes each time that a number stops leading to the inode it led to before:
// after OnNumber has returned, and after OnLanded was told that a content became a
// conflict copy. It takes no lock. The values of two Ingests have nothing to do with
// each other.
func (g *Ingest) Numbers() uint64 { return g.numbers.Load() }

type numbersKey struct{}

// WithNumbers returns a context for a call that passes inode numbers. n is what
// Numbers returned before these were looked up. If it is another one by the time the
// call takes effect, which can be after waiting for room, the call does nothing and
// returns ErrNumbers.
//
// All methods of Ingest with a context and a number need it, or they return
// ErrNoNumbers. Overlay has no context: compare Numbers after it.
//
// The numbers in a result can change too before the caller has stored them, those that
// Create, Mkdir and Symlink return as well. So compare Numbers once more, with the lock
// held that OnNumber waits for in the caller.
func WithNumbers(ctx context.Context, n uint64) context.Context {
	return context.WithValue(ctx, numbersKey{}, n)
}

// sameNumbers has to be called in the same section of g.mu in which the numbers that
// came with ctx are used.
func (g *Ingest) sameNumbers(ctx context.Context) error {
	switch n, ok := ctx.Value(numbersKey{}).(uint64); {
	case ok && n != g.numbers.Load():
		return ErrNumbers
	case !ok && !g.cfg.AnyNumbers:
		return ErrNoNumbers
	}
	return nil
}

// LandingError means that a file cannot be changed yet, and the call did nothing. The
// file is the conflict copy that a change from here has just become, and that is not taken
// over yet (OnLanded). Wait, and repeat the call with numbers that were looked up again.
//
// It is the answer of Open, OpenBase, SetAttr, Rename and Remove, and only if another
// machine has changed the same file. Lookup and Stat show the copy at once.
type LandingError struct {
	g    *Ingest
	done <-chan struct{}
}

func (e *LandingError) Error() string {
	return "ingest: file has just become a conflict copy, and cannot be changed yet"
}

// Wait returns once the outcome is taken over. That mostly takes milliseconds, but if the
// network fails half way through a commit it takes until that is back, so ctx should have
// a limit. The caller must not hold a lock that OnLanded, OnNumber or OnEvent take, nor
// one that others need who do something else. It returns ErrClosed after Close.
func (e *LandingError) Wait(ctx context.Context) error {
	select {
	case <-e.done:
		return nil
	default:
	}
	select {
	case <-e.done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	case <-e.g.ctx.Done():
		return ErrClosed
	}
}

type withoutWait struct{}

// WithoutWait returns a context with which Open and OpenBase do not give a LandingError, for
// a change that cannot be made later. The copy can become two files then, so it is only for
// that. Who waits for a copy is woken, and finds this one open.
func WithoutWait(ctx context.Context) context.Context {
	return context.WithValue(ctx, withoutWait{}, true)
}

// wakeLanding ends the wait of all who got a LandingError. They ask again. g.mu is held.
func (g *Ingest) wakeLanding() {
	if g.landing != nil {
		close(g.landing) // they have to wait for g.mu
		g.landing = nil
	}
}

// view runs fn with the committed state while the pending state stands still. ctx is
// that of a call with inode numbers.
func (g *Ingest) view(ctx context.Context, fn func(metalog.View) error) error {
	g.mu.Lock()
	defer g.mu.Unlock()
	defer g.stepped()
	if err := g.sameNumbers(ctx); err != nil {
		return err
	}
	return g.cfg.State.View(ctx, fn)
}

func (g *Ingest) stat(v metalog.View, n *node) (Stat, error) {
	i := &n.view
	s := Stat{
		Ino: g.callerIno(i.logIno), Parent: g.callerIno(i.parent), Name: i.name, Type: i.typ,
		Mode: i.mode, Mtime: i.mtime, Size: i.size, Pending: len(n.steps) > 0, New: n.created(), Written: n.firstWrite() != nil, LogIno: i.logIno,
	}
	if i.inLog && !n.created() {
		s.Ver = n.base.ver
	}
	if i.typ != metalog.TypeSymlink {
		return s, nil
	}
	if n.created() {
		s.Target = n.steps[0].target
		return s, nil
	}
	c, err := v.Inode(i.logIno)
	if c != nil {
		s.Target = c.Target
	}
	return s, err
}

// Lookup finds an entry of a directory. It returns ErrNotExist if there is none.
func (g *Ingest) Lookup(ctx context.Context, dir uint64, name string) (s Stat, err error) {
	err = g.view(ctx, func(v metalog.View) error {
		n, err := g.child(v, dir, name)
		if err == nil && n == nil {
			err = ErrNotExist
		}
		if err == nil {
			s, err = g.stat(v, n)
		}
		return err
	})
	return s, err
}

// Stat describes an inode. It returns ErrNotExist if it is gone.
func (g *Ingest) Stat(ctx context.Context, ino uint64) (s Stat, err error) {
	err = g.view(ctx, func(v metalog.View) error {
		n, err := g.find(v, ino, 0)
		if err == nil {
			s, err = g.stat(v, n)
		}
		return err
	})
	return s, err
}

// find is load with an error for what is not there or of another type.
func (g *Ingest) find(v metalog.View, ino uint64, typ metalog.FileType) (*node, error) {
	n, err := g.load(v, g.logIno(ino))
	switch {
	case err != nil:
		return nil, err
	case n == nil:
		return nil, ErrNotExist
	case typ == metalog.TypeDir && n.base.typ != typ:
		return nil, ErrNotDir
	case typ == metalog.TypeFile && n.base.typ == metalog.TypeDir:
		return nil, ErrIsDir
	case typ != 0 && n.base.typ != typ:
		return nil, ErrInvalid
	}
	return n, nil
}

// Overlay returns what pending changes made of the entries of a directory: the
// inode under each name, or 0 if the entry is gone. The entries of a directory
// are those of the State, with these on top. Read this before the State: if a
// change lands in between, it is then in both and not in neither.
func (g *Ingest) Overlay(dir uint64) map[string]uint64 {
	g.mu.Lock()
	defer g.mu.Unlock()
	names := g.names[g.logIno(dir)]
	out := make(map[string]uint64, len(names))
	for name, edits := range names {
		out[name] = 0
		if n := g.named(edits); n != nil {
			out[name] = g.callerIno(n.base.logIno)
		}
	}
	return out
}

func checkName(name string) error {
	if name == "" || name == "." || name == ".." || len(name) > metalog.MaxName || strings.ContainsAny(name, "/\x00") {
		return fmt.Errorf("%w: name %q", ErrInvalid, name)
	}
	return nil
}

// Create makes an empty file and opens it. When it returns, the file survives a
// crash of the process, but a power loss only after a Sync.
func (g *Ingest) Create(ctx context.Context, dir uint64, name string, mode uint32, mtime int64) (*File, error) {
	var f *File
	_, err := g.create(ctx, createRec{typ: metalog.TypeFile, parent: dir, name: name, mode: mode, mtime: mtime}, func(n *node) {
		n.handles++
		f = &File{g: g, n: n}
	})
	return f, err
}

// Mkdir makes a directory and returns its inode number.
func (g *Ingest) Mkdir(ctx context.Context, dir uint64, name string, mode uint32, mtime int64) (uint64, error) {
	return g.create(ctx, createRec{typ: metalog.TypeDir, parent: dir, name: name, mode: mode, mtime: mtime}, nil)
}

// Symlink makes a symbolic link and returns its inode number.
func (g *Ingest) Symlink(ctx context.Context, dir uint64, name, target string, mtime int64) (uint64, error) {
	if target == "" || len(target) > metalog.MaxTarget || strings.Contains(target, "\x00") {
		return 0, fmt.Errorf("%w: link target %q", ErrInvalid, target)
	}
	return g.create(ctx, createRec{typ: metalog.TypeSymlink, parent: dir, name: name, mode: 0o777, mtime: mtime, target: target}, nil)
}

func (g *Ingest) create(ctx context.Context, r createRec, made func(*node)) (uint64, error) {
	if err := checkName(r.name); err != nil {
		return 0, err
	}
	if r.mode > metalog.MaxMode {
		return 0, fmt.Errorf("%w: mode %o", ErrInvalid, r.mode)
	}
	r.id = g.cfg.Log.NewIno()
	err := g.change(ctx, int64(len(r.target)), func() error {
		if err := g.sameNumbers(ctx); err != nil {
			return err
		}
		return g.cfg.State.View(ctx, func(v metalog.View) error {
			d, err := g.find(v, r.parent, metalog.TypeDir)
			if err != nil {
				return err
			}
			if n, err := g.child(v, r.parent, r.name); err != nil {
				return err
			} else if n != nil {
				return ErrExist
			}
			rec := r
			rec.parent, rec.parentName = g.recIno(d.base.logIno), d.view.name
			loc, err := g.append(recHeader(recCreate, rec.id, 0), rec.encode())
			if err != nil {
				return err
			}
			rec.parent = d.base.logIno
			n := g.applyCreate(&rec, loc.Seq)
			if made != nil {
				made(n)
			}
			return nil
		})
	})
	if err != nil {
		return 0, err
	}
	g.kick()
	return r.id, nil
}

// introduce stores what the pending changes of n are based on. With the first
// change of the content, that is all of the old content: the State may have moved
// on when it is needed.
func (g *Ingest) introduce(n *node, content bool) error {
	if n.landing != nil {
		return n.landing
	}
	if n.created() || n.intro != 0 && (!content || n.full) {
		return nil
	}
	b, err := encodeBase(&n.base)
	if err != nil {
		return err
	}
	loc, err := g.append(recHeader(recBase, n.base.id, 0), b)
	if err != nil {
		return err
	}
	g.setIntro(n, loc.Seq)
	return nil
}

// SetAttr changes the mode, the modification time, or both. nil keeps a value.
func (g *Ingest) SetAttr(ctx context.Context, ino uint64, mode *uint32, mtime *int64) error {
	if mode != nil && *mode > metalog.MaxMode {
		return fmt.Errorf("%w: mode %o", ErrInvalid, *mode)
	}
	if mode == nil && mtime == nil {
		return nil
	}
	return g.op(ctx, func(v metalog.View) error {
		n, err := g.find(v, ino, 0)
		if err != nil {
			return err
		}
		return g.record(n, func() error {
			r := attrRec{id: n.base.id, mode: mode, mtime: mtime}
			loc, err := g.append(recHeader(recAttr, r.id, 0), r.encode())
			if err == nil {
				g.applyAttr(n, &r, loc.Seq)
			}
			return err
		})
	})
}

// op runs fn, which makes a change to something that has a number.
func (g *Ingest) op(ctx context.Context, fn func(metalog.View) error) error {
	err := g.change(ctx, 0, func() error {
		if err := g.sameNumbers(ctx); err != nil {
			return err
		}
		return g.cfg.State.View(ctx, fn)
	})
	if err == nil {
		g.kick()
	}
	return err
}

// record introduces n and runs fn, which appends a change of it.
func (g *Ingest) record(n *node, fn func() error) error {
	err := g.introduce(n, false)
	if err == nil {
		err = fn()
	}
	if err != nil {
		g.forget(n) // unless something refers to it
	}
	return err
}

// Rename moves an entry, over an existing one if there is one, like rename(2).
func (g *Ingest) Rename(ctx context.Context, dir uint64, name string, newDir uint64, newName string) error {
	if err := errors.Join(checkName(name), checkName(newName)); err != nil {
		return err
	}
	return g.op(ctx, func(v metalog.View) error {
		if _, err := g.find(v, dir, metalog.TypeDir); err != nil {
			return err
		}
		to, err := g.find(v, newDir, metalog.TypeDir)
		if err != nil {
			return err
		}
		n, err := g.child(v, dir, name)
		if err != nil {
			return err
		}
		if n == nil {
			return ErrNotExist
		}
		old, err := g.child(v, newDir, newName)
		if err != nil {
			return err
		}
		if old != nil && old.base.logIno == n.base.logIno {
			return nil
		}
		isDir := n.base.typ == metalog.TypeDir
		if isDir {
			// Not into itself. If another machine has moved folders too, their moves
			// and the pending ones may make a cycle. The log will refuse one of them;
			// here it is only important that the walk ends.
			seen := map[uint64]bool{}
			for d := to; d.base.logIno != metalog.RootIno && !seen[d.base.logIno]; {
				if d.base.logIno == n.base.logIno {
					return fmt.Errorf("%w: directory into itself", ErrInvalid)
				}
				seen[d.base.logIno] = true
				if d, err = g.find(v, d.view.parent, metalog.TypeDir); err != nil {
					return err
				}
			}
		}
		r := renameRec{
			id: n.base.id, from: metalog.Place{Parent: g.recIno(dir), Name: name},
			parent: g.recIno(to.base.logIno), name: newName, parentName: to.view.name,
		}
		if old != nil {
			switch oldDir := old.base.typ == metalog.TypeDir; {
			case isDir && !oldDir:
				return ErrNotDir
			case !isDir && oldDir:
				return ErrIsDir
			case oldDir:
				if empty, err := g.empty(v, old.base.logIno); err != nil {
					return err
				} else if !empty {
					return ErrNotEmpty
				}
			}
			r.replaced = old.base.id
			if err := g.introduce(old, false); err != nil {
				g.forget(old)
				return err
			}
		}
		err = g.record(n, func() error {
			loc, err := g.append(recHeader(recRename, r.id, r.replaced), r.encode())
			if err == nil {
				r := r
				r.from.Parent, r.parent = g.logIno(dir), to.base.logIno
				g.applyRename(n, old, &r, loc.Seq)
			}
			return err
		})
		if err != nil && old != nil {
			g.forget(old)
		}
		return err
	})
}

// Remove deletes an entry: an empty directory if rmdir is set, like rmdir(2), or
// anything else, like unlink(2). A file that is open cannot be read or written
// any more (ErrRemoved): rename it out of sight instead if a program needs that.
func (g *Ingest) Remove(ctx context.Context, dir uint64, name string, rmdir bool) error {
	return g.op(ctx, func(v metalog.View) error {
		d, err := g.find(v, dir, metalog.TypeDir)
		if err != nil {
			return err
		}
		n, err := g.child(v, dir, name)
		if err != nil {
			return err
		}
		switch isDir := n != nil && n.base.typ == metalog.TypeDir; {
		case n == nil:
			return ErrNotExist
		case isDir && !rmdir:
			return ErrIsDir
		case !isDir && rmdir:
			return ErrNotDir
		case isDir:
			if empty, err := g.empty(v, n.base.logIno); err != nil {
				return err
			} else if !empty {
				return ErrNotEmpty
			}
		}
		return g.record(n, func() error {
			r := removeRec{id: n.base.id, from: metalog.Place{Parent: g.recIno(d.base.logIno), Name: name}}
			loc, err := g.append(recHeader(recRemove, r.id, 0), r.encode())
			if err == nil {
				r.from.Parent = d.base.logIno
				g.applyRemove(n, r.from, loc.Seq)
			}
			return err
		})
	})
}

// File is an open file. All of them for one inode share its content. The content
// of other machines that arrives while a file is open does not show in it; what
// is written then becomes a conflict copy, and the open file goes on with that.
type File struct {
	g      *Ingest
	n      *node
	closed bool // g.mu
}

// Open opens a file for reading and writing.
func (g *Ingest) Open(ctx context.Context, ino uint64) (*File, error) {
	return g.openFile(ctx, ino, 0, nil)
}

// OpenBase is Open for a caller that has read version ver of the file, with this
// content, which must not change any more. If the State has another version by
// now, changes are based on ver all the same, so they become a conflict copy and
// not a mix of both. In these cases it is the same as Open:
//
//   - The file is open here already, or its content has local changes. All who have
//     it open share that.
//   - ver is 0, so the caller has read nothing.
//
// It does not matter whether the State has heard of ver: versions have no order,
// and the log decides when the change arrives. If the file is gone, the result is
// ErrNotExist, also if there is another one under its name.
//
// As long as the file is open, or has a pending change, the version and the content
// that it is based on (Stat.Ver) change only when a change made here has landed.
// Nothing that others do touches them.
//
// The old content may be deleted for good some time after it was replaced. If it is
// needed then, because only a part of a chunk was written, the change is Parked.
func (g *Ingest) OpenBase(ctx context.Context, ino, ver uint64, content metalog.Content) (*File, error) {
	if _, err := metalog.AppendContent(nil, &content); err != nil {
		return nil, fmt.Errorf("%w: old content: %w", ErrInvalid, err)
	}
	return g.openFile(ctx, ino, ver, &content)
}

func (g *Ingest) openFile(ctx context.Context, ino, ver uint64, content *metalog.Content) (f *File, err error) {
	err = g.view(ctx, func(v metalog.View) error {
		if g.closed {
			return ErrClosed
		}
		n, err := g.find(v, ino, metalog.TypeFile)
		if err != nil {
			return err
		}
		if n.landing != nil && ctx.Value(withoutWait{}) == nil {
			return n.landing
		}
		if !n.base.hasContent {
			if n.firstWrite() != nil {
				// This cannot be. What is written was meant for a content that is not
				// known, and must not go over the one that the State has now.
				return fmt.Errorf("%w: the content that inode %d had before is missing", errRecord, ino)
			}
			// Attributes may be pending, so n can be older than the State.
			i, err := v.Inode(n.base.logIno)
			if err != nil {
				return err
			}
			c, err := v.Content(n.base.logIno)
			if err != nil {
				return err
			}
			if i == nil || c == nil {
				return ErrNotExist
			}
			n.base.ver, n.base.inLog = i.Ver, true
			if ver != 0 && ver != i.Ver {
				n.base.ver, c = ver, content
			}
			n.base.content, n.base.size, n.base.hasContent = *c, c.Size, true
			n.refresh()
		}
		if n.landing != nil {
			n.landing = nil // there are two now, so nobody has to wait any more
			g.wakeLanding()
		}
		g.remember(n)
		n.handles++
		f = &File{g: g, n: n}
		return nil
	})
	return f, err
}

// Ino returns the current number of the file. It changes if the content became a
// conflict copy.
func (f *File) Ino() uint64 {
	f.g.mu.Lock()
	defer f.g.mu.Unlock()
	return f.g.callerIno(f.n.base.logIno)
}

// Stat describes the open file, also after it was removed.
func (f *File) Stat() Stat {
	f.g.mu.Lock()
	defer f.g.mu.Unlock()
	s, _ := f.g.stat(nil, f.n) // needs the State only for symlinks
	return s
}

// maxPiece is the most data in one record.
const maxPiece = 1 << 20

// WriteAt saves p at off. A range before off that was never written reads as
// zeros and costs nothing. When it returns nil, the data survives a crash of the
// process; after Sync, also a power loss. After an error n bytes are saved.
func (f *File) WriteAt(ctx context.Context, p []byte, off, mtime int64) (n int, err error) {
	if off < 0 || off > MaxFileSize-int64(len(p)) {
		return 0, fmt.Errorf("%w: write of %d bytes at %d", ErrInvalid, len(p), off)
	}
	g := f.g
	most := int(min(maxPiece, g.cfg.WAL.MaxPayload()-1))
	for len(p) > 0 && err == nil {
		b := p[:min(len(p), most)]
		if err = f.change(ctx, int64(len(b)), func() error {
			loc, err := g.append(dataHeader(recData, f.n.base.id, mtime, off), []byte{recVersion}, b)
			if err == nil {
				g.applyData(f.n, loc, off, mtime)
			}
			return err
		}); err == nil {
			n, off, p = n+len(b), off+int64(len(b)), p[len(b):]
		}
	}
	return n, err
}

// Truncate sets the size. If the file grows, the new part reads as zeros.
func (f *File) Truncate(ctx context.Context, size, mtime int64) error {
	if size < 0 || size > MaxFileSize {
		return fmt.Errorf("%w: size %d", ErrInvalid, size)
	}
	g := f.g
	return f.change(ctx, 0, func() error {
		loc, err := g.append(dataHeader(recTruncate, f.n.base.id, mtime, size), []byte{recVersion})
		if err == nil {
			g.applyTruncate(f.n, loc.Seq, size, mtime)
		}
		return err
	})
}

func (f *File) change(ctx context.Context, size int64, fn func() error) error {
	g := f.g
	wake := false
	err := g.change(ctx, size, func() error {
		switch {
		case f.closed:
			return ErrClosed
		case f.n.gone:
			return ErrRemoved
		}
		if err := g.introduce(f.n, true); err != nil {
			return err
		}
		was := f.n.last()
		if err := fn(); err != nil {
			g.forget(f.n)
			return err
		}
		// Writing goes on; only wake the upload if it has something to do, or has to look
		// at this file again after MaxAge. It has no timer while nothing is pending.
		s := f.n.last()
		wake = s != was || g.eligible(s, time.Now())
		return nil
	})
	if wake {
		g.kick()
	}
	return err
}

// Sync is fsync: when it returns nil, everything written to the file, and its
// name, survives a power loss. It shares the disk sync with others.
func (f *File) Sync(ctx context.Context) error { return f.g.Sync(ctx) }

// Close ends the use of the file and lets the upload begin. It does not wait for
// anything. What was written before survives a crash of the process.
func (f *File) Close() error {
	g := f.g
	g.mu.Lock()
	defer g.mu.Unlock()
	if f.closed {
		return ErrClosed
	}
	f.closed = true
	f.n.handles--
	g.forget(f.n)
	g.stepped()
	if len(f.n.steps) > 0 {
		g.kick()
	}
	return nil
}

// Range is a part of a file.
type Range struct{ Off, Len int64 }

// ReadAt fills p with what is known here about the file from off on: data that
// is not uploaded yet, and zeros. gaps are the parts of p that come from the
// committed content below instead, by their offsets in the file, which are the
// same in below. The read path fills them in.
//
// n is less than len(p) only at the end of the file, with io.EOF.
func (f *File) ReadAt(p []byte, off int64) (n int, below metalog.Content, gaps []Range, err error) {
	if off < 0 {
		return 0, below, nil, fmt.Errorf("%w: offset %d", ErrInvalid, off)
	}
	g := f.g
	released := uint64(0) // the last record that was not there any more
	for {
		g.mu.Lock()
		if f.closed {
			g.mu.Unlock()
			return 0, below, nil, ErrClosed
		}
		if f.n.gone { // what was not uploaded is dropped
			g.mu.Unlock()
			return 0, below, nil, ErrRemoved
		}
		n = int(max(0, min(int64(len(p)), f.n.view.size-off)))
		ino, name := g.callerIno(f.n.base.logIno), f.n.view.name
		var writes []*write
		for _, s := range f.n.steps {
			if s.kind == stepWrite {
				writes = append(writes, s.w)
			}
		}
		var local []piece
		gaps = nil
		end := off + int64(n)
		if below = f.n.base.content; n > 0 {
			readThrough(writes, off, end, func(c piece) {
				if c.kind == pieceBelow {
					gaps = append(gaps, Range{c.off, c.n})
				} else {
					local = append(local, c)
				}
			})
		}
		g.mu.Unlock()

		err = nil
		again := false
		for _, c := range local {
			dst := p[c.off-off:][:c.n]
			if c.kind == pieceZero {
				clear(dst)
				continue
			}
			var got int
			if err = g.checkVersion(c.ext.loc); err == nil {
				if got, err = g.cfg.WAL.ReadAt(c.ext.loc, dst, c.ext.skip); got == len(dst) {
					err = nil // io.EOF, if this is the end of the record
				}
			}
			if err != nil {
				again = errors.Is(err, wal.ErrReleased) && released != c.ext.loc.Seq
				released = c.ext.loc.Seq
				break
			}
		}
		if again {
			continue // it was uploaded just now, so it is not looked for again
		}
		if err != nil {
			return 0, below, nil, fmt.Errorf("ingest: read inode %d, %q: %w", ino, name, err)
		}
		if n < len(p) {
			err = io.EOF
		}
		return n, below, gaps, err
	}
}

// checkVersion makes sure that a data record of an earlier process has the layout
// this build knows.
func (g *Ingest) checkVersion(loc wal.Location) error {
	if loc.Seq > g.opened {
		return nil
	}
	var v [1]byte
	if n, err := g.cfg.WAL.ReadAt(loc, v[:], 0); n < 1 {
		return err
	}
	return dataVersion(v[:])
}

// readThrough is layer.pieces for several layers, the last one on top.
func readThrough(writes []*write, from, to int64, fn func(piece)) {
	if len(writes) == 0 {
		fn(piece{kind: pieceBelow, off: from, n: to - from})
		return
	}
	top := len(writes) - 1
	writes[top].pieces(from, to, func(c piece) {
		if c.kind == pieceBelow {
			readThrough(writes[:top], c.off, c.off+c.n, fn)
			return
		}
		fn(c)
	})
}
