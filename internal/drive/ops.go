package drive

import (
	"context"
	"errors"
	"slices"
	"strings"
	"syscall"
	"time"

	"github.com/tejaswankalluri/open-spacefs/internal/ingest"
	"github.com/tejaswankalluri/open-spacefs/internal/metalog"
	"github.com/tejaswankalluri/open-spacefs/internal/nsdb"
)

// Attr describes a file, folder or symlink.
type Attr struct {
	ID    uint64
	Type  metalog.FileType
	Mode  uint32 // permissions, as in metalog
	Mtime int64  // Unix nanoseconds
	Size  int64
	// Cache is false if a change of this could not be told, so the caller must ask
	// each time.
	Cache bool
}

// info is what ingest or the namespace says about an inode.
type info struct {
	ino     uint64
	typ     metalog.FileType
	place   metalog.Place
	mode    uint32
	mtime   int64
	size    int64
	target  string // only from ingest
	pending bool
}

func ofEntry(e *nsdb.Entry) info {
	return info{ino: e.Ino, typ: e.Type, place: metalog.Place{Parent: e.Parent, Name: e.Name}, mode: e.Mode, mtime: e.Mtime, size: e.Size}
}

// ofStat takes over an answer of ingest.
func (d *Drive) ofStat(s *ingest.Stat) info {
	i := info{
		ino: s.Ino, typ: s.Type, place: metalog.Place{Parent: s.Parent, Name: s.Name}, mode: s.Mode, mtime: s.Mtime, size: s.Size,
		target: s.Target, pending: s.Pending,
	}
	if s.Type == metalog.TypeSymlink {
		i.size = int64(len(s.Target))
	}
	if s.LogIno != s.Ino {
		d.mu.Lock()
		if d.renamed[s.Ino] == s.LogIno { // onNumber has come, and ingest is about to forget the old one
			i.ino = s.LogIno
		}
		d.mu.Unlock()
	}
	if s.Pending {
		d.mu.Lock()
		if d.dirty[s.Ino] == 0 { // from before a restart
			d.gen++
			d.dirty[s.Ino] = d.gen
			kick(d.keep)
		}
		d.mu.Unlock()
	}
	return i
}

// find looks up a name.
func (d *Drive) find(ctx context.Context, e *engine, dir uint64, name string) (info, error) {
	at := metalog.Place{Parent: dir, Name: name}
	if !d.isDirtyPlace(at) && !d.isDirty(dir) {
		x, err := e.names().Lookup(ctx, dir, name)
		if err != nil {
			return info{}, err
		}
		if !d.isDirty(x.Ino) {
			return ofEntry(&x), nil
		}
	}
	s, err := e.ing.Lookup(ctx, dir, name)
	if err != nil {
		return info{}, err
	}
	i := d.ofStat(&s)
	i.place = at
	return i, nil
}

// path returns the path of p, see Parked.
func (e *engine) path(ctx context.Context, p metalog.Place) string {
	path := p.Name
	for range 1000 {
		if p.Parent == metalog.RootIno {
			return path
		}
		if s, err := e.ing.Stat(ctx, p.Parent); err == nil {
			p = metalog.Place{Parent: s.Parent, Name: s.Name}
		} else if x, err := (names{e.own.d, e.db}).Stat(ctx, p.Parent); err == nil {
			p = metalog.Place{Parent: x.Parent, Name: x.Name}
		} else {
			break
		}
		path = p.Name + "/" + path
	}
	return ".../" + path
}

// stat describes an inode.
func (d *Drive) stat(ctx context.Context, e *engine, ino uint64) (info, error) {
	if !d.isDirty(ino) {
		x, err := e.names().Stat(ctx, ino)
		if err != nil {
			return info{}, err
		}
		return ofEntry(&x), nil
	}
	s, err := e.ing.Stat(ctx, ino)
	if err != nil {
		return info{}, err
	}
	return d.ofStat(&s), nil
}

// attr is what the caller gets of i. d.mu is held.
func (d *Drive) attr(n *node, i *info) Attr {
	a := Attr{ID: n.id, Type: n.typ, Mode: i.mode, Mtime: i.mtime, Size: i.size, Cache: !n.twin && !n.gone}
	if t, ok := d.times[i.ino]; ok && n.typ == metalog.TypeDir {
		a.Mtime = t
	}
	n.tell(a.Size)
	return a
}

// give returns i with a new reference.
func (d *Drive) give(ctx context.Context, i *info) (Attr, error) {
	d.come(*i)
	d.hasRead(ctx, nil)
	d.mu.Lock()
	defer d.mu.Unlock()
	if err := d.still(ctx); err != nil {
		return Attr{}, err
	}
	return d.giveLocked(i), nil
}

func (d *Drive) giveLocked(i *info) Attr {
	n := d.know(i.ino, i.typ, i.place)
	n.refs++
	return d.attr(n, i)
}

// Lookup finds a name in a folder. The caller gets a reference to the ID and has to
// Forget it.
func (d *Drive) Lookup(ctx context.Context, dir uint64, name string) (a Attr, err error) {
	if err := tooLong(name); err != nil {
		return a, err
	}
	err = d.do(ctx, func(ctx context.Context, e *engine) error {
		ino, err := d.folder(ctx, dir)
		if err != nil {
			return err
		}
		i, err := d.find(ctx, e, ino, name)
		if err == nil {
			a, err = d.give(ctx, &i)
		}
		return err
	})
	return a, err
}

// Stat describes an ID.
func (d *Drive) Stat(ctx context.Context, id uint64) (a Attr, err error) {
	n, err := d.node(id)
	if err != nil {
		return a, err
	}
	d.mu.Lock()
	f := n.file
	d.mu.Unlock()
	if f != nil {
		f.mu.RLock()
		k := f.kept
		if k != nil {
			a = Attr{ID: id, Type: n.typ, Mode: k.mode, Mtime: k.mtime, Size: k.size}
		}
		f.mu.RUnlock()
		if k != nil {
			return a, nil
		}
	}
	err = d.do(ctx, func(ctx context.Context, e *engine) error {
		i, ok, err := f.stat(ctx, e)
		if !ok && err == nil {
			i, err = d.stat(ctx, e, d.number(ctx, n))
		}
		if isGone(err) {
			if f != nil {
				f.mu.RLock()
				defer f.mu.RUnlock()
				if f.have { // removed elsewhere, but open here
					a = Attr{ID: id, Type: n.typ, Mode: f.last.mode, Mtime: f.last.mtime, Size: f.content.Size}
					return nil
				}
			}
			return ErrStale
		}
		if err != nil {
			return err
		}
		d.mu.Lock()
		a = d.attr(n, &i)
		d.mu.Unlock()
		return nil
	})
	return a, err
}

// stat describes the file as those see it who have it open. ok is false if there is
// nothing special about that, or if it has to wait: a write can hold f.mu for long when
// the write log is full. f can be nil.
func (f *file) stat(ctx context.Context, e *engine) (i info, ok bool, err error) {
	if f == nil {
		return i, false, nil
	}
	if s := f.seen.Load(); s == nil || !s.local || !f.mu.TryRLock() {
		return i, false, nil
	}
	if f.ing != nil {
		defer f.mu.RUnlock()
		s := f.ing.Stat()
		return f.d.ofStat(&s), true, nil
	}
	f.mu.RUnlock()
	if !f.mu.TryLock() {
		return i, false, nil
	}
	defer f.mu.Unlock()
	if f.kept != nil || f.lost || f.ing != nil {
		return i, false, nil
	}
	v, err := f.look(ctx, e, nil)
	switch {
	case err != nil:
		return i, false, err
	case v.pending || v.inode != nil:
		return v.last, true, nil
	}
	return i, false, nil
}

// Readlink returns the target of a symlink.
func (d *Drive) Readlink(ctx context.Context, id uint64) (target string, err error) {
	n, err := d.node(id)
	if err != nil {
		return "", err
	}
	if n.typ != metalog.TypeSymlink {
		return "", ingest.ErrInvalid
	}
	err = d.do(ctx, func(ctx context.Context, e *engine) error {
		ino := d.number(ctx, n)
		if d.isDirty(ino) {
			s, err := e.ing.Stat(ctx, ino)
			target = s.Target
			return stale(err)
		}
		i, err := e.names().Inode(ctx, ino)
		if err != nil {
			return stale(err)
		}
		target = i.Target
		return nil
	})
	return target, err
}

// tooLong tells a name that is too long from one that is wrong in another way,
// for which there is another errno.
func tooLong(name string) error {
	if len(name) > metalog.MaxName {
		return syscall.ENAMETOOLONG
	}
	return nil
}

// stale makes ErrStale of an inode that is gone.
func stale(err error) error {
	if isGone(err) {
		return ErrStale
	}
	return err
}

// Entry is an entry of a folder.
type Entry struct {
	Name string
	Attr // ID is 0 if there is no reference
	// Ino is a number to show. It is the ID, if the entry has one.
	Ino uint64
}

// A Listing reads the entries of a folder, a few at a time and in the order of their names.
// Entries that are there all the time come exactly once. Those that come or go meanwhile
// may be in it or not. One that is renamed can come under both names, and is missing only
// if it goes from a name that is still to come to one that would have been before.
type Listing struct {
	d   *Drive
	dir uint64
	n   *node // nil if the folder is not known
	// names are those of which ingest had changes when the listing began, in order. To
	// ask for them each time would take longer the more there are, for each few entries.
	names []string
	have  bool

	// running is set from the first Read to the end of the listing: a program can have a
	// folder open for weeks. added are the names that were changed since the last Read, and
	// lost says that there were too many. Drive.mu guards the three.
	running bool
	added   []string
	lost    bool
}

// maxAdded bounds Listing.added.
const maxAdded = 1000

// note adds a name that is changed here. d.mu is held.
func (l *Listing) note(name string) {
	switch {
	case !l.running || l.lost:
	case len(l.added) < maxAdded:
		l.added = append(l.added, name)
	default:
		l.added, l.lost = nil, true
	}
}

// List returns a Listing of a folder. It is for one caller at a time, who has to Close it
// and has a reference to the ID until then.
func (d *Drive) List(dir uint64) *Listing {
	d.mu.Lock()
	defer d.mu.Unlock()
	l := &Listing{d: d, dir: dir, n: d.ids[dir]}
	if l.n != nil {
		l.n.lists = append(l.n.lists, l)
	}
	return l
}

// Close ends it.
func (l *Listing) Close() {
	l.d.mu.Lock()
	defer l.d.mu.Unlock()
	if l.n != nil {
		l.n.lists = slices.DeleteFunc(l.n.lists, func(o *Listing) bool { return o == l })
	}
}

// news adds the names that were changed here since the last call.
func (l *Listing) news() {
	l.d.mu.Lock()
	added := l.added
	l.have = l.have && !l.lost // then ingest says again what it has
	l.running, l.added, l.lost = true, nil, false
	l.d.mu.Unlock()
	if l.have && len(added) > 0 {
		l.names = append(l.names, added...)
		slices.Sort(l.names)
		l.names = slices.Compact(l.names)
	}
}

// Read calls emit with the entries in the order of their names, beginning after the given
// name, until it returns false. It asks for limit entries and returns how many there
// were: only after 0 is the listing complete. With "" it begins again.
//
// If give is set, emit gets a reference to each ID and the attributes, unless it
// returns false: then the caller has not taken the entry. They are right at that
// moment, so they must not be kept for a later answer.
//
// emit must not call the Drive, nor wait for anything that does: d.mu is held, so that
// would hang for ever. TestNothingUnderLock can not see what emit does.
func (l *Listing) Read(ctx context.Context, after string, limit int, give bool, emit func(*Entry) bool) (int, error) {
	n, d := 0, l.d
	l.have = l.have && after != ""
	l.news()
	err := d.do(ctx, func(ctx context.Context, e *engine) error {
		ino, err := d.folder(ctx, l.dir)
		if err != nil {
			return err
		}
		is, names, err := d.list(ctx, e, ino, l, after, limit)
		if err != nil {
			return err
		}
		if give {
			d.come(is...)
		}
		d.hasRead(ctx, nil)
		d.mu.Lock()
		defer d.mu.Unlock()
		if err := d.still(ctx); err != nil {
			return err
		}
		n, l.names, l.have = len(is), names, true
		if n == 0 {
			l.names, l.have, l.running, l.added, l.lost = nil, false, false, nil, false
		}
		d.emit(is, give, emit)
		return nil
	})
	if err != nil {
		return 0, err
	}
	return n, nil
}

// ReadDir is Read of a new Listing. What is said there about emit holds here too.
func (d *Drive) ReadDir(ctx context.Context, dir uint64, after string, limit int, give bool, emit func(*Entry) bool) (int, error) {
	l := d.List(dir)
	defer l.Close()
	return l.Read(ctx, after, limit, give, emit)
}

// emit is the end of ReadDir. d.mu is held.
func (d *Drive) emit(is []info, give bool, emit func(*Entry) bool) {
	for i := range is {
		x := &is[i]
		en := Entry{Name: x.place.Name, Ino: x.ino, Attr: Attr{Type: x.typ, Mode: x.mode, Mtime: x.mtime, Size: x.size}}
		if !give {
			if n := d.inos[x.ino]; n != nil {
				en.Ino = n.id
			}
			if !emit(&en) {
				break
			}
			continue
		}
		n := d.know(x.ino, x.typ, x.place)
		told, olds := n.told, slices.Clone(n.olds)
		en.Ino, en.Attr = n.id, d.attr(n, x)
		if !emit(&en) {
			n.told, n.olds = told, olds
			d.drop(n)
			break
		}
		n.refs++
	}
}

// list returns the next entries, and the names for l. An entry is in what ingest had when
// the listing began, or in the namespace, or in both: it only goes from the first to the
// second, and the first was read before. What the entry is now is asked anew.
func (d *Drive) list(ctx context.Context, e *engine, dir uint64, l *Listing, after string, limit int) ([]info, []string, error) {
	limit = max(limit, 1)
	pending := l.names
	for first := !l.have; ; {
		in, isNew := dir, false // in is the number that the log has, 0 if that is not known
		if d.isDirty(dir) {
			s, err := e.ing.Stat(ctx, dir)
			if err != nil {
				return nil, nil, stale(err)
			}
			if s.Type != metalog.TypeDir {
				return nil, nil, ingest.ErrNotDir
			}
			i := d.ofStat(&s)
			dir, in, isNew = i.ino, s.LogIno, i.pending
			if s.New { // the log may have a folder of somebody else under this number
				in = 0
			}
		}
		if first {
			first, pending = false, nil
			for name, ino := range e.ing.Overlay(dir) {
				if ino != 0 {
					pending = append(pending, name)
				}
			}
			slices.Sort(pending)
		}
		var es []nsdb.Entry
		var err error
		if in != 0 {
			es, err = e.names().ReadDir(ctx, in, after, limit)
		}
		if isGone(err) && isNew {
			err = nil
		}
		if err != nil {
			return nil, nil, stale(err)
		}
		// Both have more after the last that they return, so say nothing about names there.
		at, found := slices.BinarySearch(pending, after)
		if found {
			at++
		}
		names := pending[at:]
		last, more := "", len(es) >= limit
		if more {
			last = es[len(es)-1].Name
		}
		if len(names) > limit {
			names = names[:limit]
			if s := names[limit-1]; !more || s < last {
				last, more = s, true
			}
		}
		if more {
			for len(es) > 0 && es[len(es)-1].Name > last {
				es = es[:len(es)-1]
			}
			for len(names) > 0 && names[len(names)-1] > last {
				names = names[:len(names)-1]
			}
		}
		out := make([]info, 0, len(es)+len(names))
		ask := func(name string) error {
			i, err := d.find(ctx, e, dir, name)
			if err == nil {
				out = append(out, i)
			} else if !isGone(err) {
				return err
			}
			return nil
		}
		dirty := d.dirtyOf(dir, es)
		for i := range es {
			for len(names) > 0 && names[0] < es[i].Name {
				if err := ask(names[0]); err != nil {
					return nil, nil, err
				}
				names = names[1:]
			}
			if len(names) > 0 && names[0] == es[i].Name {
				names = names[1:]
			}
			if !dirty[i] { // whatever ingest has pending is marked here
				out = append(out, ofEntry(&es[i]))
			} else if err := ask(es[i].Name); err != nil {
				return nil, nil, err
			}
		}
		for _, name := range names {
			if err := ask(name); err != nil {
				return nil, nil, err
			}
		}
		if len(out) == 0 && more { // all of them are gone here
			after = last
			continue
		}
		return out, pending, nil
	}
}

// dirtyOf says for which entries ingest has to be asked.
func (d *Drive) dirtyOf(dir uint64, es []nsdb.Entry) []bool {
	out := make([]bool, len(es))
	d.mu.Lock()
	defer d.mu.Unlock()
	for i := range es {
		out[i] = d.unsure || d.dirty[es[i].Ino] != 0 || d.places.get(metalog.Place{Parent: dir, Name: es[i].Name}) != nil
	}
	return out
}

// entered notes that the entries of a folder changed here.
func (d *Drive) entered(dirs ...uint64) {
	now := time.Now().UnixNano()
	d.mu.Lock()
	defer d.mu.Unlock()
	for _, i := range dirs {
		d.times[i] = now
		d.each(i, func(n *node) { n.seq++ }) // a listing that runs now may miss it
	}
}

// Mkdir makes a folder. The caller gets a reference to its ID.
func (d *Drive) Mkdir(ctx context.Context, dir uint64, name string, mode uint32) (Attr, error) {
	return d.make(ctx, dir, name, func(ctx context.Context, e *engine, dir uint64, now int64) (uint64, info, error) {
		ino, err := e.ing.Mkdir(ctx, dir, name, mode, now)
		return ino, info{typ: metalog.TypeDir, mode: mode, mtime: now}, err
	})
}

// Symlink makes a symbolic link. The caller gets a reference to its ID.
func (d *Drive) Symlink(ctx context.Context, dir uint64, name, target string) (Attr, error) {
	return d.make(ctx, dir, name, func(ctx context.Context, e *engine, dir uint64, now int64) (uint64, info, error) {
		ino, err := e.ing.Symlink(ctx, dir, name, target, now)
		return ino, info{typ: metalog.TypeSymlink, mode: 0o777, mtime: now, size: int64(len(target))}, err
	})
}

func (d *Drive) make(ctx context.Context, dir uint64, name string, fn func(ctx context.Context, e *engine, dir uint64, now int64) (uint64, info, error)) (a Attr, err error) {
	if err := tooLong(name); err != nil {
		return a, err
	}
	err = d.change(ctx, func(ctx context.Context, e *engine) error {
		parent, err := d.folder(ctx, dir)
		if err != nil {
			return err
		}
		at := metalog.Place{Parent: parent, Name: name}
		defer d.begin(nil, at)()
		ino, i, err := fn(ctx, e, parent, time.Now().UnixNano())
		if err != nil {
			return err
		}
		d.touchIno(ino)
		d.touchPlace(at, ino)
		d.entered(parent)
		d.mu.Lock() // it is done, so this cannot begin again
		i.ino, i.place = d.now(ino), at
		a = d.giveLocked(&i)
		d.mu.Unlock()
		return nil
	})
	kick(d.keep)
	return a, err
}

// Remove deletes an entry: an empty folder if rmdir is set, anything else if not.
// Open files can still be used.
func (d *Drive) Remove(ctx context.Context, dir uint64, name string, rmdir bool) error {
	defer kick(d.keep)
	return d.change(ctx, func(ctx context.Context, e *engine) error {
		d.names.Lock() // here, so that it is not held while change waits for something
		defer d.names.Unlock()
		parent, err := d.folder(ctx, dir)
		if err != nil {
			return err
		}
		i, err := d.find(ctx, e, parent, name)
		if err != nil {
			return err
		}
		done := func(bool) {}
		if !rmdir && i.typ == metalog.TypeFile {
			if done, err = d.keepOpen(ctx, e, i.ino); err != nil {
				return err
			}
		}
		n := d.known(i.ino)
		defer d.begin([]uint64{i.ino}, i.place)()
		err = e.ing.Remove(ctx, parent, name, rmdir)
		done(err == nil)
		if err == nil {
			d.entered(parent)
			d.removed(i.ino, n)
		}
		return err
	})
}

// known returns the node of an inode that a change is about, or nil. While that waits,
// the node can get another number, or one can be made.
func (d *Drive) known(ino uint64) *node {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.inos[ino]
}

// removed notes that a number is dead for the callers that know it. n is what known
// said before.
func (d *Drive) removed(ino uint64, n *node) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if n == nil {
		n = d.inos[ino]
	}
	if n == nil {
		return
	}
	var all []*node
	d.each(n.ino, func(o *node) { all = append(all, o) })
	if !slices.Contains(all, n) {
		all = append(all, n)
	}
	for _, n := range all {
		n.gone = true
		d.put(n, metalog.Place{})
		d.unlink(n)
	}
}

// Rename moves an entry, over an existing one if there is one. An open file that
// is replaced can still be used.
func (d *Drive) Rename(ctx context.Context, dir uint64, name string, newDir uint64, newName string) error {
	if err := tooLong(newName); err != nil {
		return err
	}
	defer kick(d.keep)
	return d.change(ctx, func(ctx context.Context, e *engine) error {
		d.names.Lock() // here, so that it is not held while change waits for something
		defer d.names.Unlock()
		from, err := d.folder(ctx, dir)
		if err != nil {
			return err
		}
		to, err := d.folder(ctx, newDir)
		if err != nil {
			return err
		}
		i, err := d.find(ctx, e, from, name)
		if err != nil {
			return err
		}
		at := metalog.Place{Parent: to, Name: newName}
		old, err := d.find(ctx, e, to, newName)
		if err != nil && !isGone(err) {
			return err
		}
		if err == nil && old.ino == i.ino {
			return nil
		}
		done := func(bool) {}
		if err == nil && old.typ == metalog.TypeFile && i.typ != metalog.TypeDir {
			if done, err = d.keepOpen(ctx, e, old.ino); err != nil {
				return err
			}
		}
		inos := []uint64{i.ino}
		if old.ino != 0 {
			inos = append(inos, old.ino)
		}
		n, over := d.known(i.ino), d.known(old.ino)
		defer d.begin(inos, i.place, at)()
		err = e.ing.Rename(ctx, from, name, to, newName)
		done(err == nil)
		if err != nil {
			return err
		}
		d.entered(from, to)
		if old.ino != 0 {
			d.removed(old.ino, over)
		}
		d.mu.Lock()
		if n == nil {
			n = d.inos[i.ino]
		}
		if n != nil {
			d.put(n, at)
		}
		d.mu.Unlock()
		return nil
	})
}

// SetAttr is a change of attributes. nil keeps a value.
type SetAttr struct {
	Mode  *uint32
	Mtime *int64
	Size  *int64
}

// SetAttr changes attributes, and returns all of them.
func (d *Drive) SetAttr(ctx context.Context, id uint64, s SetAttr) (Attr, error) {
	n, err := d.node(id)
	if err != nil {
		return Attr{}, err
	}
	ctx = withWaited(ctx)
	if s.Size != nil {
		if n.typ != metalog.TypeFile {
			return Attr{}, ingest.ErrIsDir
		}
		f := d.hold(n, true)
		err := f.truncate(ctx, *s.Size, false)
		d.unhold(f, true)
		if err != nil {
			return Attr{}, err
		}
	}
	if s.Mode != nil || s.Mtime != nil {
		err := d.setAttr(ctx, n, &s)
		if errors.Is(err, ErrStale) {
			if to := d.heir(ctx, n); to != nil {
				defer d.unhold(to, true)
				if err = d.setAttr(ctx, to.n, &s); err == nil {
					var c changes
					c.inode(d.ino(to.n), false)
					d.changed(&c)
				}
			}
		}
		if err != nil {
			return Attr{}, err
		}
	}
	a, err := d.Stat(ctx, id)
	if errors.Is(err, ErrStale) {
		if to := d.heir(ctx, n); to != nil { // the change is done
			defer d.unhold(to, true)
			a, err = d.Stat(ctx, to.n.id)
			a.ID, a.Cache = id, false
		}
	}
	return a, err
}

func (d *Drive) setAttr(ctx context.Context, n *node, s *SetAttr) error {
	f := d.hold(n, false) // so that it is not removed meanwhile
	defer d.unhold(f, false)
	f.mu.RLock()
	kept := f.kept != nil
	f.mu.RUnlock()
	if !kept {
		err := d.change(ctx, func(ctx context.Context, e *engine) error {
			d.ownCopy(n, f)
			ino := d.number(ctx, n)
			defer d.begin([]uint64{ino})()
			err := e.ing.SetAttr(ctx, ino, s.Mode, s.Mtime)
			if err == nil && s.Mtime != nil {
				d.mu.Lock()
				delete(d.times, ino)
				d.mu.Unlock()
			}
			return stale(err)
		})
		kick(d.keep)
		if !errors.Is(err, ErrStale) {
			return err
		}
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.kept == nil {
		return ErrStale
	}
	if s.Mode != nil {
		f.kept.mode = *s.Mode
	}
	if s.Mtime != nil {
		f.kept.mtime = *s.Mtime
	}
	return nil
}

// Resolve returns the entry at a path below the top folder, with a reference. It
// does not follow symlinks.
func (d *Drive) Resolve(ctx context.Context, path string) (Attr, error) {
	a, err := d.Stat(ctx, RootID)
	if err != nil {
		return a, err
	}
	for _, name := range strings.Split(path, "/") {
		if name == "" {
			continue
		}
		next, err := d.Lookup(ctx, a.ID, name)
		if a.ID != RootID {
			d.Forget(a.ID, 1)
		}
		if err != nil {
			return Attr{}, err
		}
		a = next
	}
	return a, nil
}
