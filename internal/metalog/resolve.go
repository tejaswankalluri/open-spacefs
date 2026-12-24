package metalog

import (
	"errors"
	"fmt"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/tejaswankalluri/open-spacefs/internal/pack"
)

// Op is one change as its caller means it, based on what the caller had seen.
// The Log turns it into records against the exact state it lands on; the
// conflict table in the package doc says how.
//
// Seen fields hold the content version of a file at the time of the change.
// They are 0 for directories and symlinks.
type Op interface {
	// resolve emits records through r and says where the change ended up.
	resolve(r *resolver) (Effect, error)
}

// Effect says where an operation took effect.
type Effect struct {
	Ino uint64 // 0 if there was nothing to do
	// Diverted is set if the change did not end up at the inode, folder or name
	// the caller asked for.
	Diverted bool
	Parent   uint64
	Name     string
}

type (
	// Create adds a file, directory or symlink. Inode is complete except for
	// Origin; numbers come from NewIno and NewVersion.
	Create struct {
		Inode Inode
		// ParentName is what the parent directory is called. It names the
		// replacement if the parent is gone.
		ParentName string
	}

	// Write replaces the content of a file. Base is the version the new content
	// was derived from and Ver the new one, from NewVersion. Edits may be
	// chained: Base may be the Ver of an earlier Write or Create that is not
	// committed yet.
	Write struct {
		Ino, Base, Ver uint64
		Mtime          int64
		Content        Content
		// Where the caller sees the file and its mode, in case it is gone.
		Parent           uint64
		Name, ParentName string
		Mode             uint32
	}

	// SetAttr changes attributes; nil fields stay as they are.
	SetAttr struct {
		Ino, Seen uint64
		Mode      *uint32
		Mtime     *int64
	}

	// Rename moves an inode to Parent and Name. Replace is the inode the caller
	// saw under that name and wants gone, with its version, or 0.
	Rename struct {
		Ino, Seen            uint64
		Parent               uint64
		Name, ParentName     string
		Replace, ReplaceSeen uint64
	}

	// Remove deletes a file, a symlink or an empty directory.
	Remove struct{ Ino, Seen uint64 }

	// AddPack announces a pack that is durably stored. It must come before, or
	// in the same transaction as, the first content that uses the pack.
	AddPack struct {
		Pack pack.ID
		Size int64
		Kind pack.Kind
	}

	// SetPackState moves a pack from live to retiring or from there to deleted.
	SetPackState struct {
		Pack  pack.ID
		State PackState
	}

	// RemapChunk records that chunk To.Hash of the retiring pack From was
	// copied to To, in a live pack.
	RemapChunk struct {
		From pack.ID
		To   pack.Ref
	}
)

// resolver turns the operations of one transaction into records.
type resolver struct {
	host string
	now  time.Time
	tx   *layer // over the state just before this transaction
	recs []Record
}

func newResolver(host string, now time.Time, base View) *resolver {
	return &resolver{host: host, now: now, tx: &layer{base: base}}
}

// run resolves ops. A *RejectError refuses this transaction only; any other
// error means the state could not be read.
func (r *resolver) run(ops []Op) ([]Effect, error) {
	effects := make([]Effect, len(ops))
	for i, op := range ops {
		if op == nil {
			return nil, &RejectError{i, fmt.Errorf("%w: nil operation", ErrInvalid)}
		}
		e, err := op.resolve(r)
		if err != nil {
			if isReason(err) {
				return nil, &RejectError{i, err}
			}
			return nil, err
		}
		effects[i] = e
	}
	return effects, nil
}

// isReason tells a refusal from a failure to read the state.
func isReason(err error) bool {
	for _, r := range []error{
		ErrInvalid, ErrTooLarge, ErrInodeExists, ErrNotFound, ErrNotDir, ErrNotEmpty, ErrChanged, ErrCycle,
		ErrPackExists, ErrPackNotLive, ErrPackState, ErrUnsupported, ErrDiverged,
	} {
		if errors.Is(err, r) {
			return true
		}
	}
	return false
}

// emit applies rec, so that later operations see it, and keeps it.
func (r *resolver) emit(rec Record) error {
	if err := rec.validate(); err != nil {
		return err
	}
	if err := applyRecord(r.tx, rec); err != nil {
		return err
	}
	r.recs = append(r.recs, rec)
	return nil
}

func at(n *Inode, diverted bool) Effect {
	return Effect{Ino: n.Ino, Diverted: diverted, Parent: n.Parent, Name: n.Name}
}

// find returns the inode an operation means, or nil if it is gone. A caller
// that has seen content which was diverted to a conflict copy means that copy.
// exact is false if the file has content the caller has not seen.
func (r *resolver) find(ino, seen uint64) (n *Inode, exact bool, err error) {
	n, err = r.follow(ino)
	if err != nil || n != nil && (n.Type != TypeFile || n.Ver == seen) {
		return n, true, err
	}
	if seen != 0 {
		c, err := r.tx.CopyOf(ino, seen)
		if err != nil {
			return nil, false, err
		}
		if c != 0 {
			n, err := r.tx.Inode(c)
			return n, true, err
		}
	}
	return n, false, nil
}

// follow returns the inode, or the directory that took the place of a dead one.
func (r *resolver) follow(ino uint64) (*Inode, error) {
	for range 1000 {
		n, err := r.tx.Inode(ino)
		if n != nil || err != nil {
			return n, err
		}
		// An alias is set only from a dead inode to a live one and numbers are
		// not reused, so writers of this build never make a cycle.
		if ino, err = r.tx.Alias(ino); ino == 0 || err != nil {
			return nil, err
		}
	}
	return nil, diverged("aliases of inode %d have no end", ino)
}

// dir returns the directory to put an entry in. If it is gone, a new one in the
// top directory takes its place, also for later operations.
func (r *resolver) dir(ino uint64, name string) (dir uint64, diverted bool, err error) {
	if err := checkNumber("parent", ino, RootIno); err != nil {
		return 0, false, err
	}
	n, err := r.follow(ino)
	if err != nil {
		return 0, false, err
	}
	if n != nil {
		if n.Type != TypeDir {
			return 0, false, fmt.Errorf("%w: inode %d", ErrNotDir, ino)
		}
		return n.Ino, n.Ino != ino, nil
	}
	if checkName(name) != nil {
		name = "recovered folder"
	}
	name, err = r.conflictName(RootIno, name)
	if err != nil {
		return 0, false, err
	}
	d := Inode{Ino: NewIno(), Parent: RootIno, Name: name, Type: TypeDir, Mode: 0o755, Mtime: r.now.UnixNano()}
	if err := r.emit(&CreateRecord{d}); err != nil {
		return 0, false, err
	}
	return d.Ino, true, r.emit(&AliasRecord{Ino: ino, To: d.Ino})
}

// conflictName returns a free name of the form "name (conflict host date)",
// with a number if that is taken too.
func (r *resolver) conflictName(dir uint64, name string) (string, error) {
	date := r.now.UTC().Format(time.DateOnly)
	for i := 1; ; i++ {
		suffix := fmt.Sprintf(" (conflict %s %s)", r.host, date)
		switch {
		case i > 100: // many conflicts on one name: stop counting
			suffix = fmt.Sprintf(" (conflict %s %s %016x)", r.host, date, NewVersion())
		case i > 1:
			suffix = fmt.Sprintf(" (conflict %s %s %d)", r.host, date, i)
		}
		full := cutName(name, MaxName-len(suffix)) + suffix
		if ino, err := r.tx.Child(dir, full); err != nil || ino == 0 {
			return full, err
		}
	}
}

// cutName shortens s to n bytes without splitting a character.
func cutName(s string, n int) string {
	if len(s) <= n {
		return s
	}
	for n > 0 && !utf8.RuneStart(s[n]) {
		n--
	}
	return s[:n]
}

// cleanHost makes a host name usable inside a file name.
func cleanHost(h string) string {
	h = strings.Map(func(c rune) rune {
		if c == '/' || c < ' ' || c == utf8.RuneError {
			return '-'
		}
		return c
	}, h)
	if h == "" {
		h = "unknown"
	}
	return cutName(h, 64)
}

// moveRefs replaces refs into retiring packs whose chunks were already moved,
// and refuses content that uses any other pack that is not live.
func (r *resolver) moveRefs(c Content) (Content, error) {
	if err := c.validate(); err != nil {
		return c, err
	}
	if err := checkPacks(r.tx, &c); err == nil || !errors.Is(err, ErrDiverged) {
		return c, err
	}
	chunks := make([]Chunk, len(c.Chunks))
	copy(chunks, c.Chunks)
	for i, ch := range chunks {
		if ref, ok := ch.Ref(); ok {
			to, err := ResolveRef(r.tx, ref)
			if err != nil {
				return c, err
			}
			chunks[i] = PackedChunk(to)
		}
	}
	c.Chunks = chunks
	if err := checkPacks(r.tx, &c); err != nil {
		if errors.Is(err, ErrDiverged) {
			return c, fmt.Errorf("%w: %w", ErrPackNotLive, err)
		}
		return c, err
	}
	return c, nil
}

func (o *Create) resolve(r *resolver) (Effect, error) {
	n := o.Inode
	if err := n.validate(); err != nil {
		return Effect{}, err
	}
	if n.Origin != 0 {
		return Effect{}, fmt.Errorf("%w: origin is set by the log", ErrInvalid)
	}
	if old, err := r.tx.Inode(n.Ino); err != nil {
		return Effect{}, err
	} else if old != nil {
		return Effect{}, fmt.Errorf("%w: %d", ErrInodeExists, n.Ino)
	}
	dir, diverted, err := r.dir(n.Parent, o.ParentName)
	if err != nil {
		return Effect{}, err
	}
	n.Parent = dir
	if n.Content, err = r.moveRefs(n.Content); err != nil {
		return Effect{}, err
	}
	taken, err := r.tx.Child(dir, n.Name)
	if err != nil {
		return Effect{}, err
	}
	if taken != 0 {
		other, err := r.tx.Inode(taken)
		if err != nil {
			return Effect{}, err
		}
		if n.Type == TypeDir && other.Type == TypeDir {
			// Two machines made the same folder: share it.
			return at(other, true), r.emit(&AliasRecord{Ino: n.Ino, To: taken})
		}
		if n.Name, err = r.conflictName(dir, n.Name); err != nil {
			return Effect{}, err
		}
		diverted = true
	}
	return at(&n, diverted), r.emit(&CreateRecord{n})
}

func (o *Write) resolve(r *resolver) (Effect, error) {
	w := &WriteRecord{Ino: o.Ino, Base: o.Base, Ver: o.Ver, Mtime: o.Mtime, Content: o.Content}
	if err := errors.Join(w.validate(), checkName(o.Name), checkNumber("parent", o.Parent, RootIno)); err != nil {
		return Effect{}, err
	}
	var err error
	if w.Content, err = r.moveRefs(o.Content); err != nil {
		return Effect{}, err
	}
	n, exact, err := r.find(o.Ino, o.Base)
	if err != nil {
		return Effect{}, err
	}
	if n != nil && n.Type != TypeFile {
		return Effect{}, fmt.Errorf("%w: inode %d is not a file", ErrInvalid, o.Ino)
	}
	if n != nil && exact {
		w.Ino = n.Ino
		return at(n, n.Ino != o.Ino), r.emit(w)
	}

	// Someone else changed or deleted the file: keep this content beside it.
	c := Inode{
		Ino: NewIno(), Type: TypeFile, Mode: o.Mode, Mtime: o.Mtime,
		Ver: o.Ver, Origin: o.Ino, Content: w.Content,
	}
	if n != nil {
		c.Parent, c.Mode = n.Parent, n.Mode
		c.Name, err = r.conflictName(n.Parent, n.Name)
	} else {
		if c.Parent, _, err = r.dir(o.Parent, o.ParentName); err != nil {
			return Effect{}, err
		}
		c.Name = o.Name
		var taken uint64
		if taken, err = r.tx.Child(c.Parent, c.Name); err == nil && taken != 0 {
			c.Name, err = r.conflictName(c.Parent, c.Name)
		}
	}
	if err != nil {
		return Effect{}, err
	}
	return at(&c, true), r.emit(&CreateRecord{c})
}

func (o *SetAttr) resolve(r *resolver) (Effect, error) {
	rec := &AttrRecord{Ino: o.Ino, Mode: o.Mode, Mtime: o.Mtime}
	if err := rec.validate(); err != nil {
		return Effect{}, err
	}
	n, _, err := r.find(o.Ino, o.Seen)
	if err != nil {
		return Effect{}, err
	}
	if n == nil {
		return Effect{}, fmt.Errorf("%w: %d", ErrNotFound, o.Ino)
	}
	rec.Ino = n.Ino
	return at(n, n.Ino != o.Ino), r.emit(rec)
}

func (o *Rename) resolve(r *resolver) (Effect, error) {
	rec := &RenameRecord{Ino: o.Ino, Parent: o.Parent, Name: o.Name, Replaced: o.Replace}
	if err := rec.validate(); err != nil {
		return Effect{}, err
	}
	n, _, err := r.find(o.Ino, o.Seen)
	if err != nil {
		return Effect{}, err
	}
	if n == nil {
		return Effect{}, fmt.Errorf("%w: %d", ErrNotFound, o.Ino)
	}
	dir, diverted, err := r.dir(o.Parent, o.ParentName)
	if err != nil {
		return Effect{}, err
	}
	rec.Ino, rec.Parent, rec.Replaced = n.Ino, dir, 0
	diverted = diverted || n.Ino != o.Ino
	if n.Type == TypeDir {
		if below, err := isBelow(r.tx, dir, n.Ino); err != nil {
			return Effect{}, err
		} else if below {
			return Effect{}, fmt.Errorf("%w: %d into %d", ErrCycle, n.Ino, dir)
		}
	}

	// The caller may have seen its own conflict copy under the name, while the
	// name itself belongs to someone else's version. Then replace the copy.
	var old *Inode
	if o.Replace != 0 {
		var exact bool
		if old, exact, err = r.find(o.Replace, o.ReplaceSeen); err != nil {
			return Effect{}, err
		}
		if !exact {
			old = nil
		}
		if old != nil && old.Ino != o.Replace && old.Type == TypeFile && old.Ino != n.Ino && n.Type != TypeDir {
			rec.Parent, rec.Name, rec.Replaced = old.Parent, old.Name, old.Ino
			return Effect{Ino: rec.Ino, Diverted: true, Parent: rec.Parent, Name: rec.Name}, r.emit(rec)
		}
	}

	taken, err := r.tx.Child(dir, o.Name)
	if err != nil {
		return Effect{}, err
	}
	switch {
	case taken == n.Ino: // already there
		return at(n, diverted), nil
	case taken == 0:
	default:
		replace := old != nil && old.Ino == taken && (old.Type == TypeDir) == (n.Type == TypeDir)
		if replace && old.Type == TypeDir {
			c, err := r.tx.ChildCount(old.Ino)
			if err != nil {
				return Effect{}, err
			}
			replace = c == 0
		}
		if replace {
			rec.Replaced = taken
			break
		}
		// The name holds something the caller has not seen: keep both.
		if rec.Name, err = r.conflictName(dir, o.Name); err != nil {
			return Effect{}, err
		}
		diverted = true
	}
	return Effect{Ino: rec.Ino, Diverted: diverted, Parent: rec.Parent, Name: rec.Name}, r.emit(rec)
}

func (o *Remove) resolve(r *resolver) (Effect, error) {
	rec := &RemoveRecord{Ino: o.Ino}
	if err := rec.validate(); err != nil {
		return Effect{}, err
	}
	n, exact, err := r.find(o.Ino, o.Seen)
	if err != nil {
		return Effect{}, err
	}
	if n == nil { // someone else was faster; the result is the same
		return Effect{}, nil
	}
	if !exact {
		return Effect{}, fmt.Errorf("%w: inode %d has version %d, seen %d", ErrChanged, n.Ino, n.Ver, o.Seen)
	}
	if n.Type == TypeDir {
		if c, err := r.tx.ChildCount(n.Ino); err != nil {
			return Effect{}, err
		} else if c != 0 {
			return Effect{}, fmt.Errorf("%w: %d has %d entries", ErrNotEmpty, n.Ino, c)
		}
	}
	rec.Ino = n.Ino
	return at(n, n.Ino != o.Ino), r.emit(rec)
}

func (o *AddPack) resolve(r *resolver) (Effect, error) {
	if p, err := r.tx.Pack(o.Pack); err != nil {
		return Effect{}, err
	} else if p != nil {
		return Effect{}, fmt.Errorf("%w: %s", ErrPackExists, o.Pack)
	}
	return Effect{}, r.emit(&PackAddRecord{Pack: o.Pack, Size: o.Size, Kind: o.Kind})
}

func (o *SetPackState) resolve(r *resolver) (Effect, error) {
	return Effect{}, packReason(r.emit(&PackStateRecord{Pack: o.Pack, State: o.State}))
}

func (o *RemapChunk) resolve(r *resolver) (Effect, error) {
	return Effect{}, packReason(r.emit(&RemapRecord{From: o.From, To: o.To}))
}

func packReason(err error) error {
	if errors.Is(err, ErrDiverged) {
		return fmt.Errorf("%w: %w", ErrPackState, err)
	}
	return err
}
