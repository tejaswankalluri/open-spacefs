package metalog

import (
	"context"
	"fmt"
	"slices"
)

// Place is an entry of a directory. The top directory has the zero Place.
type Place struct {
	Parent uint64
	Name   string
}

func (n *Inode) place() Place { return Place{n.Parent, n.Name} }

// NotLoadedError is how a View says that it lacks a part of the namespace, as
// opposed to knowing that something does not exist. See "Partly loaded states"
// in the package doc.
type NotLoadedError struct {
	// Ino is the inode that is missing, or with Entries the directory whose
	// entries are.
	Ino     uint64
	Entries bool
	Name    string // the one entry that is needed, "" for all
}

func (e *NotLoadedError) Error() string {
	switch {
	case !e.Entries:
		return fmt.Sprintf("metalog: inode %d is not loaded", e.Ino)
	case e.Name == "":
		return fmt.Sprintf("metalog: directory %d is not loaded", e.Ino)
	}
	return fmt.Sprintf("metalog: entry %q of directory %d is not loaded", e.Name, e.Ino)
}

// Is makes errors.Is(err, ErrNotLoaded) true.
func (e *NotLoadedError) Is(target error) bool { return target == ErrNotLoaded }

// Loader is what a State implements in addition if its View can answer
// ErrNotLoaded.
type Loader interface {
	// Load gets all of need, so that the View knows whether they exist and what
	// they are. It must bring what it reads up to the State's Position, which
	// stays the same.
	//
	// Everything that was loaded since the last Apply has to stay until the next
	// one, not only what the last call asked for. The Log calls Load as often as
	// it finds something else missing and needs all of it together. If it misses
	// something again that it had asked for, the commit fails with ErrNotLoaded.
	//
	// If many single names of one folder are asked for, load the whole folder:
	// the Log may try names it makes up, and these are new each time.
	Load(ctx context.Context, need []*NotLoadedError) error
}

// Change is what one record does to an inode that is not loaded.
type Change struct {
	Seq uint64 // of the segment
	At  Place  // where the inode is before the change
	// Removed says that the inode is gone.
	Removed bool
	To      *Place // moved
	Mode    *uint32
	Mtime   *int64
	Ver     uint64   // of Content
	Content *Content // written or relocated
}

// Patch sums up what happened to an inode since a checkpoint, without knowing
// the inode itself. The zero value is no change. All it holds is absolute, so it
// fits the inode as it was in any segment from the first change's on, up to the
// last change's, and just before.
//
// Moves gets longer with every rename. When the State goes over to a checkpoint
// of segment C, it can drop the moves up to C. Before that, only loading the
// inode ends its Patch.
type Patch struct {
	Removed bool
	Moves   []Move
	Mode    *uint32
	Mtime   *int64
	Ver     uint64
	Content *Content
	At      Place // now
	Seq     uint64
}

// Move is a rename.
type Move struct {
	Seq      uint64
	From, To Place
}

// Add puts c, which came later, on top of p. It returns ErrDiverged if c does not
// continue p.
func (p *Patch) Add(c *Change) error {
	if p.Removed || p.Seq != 0 && p.At != c.At || c.Seq < p.Seq {
		return diverged("change of segment %d at %+v after %+v", c.Seq, c.At, *p)
	}
	p.Seq, p.At = c.Seq, c.At
	p.Removed = c.Removed
	if c.To != nil {
		p.Moves = append(slices.Clip(p.Moves), Move{c.Seq, c.At, *c.To})
		p.At = *c.To
	}
	if c.Mode != nil {
		p.Mode = c.Mode
	}
	if c.Mtime != nil {
		p.Mtime = c.Mtime
	}
	if c.Content != nil {
		p.Ver, p.Content = c.Ver, c.Content
	}
	return nil
}

// PlaceAt returns where the inode was once segment seq was applied. A checkpoint
// of that segment has it there.
func (p *Patch) PlaceAt(seq uint64) Place {
	at := p.At
	for _, m := range slices.Backward(p.Moves) {
		if m.Seq <= seq {
			break
		}
		at = m.From
	}
	return at
}

// Apply brings n, which includes its content, from a checkpoint up to date. The
// checkpoint is not older than the first change, less one segment, and not newer
// than the State. If p.Removed is set there is nothing to apply it to.
func (p *Patch) Apply(n *Inode) error {
	if p.Removed || n.Ino == RootIno && len(p.Moves) > 0 || p.Content != nil && n.Type != TypeFile {
		return diverged("patch %+v on inode %d", *p, n.Ino)
	}
	if p.Seq != 0 {
		n.Parent, n.Name = p.At.Parent, p.At.Name
	}
	if p.Mode != nil {
		n.Mode = *p.Mode
	}
	if p.Mtime != nil {
		n.Mtime = *p.Mtime
	}
	if p.Content != nil {
		n.Ver, n.Content = p.Ver, *p.Content
	}
	return nil
}
