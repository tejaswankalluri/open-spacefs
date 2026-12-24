package metalog

import (
	"errors"
	"fmt"

	"github.com/tejaswankalluri/open-spacefs/internal/pack"
)

// Record is one change as it is stored in the log. Records state effects, not
// intentions: the writer has already decided every conflict, so applying one
// needs no judgement. Callers of Log submit an Op instead.
//
// A record that changes an inode names its place before the change (At), so that
// a state which has not loaded that inode still knows which folder changed, and
// where a checkpoint has it.
type Record interface {
	tag() byte
	validate() error
	encode(*encoder)
}

// Record types on the wire. Never reuse a number.
const (
	tagCreate    = 1
	tagWrite     = 2
	tagAttr      = 3
	tagRename    = 4
	tagRemove    = 5
	tagAlias     = 6
	tagPackAdd   = 7
	tagPackState = 8
	tagRemap     = 9

	tagRelocate   = 10
	tagForgetPack = 11
	tagDropAlias  = 12
	tagDropStream = 13
)

type (
	// CreateRecord adds an inode under a free name.
	CreateRecord struct{ Inode Inode }

	// WriteRecord replaces the content of a file whose version is Base.
	WriteRecord struct {
		Ino       uint64
		At        Place
		Base, Ver uint64
		Mtime     int64
		Content   Content
	}

	// AttrRecord changes attributes; nil fields stay as they are.
	AttrRecord struct {
		Ino   uint64
		At    Place
		Mode  *uint32
		Mtime *int64
	}

	// RenameRecord moves an inode, with everything below it, to Parent and
	// Name. Replaced is the inode that held the name and is removed by the same
	// record, or 0 if the name is free.
	RenameRecord struct {
		Ino      uint64
		At       Place
		Parent   uint64
		Name     string
		Replaced uint64
	}

	// RemoveRecord removes a file, symlink or empty directory.
	RemoveRecord struct {
		Ino uint64
		At  Place
	}

	// AliasRecord makes later operations on the dead or never created
	// directory Ino act on the directory To.
	AliasRecord struct{ Ino, To uint64 }

	// PackAddRecord announces a stored pack. Its state becomes PackLive.
	PackAddRecord struct {
		Pack pack.ID
		Size int64
		Kind pack.Kind
	}

	// PackStateRecord moves a pack to its next state.
	PackStateRecord struct {
		Pack  pack.ID
		State PackState
	}

	// RemapRecord says that the chunk To.Hash of pack From is now also at To.
	RemapRecord struct {
		From pack.ID
		To   pack.Ref
	}

	// RelocateRecord says that the chunks of version Ver of a file are now also
	// at the places in Content. The bytes of the file are the same.
	RelocateRecord struct {
		Ino     uint64
		At      Place
		Ver     uint64
		Content Content
	}

	// ForgetPackRecord removes a deleted pack and all remaps from it.
	ForgetPackRecord struct{ Pack pack.ID }

	// DropAliasRecord removes the alias of Ino.
	DropAliasRecord struct{ Ino uint64 }

	// DropStreamRecord removes the floor of a stream that has no transactions
	// left.
	DropStreamRecord struct{ Stream ID }
)

func (*CreateRecord) tag() byte    { return tagCreate }
func (*WriteRecord) tag() byte     { return tagWrite }
func (*AttrRecord) tag() byte      { return tagAttr }
func (*RenameRecord) tag() byte    { return tagRename }
func (*RemoveRecord) tag() byte    { return tagRemove }
func (*AliasRecord) tag() byte     { return tagAlias }
func (*PackAddRecord) tag() byte   { return tagPackAdd }
func (*PackStateRecord) tag() byte { return tagPackState }
func (*RemapRecord) tag() byte     { return tagRemap }

func (*RelocateRecord) tag() byte   { return tagRelocate }
func (*ForgetPackRecord) tag() byte { return tagForgetPack }
func (*DropAliasRecord) tag() byte  { return tagDropAlias }
func (*DropStreamRecord) tag() byte { return tagDropStream }

func (r *CreateRecord) validate() error { return r.Inode.validate() }

func (r *WriteRecord) validate() error {
	if err := errors.Join(checkNumber("inode", r.Ino, RootIno+1), r.At.check(r.Ino)); err != nil {
		return err
	}
	if err := checkNumber("base version", r.Base, 1); err != nil {
		return err
	}
	if err := checkNumber("version", r.Ver, 1); err != nil {
		return err
	}
	if r.Ver == r.Base {
		return fmt.Errorf("%w: version %d is its own base", ErrInvalid, r.Ver)
	}
	return r.Content.validate()
}

func (r *AttrRecord) validate() error {
	if r.Mode == nil && r.Mtime == nil {
		return fmt.Errorf("%w: attribute change without attributes", ErrInvalid)
	}
	if r.Mode != nil && *r.Mode > MaxMode {
		return fmt.Errorf("%w: mode %o", ErrUnsupported, *r.Mode)
	}
	return errors.Join(checkNumber("inode", r.Ino, RootIno), r.At.check(r.Ino))
}

func (r *RenameRecord) validate() error {
	if err := errors.Join(checkNumber("inode", r.Ino, RootIno+1), r.At.check(r.Ino)); err != nil {
		return err
	}
	if err := checkNumber("parent", r.Parent, RootIno); err != nil {
		return err
	}
	if r.Replaced > maxNumber || r.Replaced == RootIno || r.Replaced == r.Ino {
		return fmt.Errorf("%w: rename replaces inode %d", ErrInvalid, r.Replaced)
	}
	return checkName(r.Name)
}

func (r *RemoveRecord) validate() error {
	return errors.Join(checkNumber("inode", r.Ino, RootIno+1), r.At.check(r.Ino))
}

func (r *AliasRecord) validate() error {
	if r.Ino == r.To {
		return fmt.Errorf("%w: inode %d is its own alias", ErrInvalid, r.Ino)
	}
	if err := checkNumber("inode", r.Ino, RootIno+1); err != nil {
		return err
	}
	return checkNumber("alias target", r.To, RootIno)
}

func (r *PackAddRecord) validate() error {
	switch {
	case r.Pack.IsZero() || r.Size < 1:
		return fmt.Errorf("%w: pack %s of %d bytes", ErrInvalid, r.Pack, r.Size)
	case r.Size > pack.MaxPackSize:
		return fmt.Errorf("%w: pack of %d bytes", ErrUnsupported, r.Size)
	case r.Kind != pack.KindData && r.Kind != pack.KindMeta:
		return fmt.Errorf("%w: pack %s", ErrUnsupported, r.Kind)
	}
	return nil
}

func (r *PackStateRecord) validate() error {
	switch {
	case r.Pack.IsZero() || r.State <= PackLive:
		return fmt.Errorf("%w: pack %s to state %d", ErrInvalid, r.Pack, r.State)
	case r.State > PackBarred:
		return fmt.Errorf("%w: pack state %d", ErrUnsupported, r.State)
	}
	return nil
}

func (r *RemapRecord) validate() error {
	if r.From.IsZero() || r.From == r.To.Pack {
		return fmt.Errorf("%w: remap from pack %s to %s", ErrInvalid, r.From, r.To.Pack)
	}
	return checkRef(r.To)
}

func (r *RelocateRecord) validate() error {
	if err := errors.Join(checkNumber("inode", r.Ino, RootIno+1), r.At.check(r.Ino), checkNumber("version", r.Ver, 1)); err != nil {
		return err
	}
	return r.Content.validate()
}

func (r *ForgetPackRecord) validate() error {
	if r.Pack.IsZero() {
		return fmt.Errorf("%w: zero pack id", ErrInvalid)
	}
	return nil
}

func (r *DropAliasRecord) validate() error { return checkNumber("inode", r.Ino, RootIno+1) }

func (r *DropStreamRecord) validate() error {
	if r.Stream.IsZero() {
		return fmt.Errorf("%w: zero stream id", ErrInvalid)
	}
	return nil
}
