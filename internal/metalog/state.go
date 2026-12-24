package metalog

import (
	"context"
	"fmt"

	"github.com/tejaswankalluri/open-spacefs/internal/pack"
)

// Position says how much of which log a state holds.
type Position struct {
	LogID ID     // Root.LogID
	Seq   uint64 // last applied segment, 0 for none
	Nonce ID     // of that segment; the log id if Seq is 0
}

// View reads one consistent version of the namespace. Absent things are nil or
// zero, not errors; an error means the state itself failed. Returned inodes are
// shared and must not be modified.
type View interface {
	Position() (Position, error)
	Inode(ino uint64) (*Inode, error)
	Child(parent uint64, name string) (ino uint64, err error)
	// ChildCount is only asked when a directory is removed or replaced.
	ChildCount(ino uint64) (int64, error)
	// CopyOf finds the inode whose Origin and current Ver are the given ones.
	CopyOf(origin, ver uint64) (ino uint64, err error)
	Alias(ino uint64) (to uint64, err error)
	Pack(id pack.ID) (*PackInfo, error)
	Remap(from pack.ID, h pack.Hash) (*pack.Ref, error)
	Floor(stream ID) (uint64, error)
	// TxnSeq is the segment that holds the transaction, 0 if none or if it is
	// below the stream's floor.
	TxnSeq(id TxnID) (uint64, error)
}

// Tx is a View that can be changed. Reads see earlier writes.
type Tx interface {
	View
	SetPosition(Position) error
	// PutInode adds n or replaces the inode of the same number, and moves its
	// directory entry if Parent or Name differ. The name is free.
	PutInode(n *Inode) error
	DeleteInode(ino uint64) error
	PutAlias(ino, to uint64) error
	PutPack(p *PackInfo) error
	PutRemap(from pack.ID, to pack.Ref) error
	PutTxn(id TxnID, seq uint64) error
	// SetFloor also forgets the stream's transactions below n.
	SetFloor(stream ID, n uint64) error
}

// State is the local copy of the namespace. All it stores is what Tx names; the
// meaning is in InitState and ApplySegment, which every State must use.
type State interface {
	// View calls fn with a consistent view that is valid until fn returns.
	View(ctx context.Context, fn func(View) error) error
	// Init runs InitState in one atomic transaction.
	Init(ctx context.Context, logID ID) error
	// Apply runs ApplySegment in one atomic transaction: after a crash or an
	// error, either all of the segment including the new Position is stored, or
	// nothing.
	Apply(ctx context.Context, s *Segment) error
}

// InitState turns an empty state into the state of an empty log.
func InitState(tx Tx, logID ID) error {
	pos, err := tx.Position()
	if err != nil {
		return err
	}
	if pos != (Position{}) || logID.IsZero() {
		return fmt.Errorf("%w: init of log %s over %+v", ErrForked, logID, pos)
	}
	if err := tx.PutInode(&Inode{Ino: RootIno, Type: TypeDir, Mode: 0o755}); err != nil {
		return err
	}
	return tx.SetPosition(Position{LogID: logID, Nonce: logID})
}

// ApplySegment applies s to tx. A segment the state already holds is a no-op,
// so resuming after a crash may repeat segments. On error the caller must roll
// back everything.
func ApplySegment(tx Tx, s *Segment) error {
	pos, err := tx.Position()
	if err != nil {
		return err
	}
	switch {
	case pos.LogID.IsZero():
		return fmt.Errorf("%w: state is not initialised", ErrForked)
	case s.Seq == pos.Seq && s.Nonce != pos.Nonce:
		return fmt.Errorf("%w: segment %d has nonce %s, the state holds %s", ErrForked, s.Seq, s.Nonce, pos.Nonce)
	case s.Seq <= pos.Seq:
		return nil
	case s.Seq != pos.Seq+1:
		return fmt.Errorf("%w: segment %d after %d", ErrGap, s.Seq, pos.Seq)
	case s.Prev != pos.Nonce:
		return fmt.Errorf("%w: segment %d follows nonce %s, the state holds %s", ErrForked, s.Seq, s.Prev, pos.Nonce)
	}
	for _, f := range s.Floors {
		if err := applyFloor(tx, f); err != nil {
			return fmt.Errorf("segment %d: %w", s.Seq, err)
		}
	}
	for i := range s.Txns {
		if err := applyTxn(tx, &s.Txns[i], s.Seq); err != nil {
			return fmt.Errorf("segment %d transaction %s: %w", s.Seq, s.Txns[i].ID, err)
		}
	}
	return tx.SetPosition(Position{LogID: pos.LogID, Seq: s.Seq, Nonce: s.Nonce})
}

func applyFloor(tx Tx, f Floor) error {
	cur, err := tx.Floor(f.Stream)
	if err != nil {
		return err
	}
	if f.N <= cur {
		return diverged("floor %d of stream %s is already %d", f.N, f.Stream, cur)
	}
	return tx.SetFloor(f.Stream, f.N)
}

func applyTxn(tx Tx, t *Txn, seq uint64) error {
	floor, err := tx.Floor(t.ID.Stream)
	if err != nil {
		return err
	}
	if t.ID.N < floor {
		return diverged("transaction is below floor %d", floor)
	}
	if old, err := tx.TxnSeq(t.ID); err != nil {
		return err
	} else if old != 0 {
		return diverged("transaction is already in segment %d", old)
	}
	for i, r := range t.Records {
		if err := applyRecord(tx, r); err != nil {
			return fmt.Errorf("record %d: %w", i, err)
		}
	}
	return tx.PutTxn(t.ID, seq)
}

func diverged(format string, args ...any) error {
	return fmt.Errorf("%w: %s", ErrDiverged, fmt.Sprintf(format, args...))
}

// applyRecord performs r. It checks everything the writer had to ensure, so a
// writer that runs it before publishing cannot publish what readers refuse.
func applyRecord(tx Tx, r Record) error {
	switch r := r.(type) {
	case *CreateRecord:
		n := r.Inode
		if old, err := tx.Inode(n.Ino); err != nil {
			return err
		} else if old != nil {
			return diverged("create: inode %d exists", n.Ino)
		}
		if err := checkPlace(tx, n.Parent, n.Name); err != nil {
			return err
		}
		if err := checkPacks(tx, &n.Content); err != nil {
			return err
		}
		return tx.PutInode(&n)

	case *WriteRecord:
		n, err := existing(tx, r.Ino)
		if err != nil {
			return err
		}
		if n.Type != TypeFile || n.Ver != r.Base {
			return diverged("write: inode %d has type %d and version %d, want %d", n.Ino, n.Type, n.Ver, r.Base)
		}
		if err := checkPacks(tx, &r.Content); err != nil {
			return err
		}
		n.Ver, n.Mtime, n.Content = r.Ver, r.Mtime, r.Content
		return tx.PutInode(n)

	case *AttrRecord:
		n, err := existing(tx, r.Ino)
		if err != nil {
			return err
		}
		if r.Mode != nil {
			n.Mode = *r.Mode
		}
		if r.Mtime != nil {
			n.Mtime = *r.Mtime
		}
		return tx.PutInode(n)

	case *RenameRecord:
		n, err := existing(tx, r.Ino)
		if err != nil {
			return err
		}
		if r.Replaced != 0 {
			old, err := existing(tx, r.Replaced)
			if err != nil {
				return err
			}
			if old.Parent != r.Parent || old.Name != r.Name || (old.Type == TypeDir) != (n.Type == TypeDir) {
				return diverged("rename: inode %d cannot replace %d", n.Ino, old.Ino)
			}
			if err := removeInode(tx, old); err != nil {
				return err
			}
		}
		if err := checkPlace(tx, r.Parent, r.Name); err != nil {
			return err
		}
		if n.Type == TypeDir {
			if below, err := isBelow(tx, r.Parent, n.Ino); err != nil {
				return err
			} else if below {
				return diverged("rename: directory %d into itself", n.Ino)
			}
		}
		n.Parent, n.Name = r.Parent, r.Name
		return tx.PutInode(n)

	case *RemoveRecord:
		n, err := existing(tx, r.Ino)
		if err != nil {
			return err
		}
		return removeInode(tx, n)

	case *AliasRecord:
		if old, err := tx.Inode(r.Ino); err != nil {
			return err
		} else if old != nil {
			return diverged("alias: inode %d exists", r.Ino)
		}
		to, err := existing(tx, r.To)
		if err != nil {
			return err
		}
		if to.Type != TypeDir {
			return diverged("alias: inode %d is not a directory", r.To)
		}
		return tx.PutAlias(r.Ino, r.To)

	case *PackAddRecord:
		if old, err := tx.Pack(r.Pack); err != nil {
			return err
		} else if old != nil {
			return diverged("pack %s was already added", r.Pack)
		}
		return tx.PutPack(&PackInfo{ID: r.Pack, Size: r.Size, Kind: r.Kind, State: PackLive})

	case *PackStateRecord:
		p, err := tx.Pack(r.Pack)
		if err != nil {
			return err
		}
		if p == nil || r.State != p.State+1 {
			return diverged("pack %s cannot move to state %d", r.Pack, r.State)
		}
		moved := *p
		moved.State = r.State
		return tx.PutPack(&moved)

	case *RemapRecord:
		from, err := tx.Pack(r.From)
		if err != nil {
			return err
		}
		to, err := tx.Pack(r.To.Pack)
		if err != nil {
			return err
		}
		// Chunks only ever move from a pack that is leaving to one that is not.
		// States never go back, so remaps cannot form a cycle.
		if from == nil || to == nil || from.State != PackRetiring || to.State != PackLive || from.Kind != to.Kind {
			return diverged("remap from pack %s to %s", r.From, r.To.Pack)
		}
		return tx.PutRemap(r.From, r.To)
	}
	return fmt.Errorf("%w: record %T", ErrUnsupported, r)
}

// existing returns a private copy of an inode that must exist.
func existing(v View, ino uint64) (*Inode, error) {
	n, err := v.Inode(ino)
	if err != nil {
		return nil, err
	}
	if n == nil {
		return nil, diverged("inode %d does not exist", ino)
	}
	c := *n
	return &c, nil
}

// checkPlace checks that parent is a directory in which name is free.
func checkPlace(v View, parent uint64, name string) error {
	p, err := existing(v, parent)
	if err != nil {
		return err
	}
	if p.Type != TypeDir {
		return diverged("parent %d is not a directory", parent)
	}
	if ino, err := v.Child(parent, name); err != nil {
		return err
	} else if ino != 0 {
		return diverged("name %q in %d is taken by inode %d", name, parent, ino)
	}
	return nil
}

func removeInode(tx Tx, n *Inode) error {
	if n.Ino == RootIno {
		return diverged("remove of the top directory")
	}
	if n.Type == TypeDir {
		if c, err := tx.ChildCount(n.Ino); err != nil {
			return err
		} else if c != 0 {
			return diverged("directory %d has %d entries", n.Ino, c)
		}
	}
	return tx.DeleteInode(n.Ino)
}

// isBelow reports whether dir is ino or inside it.
func isBelow(v View, dir, ino uint64) (bool, error) {
	for dir != ino {
		if dir == RootIno {
			return false, nil
		}
		n, err := existing(v, dir)
		if err != nil {
			return false, err
		}
		dir = n.Parent
	}
	return true, nil
}

// checkPacks checks that every pack c uses is live and of the right kind.
func checkPacks(v View, c *Content) error {
	seen := map[pack.ID]bool{}
	check := func(id pack.ID, kind pack.Kind) error {
		if seen[id] {
			return nil
		}
		seen[id] = true
		p, err := v.Pack(id)
		if err != nil {
			return err
		}
		if p == nil || p.State != PackLive || p.Kind != kind {
			return diverged("content uses pack %s, which is not a live %s pack", id, kind)
		}
		return nil
	}
	for i := range c.Chunks {
		if c.Chunks[i].Kind == ChunkPacked {
			if err := check(c.Chunks[i].Pack, pack.KindData); err != nil {
				return err
			}
		}
	}
	for _, r := range c.Pages {
		if err := check(r.Pack, pack.KindMeta); err != nil {
			return err
		}
	}
	for _, id := range c.PagePacks {
		if err := check(id, pack.KindData); err != nil {
			return err
		}
	}
	return nil
}

// ResolveRef follows remaps from ref to where the chunk is now. Readers use it
// when a pack is retiring or gone; stored contents keep their original refs.
func ResolveRef(v View, ref pack.Ref) (pack.Ref, error) {
	for {
		p, err := v.Pack(ref.Pack)
		if err != nil {
			return ref, err
		}
		if p != nil && p.State == PackLive {
			return ref, nil
		}
		to, err := v.Remap(ref.Pack, ref.Hash)
		if err != nil || to == nil {
			return ref, err
		}
		ref = *to
	}
}
