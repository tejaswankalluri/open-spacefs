package importer

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"slices"
	"sync"

	"github.com/tejaswankalluri/open-spacefs/internal/metalog"
	"github.com/tejaswankalluri/open-spacefs/internal/pack"
)

// node is an inode as the import needs it: with a hash of its chunk list in
// place of the list.
type node struct {
	parent      uint64
	name        string
	target      string
	mtime       int64
	size        int64
	ver, origin uint64
	mode        uint32
	typ         metalog.FileType
	seen        bool              // scratch space of compare
	sum         [sha256.Size]byte // see listSum; not known for a list in pages
	paged       *metalog.Content  // set if the list is in pages
	kids        map[string]uint64 // directories
}

type copyKey struct{ origin, ver uint64 }

type remapKey struct {
	from pack.ID
	hash pack.Hash
}

// state is a metalog.State in memory. It always holds the whole log from
// segment 1 on, so the Log finds every misuse of an inode number. Unlike
// metalog.MemState it can list folders, and it does not keep chunk lists, which
// would be most of the memory of a large drive.
//
// It also reads from the log how far the import is, see doc.go.
type state struct {
	mu     sync.RWMutex
	broken error // a segment was applied in part

	pos    metalog.Position
	nodes  map[uint64]*node
	copies map[copyKey]uint64
	alias  map[uint64]uint64
	packs  map[pack.ID]*metalog.PackInfo
	remaps map[remapKey]*pack.Ref
	floors map[metalog.ID]uint64
	txns   map[metalog.ID]map[uint64]uint64

	guard    uint64              // inode of the guard, 0 if there is none
	owner    string              // its target, which names the stream of the import that made it
	made     map[uint64]struct{} // inodes that imports created
	touched  map[uint64]struct{} // inodes that something else created or changed
	started  bool
	inUse    bool // something else wrote before the import began
	finished bool
	// foreign describes the first change to the tree before the import was
	// finished that no import made.
	foreign string
}

func newState() *state {
	return &state{
		nodes: map[uint64]*node{}, copies: map[copyKey]uint64{}, alias: map[uint64]uint64{},
		packs: map[pack.ID]*metalog.PackInfo{}, remaps: map[remapKey]*pack.Ref{},
		floors: map[metalog.ID]uint64{}, txns: map[metalog.ID]map[uint64]uint64{}, made: map[uint64]struct{}{}, touched: map[uint64]struct{}{},
	}
}

func (s *state) View(ctx context.Context, fn func(metalog.View) error) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.broken != nil {
		return s.broken
	}
	return fn(stateTx{s})
}

func (s *state) Init(ctx context.Context, logID metalog.ID) error {
	return s.update(ctx, func(tx metalog.Tx) error { return metalog.InitState(tx, logID) })
}

func (s *state) Apply(ctx context.Context, seg *metalog.Segment) error {
	return s.update(ctx, func(tx metalog.Tx) error {
		if seg.Seq > s.pos.Seq {
			s.follow(seg)
		}
		return metalog.ApplySegment(tx, seg)
	})
}

// update has no way back: after an error the state is unusable, which is as good
// as unchanged for a state that lives only as long as one import.
func (s *state) update(ctx context.Context, fn func(metalog.Tx) error) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.broken != nil {
		return s.broken
	}
	if err := fn(stateTx{s}); err != nil {
		s.broken = err
		return err
	}
	return nil
}

// follow notes what the transactions of seg mean for the import.
func (s *state) follow(seg *metalog.Segment) {
	for i := range seg.Txns {
		t := &seg.Txns[i]
		ours, changes := s.ours(t), false
		for _, r := range t.Records {
			switch r := r.(type) {
			case *metalog.CreateRecord:
				if ours {
					s.made[r.Inode.Ino] = struct{}{}
					if isGuard(&r.Inode) {
						s.guard, s.owner = r.Inode.Ino, r.Inode.Target
					}
				}
				changes = true
			case *metalog.RemoveRecord:
				if r.Ino == s.guard {
					s.guard, s.owner = 0, ""
				}
				delete(s.made, r.Ino)
				changes = true
			case *metalog.AttrRecord, *metalog.WriteRecord, *metalog.RenameRecord, *metalog.AliasRecord:
				changes = true
			}
		}
		if t.ID == startTxn {
			s.started = seg.Seq == startSeq
		}
		if !s.started {
			s.inUse = true
		}
		if !ours {
			s.touch(t)
		}
		if changes && !ours && !s.finished && s.foreign == "" {
			s.foreign = fmt.Sprintf("transaction %s in segment %d", t.ID, seg.Seq)
		}
		if t.ID == finishTxn {
			s.finished = true
		}
	}
}

// touch notes the inodes that something else than an import changed.
func (s *state) touch(t *metalog.Txn) {
	for _, r := range t.Records {
		var ino uint64
		switch r := r.(type) {
		case *metalog.CreateRecord:
			ino = r.Inode.Ino
		case *metalog.AttrRecord:
			ino = r.Ino
		case *metalog.WriteRecord:
			ino = r.Ino
		case *metalog.RenameRecord:
			ino = r.Ino
		default:
			continue
		}
		s.touched[ino] = struct{}{}
	}
}

func isGuard(n *metalog.Inode) bool {
	return n.Parent == metalog.RootIno && n.Name == GuardName && n.Type == metalog.TypeSymlink
}

// ours reports whether an import made the transaction. All but the start begin with
// a change of the guard, by the import that made the guard or by one that makes a
// new one.
func (s *state) ours(t *metalog.Txn) bool {
	if t.ID == startTxn || t.ID == finishTxn {
		return true
	}
	if len(t.Records) == 0 || s.guard == 0 {
		return false
	}
	if r, ok := t.Records[0].(*metalog.AttrRecord); !ok || r.Ino != s.guard {
		return false
	}
	target := guardTarget(t.ID.Stream)
	if s.owner == target {
		return true
	}
	return slices.ContainsFunc(t.Records, func(r metalog.Record) bool {
		c, ok := r.(*metalog.CreateRecord)
		return ok && isGuard(&c.Inode) && c.Inode.Target == target
	})
}

// listSum identifies the bytes of a file by the hashes and lengths of its chunks,
// wherever these are stored. add is called for each chunk in order.
type listSum struct {
	buf []byte
	sum [sha256.Size]byte
}

func (l *listSum) add(h pack.Hash, n int64) {
	l.buf = append(l.buf, h[:]...)
	l.buf = binary.LittleEndian.AppendUint64(l.buf, uint64(n))
	if len(l.buf) >= 32<<10 {
		l.fold()
	}
}

func (l *listSum) fold() {
	l.sum = sha256.Sum256(append(l.buf, l.sum[:]...))
	l.buf = l.buf[:0]
}

func (l *listSum) done() [sha256.Size]byte {
	l.fold()
	return l.sum
}

func sumChunks(chunks []metalog.Chunk) [sha256.Size]byte {
	var l listSum
	for i := range chunks {
		l.add(chunks[i].Hash, chunks[i].Len)
	}
	return l.done()
}

func (n *node) setContent(c *metalog.Content) {
	n.size, n.paged, n.sum = c.Size, nil, [sha256.Size]byte{}
	if len(c.Pages) > 0 {
		keep := *c
		n.paged = &keep
		return
	}
	n.sum = sumChunks(c.Chunks)
}

// stateTx gives metalog access to a state whose lock is held.
type stateTx struct{ s *state }

func (t stateTx) Position() (metalog.Position, error) { return t.s.pos, nil }

func (t stateTx) Inode(ino uint64) (*metalog.Inode, error) {
	n := t.s.nodes[ino]
	if n == nil {
		return nil, nil
	}
	return &metalog.Inode{
		Ino: ino, Parent: n.parent, Name: n.name, Type: n.typ, Mode: n.mode, Mtime: n.mtime,
		Ver: n.ver, Origin: n.origin, Content: metalog.Content{Size: n.size}, Target: n.target,
	}, nil
}

// Content is only asked for by Relocate records, which garbage collection writes.
// Readers may leave out the check if the content is not at hand.
func (t stateTx) Content(ino uint64) (*metalog.Content, error) {
	if n := t.s.nodes[ino]; n == nil || n.typ != metalog.TypeFile {
		return nil, nil
	}
	return nil, &metalog.NotLoadedError{Ino: ino}
}

func (t stateTx) Child(parent uint64, name string) (uint64, error) {
	if n := t.s.nodes[parent]; n != nil {
		return n.kids[name], nil
	}
	return 0, nil
}

func (t stateTx) ChildCount(ino uint64) (int64, error) {
	if n := t.s.nodes[ino]; n != nil {
		return int64(len(n.kids)), nil
	}
	return 0, nil
}

func (t stateTx) CopyOf(origin, ver uint64) (uint64, error) {
	return t.s.copies[copyKey{origin, ver}], nil
}
func (t stateTx) Alias(ino uint64) (uint64, error) { return t.s.alias[ino], nil }
func (t stateTx) Pack(id pack.ID) (*metalog.PackInfo, error) {
	return t.s.packs[id], nil
}

func (t stateTx) Remap(from pack.ID, h pack.Hash) (*pack.Ref, error) {
	return t.s.remaps[remapKey{from, h}], nil
}
func (t stateTx) Floor(stream metalog.ID) (uint64, error) { return t.s.floors[stream], nil }

func (t stateTx) TxnSeq(id metalog.TxnID) (uint64, error) {
	if id.N < t.s.floors[id.Stream] {
		return 0, nil
	}
	return t.s.txns[id.Stream][id.N], nil
}

func (t stateTx) HasTxn(stream metalog.ID, from uint64) (bool, error) {
	from = max(from, t.s.floors[stream])
	for n := range t.s.txns[stream] {
		if n >= from {
			return true, nil
		}
	}
	return false, nil
}

func (t stateTx) SetPosition(p metalog.Position) error { t.s.pos = p; return nil }

func (t stateTx) PutInode(n *metalog.Inode) error {
	old := t.s.nodes[n.Ino]
	nn := &node{
		parent: n.Parent, name: n.Name, target: n.Target, mtime: n.Mtime, size: n.Content.Size,
		ver: n.Ver, origin: n.Origin, mode: n.Mode, typ: n.Type,
	}
	if old != nil {
		nn.kids = old.kids
		t.unlink(n.Ino, old)
	}
	if n.Type == metalog.TypeFile {
		if old != nil && old.ver == n.Ver {
			nn.size, nn.sum, nn.paged = old.size, old.sum, old.paged
		} else {
			nn.setContent(&n.Content)
		}
	}
	t.s.nodes[n.Ino] = nn
	if n.Ino != metalog.RootIno {
		p := t.s.nodes[n.Parent]
		if p == nil {
			return fmt.Errorf("importer: inode %d has no parent %d", n.Ino, n.Parent)
		}
		if p.kids == nil {
			p.kids = map[string]uint64{}
		}
		p.kids[n.Name] = n.Ino
	}
	if n.Origin != 0 {
		t.s.copies[copyKey{n.Origin, n.Ver}] = n.Ino
	}
	return nil
}

func (t stateTx) unlink(ino uint64, n *node) {
	if p := t.s.nodes[n.parent]; p != nil && p.kids[n.name] == ino {
		delete(p.kids, n.name)
	}
	if n.origin != 0 {
		delete(t.s.copies, copyKey{n.origin, n.ver})
	}
}

func (t stateTx) DeleteInode(ino uint64) error {
	if n := t.s.nodes[ino]; n != nil {
		t.unlink(ino, n)
		delete(t.s.nodes, ino)
	}
	return nil
}

func (t stateTx) PutAlias(ino, to uint64) error { t.s.alias[ino] = to; return nil }

func (t stateTx) PutPack(p *metalog.PackInfo) error {
	c := *p
	t.s.packs[p.ID] = &c
	return nil
}

func (t stateTx) PutRemap(from pack.ID, to pack.Ref) error {
	t.s.remaps[remapKey{from, to.Hash}] = &to
	return nil
}

func (t stateTx) PutTxn(id metalog.TxnID, seq uint64) error {
	m := t.s.txns[id.Stream]
	if m == nil {
		m = map[uint64]uint64{}
		t.s.txns[id.Stream] = m
	}
	m[id.N] = seq
	return nil
}

func (t stateTx) SetFloor(stream metalog.ID, n uint64) error {
	t.s.floors[stream] = n
	for k := range t.s.txns[stream] {
		if k < n {
			delete(t.s.txns[stream], k)
		}
	}
	return nil
}

func (t stateTx) MoveContent(ino uint64, c metalog.Content) error {
	if n := t.s.nodes[ino]; n != nil {
		n.setContent(&c)
	}
	return nil
}

func (t stateTx) DeletePack(id pack.ID) error {
	delete(t.s.packs, id)
	for k := range t.s.remaps {
		if k.from == id {
			delete(t.s.remaps, k)
		}
	}
	return nil
}

func (t stateTx) DeleteAlias(ino uint64) error { delete(t.s.alias, ino); return nil }

func (t stateTx) DeleteStream(stream metalog.ID) error {
	delete(t.s.floors, stream)
	delete(t.s.txns, stream)
	return nil
}

func (t stateTx) Patch(uint64, *metalog.Change) error {
	return errors.New("importer: patch in a complete state")
}

var (
	_ metalog.State = (*state)(nil)
	_ metalog.Tx    = stateTx{}
)

func (s *state) logID() metalog.ID {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.pos.LogID
}
