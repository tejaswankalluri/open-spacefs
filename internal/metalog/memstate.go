package metalog

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"fmt"
	"maps"
	"slices"
	"sync"

	"github.com/tejaswankalluri/open-spacefs/internal/pack"
)

type (
	childKey struct {
		parent uint64
		name   string
	}
	copyKey  struct{ origin, ver uint64 }
	remapKey struct {
		from pack.ID
		hash pack.Hash
	}
)

// layer is a Tx in memory. Over a base it holds only the differences: a nil or
// zero entry hides what the base has. Without a base it is a whole state.
// Its maps are made on first use, because most layers hold one transaction.
type layer struct {
	base View

	pos    *Position
	inodes map[uint64]*Inode
	names  map[childKey]uint64
	counts map[uint64]int64 // change against the base
	copies map[copyKey]uint64
	alias  map[uint64]uint64
	packs  map[pack.ID]*PackInfo
	remaps map[remapKey]*pack.Ref
	floors map[ID]uint64
	txns   map[ID]map[uint64]uint64
}

func set[K comparable, V any](m *map[K]V, k K, v V) {
	if *m == nil {
		*m = map[K]V{}
	}
	(*m)[k] = v
}

// lookup finds k in m, or else asks the base.
func lookup[K comparable, V any](l *layer, m map[K]V, k K, base func() (V, error)) (V, error) {
	if v, ok := m[k]; ok || l.base == nil {
		return v, nil
	}
	return base()
}

func (l *layer) Position() (Position, error) {
	if l.pos != nil {
		return *l.pos, nil
	}
	if l.base == nil {
		return Position{}, nil
	}
	return l.base.Position()
}

func (l *layer) Inode(ino uint64) (*Inode, error) {
	return lookup(l, l.inodes, ino, func() (*Inode, error) { return l.base.Inode(ino) })
}

func (l *layer) Child(parent uint64, name string) (uint64, error) {
	return lookup(l, l.names, childKey{parent, name}, func() (uint64, error) { return l.base.Child(parent, name) })
}

func (l *layer) ChildCount(ino uint64) (int64, error) {
	if l.base == nil {
		return l.counts[ino], nil
	}
	n, err := l.base.ChildCount(ino)
	return n + l.counts[ino], err
}

func (l *layer) CopyOf(origin, ver uint64) (uint64, error) {
	return lookup(l, l.copies, copyKey{origin, ver}, func() (uint64, error) { return l.base.CopyOf(origin, ver) })
}

func (l *layer) Alias(ino uint64) (uint64, error) {
	return lookup(l, l.alias, ino, func() (uint64, error) { return l.base.Alias(ino) })
}

func (l *layer) Pack(id pack.ID) (*PackInfo, error) {
	return lookup(l, l.packs, id, func() (*PackInfo, error) { return l.base.Pack(id) })
}

func (l *layer) Remap(from pack.ID, h pack.Hash) (*pack.Ref, error) {
	return lookup(l, l.remaps, remapKey{from, h}, func() (*pack.Ref, error) { return l.base.Remap(from, h) })
}

func (l *layer) Floor(stream ID) (uint64, error) {
	return lookup(l, l.floors, stream, func() (uint64, error) { return l.base.Floor(stream) })
}

func (l *layer) TxnSeq(id TxnID) (uint64, error) {
	if floor, err := l.Floor(id.Stream); err != nil || id.N < floor {
		return 0, err
	}
	return lookup(l, l.txns[id.Stream], id.N, func() (uint64, error) { return l.base.TxnSeq(id) })
}

func (l *layer) SetPosition(p Position) error { l.pos = &p; return nil }

func (l *layer) PutInode(n *Inode) error {
	if err := l.dropLinks(n.Ino); err != nil {
		return err
	}
	set(&l.inodes, n.Ino, n)
	if n.Ino != RootIno {
		set(&l.names, childKey{n.Parent, n.Name}, n.Ino)
		l.count(n.Parent, 1)
	}
	if n.Origin != 0 {
		set(&l.copies, copyKey{n.Origin, n.Ver}, n.Ino)
	}
	return nil
}

func (l *layer) DeleteInode(ino uint64) error {
	if err := l.dropLinks(ino); err != nil {
		return err
	}
	set(&l.inodes, ino, nil)
	return nil
}

func (l *layer) count(dir uint64, by int64) { set(&l.counts, dir, l.counts[dir]+by) }

// dropLinks removes the index entries of the stored version of ino.
func (l *layer) dropLinks(ino uint64) error {
	old, err := l.Inode(ino)
	if err != nil || old == nil {
		return err
	}
	if ino != RootIno {
		set(&l.names, childKey{old.Parent, old.Name}, 0)
		l.count(old.Parent, -1)
	}
	if old.Origin != 0 {
		set(&l.copies, copyKey{old.Origin, old.Ver}, 0)
	}
	return nil
}

func (l *layer) PutAlias(ino, to uint64) error { set(&l.alias, ino, to); return nil }

func (l *layer) PutPack(p *PackInfo) error { set(&l.packs, p.ID, p); return nil }

func (l *layer) PutRemap(from pack.ID, to pack.Ref) error {
	set(&l.remaps, remapKey{from, to.Hash}, &to)
	return nil
}

func (l *layer) PutTxn(id TxnID, seq uint64) error {
	m := l.txns[id.Stream]
	set(&m, id.N, seq)
	set(&l.txns, id.Stream, m)
	return nil
}

func (l *layer) SetFloor(stream ID, n uint64) error {
	set(&l.floors, stream, n)
	maps.DeleteFunc(l.txns[stream], func(k, _ uint64) bool { return k < n })
	return nil
}

// mergeInto moves the differences of l into l.base, which must be to.
func (l *layer) mergeInto(to *layer) {
	if l.pos != nil {
		to.pos = l.pos
	}
	merge(to, &to.inodes, l.inodes, func(n *Inode) bool { return n == nil })
	merge(to, &to.names, l.names, func(n uint64) bool { return n == 0 })
	merge(to, &to.copies, l.copies, func(n uint64) bool { return n == 0 })
	for ino, by := range l.counts {
		if to.count(ino, by); to.counts[ino] == 0 {
			delete(to.counts, ino)
		}
	}
	never := func(uint64) bool { return false }
	merge(to, &to.alias, l.alias, never)
	merge(to, &to.packs, l.packs, func(p *PackInfo) bool { return p == nil })
	merge(to, &to.remaps, l.remaps, func(r *pack.Ref) bool { return r == nil })
	for stream, n := range l.floors {
		_ = to.SetFloor(stream, n)
	}
	for stream, txns := range l.txns {
		for n, seq := range txns {
			_ = to.PutTxn(TxnID{stream, n}, seq)
		}
	}
}

// merge copies from into dst. A whole state has nothing to hide, so there
// removed entries are deleted instead.
func merge[K comparable, V any](to *layer, dst *map[K]V, from map[K]V, removed func(V) bool) {
	for k, v := range from {
		if to.base == nil && removed(v) {
			delete(*dst, k)
		} else {
			set(dst, k, v)
		}
	}
}

// MemState is the reference State: everything in memory, nothing durable. It is
// safe for concurrent use. The zero value is not usable, see NewMemState.
type MemState struct {
	mu sync.RWMutex
	l  *layer
}

// NewMemState returns an empty state.
func NewMemState() *MemState { return &MemState{l: &layer{}} }

// View implements State.
func (m *MemState) View(ctx context.Context, fn func(View) error) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	m.mu.RLock()
	defer m.mu.RUnlock()
	return fn(m.l)
}

// Init implements State.
func (m *MemState) Init(ctx context.Context, logID ID) error {
	return m.update(ctx, func(tx Tx) error { return InitState(tx, logID) })
}

// Apply implements State.
func (m *MemState) Apply(ctx context.Context, s *Segment) error {
	return m.update(ctx, func(tx Tx) error { return ApplySegment(tx, s) })
}

func (m *MemState) update(ctx context.Context, fn func(Tx) error) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	tx := &layer{base: m.l}
	if err := fn(tx); err != nil {
		return err
	}
	tx.mergeInto(m.l)
	return nil
}

// Clone returns an independent copy, such as what a disk holds after a crash.
func (m *MemState) Clone() *MemState {
	m.mu.RLock()
	defer m.mu.RUnlock()
	c := *m.l
	c.inodes, c.names, c.counts = maps.Clone(c.inodes), maps.Clone(c.names), maps.Clone(c.counts)
	c.copies, c.alias, c.packs = maps.Clone(c.copies), maps.Clone(c.alias), maps.Clone(c.packs)
	c.remaps, c.floors, c.txns = maps.Clone(c.remaps), maps.Clone(c.floors), maps.Clone(c.txns)
	for stream, t := range c.txns {
		c.txns[stream] = maps.Clone(t)
	}
	return &MemState{l: &c}
}

// Digest returns a hash of everything the state holds. States that applied the
// same log have the same digest. It is slow and meant for tests.
func (m *MemState) Digest() [sha256.Size]byte {
	m.mu.RLock()
	defer m.mu.RUnlock()
	h := sha256.New()
	pos, _ := m.l.Position()
	fmt.Fprintf(h, "%+v\n", pos)
	for _, ino := range slices.Sorted(maps.Keys(m.l.inodes)) {
		n := *m.l.inodes[ino]
		content, err := AppendContent(nil, &n.Content)
		if err != nil {
			fmt.Fprintf(h, "bad content: %v\n", err)
		}
		n.Content = Content{}
		fmt.Fprintf(h, "%+v %x\n", n, content)
	}
	// The remaining maps are small or derived; fmt prints maps sorted by key,
	// but not through pointers.
	packs := map[pack.ID]PackInfo{}
	for id, p := range m.l.packs {
		packs[id] = *p
	}
	remaps := map[remapKey]pack.Ref{}
	for k, r := range m.l.remaps {
		remaps[k] = *r
	}
	fmt.Fprintln(h, m.l.names, m.l.counts, m.l.copies, m.l.alias, packs, remaps, m.l.floors)
	for _, stream := range slices.SortedFunc(maps.Keys(m.l.txns), func(a, b ID) int { return slices.Compare(a[:], b[:]) }) {
		if t := m.l.txns[stream]; len(t) > 0 {
			_ = binary.Write(h, binary.LittleEndian, stream)
			fmt.Fprintln(h, t)
		}
	}
	return [sha256.Size]byte(h.Sum(nil))
}
