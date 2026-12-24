package nsdb

import (
	"encoding/binary"
	"maps"
	"math"
	"slices"

	"github.com/tejaswankalluri/open-spacefs/internal/metalog"
	"github.com/tejaswankalluri/open-spacefs/internal/pack"
)

// tx implements metalog.Tx in one write transaction. Changes go to SQLite at
// once, so reads see them. Only what nearly every record asks for again is kept
// in memory: directories, packs and streams.
type tx struct {
	view
	dirs    map[uint64]*metalog.Inode
	packs   map[pack.ID]*packRow
	streams map[metalog.ID]*stream
	// last is the inode that was read last, as a change follows its read.
	last struct {
		ino uint64
		row *row // nil if there is none
		n   *metalog.Inode
	}
	touched map[uint64]struct{} // folders with changed entries
	chunks  map[int64][]byte    // rows for the dedup index
}

func newTx(c *conn) *tx {
	return &tx{
		view: view{conn: c}, dirs: map[uint64]*metalog.Inode{}, packs: map[pack.ID]*packRow{},
		streams: map[metalog.ID]*stream{}, touched: map[uint64]struct{}{}, chunks: map[int64][]byte{},
	}
}

// stored returns the row of ino as it is now, or nil.
func (t *tx) stored(ino uint64) (*row, error) {
	if t.last.ino == ino {
		return t.last.row, nil
	}
	r, err := t.entry(ino)
	if err != nil {
		return nil, err
	}
	t.last.ino, t.last.row, t.last.n = ino, r, nil
	return r, nil
}

func (t *tx) Inode(ino uint64) (*metalog.Inode, error) {
	if n := t.dirs[ino]; n != nil {
		return n, nil
	}
	r, err := t.stored(ino)
	if err != nil || r == nil {
		return nil, err
	}
	if t.last.n == nil {
		n, err := t.inode(r)
		if err != nil {
			return nil, err
		}
		t.last.n = n
		if n.Type == metalog.TypeDir {
			t.dirs[ino] = n
		}
	}
	return t.last.n, nil
}

func (t *tx) SetPosition(p metalog.Position) error {
	v := make([]byte, 0, 48)
	v = append(v, p.LogID[:]...)
	v = binary.LittleEndian.AppendUint64(v, p.Seq)
	v = append(v, p.Nonce[:]...)
	return t.exec(sMetaPut, int64(metaPosition), seal(v, newSum(tagMeta).num(metaPosition).of(v)))
}

func (t *tx) PutInode(n *metalog.Inode) error {
	old, err := t.stored(n.Ino)
	if err != nil {
		return err
	}
	var was *metalog.Inode
	if old != nil {
		was = t.last.n
	}
	r := rowOf(n)
	if old != nil && old.Type == n.Type && old.Ver == n.Ver && n.Type != metalog.TypeSymlink {
		r.data, r.ext, r.Size = old.data, old.ext, old.Size
	} else if err := t.putContent(&r, old, n, was); err != nil {
		return err
	}

	name := []byte(n.Name)
	if old != nil && old.Parent == n.Parent && old.Name == n.Name {
		err = t.exec(sEntrySet, r.encode(), int64(n.Parent), name)
	} else {
		if old != nil {
			if err := t.exec(sEntryDel, int64(old.Parent), []byte(old.Name)); err != nil {
				return err
			}
			t.touched[old.Parent] = struct{}{}
		}
		err = t.exec(sEntryAdd, int64(n.Parent), name, int64(n.Ino), r.encode())
	}
	if err != nil {
		return err
	}
	t.touched[n.Parent] = struct{}{}

	if old != nil && old.origin != 0 && (old.origin != n.Origin || old.Ver != n.Ver) {
		if err := t.exec(sCopyDel, int64(old.origin), int64(old.Ver)); err != nil {
			return err
		}
	}
	if n.Origin != 0 && (old == nil || old.origin != n.Origin || old.Ver != n.Ver) {
		sum := newSum(tagCopy).num(n.Origin).num(n.Ver).num(n.Ino).of()
		if err := t.exec(sCopyPut, int64(n.Origin), int64(n.Ver), int64(n.Ino), int64(sum)); err != nil {
			return err
		}
	}
	if old == nil && n.Type == metalog.TypeDir {
		t.touched[n.Ino] = struct{}{} // makes its row in dirs
	}
	c := *n
	t.last.ino, t.last.row, t.last.n = n.Ino, &r, &c
	if n.Type == metalog.TypeDir {
		t.dirs[n.Ino] = &c
	}
	return nil
}

// putContent stores the content or target of n, in r if it is short. was is the
// stored inode if it is at hand.
func (t *tx) putContent(r, old *row, n, was *metalog.Inode) error {
	switch n.Type {
	case metalog.TypeFile:
		data, err := metalog.AppendContent(nil, &n.Content)
		if err != nil {
			return err
		}
		r.data = data
		if err := t.indexContent(&n.Content, was); err != nil {
			return err
		}
	case metalog.TypeSymlink:
		r.data = []byte(n.Target)
	}
	if len(r.data) > maxInline {
		r.ext = true
		v := seal(r.data, contentSum(n.Ino, n.Ver, r.data))
		r.data = nil
		return t.exec(sContentPut, int64(n.Ino), v)
	}
	if old != nil && old.ext {
		return t.exec(sContentDel, int64(n.Ino))
	}
	return nil
}

// indexContent adds the chunks of a new content to the dedup index, but for
// those that were in the old one, which is most of them if a long file changes.
func (t *tx) indexContent(c *metalog.Content, was *metalog.Inode) error {
	var had map[pack.Hash]pack.ID
	if was != nil && len(was.Content.Chunks) > 1 {
		had = make(map[pack.Hash]pack.ID, len(was.Content.Chunks))
		for i := range was.Content.Chunks {
			had[was.Content.Chunks[i].Hash] = was.Content.Chunks[i].Pack
		}
	}
	for _, ch := range c.Chunks {
		ref, ok := ch.Ref()
		if !ok || had[ref.Hash] == ref.Pack {
			continue
		}
		if err := t.putChunk(ref); err != nil {
			return err
		}
	}
	return nil
}

func (t *tx) DeleteInode(ino uint64) error {
	old, err := t.stored(ino)
	if err != nil || old == nil {
		return err
	}
	if err := t.exec(sEntryDel, int64(old.Parent), []byte(old.Name)); err != nil {
		return err
	}
	if old.ext {
		if err := t.exec(sContentDel, int64(ino)); err != nil {
			return err
		}
	}
	if old.origin != 0 {
		if err := t.exec(sCopyDel, int64(old.origin), int64(old.Ver)); err != nil {
			return err
		}
	}
	t.touched[old.Parent] = struct{}{}
	if old.Type == metalog.TypeDir {
		t.touched[ino] = struct{}{}
		delete(t.dirs, ino)
	}
	t.last.ino, t.last.row, t.last.n = ino, nil, nil
	return nil
}

// flush writes what the transaction has collected. It must be called last.
func (t *tx) flush() error {
	if err := t.flushChunks(); err != nil {
		return err
	}
	pos, err := t.Position()
	if err != nil {
		return err
	}
	for _, ino := range slices.Sorted(maps.Keys(t.touched)) {
		if ino == 0 { // the parent of the top folder
			continue
		}
		state, _, err := t.dir(ino)
		if err != nil {
			return err
		}
		exists := t.dirs[ino] != nil
		if !exists {
			r, err := t.stored(ino)
			if err != nil {
				return err
			}
			exists = r != nil
		}
		switch {
		case !exists:
			state = dirRemoved
		case state == dirRemoved: // it is new, and all that is in it is known
			state = dirLoaded
		}
		sum := newSum(tagDir).num(ino).num(state).num(pos.Seq).of()
		if err := t.exec(sDirPut, int64(ino), int64(state), int64(pos.Seq), int64(sum)); err != nil {
			return err
		}
	}
	return nil
}

func (t *tx) PutAlias(ino, to uint64) error {
	return t.exec(sAliasPut, int64(ino), int64(to), int64(newSum(tagAlias).num(ino).num(to).of()))
}

func (t *tx) pack(id pack.ID) (*packRow, error) {
	if p := t.packs[id]; p != nil {
		return p, nil
	}
	p, err := t.packRow(id)
	if err == nil && p != nil {
		t.packs[id] = p
	}
	return p, err
}

func (t *tx) Pack(id pack.ID) (*metalog.PackInfo, error) {
	p, err := t.pack(id)
	if err != nil || p == nil {
		return nil, err
	}
	return &p.PackInfo, nil
}

func (t *tx) PutPack(info *metalog.PackInfo) error {
	old, err := t.pack(info.ID)
	if err != nil {
		return err
	}
	p := &packRow{PackInfo: *info}
	if old != nil {
		p.n = old.n
	} else {
		// The checksum has the number, which exists only after the insert.
		r, err := t.row(sPackAdd, 1, info.ID[:], []byte{0})
		if err != nil {
			return err
		}
		if p.n, err = num(r[0]); err != nil {
			return err
		}
	}
	if err := t.exec(sPackSet, p.encode(), int64(p.n)); err != nil {
		return err
	}
	t.packs[info.ID] = p
	return nil
}

func (t *tx) PutRemap(from pack.ID, to pack.Ref) error {
	v := appendPlace(append(make([]byte, 0, 48), to.Pack[:]...), to)
	if err := t.exec(sRemapPut, from[:], to.Hash[:], seal(v, remapSum(from, to.Hash, v))); err != nil {
		return err
	}
	return t.putChunk(to)
}

// openStream returns the row of a stream and adds it if it is new.
func (t *tx) openStream(id metalog.ID) (*stream, error) {
	s, err := t.stream(id)
	if err != nil || s != nil {
		return s, err
	}
	r, err := t.row(sStreamAdd, 1, id[:], int64(0), int64(streamSum(id).num(0).of()))
	if err != nil {
		return nil, err
	}
	n, err := num(r[0])
	s = &stream{n: n}
	t.streams[id] = s
	return s, err
}

func (t *tx) stream(id metalog.ID) (*stream, error) {
	if s := t.streams[id]; s != nil {
		return s, nil
	}
	s, err := t.view.stream(id)
	if err == nil && s != nil {
		t.streams[id] = s
	}
	return s, err
}

func (t *tx) Floor(id metalog.ID) (uint64, error) {
	s, err := t.stream(id)
	if err != nil || s == nil {
		return 0, err
	}
	return s.floor, nil
}

func (t *tx) TxnSeq(id metalog.TxnID) (uint64, error) {
	s, err := t.stream(id.Stream)
	if err != nil || s == nil {
		return 0, err
	}
	if s.last == nil {
		last := int64(math.MinInt64)
		r, err := t.row(sTxnLast, 1, int64(s.n))
		if err != nil {
			return 0, err
		}
		if r != nil {
			n, err := num(r[0])
			if err != nil {
				return 0, err
			}
			last = int64(n)
		}
		s.last = &last
	}
	if int64(id.N) > *s.last {
		return 0, nil
	}
	return t.txnSeq(s, id)
}

func (t *tx) PutTxn(id metalog.TxnID, seq uint64) error {
	s, err := t.openStream(id.Stream)
	if err != nil {
		return err
	}
	if s.last != nil {
		*s.last = max(*s.last, int64(id.N))
	}
	return t.exec(sTxnPut, int64(s.n), int64(id.N), int64(seq), int64(txnSum(id).num(seq).of()))
}

func (t *tx) SetFloor(id metalog.ID, n uint64) error {
	s, err := t.openStream(id)
	if err != nil {
		return err
	}
	s.floor = n
	if err := t.exec(sStreamSet, int64(n), int64(streamSum(id).num(n).of()), int64(s.n)); err != nil {
		return err
	}
	stmt, args := trimTxns(s, n)
	return t.exec(stmt, args...)
}
