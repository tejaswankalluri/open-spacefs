package nsdb

import (
	"database/sql/driver"
	"math"

	"github.com/tejaswankalluri/open-spacefs/internal/metalog"
	"github.com/tejaswankalluri/open-spacefs/internal/pack"
)

// view implements metalog.View in one transaction of a connection.
type view struct {
	*conn
	// partial says whether some folder is not loaded, once that was asked.
	partial *bool
}

func (v *view) isPartial() (bool, error) {
	if v.partial == nil {
		r, err := v.row(sUnloaded, 1)
		if err != nil {
			return false, err
		}
		p := r != nil
		v.partial = &p
	}
	return *v.partial, nil
}

// unknown is called when something was not found, and returns an error if it may
// exist in a folder that is not loaded. dir is that folder, or 0 for any.
func (v *view) unknown(dir uint64) error {
	partial, err := v.isPartial()
	if err != nil || !partial {
		return err
	}
	if dir != 0 {
		if state, _, err := v.dir(dir); err != nil || state != dirUnloaded {
			return err
		}
	}
	return &NotLoadedError{Dir: dir}
}

// dir returns the row of dirs, or dirRemoved if there is none.
func (v *view) dir(ino uint64) (state, changed uint64, err error) {
	r, err := v.row(sDir, 3, int64(ino))
	if err != nil || r == nil {
		return dirRemoved, 0, err
	}
	n, err := nums(newSum(tagDir).num(ino), r)
	return n[0], n[1], err
}

func (v *view) Position() (metalog.Position, error) {
	var p metalog.Position
	r, err := v.row(sMetaGet, 1, int64(metaPosition))
	if err != nil || r == nil {
		return p, err
	}
	body, sum, err := unseal(r[0])
	if err != nil {
		return p, err
	}
	d := reader{b: body}
	p.LogID, p.Seq, p.Nonce = metalog.ID(d.take(16)), d.fixed(), metalog.ID(d.take(16))
	if d.bad || len(d.b) > 0 || sum != newSum(tagMeta).num(metaPosition).of(body) {
		return metalog.Position{}, damaged("checksum of the position")
	}
	return p, nil
}

// entry returns the row of an inode, or nil.
func (v *view) entry(ino uint64) (*row, error) {
	r, err := v.row(sEntryByIno, 3, int64(ino))
	if err != nil {
		return nil, err
	}
	if r == nil {
		return nil, v.unknown(0)
	}
	parent, err := num(r[0])
	if err != nil {
		return nil, err
	}
	name, _ := r[1].([]byte)
	e, err := decodeRow(parent, name, ino, r[2])
	if err != nil {
		return nil, err
	}
	return &e, nil
}

// named returns the row under a name, or nil.
func (v *view) named(parent uint64, name string) (*row, error) {
	r, err := v.row(sEntry, 2, int64(parent), []byte(name))
	if err != nil {
		return nil, err
	}
	if r == nil {
		return nil, v.unknown(parent)
	}
	ino, err := num(r[0])
	if err != nil {
		return nil, err
	}
	e, err := decodeRow(parent, []byte(name), ino, r[1])
	if err != nil {
		return nil, err
	}
	return &e, nil
}

// inode completes a row with its content.
func (v *view) inode(r *row) (*metalog.Inode, error) {
	n := &metalog.Inode{
		Ino: r.Ino, Parent: r.Parent, Name: r.Name, Type: r.Type, Mode: r.Mode, Mtime: r.Mtime, Ver: r.Ver, Origin: r.origin,
	}
	data := r.data
	if r.ext {
		c, err := v.row(sContent, 1, int64(r.Ino))
		if err != nil {
			return nil, err
		}
		if c == nil {
			return nil, damaged("inode %d has no content", r.Ino)
		}
		var sum uint32
		if data, sum, err = unseal(c[0]); err != nil {
			return nil, err
		}
		if sum != contentSum(r.Ino, r.Ver, data) {
			return nil, damaged("checksum of the content of inode %d", r.Ino)
		}
	}
	switch r.Type {
	case metalog.TypeFile:
		c, err := metalog.DecodeContent(data)
		if err != nil {
			return nil, damaged("content of inode %d: %v", r.Ino, err)
		}
		n.Content = c
	case metalog.TypeSymlink:
		n.Target = string(data)
	}
	return n, nil
}

func (v *view) Inode(ino uint64) (*metalog.Inode, error) {
	r, err := v.entry(ino)
	if err != nil || r == nil {
		return nil, err
	}
	return v.inode(r)
}

func (v *view) Child(parent uint64, name string) (uint64, error) {
	r, err := v.named(parent, name)
	if err != nil || r == nil {
		return 0, err
	}
	return r.Ino, nil
}

func (v *view) ChildCount(ino uint64) (int64, error) {
	if err := v.unknown(ino); err != nil {
		return 0, err
	}
	r, err := v.row(sCount, 1, int64(ino))
	if err != nil {
		return 0, err
	}
	n, err := num(r[0])
	return int64(n), err
}

func (v *view) CopyOf(origin, ver uint64) (uint64, error) {
	r, err := v.row(sCopy, 2, int64(origin), int64(ver))
	if err != nil {
		return 0, err
	}
	if r == nil {
		return 0, v.unknown(0)
	}
	n, err := nums(newSum(tagCopy).num(origin).num(ver), r)
	return n[0], err
}

func (v *view) Alias(ino uint64) (uint64, error) {
	r, err := v.row(sAlias, 2, int64(ino))
	if err != nil || r == nil {
		return 0, err
	}
	n, err := nums(newSum(tagAlias).num(ino), r)
	return n[0], err
}

func (v *view) packRow(id pack.ID) (*packRow, error) {
	r, err := v.row(sPack, 2, id[:])
	if err != nil || r == nil {
		return nil, err
	}
	n, err := num(r[0])
	if err != nil {
		return nil, err
	}
	return decodePack(n, id, r[1])
}

// packByN returns the pack a row of chunks refers to, or nil. The index may
// outlive packs, and a missing entry is always allowed there.
func (v *view) packByN(n uint64) (*packRow, error) {
	r, err := v.row(sPackByN, 2, int64(n))
	if err != nil || r == nil {
		return nil, err
	}
	b, _ := r[0].([]byte)
	if len(b) != len(pack.ID{}) {
		return nil, damaged("pack number %d has an id of %d bytes", n, len(b))
	}
	return decodePack(n, pack.ID(b), r[1])
}

func (v *view) Pack(id pack.ID) (*metalog.PackInfo, error) {
	p, err := v.packRow(id)
	if err != nil || p == nil {
		return nil, err
	}
	return &p.PackInfo, nil
}

func (v *view) Remap(from pack.ID, h pack.Hash) (*pack.Ref, error) {
	r, err := v.row(sRemap, 1, from[:], h[:])
	if err != nil || r == nil {
		return nil, err
	}
	body, sum, err := unseal(r[0])
	if err != nil {
		return nil, err
	}
	d := reader{b: body}
	id := pack.ID(d.take(len(pack.ID{})))
	ref := d.place(h)
	if ref.Pack = id; d.bad || sum != remapSum(from, h, body) {
		return nil, damaged("checksum of the remap of chunk %s", h)
	}
	return &ref, nil
}

// stream is a row of streams. n stands for the stream in txns.
type stream struct {
	n, floor uint64
	// last is the highest number in txns as SQLite compares them, once tx has
	// asked for it. New transactions are above it, which saves a search each.
	last *int64
}

func streamSum(id metalog.ID) summer { return newSum(tagStream).id(id) }

func (v *view) stream(id metalog.ID) (*stream, error) {
	r, err := v.row(sStream, 3, id[:])
	if err != nil || r == nil {
		return nil, err
	}
	// n is not in the checksum, as it is not known before the insert. txns has
	// the id in its checksums instead.
	n, err := num(r[0])
	if err != nil {
		return nil, err
	}
	f, err := nums(streamSum(id), r[1:])
	return &stream{n: n, floor: f[0]}, err
}

func (v *view) Floor(id metalog.ID) (uint64, error) {
	s, err := v.stream(id)
	if err != nil || s == nil {
		return 0, err
	}
	return s.floor, nil
}

func (v *view) TxnSeq(id metalog.TxnID) (uint64, error) {
	s, err := v.stream(id.Stream)
	if err != nil || s == nil {
		return 0, err
	}
	return v.txnSeq(s, id)
}

func txnSum(id metalog.TxnID) summer { return newSum(tagTxn).id(id.Stream).num(id.N) }

func (v *view) txnSeq(s *stream, id metalog.TxnID) (uint64, error) {
	if id.N < s.floor {
		return 0, nil
	}
	r, err := v.row(sTxn, 2, int64(s.n), int64(id.N))
	if err != nil || r == nil {
		return 0, err
	}
	n, err := nums(txnSum(id), r)
	return n[0], err
}

// trimTxns is the statement that forgets the transactions of a stream below n.
func trimTxns(s *stream, n uint64) (stmtID, []driver.Value) {
	if n > math.MaxInt64 {
		return sTxnTrimHigh, []driver.Value{int64(s.n), int64(n)}
	}
	return sTxnTrim, []driver.Value{int64(s.n), int64(n)}
}
