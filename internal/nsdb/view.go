package nsdb

import (
	"database/sql/driver"

	"github.com/tejaswankalluri/open-spacefs/internal/metalog"
	"github.com/tejaswankalluri/open-spacefs/internal/pack"
)

// view implements metalog.View in one transaction of a connection.
type view struct {
	*conn
	// partial says whether something is not loaded, once that was asked.
	partial *bool
	// quick is set if there is no transaction. A miss then says nothing.
	quick bool
	// rest is called now and then by a Check that has time.
	rest func()
}

func (v *view) isPartial() (bool, error) {
	if v.partial == nil {
		n, err := v.metaNumber(metaPartial)
		if err != nil {
			return false, err
		}
		if n > 1 {
			return false, damaged("value %d in meta", metaPartial)
		}
		p := n == 1
		v.partial = &p
	}
	return *v.partial, nil
}

// meta returns a value of meta without its checksum, or nil.
func (v *view) meta(k uint64) ([]byte, error) {
	r, err := v.row(sMetaGet, 1, int64(k))
	if err == nil && r == nil && alwaysThere(k) {
		err = damaged("value %d is not in meta", k)
	}
	if err != nil || r == nil {
		return nil, err
	}
	body, sum, err := unseal(r[0])
	if err == nil && sum != newSum(tagMeta).num(k).of(body) {
		err = damaged("checksum of value %d in meta", k)
	}
	return body, err
}

func (v *view) metaPosition(k uint64) (p metalog.Position, err error) {
	body, err := v.meta(k)
	if err != nil || body == nil {
		return p, err
	}
	d := reader{b: body}
	p.LogID, p.Seq, p.Nonce = metalog.ID(d.take(16)), d.fixed(), metalog.ID(d.take(16))
	if d.bad || len(d.b) > 0 {
		return metalog.Position{}, damaged("value %d in meta", k)
	}
	return p, nil
}

func (v *view) metaNumber(k uint64) (uint64, error) {
	body, err := v.meta(k)
	if err != nil || body == nil {
		return 0, err
	}
	d := reader{b: body}
	n := d.fixed()
	if d.bad || len(d.b) > 0 {
		return 0, damaged("value %d in meta", k)
	}
	return n, nil
}

func (v *view) Position() (metalog.Position, error) { return v.metaPosition(metaPosition) }

// dir returns the row of dirs, or dirNone.
func (v *view) dir(ino uint64) (state, changed uint64, err error) {
	r, err := v.row(sDir, 3, int64(ino))
	if err != nil {
		return dirNone, 0, err
	}
	if r == nil {
		return dirNone, 0, nil
	}
	return dirRow(ino, r)
}

func dirRow(ino uint64, r []driver.Value) (state, changed uint64, err error) {
	n, err := nums(newSum(tagDir).num(ino), r)
	if err == nil && n[0] > dirRemoved {
		err = damaged("directory %d has state %d", ino, n[0])
	}
	return n[0], n[1], err
}

// entry returns the row of an inode, which may be one that is only known by name,
// or nil.
func (v *view) entry(ino uint64) (*row, error) {
	r, err := v.row(sEntryByIno, 3, int64(ino))
	if err != nil || r == nil {
		return nil, err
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

// loaded returns the row of an inode, nil if there is none, or a
// *metalog.NotLoadedError.
func (v *view) loaded(ino uint64) (*row, error) {
	r, err := v.entry(ino)
	if err != nil {
		return nil, err
	}
	if r == nil {
		return nil, v.noInode(ino)
	}
	if !r.known() {
		return nil, &metalog.NotLoadedError{Ino: ino}
	}
	return r, nil
}

// noInode is called if there is no row for ino. It returns nil if that means that
// there is no such inode.
func (v *view) noInode(ino uint64) error {
	if v.quick || ino == 0 {
		return nil
	}
	if partial, err := v.isPartial(); err != nil {
		return err
	} else if partial {
		if state, _, err := v.dir(ino); err != nil || state == dirRemoved {
			return err
		}
		return &metalog.NotLoadedError{Ino: ino}
	}
	return nil
}

func (v *view) find(parent uint64, name []byte) (*row, error) {
	r, err := v.row(sEntry, 2, int64(parent), name)
	if err != nil || r == nil {
		return nil, err
	}
	ino, err := num(r[0])
	if err != nil {
		return nil, err
	}
	e, err := decodeRow(parent, name, ino, r[1])
	if err != nil {
		return nil, err
	}
	return &e, nil
}

// named returns the row under a name, which may be one that is only known by
// name. It is nil if there is none, and a *metalog.NotLoadedError if the folder is
// not loaded.
func (v *view) named(parent uint64, name string) (*row, error) {
	r, err := v.find(parent, []byte(name))
	if err != nil || r != nil || v.quick {
		return r, err
	}
	if missing, err := v.unloaded(parent); err != nil {
		return nil, err
	} else if missing {
		return nil, &metalog.NotLoadedError{Ino: parent, Entries: true, Name: name}
	}
	return nil, nil
}

// unloaded reports whether a folder may have entries that are not known.
func (v *view) unloaded(dir uint64) (bool, error) {
	if dir == 0 {
		return false, nil
	}
	if partial, err := v.isPartial(); err != nil || !partial {
		return false, err
	}
	state, _, err := v.dir(dir)
	if err != nil || state != dirNone {
		return state == dirUnloaded, err
	}
	// It is a file, or not known, or was made in this transaction.
	r, err := v.entry(dir)
	return r == nil || !r.known(), err
}

// list calls fn for the entries of a folder after a name, in order.
func (v *view) list(dir uint64, after string, limit int64, fn func(r *row) error) error {
	var r row // here, so that not each one is allocated
	return v.each(sList, 3, func(c []driver.Value) error {
		name, _ := c[0].([]byte)
		ino, err := num(c[1])
		if err != nil {
			return err
		}
		r, err = decodeRow(dir, name, ino, c[2])
		if err != nil {
			return err
		}
		return fn(&r)
	}, int64(dir), []byte(after), limit)
}

// data returns the encoded content or the target of r.
func (v *view) data(r *row) ([]byte, error) {
	if !r.ext {
		return r.data, nil
	}
	c, err := v.row(sContent, 1, int64(r.Ino))
	if err != nil {
		return nil, err
	}
	if c == nil {
		return nil, damaged("inode %d has no content", r.Ino)
	}
	data, sum, err := unseal(c[0])
	if err != nil {
		return nil, err
	}
	if sum != contentSum(r.Ino, r.Ver, data) {
		return nil, damaged("checksum of the content of inode %d", r.Ino)
	}
	return data, nil
}

func (v *view) content(r *row) (*metalog.Content, error) {
	data, err := v.data(r)
	if err != nil {
		return nil, err
	}
	c, err := metalog.DecodeContent(data)
	if err != nil {
		return nil, damaged("content of inode %d: %v", r.Ino, err)
	}
	return &c, nil
}

// inode returns the inode of r with only the size of its content.
func (v *view) inode(r *row) (*metalog.Inode, error) {
	n := &metalog.Inode{
		Ino: r.Ino, Parent: r.Parent, Name: r.Name, Type: r.Type, Mode: r.Mode, Mtime: r.Mtime, Ver: r.Ver, Origin: r.origin,
	}
	switch r.Type {
	case metalog.TypeFile:
		n.Content.Size = r.Size
	case metalog.TypeSymlink:
		target, err := v.data(r)
		if err != nil {
			return nil, err
		}
		n.Target = string(target)
	}
	return n, nil
}

func (v *view) Inode(ino uint64) (*metalog.Inode, error) {
	r, err := v.loaded(ino)
	if err != nil || r == nil {
		return nil, err
	}
	return v.inode(r)
}

func (v *view) Content(ino uint64) (*metalog.Content, error) {
	r, err := v.loaded(ino)
	if err != nil || r == nil || r.Type != metalog.TypeFile {
		return nil, err
	}
	return v.content(r)
}

func (v *view) Child(parent uint64, name string) (uint64, error) {
	r, err := v.named(parent, name)
	if err != nil || r == nil {
		return 0, err
	}
	return r.Ino, nil
}

func (v *view) ChildCount(ino uint64) (int64, error) {
	if missing, err := v.unloaded(ino); err != nil {
		return 0, err
	} else if missing {
		return 0, &metalog.NotLoadedError{Ino: ino, Entries: true}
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
	if err != nil || r == nil {
		return 0, err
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
	id       metalog.ID
	n, floor uint64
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
	return &stream{id: id, n: n, floor: f[0]}, err
}

func (v *view) Floor(id metalog.ID) (uint64, error) {
	s, err := v.stream(id)
	if err != nil || s == nil {
		return 0, err
	}
	return s.floor, nil
}

// run is a row of txns: the transactions first to last of a stream are in segment
// seq. Those below the floor do not count any more.
type run struct{ first, last, seq uint64 }

// order maps numbers to the integers of SQLite, which are signed, in the same
// order.
func order(n uint64) int64 { return int64(n ^ 1<<63) }

func runSum(id metalog.ID, r run) uint32 {
	return newSum(tagTxn).id(id).num(r.last).num(r.first).num(r.seq).of()
}

// decodeRun takes last, first, seq and sum.
func decodeRun(id metalog.ID, v []driver.Value) (*run, error) {
	var n [4]uint64
	for i := range n {
		var err error
		if n[i], err = num(v[i]); err != nil {
			return nil, err
		}
	}
	r := run{last: n[0] ^ 1<<63, first: n[1] ^ 1<<63, seq: n[2]}
	if n[3] != uint64(runSum(id, r)) || r.first > r.last || r.seq == 0 {
		return nil, damaged("transactions %d to %d of stream %s", r.first, r.last, id)
	}
	return &r, nil
}

func (v *view) runAt(id stmtID, s *stream, args ...driver.Value) (*run, error) {
	r, err := v.row(id, 4, args...)
	if err != nil || r == nil {
		return nil, err
	}
	return decodeRun(s.id, r)
}

func (v *view) TxnSeq(id metalog.TxnID) (uint64, error) {
	s, err := v.stream(id.Stream)
	if err != nil || s == nil {
		return 0, err
	}
	return v.txnSeq(s, id.N)
}

func (v *view) txnSeq(s *stream, n uint64) (uint64, error) {
	if n < s.floor {
		return 0, nil
	}
	// This is also the row after n if there is none for it.
	r, err := v.runAt(sTxnFrom, s, int64(s.n), order(n))
	if err != nil {
		return 0, err
	}
	if r != nil && r.first <= n {
		return r.seq, nil
	}
	return 0, nil
}

// decodeStreamRun takes the id of the stream first.
func decodeStreamRun(r []driver.Value) (*run, error) {
	id, _ := r[0].([]byte)
	if len(id) != len(metalog.ID{}) {
		return nil, damaged("transactions without a stream")
	}
	return decodeRun(metalog.ID(id), r[1:])
}

func (v *view) HasTxn(id metalog.ID, from uint64) (bool, error) {
	s, err := v.stream(id)
	if err != nil || s == nil {
		return false, err
	}
	from = max(from, s.floor)
	r, err := v.runAt(sTxnFrom, s, int64(s.n), order(from))
	return r != nil, err
}
