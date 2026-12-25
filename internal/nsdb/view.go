package nsdb

import (
	"bytes"
	"cmp"
	"database/sql/driver"
	"encoding/binary"
	"encoding/json"
	"slices"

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
	// confirm makes sure of a miss, see neighbours.
	confirm bool
	// whole are the pages that checkPage has seen. In one transaction it is enough to
	// look once: nobody else changes them, and SQLite writes only whole ones. The
	// value is the type.
	whole map[uint64]byte
	// rest is called now and then by a Check that has time.
	rest func()
}

// sure calls fn with confirm set.
func (v *view) sure(fn func() error) error {
	defer func(old bool) { v.confirm = old }(v.confirm)
	v.confirm = true
	return fn()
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

// neighbours is called before the answer is that something does not exist. A
// writer publishes changes on the strength of that, which all others would
// refuse if it were wrong. A row with a damaged key is not found, but it is still
// in its old place, and that is where the search ended: just before or after the
// key. So look checks the rows there against their checksums.
//
// The row could also be one that SQLite does not see, because the page counts fewer
// cells than it has. Those are the last ones of a page, so the row before them is
// the last that is seen, in the same page: a leaf, or an inner page if a whole
// subtree is hidden. So the pages of both rows are checked, too. tree is the table
// or index that both statements read.
func (v *view) neighbours(tree string, before, after stmtID, cols int, look func(r []driver.Value) error, key ...driver.Value) error {
	if !v.confirm {
		return nil
	}
	var pages [2]uint64
	for i, id := range []stmtID{before, after} {
		r, err := v.row(id, cols+1, key...)
		if err != nil {
			return err
		}
		if r == nil {
			continue
		}
		at, err := num(r[0])
		if err != nil {
			return err
		}
		pages[i] = at/pageSize + 1
		if err := look(append([]driver.Value(nil), r[1:]...)); err != nil {
			return err
		}
	}
	if pages == [2]uint64{} { // it looks empty
		return v.checkRoot(tree)
	}
	for i, n := range pages {
		if n == 0 || i == 1 && n == pages[0] {
			continue
		}
		if err := v.checkPage(tree, n); err != nil {
			return err
		}
	}
	return nil
}

func (v *view) checkRoot(tree string) error {
	n, err := v.root(tree)
	if err != nil {
		return err
	}
	return v.checkPage(tree, n)
}

func (v *view) root(tree string) (page uint64, err error) {
	r, err := v.row(sRoot, 1, tree)
	if err != nil {
		return 0, err
	}
	if r == nil {
		return 0, damaged("%s is missing", tree)
	}
	return num(r[0])
}

func (v *view) checkPage(tree string, n uint64) error {
	if v.whole[n] != 0 {
		return nil
	}
	r, err := v.row(sPage, 1, int64(n))
	if err != nil {
		return err
	}
	if r == nil {
		return damaged("page %d is missing", n)
	}
	b, _ := r[0].([]byte)
	return v.isWhole(tree, n, b)
}

func (v *view) isWhole(tree string, n uint64, b []byte) error {
	if !wholePage(b) {
		return damaged("page %d of %s does not add up", n, tree)
	}
	if v.whole == nil {
		v.whole = map[uint64]byte{}
	}
	v.whole[n] = b[0]
	return nil
}

// checkRange checks all pages of entries with rows of a folder from one name to
// another, and the inner ones above them. It goes down the tree by itself, and reads
// the pages of a level at once: to ask for the page of each row, or for one page
// after the other, would add much to the cost of a listing.
func (v *view) checkRange(dir uint64, from, to []byte) error {
	if v.entries == 0 {
		var err error
		if v.entries, err = v.root("entries"); err != nil {
			return err
		}
	}
	level := []uint64{v.entries}
	for range maxDepth {
		if level = slices.DeleteFunc(level, func(n uint64) bool { return v.whole[n] == pageIndexLeaf }); len(level) == 0 {
			return nil
		}
		list, err := json.Marshal(level)
		if err != nil {
			return err
		}
		var below []uint64
		found := 0
		if err := v.each(sPages, 2, func(r []driver.Value) error {
			n, err := num(r[0])
			if err != nil {
				return err
			}
			b, _ := r[1].([]byte)
			if err := v.isWhole("entries", n, b); err != nil {
				return err
			}
			found++
			if b[0] == pageIndexInner {
				below, err = pagesBelow(below, b, dir, from, to)
			}
			return err
		}, string(list)); err != nil {
			return err
		}
		if found != len(level) {
			return damaged("%d pages of entries are missing", len(level)-found)
		}
		level = below
	}
	return damaged("entries has too many levels")
}

// pagesBelow adds the pages below an inner page of entries that may have such rows.
func pagesBelow(pages []uint64, b []byte, dir uint64, from, to []byte) ([]uint64, error) {
	for i := range int(binary.BigEndian.Uint16(b[3:])) {
		at := int(binary.BigEndian.Uint16(b[12+2*i:]))
		parent, name, ok := entryKey(b, at+4)
		if !ok {
			return nil, damaged("a key in an inner page of entries")
		}
		if compareKeys(parent, name, dir, from) <= 0 {
			continue
		}
		pages = append(pages, uint64(binary.BigEndian.Uint32(b[at:])))
		if compareKeys(parent, name, dir, to) > 0 {
			return pages, nil
		}
	}
	return append(pages, uint64(binary.BigEndian.Uint32(b[8:]))), nil
}

// compareKeys compares as SQLite does, for which inodes have a sign.
func compareKeys(dir uint64, name []byte, dir2 uint64, name2 []byte) int {
	return cmp.Or(cmp.Compare(int64(dir), int64(dir2)), bytes.Compare(name, name2))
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

// dir returns the row of dirs, or dirNone. That must be right: while something is
// not loaded, dirs is all that knows of a removed inode.
func (v *view) dir(ino uint64) (state, changed uint64, err error) {
	r, err := v.row(sDir, 3, int64(ino))
	if err != nil {
		return dirNone, 0, err
	}
	if r == nil {
		return dirNone, 0, v.aroundDir(ino)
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

// aroundDir checks the neighbourhood of a row of dirs, which may be there or not.
func (v *view) aroundDir(ino uint64) error {
	return v.neighbours("dirs", sDirBefore, sDirAfter, 1, func(r []driver.Value) error {
		other, err := num(r[0])
		if err != nil {
			return err
		}
		r, err = v.row(sDir, 3, int64(other))
		if err != nil {
			return err
		}
		if r == nil {
			return damaged("directory %d is not found", other)
		}
		_, _, err = dirRow(other, r)
		return err
	}, int64(ino))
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
	return v.noRow(ino)
}

// noRow makes sure that no entry has the inode, not even as one that is only known
// by name.
func (v *view) noRow(ino uint64) error {
	return v.neighbours("entries_ino", sInoBefore, sInoAfter, 3, func(r []driver.Value) error {
		// The table is read by its own key, because SQLite skips an entry of the
		// index that leads nowhere.
		other, err := num(r[0])
		if err != nil {
			return err
		}
		parent, err := num(r[1])
		if err != nil {
			return err
		}
		name, _ := r[2].([]byte)
		e, err := v.find(parent, append([]byte{}, name...)) // not nil, which is NULL
		if err != nil {
			return err
		}
		if e == nil || e.Ino != other || other == ino {
			return damaged("inode %d is in the index only", other)
		}
		return nil
	}, int64(ino))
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
	return nil, v.noEntry(parent, name)
}

// unloaded reports whether a folder may have entries that are not known.
func (v *view) unloaded(dir uint64) (bool, error) {
	if dir == 0 {
		return false, nil
	}
	if !v.confirm { // or else ask the folder itself, whatever the database says
		if partial, err := v.isPartial(); err != nil || !partial {
			return false, err
		}
	}
	state, _, err := v.dir(dir)
	if err != nil || state != dirNone {
		return state == dirUnloaded, err
	}
	// It is a file, or not known, or was made in this transaction.
	r, err := v.entry(dir)
	if err != nil {
		return false, err
	}
	if v.confirm && r != nil && r.Type == metalog.TypeDir {
		return false, damaged("directory %d has no row", dir)
	}
	if r != nil && r.known() {
		return false, nil
	}
	return v.isPartial()
}

// noEntry makes sure that the entry does not exist, or with the name "" that
// there is none in the folder.
func (v *view) noEntry(dir uint64, name string) error {
	return v.neighbours("entries", sEntryBefore, sEntryAfter, 4, func(r []driver.Value) error {
		_, err := scanRow(r)
		return err
	}, int64(dir), []byte(name))
}

// list calls fn for the entries of a folder after a name, in order, and makes sure
// that none is hidden: the pages of all of them are checked, and those of the rows
// around them, see neighbours.
func (v *view) list(dir uint64, after string, limit int64, fn func(r *row) error) error {
	look := func(r []driver.Value, err error) error {
		if err != nil || r == nil {
			return err
		}
		at, err := num(r[0])
		if err != nil {
			return err
		}
		if _, err := scanRow(r[1:]); err != nil {
			return err
		}
		return v.checkPage("entries", at/pageSize+1)
	}
	if err := look(v.row(sEntryUpTo, 5, int64(dir), []byte(after))); err != nil {
		return err
	}
	last, n := []byte(after), int64(0)
	var r row // here, so that not each one is allocated
	if err := v.each(sList, 3, func(c []driver.Value) error {
		name, _ := c[0].([]byte)
		ino, err := num(c[1])
		if err != nil {
			return err
		}
		r, err = decodeRow(dir, name, ino, c[2])
		if err != nil {
			return err
		}
		last, n = name, n+1
		return fn(&r)
	}, int64(dir), []byte(after), limit); err != nil {
		return err
	}
	if n < limit {
		if err := look(v.row(sEntryAfter, 5, int64(dir), last)); err != nil {
			return err
		}
	}
	return v.checkRange(dir, []byte(after), last)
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
	if err == nil && n == 0 {
		err = v.noEntry(ino, "")
	}
	return int64(n), err
}

func (v *view) copyOf(origin, ver uint64) (uint64, error) {
	r, err := v.row(sCopy, 2, int64(origin), int64(ver))
	if err != nil || r == nil {
		return 0, err
	}
	n, err := nums(newSum(tagCopy).num(origin).num(ver), r)
	return n[0], err
}

func (v *view) CopyOf(origin, ver uint64) (uint64, error) {
	ino, err := v.copyOf(origin, ver)
	if err != nil || ino != 0 {
		return ino, err
	}
	return 0, v.neighbours("copies", sCopyBefore, sCopyAfter, 2, v.checkCopy, int64(origin), int64(ver))
}

// checkCopy, and the others like it, check the row whose key r is.
func (v *view) checkCopy(r []driver.Value) error {
	origin, err := num(r[0])
	if err != nil {
		return err
	}
	ver, err := num(r[1])
	if err != nil {
		return err
	}
	if ino, err := v.copyOf(origin, ver); err != nil || ino != 0 {
		return err
	}
	return damaged("copy of %d has no inode", origin)
}

// noCopy makes sure that an inode is no conflict copy.
func (v *view) noCopy(ino uint64) error {
	return v.neighbours("copies_ino", sCopyInoBefore, sCopyInoAfter, 3, func(r []driver.Value) error {
		other, err := num(r[0])
		if err != nil {
			return err
		}
		origin, err := num(r[1])
		if err != nil {
			return err
		}
		ver, err := num(r[2])
		if err != nil {
			return err
		}
		got, err := v.copyOf(origin, ver)
		if err == nil && (got != other || got == ino) {
			err = damaged("inode %d is a copy in the index only", other)
		}
		return err
	}, int64(ino))
}

func (v *view) alias(ino uint64) (uint64, error) {
	r, err := v.row(sAlias, 2, int64(ino))
	if err != nil || r == nil {
		return 0, err
	}
	n, err := nums(newSum(tagAlias).num(ino), r)
	return n[0], err
}

func (v *view) Alias(ino uint64) (uint64, error) {
	to, err := v.alias(ino)
	if err != nil || to != 0 {
		return to, err
	}
	return 0, v.neighbours("aliases", sAliasBefore, sAliasAfter, 1, v.checkAlias, int64(ino))
}

func (v *view) checkAlias(r []driver.Value) error {
	ino, err := num(r[0])
	if err != nil {
		return err
	}
	if to, err := v.alias(ino); err != nil || to != 0 {
		return err
	}
	return damaged("alias of %d has no target", ino)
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
	if err != nil {
		return nil, err
	}
	if p == nil {
		return nil, v.neighbours("sqlite_autoindex_packs_1", sPackBefore, sPackAfter, 1, v.checkPack, id[:])
	}
	return &p.PackInfo, nil
}

func (v *view) checkPack(r []driver.Value) error {
	b, _ := r[0].([]byte)
	if len(b) != len(pack.ID{}) {
		return damaged("a pack has an id of %d bytes", len(b))
	}
	if p, err := v.packRow(pack.ID(b)); err != nil || p != nil {
		return err
	}
	return damaged("pack %s is in the index only", pack.ID(b))
}

func (v *view) Remap(from pack.ID, h pack.Hash) (*pack.Ref, error) {
	r, err := v.row(sRemap, 1, from[:], h[:])
	if err != nil {
		return nil, err
	}
	if r == nil {
		return nil, v.neighbours("remaps", sRemapBefore, sRemapAfter, 2, v.checkRemap, from[:], h[:])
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

func (v *view) checkRemap(r []driver.Value) error {
	from, _ := r[0].([]byte)
	h, _ := r[1].([]byte)
	if len(from) != len(pack.ID{}) || len(h) != len(pack.Hash{}) {
		return damaged("key of a remap")
	}
	var to *pack.Ref
	defer func(old bool) { v.confirm = old }(v.confirm)
	v.confirm = false // this one is there, or else it is damage
	to, err := v.Remap(pack.ID(from), pack.Hash(h))
	if err == nil && to == nil {
		err = damaged("a remap from pack %s is not found", pack.ID(from))
	}
	return err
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

// aStream returns a stream, or nil after making sure that there is none.
func (v *view) aStream(id metalog.ID) (*stream, error) {
	s, err := v.stream(id)
	if err != nil || s != nil {
		return s, err
	}
	return nil, v.neighbours("sqlite_autoindex_streams_1", sStreamBefore, sStreamAfter, 1, v.checkStream, id[:])
}

func (v *view) checkStream(r []driver.Value) error {
	b, _ := r[0].([]byte)
	if len(b) != len(metalog.ID{}) {
		return damaged("a stream has an id of %d bytes", len(b))
	}
	if s, err := v.stream(metalog.ID(b)); err != nil || s != nil {
		return err
	}
	return damaged("stream %s is in the index only", metalog.ID(b))
}

func (v *view) Floor(id metalog.ID) (uint64, error) {
	s, err := v.aStream(id)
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
	s, err := v.aStream(id.Stream)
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
	return 0, v.noTxn(s, n)
}

func (v *view) noTxn(s *stream, n uint64) error {
	return v.neighbours("txns", sTxnBefore, sTxnAfter, 5, func(r []driver.Value) error {
		_, err := decodeStreamRun(r)
		return err
	}, int64(s.n), order(n))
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
	s, err := v.aStream(id)
	if err != nil || s == nil {
		return false, err
	}
	from = max(from, s.floor)
	r, err := v.runAt(sTxnFrom, s, int64(s.n), order(from))
	if err != nil || r != nil {
		return r != nil, err
	}
	return false, v.noTxn(s, from)
}
