package nsdb

import (
	"database/sql/driver"
	"encoding/binary"
	"fmt"
	"hash/crc32"

	"github.com/tejaswankalluri/open-spacefs/internal/metalog"
	"github.com/tejaswankalluri/open-spacefs/internal/pack"
)

// maxInline is the longest encoded content, or symlink target, kept in the row
// of its entry. Rows have to stay well below the 1000 bytes from which SQLite
// moves a part to another page.
const maxInline = 256

func damaged(format string, args ...any) error {
	return fmt.Errorf("%w: %s", ErrDamaged, fmt.Sprintf(format, args...))
}

// Tags keep a row of one table from passing for a row of another.
const (
	tagMeta byte = iota + 1
	tagEntry
	tagContent
	tagCopy
	tagAlias
	tagDir
	tagPack
	tagRemap
	tagStream
	tagTxn
	tagChunk
	tagPatch
)

var castagnoli = crc32.MakeTable(crc32.Castagnoli)

// summer computes the checksum of a row over its table, key and value. Every
// part has a fixed length or comes last or after its length.
type summer struct {
	b [64]byte
	n int
}

func newSum(tag byte) summer {
	var s summer
	s.b[0], s.n = tag, 1
	return s
}

func (s summer) num(v uint64) summer {
	binary.LittleEndian.PutUint64(s.b[s.n:], v)
	s.n += 8
	return s
}

func (s summer) id(id [16]byte) summer {
	s.n += copy(s.b[s.n:], id[:])
	return s
}

func (s summer) of(parts ...[]byte) uint32 {
	c := crc32.Checksum(s.b[:s.n], castagnoli)
	for _, p := range parts {
		c = crc32.Update(c, castagnoli, p)
	}
	return c
}

func seal(v []byte, sum uint32) []byte { return binary.LittleEndian.AppendUint32(v, sum) }

// unseal splits a value from its checksum.
func unseal(v driver.Value) (body []byte, sum uint32, err error) {
	b, ok := v.([]byte)
	if !ok || len(b) < 4 {
		return nil, 0, damaged("a value is %T of %d bytes", v, len(b))
	}
	n := len(b) - 4
	return b[:n:n], binary.LittleEndian.Uint32(b[n:]), nil
}

// num returns an integer column. SQLite columns can hold any type.
func num(v driver.Value) (uint64, error) {
	n, ok := v.(int64)
	if !ok {
		return 0, damaged("a number is stored as %T", v)
	}
	return uint64(n), nil
}

// nums returns the integer columns of a row whose last one is the checksum of
// the others after the key.
func nums(s summer, row []driver.Value) ([3]uint64, error) {
	var out [3]uint64
	for i, v := range row {
		n, err := num(v)
		if err != nil {
			return out, err
		}
		if i < len(row)-1 {
			out[i], s = n, s.num(n)
		} else if n != uint64(s.of()) {
			return out, damaged("checksum of a row in table %d", s.b[0])
		}
	}
	return out, nil
}

// reader takes a value apart.
type reader struct {
	b   []byte
	bad bool
}

func (r *reader) take(n int) []byte {
	if r.bad || len(r.b) < n {
		r.bad = true
		return make([]byte, n)
	}
	b := r.b[:n]
	r.b = r.b[n:]
	return b
}

func (r *reader) byte() byte    { return r.take(1)[0] }
func (r *reader) fixed() uint64 { return binary.LittleEndian.Uint64(r.take(8)) }
func (r *reader) uvarint() uint64 {
	v, n := binary.Uvarint(r.b)
	if r.bad || n <= 0 {
		r.bad = true
		return 0
	}
	r.b = r.b[n:]
	return v
}

// row is an entry as it is stored. Either data or ext says what its content is.
// If Type is 0, only the name is known: the inode moved here, or was changed here,
// and is not loaded. patches has what happened to it.
type row struct {
	Entry
	origin uint64
	ext    bool   // the content is in contents
	data   []byte // encoded content of a file, or target of a symlink
}

func (r *row) known() bool { return r.Type != 0 }

func (r *row) place() metalog.Place { return metalog.Place{Parent: r.Parent, Name: r.Name} }

const (
	flagExt    = 1 << 7
	flagOrigin = 1 << 6
	typeMask   = 0x0f
)

func entrySum(parent uint64, name []byte, ino uint64, v []byte) uint32 {
	return newSum(tagEntry).num(parent).num(ino).num(uint64(len(name))).of(name, v)
}

func (r *row) encode() []byte {
	v := make([]byte, 0, 48+len(r.data))
	head := byte(r.Type)
	if r.ext {
		head |= flagExt
	}
	if r.origin != 0 {
		head |= flagOrigin
	}
	v = append(v, head)
	v = binary.LittleEndian.AppendUint64(v, uint64(r.Mtime))
	v = binary.AppendUvarint(v, uint64(r.Mode))
	if r.Type != metalog.TypeDir {
		v = binary.AppendUvarint(v, uint64(r.Size))
	}
	if r.Type == metalog.TypeFile {
		v = binary.LittleEndian.AppendUint64(v, r.Ver)
	}
	if r.origin != 0 {
		v = binary.LittleEndian.AppendUint64(v, r.origin)
	}
	if !r.ext {
		v = append(v, r.data...)
	}
	return seal(v, entrySum(r.Parent, []byte(r.Name), r.Ino, v))
}

func decodeRow(parent uint64, name []byte, ino uint64, v driver.Value) (row, error) {
	body, sum, err := unseal(v)
	if err != nil {
		return row{}, err
	}
	if sum != entrySum(parent, name, ino, body) {
		return row{}, damaged("checksum of entry %q in %d", name, parent)
	}
	d := reader{b: body}
	head := d.byte()
	r := row{Entry: Entry{Ino: ino, Parent: parent, Name: string(name), Type: metalog.FileType(head & typeMask)}, ext: head&flagExt != 0}
	r.Mtime = int64(d.fixed())
	r.Mode = uint32(d.uvarint())
	if r.Type != metalog.TypeDir {
		r.Size = int64(d.uvarint())
	}
	if r.Type == metalog.TypeFile {
		r.Ver = d.fixed()
	}
	if head&flagOrigin != 0 {
		r.origin = d.fixed()
	}
	if r.data = d.b; d.bad {
		return row{}, damaged("entry %q in %d is too short", name, parent)
	}
	return r, nil
}

// rowOf returns the row for n without its content.
func rowOf(n *metalog.Inode) row {
	r := row{origin: n.Origin, Entry: Entry{
		Ino: n.Ino, Parent: n.Parent, Name: n.Name, Type: n.Type, Mode: n.Mode, Mtime: n.Mtime, Ver: n.Ver, Size: n.Content.Size,
	}}
	if n.Type == metalog.TypeSymlink {
		r.Size = int64(len(n.Target))
	}
	return r
}

// contentSum includes the version, so that a content cannot pass for that of
// another version of the file.
func contentSum(ino, ver uint64, v []byte) uint32 {
	return newSum(tagContent).num(ino).num(ver).of(v)
}

func packSum(n uint64, id pack.ID, v []byte) uint32 { return newSum(tagPack).num(n).id(id).of(v) }

// packRow is a row of packs. n stands for the pack in other tables.
type packRow struct {
	n uint64
	metalog.PackInfo
}

func (p *packRow) encode() []byte {
	v := binary.AppendUvarint([]byte{byte(p.State), byte(p.Kind)}, uint64(p.Size))
	return seal(v, packSum(p.n, p.ID, v))
}

func decodePack(n uint64, id pack.ID, v driver.Value) (*packRow, error) {
	body, sum, err := unseal(v)
	if err != nil {
		return nil, err
	}
	if sum != packSum(n, id, body) {
		return nil, damaged("checksum of pack %s", id)
	}
	d := reader{b: body}
	p := &packRow{n: n, PackInfo: metalog.PackInfo{ID: id, State: metalog.PackState(d.byte()), Kind: pack.Kind(d.byte()), Size: int64(d.uvarint())}}
	if d.bad || len(d.b) > 0 {
		return nil, damaged("pack %s", id)
	}
	return p, nil
}

// A place is where a chunk is, without its hash and its pack:
// codec | cipher | uvarint offset, stored length, length.
func appendPlace(b []byte, ref pack.Ref) []byte {
	b = append(b, byte(ref.Codec), byte(ref.Cipher))
	b = binary.AppendUvarint(b, uint64(ref.Off))
	b = binary.AppendUvarint(b, uint64(ref.StoredLen))
	return binary.AppendUvarint(b, uint64(ref.Len))
}

// place reads the rest of a value.
func (r *reader) place(h pack.Hash) pack.Ref {
	ref := pack.Ref{Hash: h, Codec: pack.Codec(r.byte()), Cipher: pack.Cipher(r.byte())}
	ref.Off, ref.StoredLen, ref.Len = int64(r.uvarint()), int64(r.uvarint()), int64(r.uvarint())
	r.bad = r.bad || len(r.b) > 0
	return ref
}

// Remaps have full pack ids, because they may be asked for after the pack is
// forgotten.
func remapSum(from pack.ID, h pack.Hash, v []byte) uint32 {
	return newSum(tagRemap).id(from).of(h[:], v)
}

// chunkSum includes the id of the pack though the row only has its number, so
// that the row cannot come to mean another pack.
func chunkSum(ref pack.Ref, v []byte) uint32 {
	return newSum(tagChunk).id(ref.Pack).of(ref.Hash[:keyBytes], v)
}

// keyBytes of a hash are the key in chunks, less one bit, and the rest is in the
// value: an integer key makes the index faster and a third smaller than the
// whole hash. If two chunks agree in the key, the later one wins.
const keyBytes = 8

func chunkKey(h pack.Hash) int64 { return int64(binary.BigEndian.Uint64(h[:]) >> 1) }

func encodeChunk(n uint64, ref pack.Ref) []byte {
	v := make([]byte, 0, 60)
	v = append(v, ref.Hash[keyBytes-1:]...) // with the bit the key lacks
	v = binary.AppendUvarint(v, n)
	v = appendPlace(v, ref)
	return seal(v, chunkSum(ref, v))
}

// chunkRow is a row of chunks. Only valid makes a location out of it.
type chunkRow struct {
	hash pack.Hash
	n    uint64 // of the pack
	ref  pack.Ref
	body []byte
	sum  uint32
}

func decodeChunk(key int64, v driver.Value) (*chunkRow, error) {
	body, sum, err := unseal(v)
	if err != nil {
		return nil, err
	}
	c := &chunkRow{body: body, sum: sum}
	d := reader{b: body}
	binary.BigEndian.PutUint64(c.hash[:], uint64(key)<<1)
	copy(c.hash[keyBytes-1:], d.take(len(c.hash)-keyBytes+1))
	c.n = d.uvarint()
	if c.ref = d.place(c.hash); d.bad {
		return nil, damaged("chunk %s", c.hash)
	}
	return c, nil
}

// valid checks the row against the id that packs has for its number.
func (c *chunkRow) valid(id pack.ID) (pack.Ref, error) {
	ref := c.ref
	ref.Pack = id
	if c.sum != chunkSum(ref, c.body) {
		return pack.Ref{}, damaged("checksum of chunk %s", c.hash)
	}
	return ref, nil
}
