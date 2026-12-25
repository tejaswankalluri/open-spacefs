package checkpoint

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"math/bits"

	"github.com/tejaswankalluri/open-spacefs/internal/metalog"
	"github.com/tejaswankalluri/open-spacefs/internal/pack"
)

var (
	// ErrCorrupt means that a page is damaged, or that the pages of a checkpoint
	// contradict each other. It never means that something does not exist.
	ErrCorrupt = errors.New("checkpoint: corrupt")
	// ErrUnsupported means that an intact page uses something this build does not
	// know. Upgrade; never repair or replace such a checkpoint.
	ErrUnsupported = errors.New("checkpoint: unsupported format")
)

// Format limits. They are part of version 1.
const (
	// MaxPage is the largest page, which is the largest chunk of a pack.
	MaxPage = pack.MaxChunkLen
	// MaxKey is the longest key of a row.
	MaxKey = 512
	// MaxKeys is how many bytes all keys of a page may have together, once those
	// that they share are written out. Without it a page of 4 MiB could take up
	// hundreds.
	MaxKeys = 4 << 20
	// partSize is how much of an encoded content one row of tContents holds.
	partSize = 1 << 20
	// maxShort is the longest encoded content that is kept in the entry itself.
	maxShort = 512
	// maxContent bounds an encoded content. It is what one segment can carry.
	maxContent = metalog.MaxBody

	pageMagic   = "OSFSPAGE"
	pageVersion = 1
	pageHeader  = 16
)

type pageKind uint8

const (
	kindTop  pageKind = 1
	kindMap  pageKind = 2
	kindLeaf pageKind = 3
)

// tableID names one of the sorted maps a checkpoint consists of. The numbers are
// on disk.
type tableID uint8

const (
	tEntries  tableID = 1
	tContents tableID = 2
	tInos     tableID = 3
	tAliases  tableID = 4
	tCopies   tableID = 5
	tPacks    tableID = 6
	tRemaps   tableID = 7
	tStreams  tableID = 8
	tTxns     tableID = 9
	tInline   tableID = 10
	lastTable         = tInline
)

// A table has two runs. What is in the second one hides the first.
const (
	runBase    = 0
	runChanges = 1
)

func corrupt(format string, args ...any) error {
	return fmt.Errorf("%w: "+format, append([]any{ErrCorrupt}, args...)...)
}

func unsupported(format string, args ...any) error {
	return fmt.Errorf("%w: "+format, append([]any{ErrUnsupported}, args...)...)
}

// row is a row of a table. An empty val says that the key is gone, which only
// the second run of a table can do: no value is ever empty.
type row struct {
	key string
	val []byte
}

func appendHeader(b []byte, kind pageKind, table tableID, run int) []byte {
	b = append(b, pageMagic...)
	b = binary.LittleEndian.AppendUint16(b, pageVersion)
	return append(b, byte(kind), byte(table), byte(run), 0, 0, 0)
}

// decoder reads a page. The first error sticks and everything after it is zero.
type decoder struct {
	b    []byte
	keys int // bytes in keys so far
	err  error
}

func (d *decoder) fail(format string, args ...any) {
	if d.err == nil {
		d.err = corrupt(format, args...)
	}
}

func (d *decoder) take(n uint64) []byte {
	if d.err == nil && n > uint64(len(d.b)) {
		d.fail("page ends early")
	}
	if d.err != nil {
		return nil
	}
	b := d.b[:n:n]
	d.b = d.b[n:]
	return b
}

func (d *decoder) byte() byte {
	if b := d.take(1); b != nil {
		return b[0]
	}
	return 0
}

func (d *decoder) u64() uint64 {
	if b := d.take(8); b != nil {
		return binary.LittleEndian.Uint64(b)
	}
	return 0
}

// uvarint accepts only the shortest form, so that a page has one encoding.
func (d *decoder) uvarint() uint64 {
	if d.err != nil {
		return 0
	}
	n, size := binary.Uvarint(d.b)
	if size <= 0 || size > 1 && d.b[size-1] == 0 {
		d.fail("bad number")
		return 0
	}
	d.b = d.b[size:]
	return n
}

// count reads how many things follow, each of at least size bytes.
func (d *decoder) count(what string, size int) int {
	n := d.uvarint()
	if d.err == nil && n > uint64(len(d.b)/size) {
		d.fail("%d %s in %d bytes", n, what, len(d.b))
	}
	if d.err != nil {
		return 0
	}
	return int(n)
}

func (d *decoder) id() (id [16]byte) {
	copy(id[:], d.take(16))
	return id
}

func (d *decoder) end() error {
	if d.err == nil && len(d.b) > 0 {
		d.fail("%d bytes too many", len(d.b))
	}
	return d.err
}

// openPage checks the header and returns a decoder for the body.
func openPage(b []byte, kind pageKind, table tableID, run int) (*decoder, error) {
	if len(b) < pageHeader || string(b[:8]) != pageMagic {
		return nil, corrupt("not a page")
	}
	if len(b) > MaxPage {
		return nil, unsupported("page of %d bytes", len(b))
	}
	if v := binary.LittleEndian.Uint16(b[8:]); v != pageVersion {
		return nil, unsupported("page version %d", v)
	}
	if b[13]|b[14]|b[15] != 0 {
		return nil, unsupported("reserved bits of a page")
	}
	if want := []byte{byte(kind), byte(table), byte(run)}; !bytes.Equal(b[10:13], want) {
		return nil, corrupt("page is of kind, table and run %v, not %v", b[10:13], want)
	}
	return &decoder{b: b[pageHeader:]}, nil
}

func sharedPrefix(a, b string) int {
	n := 0
	for n < len(a) && n < len(b) && a[n] == b[n] {
		n++
	}
	return n
}

func appendKey(b []byte, before, key string) []byte {
	n := sharedPrefix(before, key)
	b = binary.AppendUvarint(b, uint64(n))
	b = binary.AppendUvarint(b, uint64(len(key)-n))
	return append(b, key[n:]...)
}

// key reads a key that must sort after before, unless it is the first.
func (d *decoder) key(before string, first bool) string {
	shared, rest := d.uvarint(), d.uvarint()
	if d.err == nil && (shared > uint64(len(before)) || rest > MaxKey || shared+rest > MaxKey) {
		d.fail("key of %d+%d bytes", shared, rest)
	}
	tail := d.take(rest)
	if d.err != nil {
		return ""
	}
	if d.keys += int(shared + rest); d.keys > MaxKeys {
		d.fail("keys of more than %d bytes", MaxKeys)
		return ""
	}
	k := before[:shared] + string(tail)
	if !first && k <= before || k == "" {
		d.fail("keys are not in order")
	} else if sharedPrefix(before, k) != int(shared) {
		d.fail("key is not in its shortest form")
	}
	return k
}

// rowSize is about how many bytes a row takes in a leaf.
func rowSize(r row) int { return len(r.key) + len(r.val) + 4 }

func encodeLeaf(table tableID, run int, rows []row) []byte {
	size := pageHeader + 4
	for _, r := range rows {
		size += rowSize(r) + 4
	}
	b := appendHeader(make([]byte, 0, size), kindLeaf, table, run)
	b = binary.AppendUvarint(b, uint64(len(rows)))
	before := ""
	for _, r := range rows {
		b = appendKey(b, before, r.key)
		b = binary.AppendUvarint(b, uint64(len(r.val)))
		b = append(b, r.val...)
		before = r.key
	}
	return b
}

// decodeLeaf returns the rows of a leaf. Their values share its memory.
func decodeLeaf(b []byte, table tableID, run int) ([]row, error) {
	d, err := openPage(b, kindLeaf, table, run)
	if err != nil {
		return nil, err
	}
	n := d.count("rows", 3)
	if d.err == nil && n == 0 {
		d.fail("leaf without rows")
	}
	rows := make([]row, 0, n)
	before := ""
	for i := range n {
		r := row{key: d.key(before, i == 0)}
		r.val = d.take(d.uvarint())
		if d.err == nil && len(r.val) == 0 && run == runBase {
			d.fail("row without a value")
		}
		if d.err != nil {
			break
		}
		rows, before = append(rows, r), r.key
	}
	return rows, d.end()
}

func appendRef(b []byte, r pack.Ref) []byte {
	b = append(b, byte(r.Codec), byte(r.Cipher))
	b = binary.AppendUvarint(b, uint64(r.Off))
	b = binary.AppendUvarint(b, uint64(r.StoredLen))
	b = binary.AppendUvarint(b, uint64(r.Len))
	return append(b, r.Hash[:]...)
}

// refSize is the least that appendRef writes.
const refSize = 2 + 3 + 32

func (d *decoder) length() int64 {
	n := d.uvarint()
	if n > 1<<62 {
		d.fail("length %d", n)
		return 0
	}
	return int64(n)
}

func (d *decoder) ref(id pack.ID) pack.Ref {
	r := pack.Ref{Pack: id, Codec: pack.Codec(d.byte()), Cipher: pack.Cipher(d.byte())}
	r.Off, r.StoredLen, r.Len = d.length(), d.length(), d.length()
	copy(r.Hash[:], d.take(32))
	d.checkRef(r)
	return r
}

func (d *decoder) checkRef(r pack.Ref) {
	if d.err != nil {
		return
	}
	switch err := r.Validate(); {
	case errors.Is(err, pack.ErrUnsupported):
		d.err = unsupported("%v", err)
	case err != nil:
		d.fail("%v", err)
	case r.Len == 0:
		d.fail("empty chunk")
	}
}

// leaf is a leaf page of a table, as its map page describes it.
type leaf struct {
	first string // its first key
	rows  int
	ref   pack.Ref
	// data is set instead of ref while the page is not stored yet.
	data []byte
}

func (l *leaf) size() int64 {
	if l.data != nil {
		return int64(len(l.data))
	}
	return l.ref.Len
}

func encodeMap(table tableID, run int, leaves []*leaf) []byte {
	var ids []pack.ID
	index := map[pack.ID]int{}
	for _, l := range leaves {
		if _, ok := index[l.ref.Pack]; !ok {
			index[l.ref.Pack] = len(ids)
			ids = append(ids, l.ref.Pack)
		}
	}
	b := appendHeader(nil, kindMap, table, run)
	b = binary.AppendUvarint(b, uint64(len(ids)))
	for _, id := range ids {
		b = append(b, id[:]...)
	}
	b = binary.AppendUvarint(b, uint64(len(leaves)))
	before := ""
	for _, l := range leaves {
		b = appendKey(b, before, l.first)
		b = binary.AppendUvarint(b, uint64(l.rows))
		b = binary.AppendUvarint(b, uint64(index[l.ref.Pack]))
		b = appendRef(b, l.ref)
		before = l.first
	}
	return b
}

func decodeMap(b []byte, table tableID, run int) ([]*leaf, error) {
	d, err := openPage(b, kindMap, table, run)
	if err != nil {
		return nil, err
	}
	ids := make([]pack.ID, d.count("packs", 16))
	seen := map[pack.ID]bool{}
	for i := range ids {
		ids[i] = d.id()
		if seen[ids[i]] {
			d.fail("pack is there twice")
		}
		seen[ids[i]] = true
	}
	n := d.count("leaves", 4+refSize)
	if d.err == nil && n == 0 {
		d.fail("map without leaves")
	}
	leaves := make([]*leaf, 0, n)
	before, used := "", uint64(0)
	for i := range n {
		l := &leaf{first: d.key(before, i == 0)}
		rows, p := d.uvarint(), d.uvarint()
		if d.err == nil && (rows == 0 || rows > MaxPage || p > used || p >= uint64(len(ids))) {
			d.fail("leaf of %d rows in pack %d", rows, p)
		}
		if d.err != nil {
			return nil, d.err
		}
		if p == used {
			used++
		}
		l.rows, l.ref = int(rows), d.ref(ids[p])
		leaves, before = append(leaves, l), l.first
	}
	if d.err == nil && used != uint64(len(ids)) {
		d.fail("packs that no leaf is in")
	}
	return leaves, d.end()
}

// mapRef is a map page, as the top page describes it.
type mapRef struct {
	first  string
	leaves int
	rows   uint64
	ref    pack.Ref
}

// topTable is what the top page says about a table.
type topTable struct {
	rows uint64
	sum  sum
	runs [2][]mapRef
}

// usedPack is a pack that a checkpoint has pages in.
type usedPack struct {
	ID   pack.ID
	Size int64 // of the object
	Live int64 // bytes of the pages that are in use
}

// droppedPack is a pack that an earlier checkpoint had pages in.
type droppedPack struct {
	ID   pack.ID
	Size int64
	Seq  uint64  // of the first checkpoint that did without it
	By   pack.ID // the pack with the top page of that checkpoint
}

// topPage is the page that ROOT names.
type topPage struct {
	pos     metalog.Position
	created int64 // Unix milliseconds by the clock of the writer; only Policy uses it
	writer  metalog.ID
	tables  [lastTable + 1]topTable // without 0
	packs   []usedPack              // sorted; without the one this page is in
	dropped []droppedPack           // oldest first
}

func encodeTop(t *topPage) []byte {
	le := binary.LittleEndian
	b := appendHeader(nil, kindTop, 0, 0)
	b = append(b, t.pos.LogID[:]...)
	b = le.AppendUint64(b, t.pos.Seq)
	b = append(b, t.pos.Nonce[:]...)
	b = le.AppendUint64(b, uint64(t.created))
	b = append(b, t.writer[:]...)
	b = append(b, byte(lastTable))
	for id := tEntries; id <= lastTable; id++ {
		x := &t.tables[id]
		b = append(b, byte(id))
		b = binary.AppendUvarint(b, x.rows)
		s := x.sum.bytes()
		b = append(b, s[:]...)
		for _, maps := range x.runs {
			b = binary.AppendUvarint(b, uint64(len(maps)))
			before := ""
			for _, m := range maps {
				b = appendKey(b, before, m.first)
				b = binary.AppendUvarint(b, uint64(m.leaves))
				b = binary.AppendUvarint(b, m.rows)
				b = append(b, m.ref.Pack[:]...)
				b = appendRef(b, m.ref)
				before = m.first
			}
		}
	}
	b = binary.AppendUvarint(b, uint64(len(t.packs)))
	for _, p := range t.packs {
		b = append(b, p.ID[:]...)
		b = binary.AppendUvarint(b, uint64(p.Size))
		b = binary.AppendUvarint(b, uint64(p.Live))
	}
	b = binary.AppendUvarint(b, uint64(len(t.dropped)))
	for _, p := range t.dropped {
		b = append(b, p.ID[:]...)
		b = binary.AppendUvarint(b, uint64(p.Size))
		b = binary.AppendUvarint(b, p.Seq)
		b = append(b, p.By[:]...)
	}
	return b
}

func decodeTop(b []byte) (*topPage, error) {
	d, err := openPage(b, kindTop, 0, 0)
	if err != nil {
		return nil, err
	}
	t := &topPage{}
	t.pos = metalog.Position{LogID: d.id(), Seq: d.u64(), Nonce: d.id()}
	t.created, t.writer = int64(d.u64()), d.id()
	if d.err == nil && (t.pos.LogID.IsZero() || t.pos.Seq == 0 || t.pos.Nonce.IsZero()) {
		d.fail("checkpoint at %+v", t.pos)
	}
	// Without a table that is not known the state would lack something.
	if n := d.byte(); d.err == nil && n != byte(lastTable) {
		return nil, unsupported("%d tables", n)
	}
	for id := tEntries; id <= lastTable; id++ {
		x := &t.tables[id]
		if got := d.byte(); d.err == nil && got != byte(id) {
			d.fail("table %d in the place of %d", got, id)
		}
		x.rows = d.uvarint()
		x.sum.set(d.take(32))
		for run := range x.runs {
			n := d.count("maps", 4+16+refSize)
			before := ""
			for i := range n {
				m := mapRef{first: d.key(before, i == 0)}
				leaves := d.uvarint()
				m.rows = d.uvarint()
				m.ref = d.ref(d.id())
				if d.err == nil && (leaves == 0 || leaves > MaxPage || m.rows < leaves) {
					d.fail("map of %d leaves with %d rows", leaves, m.rows)
				}
				if d.err != nil {
					return nil, d.err
				}
				m.leaves = int(leaves)
				x.runs[run], before = append(x.runs[run], m), m.first
			}
		}
	}
	for i := range d.count("packs", 18) {
		p := usedPack{ID: d.id(), Size: d.length(), Live: d.length()}
		if d.err == nil && (p.ID.IsZero() || p.Live < 1 || p.Live > p.Size ||
			i > 0 && bytes.Compare(t.packs[i-1].ID[:], p.ID[:]) >= 0) {
			d.fail("list of packs")
		}
		if d.err != nil {
			return nil, d.err
		}
		t.packs = append(t.packs, p)
	}
	for range d.count("dropped packs", 34) {
		p := droppedPack{ID: d.id(), Size: d.length(), Seq: d.uvarint(), By: d.id()}
		if d.err == nil && (p.ID.IsZero() || p.By.IsZero() || p.Seq == 0 || p.Seq > t.pos.Seq) {
			d.fail("list of dropped packs")
		}
		if d.err != nil {
			return nil, d.err
		}
		t.dropped = append(t.dropped, p)
	}
	return t, d.end()
}

// sum is the digest of a table: the SHA-256 hashes of all rows, added up. So the
// order does not matter, and a row can be taken out again.
type sum [4]uint64

func hashRow(table tableID, r row) sum {
	h := sha256.New()
	b := make([]byte, 5, 5+MaxKey)
	b[0] = byte(table)
	binary.LittleEndian.PutUint32(b[1:], uint32(len(r.key)))
	h.Write(append(b, r.key...))
	h.Write(r.val)
	var s sum
	s.set(h.Sum(nil))
	return s
}

func (s *sum) set(b []byte) {
	if len(b) != 32 {
		return
	}
	for i := range s {
		s[i] = binary.LittleEndian.Uint64(b[8*i:])
	}
}

func (s sum) bytes() (b [32]byte) {
	for i, w := range s {
		binary.LittleEndian.PutUint64(b[8*i:], w)
	}
	return b
}

func (s *sum) add(o sum) {
	var c uint64
	for i := range s {
		s[i], c = bits.Add64(s[i], o[i], c)
	}
}

func (s *sum) sub(o sum) {
	var c uint64
	for i := range s {
		s[i], c = bits.Sub64(s[i], o[i], c)
	}
}
