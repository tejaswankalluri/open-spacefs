package metalog

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"

	"github.com/tejaswankalluri/open-spacefs/internal/pack"
)

const (
	segVersion = 1

	// Frozen for all versions.
	segHeaderSize = 80
	segFrame      = segHeaderSize + sha256.Size
	// maxObject is the largest segment object of any version.
	maxObject = 64 << 20

	segMagic = "OSFSMLOG"

	contentVersion = 1
)

// Reserved values of the two format numbers. No format may ever use them, so that
// every build, old or new, stops with ErrUnsupported when it meets one. So a drive can
// be closed for all of them. Nothing in this build writes them.
const (
	// RootFormatRemoved is the format of a ROOT whose drive is being removed.
	RootFormatRemoved = 1 << 30
	// SegmentVersionStopper is the version of a segment that ends the log for good.
	SegmentVersionStopper = 0xffff
)

// Header is the part of a segment that is the same in every version.
type Header struct {
	Seq     uint64
	Created int64 // Unix milliseconds by the writer's clock, for people only
	Writer  ID    // one Log instance
	Nonce   ID    // this segment
	Prev    ID    // nonce of segment Seq-1; the log id for segment 1
}

// Floor says that every transaction of Stream below N is settled: its caller
// has durably noted the outcome and will never submit it again.
type Floor struct {
	Stream ID
	N      uint64
}

// Txn is one atomic group of records.
type Txn struct {
	ID      TxnID
	Records []Record
}

// Segment is one log object.
type Segment struct {
	Header
	Floors []Floor
	Txns   []Txn
}

// Encode returns the object bytes of s.
func (s *Segment) Encode() ([]byte, error) {
	e := newEncoder()
	if err := e.floors(s.Floors); err != nil {
		return nil, err
	}
	for i := range s.Txns {
		if err := e.txn(&s.Txns[i]); err != nil {
			return nil, fmt.Errorf("transaction %s: %w", s.Txns[i].ID, err)
		}
	}
	return e.seal(s.Header)
}

// encoder builds the body of one segment. mark and reset take a transaction
// back out again.
type encoder struct {
	buf []byte // starts with room for the header
	mark
	streamIdx map[ID]int
	packIdx   map[pack.ID]int
	streams   []ID
	packs     []pack.ID
}

// mark is the encoder state that is not a table.
type mark struct {
	size, nStreams, nPacks int
	txns                   int
	inlineChunks           int
	inlineBytes            int
	parent                 uint64
}

func newEncoder() *encoder {
	return &encoder{
		buf:       make([]byte, segHeaderSize, 4096),
		mark:      mark{parent: RootIno},
		streamIdx: map[ID]int{},
		packIdx:   map[pack.ID]int{},
	}
}

func (e *encoder) save() mark {
	m := e.mark
	m.size, m.nStreams, m.nPacks = len(e.buf), len(e.streams), len(e.packs)
	return m
}

func (e *encoder) restore(m mark) {
	for _, id := range e.streams[m.nStreams:] {
		delete(e.streamIdx, id)
	}
	for _, id := range e.packs[m.nPacks:] {
		delete(e.packIdx, id)
	}
	e.buf, e.streams, e.packs, e.mark = e.buf[:m.size], e.streams[:m.nStreams], e.packs[:m.nPacks], m
}

func (e *encoder) bodyLen() int { return len(e.buf) - segHeaderSize }

func (e *encoder) byte(b byte)      { e.buf = append(e.buf, b) }
func (e *encoder) uvarint(n uint64) { e.buf = binary.AppendUvarint(e.buf, n) }
func (e *encoder) u64(n uint64)     { e.buf = binary.LittleEndian.AppendUint64(e.buf, n) }
func (e *encoder) str(s string)     { e.uvarint(uint64(len(s))); e.buf = append(e.buf, s...) }

// intern writes an index into the table of the ids seen so far. The first use
// has the next free index and is followed by the id.
func intern[T ~[16]byte](e *encoder, idx map[T]int, list *[]T, id T) {
	i, ok := idx[id]
	if !ok {
		i = len(*list)
		idx[id] = i
		*list = append(*list, id)
	}
	e.uvarint(uint64(i))
	if !ok {
		e.buf = append(e.buf, id[:]...)
	}
}

func (e *encoder) stream(id ID)    { intern(e, e.streamIdx, &e.streams, id) }
func (e *encoder) pack(id pack.ID) { intern(e, e.packIdx, &e.packs, id) }

// parentIno writes a directory, in one byte if it is the same as last time.
func (e *encoder) parentIno(ino uint64) {
	if ino == e.parent {
		e.byte(0)
		return
	}
	e.byte(1)
	e.u64(ino)
	e.parent = ino
}

// place writes where an inode is. The top directory has no place.
func (e *encoder) place(ino uint64, p Place) {
	if ino != RootIno {
		e.parentIno(p.Parent)
		e.str(p.Name)
	}
}

func (e *encoder) ref(r pack.Ref) {
	e.pack(r.Pack)
	e.byte(byte(r.Codec))
	e.byte(byte(r.Cipher))
	e.uvarint(uint64(r.Off))
	e.uvarint(uint64(r.StoredLen))
	e.uvarint(uint64(r.Len))
	e.buf = append(e.buf, r.Hash[:]...)
}

func (e *encoder) content(c *Content) {
	if len(c.Pages) > 0 {
		e.byte(1)
		e.uvarint(uint64(c.Size))
		e.uvarint(uint64(len(c.Pages)))
		for _, p := range c.Pages {
			e.ref(p.Ref)
			e.uvarint(uint64(p.Len))
		}
		e.uvarint(uint64(len(c.PagePacks)))
		for _, id := range c.PagePacks {
			e.buf = append(e.buf, id[:]...)
		}
		return
	}
	e.byte(0)
	e.uvarint(uint64(len(c.Chunks)))
	for i := range c.Chunks {
		ch := &c.Chunks[i]
		e.byte(byte(ch.Kind))
		switch ch.Kind {
		case ChunkPacked:
			ref, _ := ch.Ref()
			e.ref(ref)
		case ChunkInline: // the hash follows from the bytes
			e.uvarint(uint64(len(ch.Data)))
			e.buf = append(e.buf, ch.Data...)
			e.inlineChunks++
			e.inlineBytes += len(ch.Data)
		case ChunkLegacy:
			e.uvarint(uint64(ch.Len))
			e.buf = append(e.buf, ch.Hash[:]...)
		}
	}
}

func (e *encoder) floors(fs []Floor) error {
	seen := map[ID]bool{}
	e.uvarint(uint64(len(fs)))
	for _, f := range fs {
		if f.Stream.IsZero() || f.N == 0 || seen[f.Stream] {
			return fmt.Errorf("%w: floor %d of stream %s", ErrInvalid, f.N, f.Stream)
		}
		seen[f.Stream] = true
		e.stream(f.Stream)
		e.uvarint(f.N)
	}
	return nil
}

// txn appends t, or leaves the encoder as it was and returns an error.
// ErrTooLarge means it might fit an empty segment.
func (e *encoder) txn(t *Txn) (err error) {
	m := e.save()
	defer func() {
		if err != nil {
			e.restore(m)
		}
	}()
	if t.ID.Stream.IsZero() {
		return fmt.Errorf("%w: zero stream id", ErrInvalid)
	}
	e.txns++
	e.stream(t.ID.Stream)
	e.uvarint(t.ID.N)
	e.uvarint(uint64(len(t.Records)))
	for i, r := range t.Records {
		if err := r.validate(); err != nil {
			return fmt.Errorf("record %d: %w", i, err)
		}
		e.byte(r.tag())
		r.encode(e)
	}
	if e.bodyLen() > MaxBody || e.txns > MaxTxns || e.inlineChunks > MaxInlineChunks || e.inlineBytes > MaxInlineBytes {
		return fmt.Errorf("%w: segment body would have %d bytes, %d transactions, %d inline chunks with %d bytes",
			ErrTooLarge, e.bodyLen(), e.txns, e.inlineChunks, e.inlineBytes)
	}
	return nil
}

func (e *encoder) seal(h Header) ([]byte, error) {
	if h.Seq == 0 || h.Writer.IsZero() || h.Nonce.IsZero() || h.Prev.IsZero() || h.Nonce == h.Prev {
		return nil, fmt.Errorf("%w: segment header %+v", ErrInvalid, h)
	}
	if e.bodyLen() > MaxBody {
		return nil, fmt.Errorf("%w: body of %d bytes", ErrTooLarge, e.bodyLen())
	}
	b := e.buf
	copy(b, segMagic)
	binary.LittleEndian.PutUint16(b[8:], segVersion)
	b[10], b[11] = 0, 0
	binary.LittleEndian.PutUint32(b[12:], uint32(e.bodyLen()))
	binary.LittleEndian.PutUint64(b[16:], h.Seq)
	binary.LittleEndian.PutUint64(b[24:], uint64(h.Created))
	copy(b[32:], h.Writer[:])
	copy(b[48:], h.Nonce[:])
	copy(b[64:], h.Prev[:])
	sum := sha256.Sum256(b)
	return append(b, sum[:]...), nil
}

func (r *CreateRecord) encode(e *encoder) {
	n := &r.Inode
	e.parentIno(n.Parent)
	e.str(n.Name)
	e.u64(n.Ino)
	e.byte(byte(n.Type))
	e.uvarint(uint64(n.Mode))
	e.u64(uint64(n.Mtime))
	switch n.Type {
	case TypeFile:
		e.u64(n.Ver)
		if n.Origin == 0 {
			e.byte(0)
		} else {
			e.byte(1)
			e.u64(n.Origin)
		}
		e.content(&n.Content)
	case TypeSymlink:
		e.str(n.Target)
	}
}

func (r *WriteRecord) encode(e *encoder) {
	e.u64(r.Ino)
	e.place(r.Ino, r.At)
	e.u64(r.Base)
	e.u64(r.Ver)
	e.u64(uint64(r.Mtime))
	e.content(&r.Content)
}

func (r *AttrRecord) encode(e *encoder) {
	e.u64(r.Ino)
	e.place(r.Ino, r.At)
	var which byte
	if r.Mode != nil {
		which |= 1
	}
	if r.Mtime != nil {
		which |= 2
	}
	e.byte(which)
	if r.Mode != nil {
		e.uvarint(uint64(*r.Mode))
	}
	if r.Mtime != nil {
		e.u64(uint64(*r.Mtime))
	}
}

func (r *RenameRecord) encode(e *encoder) {
	e.u64(r.Ino)
	e.place(r.Ino, r.At)
	e.parentIno(r.Parent)
	e.str(r.Name)
	if r.Replaced == 0 {
		e.byte(0)
		return
	}
	e.byte(1)
	e.u64(r.Replaced)
}

func (r *RemoveRecord) encode(e *encoder) { e.u64(r.Ino); e.place(r.Ino, r.At) }

func (r *AliasRecord) encode(e *encoder) { e.u64(r.Ino); e.u64(r.To) }

func (r *PackAddRecord) encode(e *encoder) {
	e.pack(r.Pack)
	e.uvarint(uint64(r.Size))
	e.byte(byte(r.Kind))
}

func (r *PackStateRecord) encode(e *encoder) { e.pack(r.Pack); e.byte(byte(r.State)) }

func (r *RemapRecord) encode(e *encoder) { e.pack(r.From); e.ref(r.To) }

func (r *RelocateRecord) encode(e *encoder) {
	e.u64(r.Ino)
	e.place(r.Ino, r.At)
	e.u64(r.Ver)
	e.content(&r.Content)
}

func (r *ForgetPackRecord) encode(e *encoder) { e.pack(r.Pack) }

func (r *DropAliasRecord) encode(e *encoder) { e.u64(r.Ino) }

func (r *DropStreamRecord) encode(e *encoder) { e.stream(r.Stream) }

// DecodeHeader checks the frame of a segment and returns its header. It works
// for every format version, so a writer can tell whose segment it is looking
// at even if a newer build wrote it.
func DecodeHeader(b []byte) (Header, error) {
	var h Header
	switch {
	case len(b) > maxObject:
		return h, fmt.Errorf("%w: segment of %d bytes", ErrUnsupported, len(b))
	case len(b) < segFrame:
		return h, fmt.Errorf("%w: segment of %d bytes", ErrCorrupt, len(b))
	case string(b[:8]) != segMagic:
		return h, fmt.Errorf("%w: wrong segment magic", ErrCorrupt)
	case int64(binary.LittleEndian.Uint32(b[12:])) != int64(len(b)-segFrame):
		return h, fmt.Errorf("%w: segment of %d bytes has a body of %d", ErrCorrupt, len(b), binary.LittleEndian.Uint32(b[12:]))
	}
	end := len(b) - sha256.Size
	if sum := sha256.Sum256(b[:end]); !bytes.Equal(sum[:], b[end:]) {
		return h, fmt.Errorf("%w: segment checksum mismatch", ErrCorrupt)
	}
	h.Seq = binary.LittleEndian.Uint64(b[16:])
	h.Created = int64(binary.LittleEndian.Uint64(b[24:]))
	copy(h.Writer[:], b[32:])
	copy(h.Nonce[:], b[48:])
	copy(h.Prev[:], b[64:])
	return h, nil
}

// DecodeSegment parses the segment stored at seq. The result shares no memory
// with b. It returns ErrCorrupt for damage and ErrUnsupported for anything an
// intact segment of a newer build may contain.
func DecodeSegment(b []byte, seq uint64) (*Segment, error) {
	h, err := DecodeHeader(b)
	if err != nil {
		return nil, err
	}
	if v := binary.LittleEndian.Uint16(b[8:]); v != segVersion {
		return nil, fmt.Errorf("%w: segment version %d", ErrUnsupported, v)
	}
	if b[10] != 0 || b[11] != 0 {
		return nil, fmt.Errorf("%w: segment codec %d, reserved byte %d", ErrUnsupported, b[10], b[11])
	}
	if len(b)-segFrame > MaxBody {
		return nil, fmt.Errorf("%w: segment body of %d bytes", ErrUnsupported, len(b)-segFrame)
	}
	if h.Seq != seq || seq == 0 || h.Writer.IsZero() || h.Nonce.IsZero() || h.Prev.IsZero() || h.Nonce == h.Prev {
		return nil, fmt.Errorf("%w: segment %d has header %+v", ErrCorrupt, seq, h)
	}
	s := &Segment{Header: h}
	d := &decoder{b: b[segHeaderSize : len(b)-sha256.Size], parent: RootIno, inline: true}
	d.segment(s)
	if d.err != nil {
		return nil, fmt.Errorf("segment %d, body offset %d: %w", seq, d.off, d.err)
	}
	return s, nil
}

// decoder reads a body. After the first error every read returns zero.
type decoder struct {
	b       []byte
	off     int
	err     error
	streams idTable[ID]
	packs   idTable[pack.ID]
	parent  uint64

	inline                    bool // inline chunks are allowed
	inlineChunks, inlineBytes int
}

func (d *decoder) fail(kind error, format string, args ...any) {
	if d.err == nil {
		d.err = fmt.Errorf("%w: %s", kind, fmt.Sprintf(format, args...))
	}
}

func (d *decoder) left() int { return len(d.b) - d.off }

// take returns the next n bytes, still shared with the input.
func (d *decoder) take(n int) []byte {
	if d.err != nil {
		return nil
	}
	if n > d.left() {
		d.fail(ErrCorrupt, "%d bytes wanted, %d left", n, d.left())
		return nil
	}
	d.off += n
	return d.b[d.off-n : d.off]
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

func (d *decoder) uvarint() uint64 {
	if d.err != nil {
		return 0
	}
	v, n := binary.Uvarint(d.b[d.off:])
	if n <= 0 || n > 1 && d.b[d.off+n-1] == 0 { // the latter is not the shortest form
		d.fail(ErrCorrupt, "bad varint")
		return 0
	}
	d.off += n
	return v
}

// count reads a number of items of at least size bytes each. It is checked
// against the limit and the bytes left, so callers may allocate for it.
func (d *decoder) count(what string, limit, size int) int {
	n := d.uvarint()
	if n > uint64(limit) {
		d.fail(ErrUnsupported, "%d %s", n, what)
		return 0
	}
	if n > uint64(d.left()/size) {
		d.fail(ErrCorrupt, "%d %s in %d bytes", n, what, d.left())
		return 0
	}
	return int(n)
}

func (d *decoder) length() int64 {
	n := d.uvarint()
	if n > maxNumber {
		d.fail(ErrCorrupt, "length %d", n)
		return 0
	}
	return int64(n)
}

func (d *decoder) str(limit int) string {
	n := d.count("string bytes", limit, 1)
	return string(d.take(n))
}

// optional reads the byte that says whether a field follows.
func (d *decoder) optional() bool {
	switch b := d.byte(); b {
	case 0:
		return false
	case 1:
		return true
	default:
		d.fail(ErrUnsupported, "field flag %d", b)
		return false
	}
}

// idTable holds the ids defined so far.
type idTable[T ~[16]byte] struct {
	list  []T
	known map[T]bool
}

func interned[T ~[16]byte](d *decoder, t *idTable[T]) T {
	i := d.uvarint()
	if d.err != nil {
		return T{}
	}
	if i < uint64(len(t.list)) {
		return t.list[i]
	}
	var id T
	if i > uint64(len(t.list)) {
		d.fail(ErrCorrupt, "id %d of %d", i, len(t.list))
		return id
	}
	copy(id[:], d.take(16))
	if d.err != nil {
		return id
	}
	if id == (T{}) || t.known[id] {
		d.fail(ErrCorrupt, "id %x is zero or defined twice", id[:])
		return id
	}
	if t.known == nil {
		t.known = map[T]bool{}
	}
	t.known[id] = true
	t.list = append(t.list, id)
	return id
}

func (d *decoder) stream() ID    { return interned(d, &d.streams) }
func (d *decoder) pack() pack.ID { return interned(d, &d.packs) }

func (d *decoder) parentIno() uint64 {
	if d.optional() {
		ino := d.u64()
		if ino == d.parent {
			d.fail(ErrCorrupt, "directory %d repeated in long form", ino)
		}
		d.parent = ino
	}
	return d.parent
}

func (d *decoder) place(ino uint64) Place {
	if ino == RootIno {
		return Place{}
	}
	return Place{Parent: d.parentIno(), Name: d.str(MaxName)}
}

func (d *decoder) ref() pack.Ref {
	r := pack.Ref{Pack: d.pack(), Codec: pack.Codec(d.byte()), Cipher: pack.Cipher(d.byte())}
	r.Off, r.StoredLen, r.Len = d.length(), d.length(), d.length()
	copy(r.Hash[:], d.take(32))
	return r
}

// Shortest encodings, used to bound counts.
const (
	minChunk  = 3
	minRef    = 1 + 2 + 3 + 32
	minRecord = 2
	minFloor  = 2
)

func (d *decoder) content() Content {
	var c Content
	if d.optional() {
		c.Size = d.length()
		if n := d.count("pages", MaxPages, minRef+1); n > 0 {
			c.Pages = make([]Page, n)
		} else {
			d.fail(ErrCorrupt, "paged content without pages")
		}
		for i := range c.Pages {
			c.Pages[i] = Page{d.ref(), d.length()}
		}
		if n := d.count("page packs", MaxBody/16, 16); n > 0 {
			c.PagePacks = make([]pack.ID, n)
		}
		for i := range c.PagePacks {
			copy(c.PagePacks[i][:], d.take(16))
		}
		return c
	}
	n := d.count("chunks", MaxChunks, minChunk)
	if n == 0 {
		return c
	}
	// Do not trust n for more than the shortest packed chunks could need; a
	// list of tiny inline chunks grows on demand and hits its own limit.
	c.Chunks = make([]Chunk, 0, min(n, d.left()/minRef+1))
	for range n {
		ch := d.chunk()
		if d.err != nil {
			return Content{}
		}
		c.Size += ch.Len
		c.Chunks = append(c.Chunks, ch)
	}
	return c
}

func (d *decoder) chunk() Chunk {
	switch kind := ChunkKind(d.byte()); kind {
	case ChunkPacked:
		return PackedChunk(d.ref())
	case ChunkInline:
		if !d.inline {
			d.fail(ErrUnsupported, "inline chunk outside a segment")
			return Chunk{}
		}
		n := d.count("inline bytes", MaxInlineChunk, 1)
		d.inlineChunks++
		d.inlineBytes += n
		if d.inlineChunks > MaxInlineChunks || d.inlineBytes > MaxInlineBytes {
			d.fail(ErrUnsupported, "more than %d inline chunks or %d bytes", MaxInlineChunks, MaxInlineBytes)
			return Chunk{}
		}
		return InlineChunk(bytes.Clone(d.take(n)))
	case ChunkLegacy:
		c := Chunk{Kind: ChunkLegacy, Len: d.length()}
		copy(c.Hash[:], d.take(32))
		if c.Len > MaxLegacyChunk {
			d.fail(ErrUnsupported, "legacy chunk of %d bytes", c.Len)
		}
		return c
	default:
		d.fail(ErrUnsupported, "chunk kind %d", kind)
		return Chunk{}
	}
}

func (d *decoder) segment(s *Segment) {
	seen := map[ID]bool{}
	for range d.count("floors", MaxTxns, minFloor) {
		f := Floor{Stream: d.stream(), N: d.uvarint()}
		if d.err == nil && (f.N == 0 || seen[f.Stream]) {
			d.fail(ErrCorrupt, "floor %d of stream %s", f.N, f.Stream)
		}
		if d.err != nil {
			return
		}
		seen[f.Stream] = true
		s.Floors = append(s.Floors, f)
	}
	for d.err == nil && d.left() > 0 {
		if len(s.Txns) == MaxTxns {
			d.fail(ErrUnsupported, "more than %d transactions", MaxTxns)
			return
		}
		t := Txn{ID: TxnID{Stream: d.stream(), N: d.uvarint()}}
		if n := d.count("records", MaxBody, minRecord); n > 0 {
			t.Records = make([]Record, 0, min(n, 64))
			for range n {
				r := d.record()
				if d.err != nil {
					return
				}
				t.Records = append(t.Records, r)
			}
		}
		s.Txns = append(s.Txns, t)
	}
}

func (d *decoder) record() Record {
	var r Record
	switch tag := d.byte(); tag {
	case tagCreate:
		c := &CreateRecord{Inode{Parent: d.parentIno(), Name: d.str(MaxName), Ino: d.u64(), Type: FileType(d.byte())}}
		n := &c.Inode
		n.Mode = d.mode()
		n.Mtime = int64(d.u64())
		switch n.Type {
		case TypeFile:
			n.Ver = d.u64()
			if d.optional() {
				if n.Origin = d.u64(); n.Origin == 0 {
					d.fail(ErrCorrupt, "zero origin in long form")
				}
			}
			n.Content = d.content()
		case TypeSymlink:
			n.Target = d.str(MaxTarget)
		}
		r = c
	case tagWrite:
		ino := d.u64()
		r = &WriteRecord{Ino: ino, At: d.place(ino), Base: d.u64(), Ver: d.u64(), Mtime: int64(d.u64()), Content: d.content()}
	case tagAttr:
		a := &AttrRecord{Ino: d.u64()}
		a.At = d.place(a.Ino)
		which := d.byte()
		if which > 3 {
			d.fail(ErrUnsupported, "attribute set %#x", which)
		}
		if which&1 != 0 {
			m := d.mode()
			a.Mode = &m
		}
		if which&2 != 0 {
			t := int64(d.u64())
			a.Mtime = &t
		}
		r = a
	case tagRename:
		ino := d.u64()
		n := &RenameRecord{Ino: ino, At: d.place(ino), Parent: d.parentIno(), Name: d.str(MaxName)}
		if d.optional() {
			if n.Replaced = d.u64(); n.Replaced == 0 {
				d.fail(ErrCorrupt, "zero replaced inode in long form")
			}
		}
		r = n
	case tagRemove:
		ino := d.u64()
		r = &RemoveRecord{Ino: ino, At: d.place(ino)}
	case tagAlias:
		r = &AliasRecord{Ino: d.u64(), To: d.u64()}
	case tagPackAdd:
		r = &PackAddRecord{Pack: d.pack(), Size: d.length(), Kind: pack.Kind(d.byte())}
	case tagPackState:
		r = &PackStateRecord{Pack: d.pack(), State: PackState(d.byte())}
	case tagRemap:
		r = &RemapRecord{From: d.pack(), To: d.ref()}
	case tagRelocate:
		ino := d.u64()
		r = &RelocateRecord{Ino: ino, At: d.place(ino), Ver: d.u64(), Content: d.content()}
	case tagForgetPack:
		r = &ForgetPackRecord{Pack: d.pack()}
	case tagDropAlias:
		r = &DropAliasRecord{Ino: d.u64()}
	case tagDropStream:
		r = &DropStreamRecord{Stream: d.stream()}
	default:
		d.fail(ErrUnsupported, "record type %d", tag)
	}
	if d.err != nil {
		return nil
	}
	d.check(r.validate())
	return r
}

// check turns a failed validation into this codec's errors: a value no build
// may write is damage, one over a limit may come from a newer build.
func (d *decoder) check(err error) {
	if err == nil || d.err != nil {
		return
	}
	if errors.Is(err, ErrUnsupported) || errors.Is(err, ErrTooLarge) {
		d.fail(ErrUnsupported, "%v", err)
		return
	}
	d.fail(ErrCorrupt, "%v", err)
}

func (d *decoder) mode() uint32 {
	m := d.uvarint()
	if m > MaxMode {
		d.fail(ErrUnsupported, "mode %o", m)
		return 0
	}
	return uint32(m)
}

// AppendContent appends a self-contained encoding of c to b: a version byte
// followed by the segment encoding. It is meant for storing the content of one
// file elsewhere, such as in a database column.
func AppendContent(b []byte, c *Content) ([]byte, error) {
	if err := c.validate(); err != nil {
		return nil, err
	}
	e := newEncoder()
	e.byte(contentVersion)
	e.content(c)
	return append(b, e.buf[segHeaderSize:]...), nil
}

// DecodeContent parses the result of AppendContent and shares no memory with b.
// The encoding has no checksum of its own.
func DecodeContent(b []byte) (Content, error) { return decodeContent(b, true) }

func decodeContent(b []byte, inline bool) (Content, error) {
	d := &decoder{b: b, inline: inline}
	if v := d.byte(); v != contentVersion {
		d.fail(ErrUnsupported, "content version %d", v)
	}
	c := d.content()
	if d.err == nil && d.left() > 0 {
		d.fail(ErrCorrupt, "%d bytes after the content", d.left())
	}
	if d.err == nil {
		d.check(c.validate())
	}
	if d.err != nil {
		return Content{}, d.err
	}
	return c, nil
}

// EncodedPage is a page before it is stored.
type EncodedPage struct {
	Data []byte
	Len  int64 // for Page.Len
}

// SplitPages encodes a chunk list that is too long for one Content. Store the
// Data of each page as a chunk of a meta pack and pass the places to
// NewPagedContent. Inline chunks are not allowed.
func SplitPages(chunks []Chunk) ([]EncodedPage, error) {
	var pages []EncodedPage
	for start := 0; start < len(chunks); start += MaxChunks {
		part := NewContent(chunks[start:min(start+MaxChunks, len(chunks))]...)
		for _, ch := range part.Chunks {
			if ch.Kind == ChunkInline {
				return nil, fmt.Errorf("%w: inline chunk in a page", ErrInvalid)
			}
		}
		b, err := AppendContent(nil, &part)
		if err != nil {
			return nil, err
		}
		pages = append(pages, EncodedPage{b, part.Size})
	}
	return pages, nil
}

// Decode returns the chunks of page p from its stored bytes, whose hash the
// caller has checked. They cover exactly p.Len bytes of the file, or the result
// is ErrCorrupt.
func (p Page) Decode(b []byte) ([]Chunk, error) {
	c, err := decodeContent(b, false)
	if err != nil {
		return nil, err
	}
	if len(c.Chunks) == 0 {
		return nil, fmt.Errorf("%w: page without chunks", ErrCorrupt)
	}
	if c.Size != p.Len {
		return nil, fmt.Errorf("%w: page covers %d bytes, not %d", ErrCorrupt, c.Size, p.Len)
	}
	return c.Chunks, nil
}
