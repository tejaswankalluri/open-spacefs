package pack

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"fmt"
)

// Builder assembles one pack in memory. It is not safe for concurrent use.
//
// The first Add allocates a single TargetSize buffer that never grows and is
// kept across Reset. With the entry table and dedup map, both capped by
// MaxChunks, a Builder holds at most about 19 MiB.
type Builder struct {
	kind   Kind
	id     ID
	buf    []byte
	refs   []Ref
	byHash map[Hash]int
	sealed bool
}

// NewBuilder returns an empty Builder with a fresh pack ID.
//
// Builders must be pooled and reused through Reset, not created per pack: each
// costs a 16 MiB buffer on its first Add, however little is added. A Builder
// must not be Reset or returned to the pool while anything may still read its
// sealed bytes. That includes a cancelled upload: wait until the upload call
// and any goroutine it started have finished with the body.
func NewBuilder(kind Kind) (*Builder, error) {
	if !kind.valid() {
		return nil, fmt.Errorf("%w: %s", ErrInvalid, kind)
	}
	return &Builder{kind: kind, id: NewID(), byHash: make(map[Hash]int)}, nil
}

// ID returns the ID of the pack being built.
func (b *Builder) ID() ID { return b.id }

// Count returns the number of distinct chunks.
func (b *Builder) Count() int { return len(b.refs) }

// Size returns the object size if the pack were sealed now.
func (b *Builder) Size() int {
	if b.sealed {
		return len(b.buf)
	}
	return max(len(b.buf), HeaderSize) + footerBaseSize + len(b.refs)*entrySize + trailerSize
}

// Fits reports whether a new chunk of n bytes can be added: it is at most
// MaxChunkLen, and the sealed object stays within TargetSize and MaxChunks. An
// empty Builder fits any chunk of up to MaxChunkLen.
func (b *Builder) Fits(n int) bool {
	return !b.sealed && n >= 0 && n <= MaxChunkLen &&
		len(b.refs) < MaxChunks && b.Size()+entrySize+n <= TargetSize
}

// Refs returns a copy of the refs added so far, in pack order.
func (b *Builder) Refs() []Ref { return append([]Ref(nil), b.refs...) }

// Add copies data into the pack and returns its location. A chunk already in
// the pack is not stored again; its existing location is returned, even when
// the pack is otherwise full. ErrFull leaves the Builder unchanged.
//
// Add returns ErrInvalid if an earlier AddHashed stored different bytes under
// the hash of data. The pack then holds a wrongly named chunk and must be
// discarded; the same data can be added to a new one.
func (b *Builder) Add(data []byte) (Ref, error) {
	if len(data) > MaxChunkLen { // before paying for the hash
		return Ref{}, tooLong(len(data))
	}
	return b.AddHashed(Sum(data), data)
}

// AddHashed is Add for a caller that already knows the hash.
//
// The hash is trusted, because checking it would hash every chunk twice. h must
// be Sum(data), computed from these very bytes. If it is not, the chunk is lost:
// it is stored under a name its content does not match, every reader rejects
// it, and nothing here reports it. The one exception is a hash added twice:
// the bytes are compared, and ErrInvalid is returned if they differ. At least
// one of the two callers was then wrong, so the pack must be discarded.
func (b *Builder) AddHashed(h Hash, data []byte) (Ref, error) {
	if b.sealed {
		return Ref{}, ErrSealed
	}
	if len(data) > MaxChunkLen {
		return Ref{}, tooLong(len(data))
	}
	if i, ok := b.byHash[h]; ok {
		ref := b.refs[i]
		if !bytes.Equal(b.buf[ref.Off:ref.Off+ref.StoredLen], data) {
			return Ref{}, fmt.Errorf("%w: hash %s given for two different chunks", ErrInvalid, h)
		}
		return ref, nil
	}
	if !b.Fits(len(data)) {
		return Ref{}, ErrFull
	}
	if b.buf == nil {
		b.buf = make([]byte, 0, TargetSize)
	}
	if len(b.buf) == 0 {
		b.buf = appendHeader(b.buf, b.kind)
	}
	n := int64(len(data))
	ref := Ref{Hash: h, Pack: b.id, Off: int64(len(b.buf)), StoredLen: n, Len: n}
	b.buf = append(b.buf, data...)
	b.byHash[h] = len(b.refs)
	b.refs = append(b.refs, ref)
	return ref, nil
}

func tooLong(n int) error {
	return fmt.Errorf("%w: chunk of %d bytes exceeds %d", ErrInvalid, n, MaxChunkLen)
}

// Seal finishes the pack and returns the object bytes. They alias the
// Builder's buffer and are valid until Reset; see NewBuilder. Calling Seal
// again returns the same bytes.
func (b *Builder) Seal() ([]byte, error) {
	if b.sealed {
		return b.buf, nil
	}
	if len(b.refs) == 0 {
		return nil, ErrEmpty
	}
	b.buf = appendTail(b.buf, b.kind, b.id, b.refs)
	b.sealed = true
	return b.buf, nil
}

// Reset starts a new pack with a new ID, reusing the buffers.
func (b *Builder) Reset() {
	b.id = NewID()
	b.buf = b.buf[:0]
	b.refs = b.refs[:0]
	clear(b.byHash)
	b.sealed = false
}

func appendHeader(dst []byte, kind Kind) []byte {
	dst = append(dst, headerMagic...)
	dst = binary.LittleEndian.AppendUint16(dst, version)
	return append(dst, byte(kind), 0, 0, 0, 0, 0)
}

// appendTail appends the footer and the trailer.
func appendTail(dst []byte, kind Kind, id ID, refs []Ref) []byte {
	le := binary.LittleEndian
	start := len(dst)
	dst = append(dst, byte(kind), 0, 0, 0)
	dst = le.AppendUint32(dst, uint32(len(refs)))
	dst = append(dst, id[:]...)
	for i := range refs {
		r := &refs[i]
		dst = append(dst, r.Hash[:]...)
		dst = le.AppendUint32(dst, uint32(r.Off))
		dst = le.AppendUint32(dst, uint32(r.StoredLen))
		dst = le.AppendUint32(dst, uint32(r.Len))
		dst = append(dst, byte(r.Codec), byte(r.Cipher), 0, 0)
	}
	footerLen := len(dst) - start
	dst = append(dst, make([]byte, checksumSize)...)
	dst = le.AppendUint32(dst, uint32(footerLen))
	dst = le.AppendUint16(dst, version)
	dst = append(dst, 0, 0)
	dst = append(dst, trailerMagic...)
	putChecksum(dst[start:])
	return dst
}

// putChecksum fills in the checksum of tail, a footer followed by a trailer.
func putChecksum(tail []byte) {
	sum := tailChecksum(tail)
	copy(tail[len(tail)-trailerSize:], sum[:])
}

func tailChecksum(tail []byte) (sum [checksumSize]byte) {
	t := len(tail) - trailerSize
	h := sha256.New()
	h.Write(tail[:t])
	h.Write(tail[t+checksumSize:])
	h.Sum(sum[:0])
	return sum
}
