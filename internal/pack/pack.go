// Package pack implements the immutable container format that holds many
// chunks in one object (ADR-020). It is pure format code: it performs no
// network access and does not import the store.
//
// # Byte layout, version 1
//
// All integers are little-endian and unsigned. A pack is
//
//	header | chunk bytes | footer | trailer
//
// with nothing between or after the parts.
//
// Header, 16 bytes at offset 0:
//
//	0   8  magic "OSFSPACK"
//	8   2  format version = 1
//	10  1  kind: 1 = data, 2 = meta
//	11  5  reserved, zero
//
// Chunk bytes start at offset 16. Chunks are stored back to back in footer
// order, with no padding and no gaps.
//
// Footer, 24 + 48*count bytes, directly after the last chunk:
//
//	0   1  kind, same as the header
//	1   3  reserved, zero
//	4   4  count: number of entries, 1..MaxChunks
//	8  16  pack ID
//	24  48*count entries, each:
//	       0  32  SHA-256 of the chunk
//	       32  8  offset of the chunk from the start of the object
//	       40  4  length of the chunk, 0..MaxChunkLen
//	       44  4  flags, zero; reserved for compression and encryption
//
// Trailer, the last 48 bytes of the object:
//
//	0  32  SHA-256 of (footer | trailer bytes 32..48)
//	32  4  footer length in bytes
//	36  2  format version = 1
//	38  2  reserved, zero
//	40  8  magic "OSFSPEND"
//
// # Validity
//
// There is exactly one valid encoding of a chunk sequence. The first entry
// starts at offset 16, every later entry starts where the previous one ends,
// and the last one ends where the footer starts. That rules out overlaps,
// gaps and trailing data, and means every byte is covered by a check: chunk
// bytes by their hash, footer and trailer by the trailer checksum, the header
// by comparison with the footer. A hash appears at most once per pack.
//
// Readers work from the tail and normally never see the header; it is checked
// only when the bytes given to ParseTail reach back to offset 0, as they do
// for small packs and in Verify.
//
// Checksums detect damage, not forgery: anyone who can write objects can write
// a well-formed footer. Parsing is therefore bounds-checked independently of
// the checksum, and chunk bytes are trusted only once they match the hash the
// caller asked for.
package pack

import (
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
)

const (
	// TargetSize is the largest object a Builder produces, footer included.
	TargetSize = 16 << 20
	// MaxChunkLen is the largest chunk a pack can hold (the FastCDC maximum).
	MaxChunkLen = 4 << 20
	// MaxChunks caps the entries in one pack, and so the footer (768 KiB).
	MaxChunks = 1 << 14
	// MaxPackSize is the largest object a reader accepts. It is above
	// TargetSize so the target can grow without a format change.
	MaxPackSize = 64 << 20
	// HeaderSize is the offset of the first chunk.
	HeaderSize = 16

	version = 1

	trailerSize    = 48
	checksumSize   = sha256.Size
	footerBaseSize = 24
	entrySize      = 48
	maxFooterSize  = footerBaseSize + MaxChunks*entrySize
	overhead       = HeaderSize + footerBaseSize + trailerSize
	minPackSize    = overhead + entrySize

	headerMagic  = "OSFSPACK"
	trailerMagic = "OSFSPEND"
)

var (
	// ErrCorrupt means the bytes are not a valid pack, or a chunk does not
	// match its hash. Reading the same bytes again will not help.
	ErrCorrupt = errors.New("pack: corrupt")
	// ErrUnsupported means the pack is intact but uses a version, kind or
	// chunk flag this build does not know.
	ErrUnsupported = errors.New("pack: unsupported format")
	// ErrInvalid means the caller passed an unusable argument.
	ErrInvalid = errors.New("pack: invalid argument")
	// ErrFull means a chunk does not fit: seal this pack and start another.
	ErrFull = errors.New("pack: full")
	// ErrSealed means a chunk was added after Seal and before Reset.
	ErrSealed = errors.New("pack: already sealed")
	// ErrEmpty means Seal was called on a pack without chunks.
	ErrEmpty = errors.New("pack: no chunks")
)

// Hash is the SHA-256 identity of a chunk. Its text form is lowercase hex.
type Hash [sha256.Size]byte

// Sum returns the hash of data.
func Sum(data []byte) Hash { return sha256.Sum256(data) }

// ParseHash parses the text form of a Hash.
func ParseHash(s string) (Hash, error) {
	var h Hash
	err := parseHex(h[:], s, "hash")
	return h, err
}

func (h Hash) String() string { return hex.EncodeToString(h[:]) }

// MarshalText implements encoding.TextMarshaler.
func (h Hash) MarshalText() ([]byte, error) { return []byte(h.String()), nil }

// UnmarshalText implements encoding.TextUnmarshaler.
func (h *Hash) UnmarshalText(b []byte) error {
	v, err := ParseHash(string(b))
	if err == nil {
		*h = v
	}
	return err
}

// ID names a pack: 128 random bits. Its text form is lowercase hex. The zero
// ID is never valid.
type ID [16]byte

// NewID returns a random ID.
func NewID() ID {
	var id ID
	_, _ = rand.Read(id[:]) // never fails since Go 1.24
	return id
}

// ParseID parses the text form of an ID.
func ParseID(s string) (ID, error) {
	var id ID
	if err := parseHex(id[:], s, "pack id"); err != nil {
		return ID{}, err
	}
	if id.IsZero() {
		return ID{}, fmt.Errorf("%w: zero pack id", ErrInvalid)
	}
	return id, nil
}

// IsZero reports whether id is unset.
func (id ID) IsZero() bool { return id == ID{} }

func (id ID) String() string { return hex.EncodeToString(id[:]) }

// MarshalText implements encoding.TextMarshaler.
func (id ID) MarshalText() ([]byte, error) { return []byte(id.String()), nil }

// UnmarshalText implements encoding.TextUnmarshaler.
func (id *ID) UnmarshalText(b []byte) error {
	v, err := ParseID(string(b))
	if err == nil {
		*id = v
	}
	return err
}

// parseHex accepts only the canonical form, so that one value never has two
// spellings and hence two object keys.
func parseHex(dst []byte, s, what string) error {
	if len(s) != 2*len(dst) {
		return fmt.Errorf("%w: %s has %d characters, want %d", ErrInvalid, what, len(s), 2*len(dst))
	}
	for i := range len(s) {
		if c := s[i]; (c < '0' || c > '9') && (c < 'a' || c > 'f') {
			return fmt.Errorf("%w: %s is not lowercase hex", ErrInvalid, what)
		}
	}
	_, err := hex.Decode(dst, []byte(s))
	return err
}

// Kind says what the chunks of a pack are.
type Kind uint8

const (
	// KindData packs hold file content.
	KindData Kind = 1
	// KindMeta packs hold checkpoint pages.
	KindMeta Kind = 2
)

func (k Kind) valid() bool { return k == KindData || k == KindMeta }

func (k Kind) String() string {
	switch k {
	case KindData:
		return "data"
	case KindMeta:
		return "meta"
	}
	return fmt.Sprintf("kind(%d)", uint8(k))
}

// Ref locates one chunk inside a pack.
type Ref struct {
	Hash Hash  `json:"hash"`
	Pack ID    `json:"pack"`
	Off  int64 `json:"off"` // from the start of the object
	Len  int64 `json:"len"`
}

// Validate checks that r could point into some valid pack. Refs decoded from
// storage must pass it before their lengths are trusted; ReadChunk and Plan
// call it themselves.
func (r Ref) Validate() error {
	switch {
	case r.Pack.IsZero():
		return fmt.Errorf("%w: ref without a pack id", ErrInvalid)
	case r.Len < 0 || r.Len > MaxChunkLen:
		return fmt.Errorf("%w: ref length %d", ErrInvalid, r.Len)
	case r.Off < HeaderSize || r.Off > MaxPackSize-(minPackSize-HeaderSize)-r.Len:
		return fmt.Errorf("%w: ref offset %d length %d", ErrInvalid, r.Off, r.Len)
	}
	return nil
}

// KeyPrefix returns the prefix shared by the keys of all packs of a space.
// The space name must already be validated.
func KeyPrefix(space string) string { return "spaces/" + space + "/v3/packs/" }

// Key returns the object key of a pack.
func Key(space string, id ID) string { return KeyPrefix(space) + id.String() }
