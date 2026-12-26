// Package pack implements the immutable container format that holds many
// chunks in one object (ADR-020). It is pure format code: it performs no
// network access and does not import the store.
//
// Packs are stored under the key spaces/{space}/v3/packs/{id}, where id is the
// pack ID as 32 lowercase hex digits.
//
// # Trailer, the same in every version
//
// All integers are little-endian and unsigned. The last 48 bytes of a pack:
//
//	0  32  SHA-256 of (footer | trailer bytes 32..48)
//	32  4  footer length in bytes, 1..4 MiB
//	36  2  format version
//	38  2  reserved, zero
//	40  8  magic "OSFSPEND"
//
// The footer ends where the trailer starts. These fields, their places, the
// 4 MiB bound and what the checksum covers are frozen: every later version
// keeps them, so any reader can tell a damaged pack from one written by a
// newer build. Everything else may change with the version.
//
// # Byte layout, version 1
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
// Chunks start at offset 16 and are stored back to back in footer order, with
// no padding and no gaps.
//
// Footer, 24 + 48*count bytes, directly after the last chunk:
//
//	0   1  kind, same as the header
//	1   3  reserved, zero
//	4   4  count: number of entries, 1..16384
//	8  16  pack ID
//	24  48*count entries, each:
//	       0  32  SHA-256 of the logical bytes
//	       32  4  offset of the stored bytes from the start of the object
//	       36  4  stored length, 0..4 MiB + 64 KiB (4259840)
//	       40  4  logical length, 0..4 MiB (4194304)
//	       44  1  codec (compression), 0 = none
//	       45  1  cipher (encryption), 0 = none
//	       46  2  reserved, zero
//
// The logical bytes of a chunk are its plain content. The stored bytes are what
// the pack holds after compression and then encryption. The hash is always of
// the logical bytes, so a chunk keeps its identity however it is stored. The
// extra 64 KiB of stored length leaves room for codec and cipher overhead.
// Version 1 defines no codec and no cipher: writers write zero for both, and
// the stored length equals the logical length.
//
// An object is at most 64 MiB (67108864 bytes) for a reader. Builders stop at
// 16 MiB (16777216 bytes), header, footer and trailer included.
//
// # Reader rules
//
// A reader applies rules 1 to 4 in order and stops at the first that fails.
// Rules 5 and 6 have no order: a footer that breaks both may give either error.
//
//  1. An object over 64 MiB is ErrUnsupported, without reading it. One too
//     short to hold a trailer and a footer is ErrCorrupt.
//  2. A wrong trailer magic, or a footer length outside 1..4 MiB or larger than
//     the object allows, is ErrCorrupt.
//  3. A checksum mismatch is ErrCorrupt. From here on the footer and trailer
//     are what some writer meant to write.
//  4. An unknown version, or a reserved trailer bit, is ErrUnsupported.
//  5. In the footer, an unknown kind, codec or cipher, a reserved bit, or a
//     count or length over its limit is ErrUnsupported.
//  6. Any other contradiction is ErrCorrupt: a footer that is not a whole
//     number of entries or disagrees with its count, another pack's ID, stored
//     and logical lengths that differ without a codec or cipher, a repeated
//     hash, or a wrong offset. The first entry starts at offset 16, each later
//     one where the previous ends, and the last ends where the footer starts.
//
// ErrUnsupported therefore means "upgrade", never "damaged": such a pack must
// not be deleted or repaired. Rule 6 leaves exactly one valid encoding of a
// chunk sequence, without overlaps, gaps or stray data.
//
// For that to hold, a newer build must never write a version 1 footer that
// breaks rule 6. New kinds, codecs and ciphers may be added within version 1
// only if the footer keeps its shape. Any change to the size or shape of the
// footer, its fixed part or its entries must raise the version.
//
// The header is outside the checksum. Readers work from the tail and normally
// never see it; it is compared with the footer only when the bytes given to
// ParseTail reach back to offset 0, as they do for small packs and in Verify.
// Any difference is ErrCorrupt.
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
	// MaxChunkLen is the largest logical chunk length (the FastCDC maximum).
	MaxChunkLen = 4 << 20
	// MaxStoredLen is the largest stored chunk length, leaving room for the
	// overhead of a future codec and cipher.
	MaxStoredLen = MaxChunkLen + 64<<10
	// MaxChunks caps the entries in one pack, and so the footer (768 KiB).
	MaxChunks = 1 << 14
	// MaxPackSize is the largest object a reader accepts. It is above
	// TargetSize so the target can grow without a format change.
	MaxPackSize = 64 << 20
	// HeaderSize is the offset of the first chunk.
	HeaderSize = 16
	// MinTail is the shortest tail ParseTail can work with: the trailer.
	MinTail = trailerSize

	version = 1

	// Frozen for all versions.
	trailerSize    = 48
	maxFrameFooter = 4 << 20

	checksumSize   = sha256.Size
	footerBaseSize = 24
	entrySize      = 48
	overhead       = HeaderSize + footerBaseSize + trailerSize
	minPackSize    = overhead + entrySize

	headerMagic  = "OSFSPACK"
	trailerMagic = "OSFSPEND"
)

var (
	// ErrCorrupt means the bytes are damaged or were never a pack, or a chunk
	// does not match its hash. Reading the same bytes again will not help.
	ErrCorrupt = errors.New("pack: corrupt")
	// ErrUnsupported means the pack or ref uses a feature or exceeds a limit
	// of this build, as one from a newer build may. It is not damaged.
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

// MarshalText implements encoding.TextMarshaler. It fails for the zero ID,
// which UnmarshalText would refuse to read back.
func (id ID) MarshalText() ([]byte, error) {
	if id.IsZero() {
		return nil, fmt.Errorf("%w: zero pack id", ErrInvalid)
	}
	return []byte(id.String()), nil
}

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

// Codec says how a chunk is compressed.
type Codec uint8

// CodecNone stores chunks uncompressed. No other codec is defined yet.
const CodecNone Codec = 0

// Cipher says how a chunk is encrypted.
type Cipher uint8

// CipherNone stores chunks unencrypted. No other cipher is defined yet.
const CipherNone Cipher = 0

// Ref locates one chunk inside a pack and says how it is stored there, so that
// it can be read without the pack's footer.
type Ref struct {
	Hash      Hash   `json:"hash"` // of the logical bytes
	Pack      ID     `json:"pack"`
	Off       int64  `json:"off"`        // of the stored bytes, from the start of the object
	StoredLen int64  `json:"stored_len"` // bytes to read from the object
	Len       int64  `json:"len"`        // logical length, once decoded
	Codec     Codec  `json:"codec"`
	Cipher    Cipher `json:"cipher"`
}

// Validate checks that this build can read r and that r could point into a
// valid pack. It returns ErrUnsupported for a codec, cipher, length or offset
// beyond this build, and ErrInvalid for a ref no build would write. Refs
// decoded from storage must pass it before their lengths are trusted;
// ReadChunk and Plan call it themselves.
func (r Ref) Validate() error {
	switch {
	case r.Pack.IsZero():
		return fmt.Errorf("%w: ref without a pack id", ErrInvalid)
	case r.Len < 0 || r.StoredLen < 0 || r.Off < HeaderSize:
		return fmt.Errorf("%w: ref offset %d, stored length %d, length %d", ErrInvalid, r.Off, r.StoredLen, r.Len)
	case r.Codec != CodecNone || r.Cipher != CipherNone:
		return fmt.Errorf("%w: ref codec %d, cipher %d", ErrUnsupported, r.Codec, r.Cipher)
	case r.Len > MaxChunkLen || r.StoredLen > MaxStoredLen ||
		r.Off > MaxPackSize-(minPackSize-HeaderSize)-r.StoredLen:
		return fmt.Errorf("%w: ref offset %d, stored length %d, length %d", ErrUnsupported, r.Off, r.StoredLen, r.Len)
	case r.StoredLen != r.Len:
		return fmt.Errorf("%w: untransformed ref with stored length %d, length %d", ErrInvalid, r.StoredLen, r.Len)
	}
	return nil
}

// KeyPrefix returns the prefix shared by the keys of all packs of a space.
// The space name must already be validated.
func KeyPrefix(space string) string { return "spaces/" + space + "/v3/packs/" }

// Key returns the object key of a pack.
func Key(space string, id ID) string { return KeyPrefix(space) + id.String() }

// ObjectSize returns the size of a pack with so many chunks, which have so many bytes
// together as they are stored.
func ObjectSize(chunks int, stored int64) int64 { return overhead + int64(chunks)*entrySize + stored }
