package metalog

import (
	"crypto/rand"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"slices"
	"strings"

	"github.com/tejaswankalluri/open-spacefs/internal/pack"
)

// Limits. The ones in the first group are part of format version 1.
const (
	// MaxBody is the largest segment body.
	MaxBody = 16 << 20
	// MaxTxns is the most transactions one segment holds.
	MaxTxns = 1 << 16
	// MaxInlineChunk is the largest payload of one inline chunk.
	MaxInlineChunk = 64 << 10
	// MaxInlineBytes is the most inline payload one segment holds.
	MaxInlineBytes = 1 << 20
	// MaxInlineChunks is the most inline chunks one segment holds.
	MaxInlineChunks = 1 << 14
	// MaxChunks is the most chunks one Content or one page lists. A longer
	// file stores its list in pages, see SplitPages.
	MaxChunks = 1 << 15
	// MaxPages is the most pages one Content lists.
	MaxPages = 1 << 12
	// MaxLegacyChunk is the largest v1/v2 block.
	MaxLegacyChunk = 64 << 20
	// MaxName is the longest entry name in bytes.
	MaxName = 255
	// MaxTarget is the longest symlink target in bytes.
	MaxTarget = 4096
	// MaxMode is the highest mode value: permission, setuid, setgid and
	// sticky bits.
	MaxMode = 0o7777

	// RootIno is the inode of the top directory. It always exists.
	RootIno = 1

	maxNumber = 1<<63 - 1 // inodes and versions fit a signed SQLite integer
)

var (
	// ErrCorrupt means stored bytes are damaged or contradict themselves.
	ErrCorrupt = errors.New("metalog: corrupt")
	// ErrUnsupported means an intact object uses something this build does not
	// know. Upgrade; never skip, repair or delete it.
	ErrUnsupported = errors.New("metalog: unsupported format")
	// ErrNoLog means the space has no ROOT.
	ErrNoLog = errors.New("metalog: space has no metadata log")
	// ErrNeedCheckpoint means the segments after the state's position may have
	// been deleted. Load the checkpoint named by ROOT into the State, replacing
	// all it holds in one atomic step. An open Log then goes on from there.
	ErrNeedCheckpoint = errors.New("metalog: state is behind the truncated log, load a checkpoint")
	// ErrGap means a segment is missing although it was never truncated. The Log
	// commits nothing until the segment is back, or a checkpoint from behind the gap
	// was loaded into the State.
	ErrGap = errors.New("metalog: gap in the log")
	// ErrForked means a segment does not continue the history the state holds,
	// or that the state belongs to another log.
	ErrForked = errors.New("metalog: segment does not continue this history")
	// ErrDiverged means a record does not fit the state it is applied to.
	ErrDiverged = errors.New("metalog: record does not fit the state")
	// ErrWriterReused means another process commits under this Log's writer id,
	// as after a virtual machine was forked. Open a new Log with a new stream.
	ErrWriterReused = errors.New("metalog: writer id is used by another process")
	// ErrOutcomeUnknown means a transaction may or may not be in the log, now
	// or later. Submit it again with the same TxnID and Resubmit to find out.
	ErrOutcomeUnknown = errors.New("metalog: commit outcome unknown")
	// ErrNotLoaded means that a partly loaded State cannot answer. It comes as a
	// *NotLoadedError.
	ErrNotLoaded = errors.New("metalog: this part of the state is not loaded")
	// ErrOutOfOrder means that an earlier transaction of the stream failed and
	// has to be submitted again before this one, which was not sent. See Submit.
	ErrOutOfOrder = errors.New("metalog: an earlier transaction of the stream failed")
	// ErrTxnSettled means that Settled was called for a transaction, by whoever
	// noted its outcome. It may have landed; this submission changed nothing. It
	// is no RejectError.
	ErrTxnSettled = errors.New("metalog: transaction was already settled")
	// ErrClosed means the Log was closed.
	ErrClosed = errors.New("metalog: log closed")
	// ErrRootChanged means another writer updated ROOT first.
	ErrRootChanged = errors.New("metalog: root changed")
	// ErrClock means that nobody can say for sure what time it is: the server did
	// not tell, or it and the local clock disagree. Nothing may be deleted then.
	ErrClock = errors.New("metalog: the time is not certain")
	// ErrTooEarly means that segments below the log floor must be kept for now.
	ErrTooEarly = errors.New("metalog: too early to truncate the log")
)

// Reasons to reject one transaction. They arrive wrapped in a *RejectError.
var (
	ErrInvalid     = errors.New("metalog: invalid operation")
	ErrTooLarge    = errors.New("metalog: transaction does not fit one segment")
	ErrInodeExists = errors.New("metalog: inode number is taken")
	ErrNotFound    = errors.New("metalog: not found")
	ErrNotDir      = errors.New("metalog: not a directory")
	ErrNotEmpty    = errors.New("metalog: directory not empty")
	ErrChanged     = errors.New("metalog: file has content the writer has not seen")
	ErrCycle       = errors.New("metalog: directory would become its own descendant")
	ErrPackExists  = errors.New("metalog: pack is already in the log")
	ErrPackNotLive = errors.New("metalog: content refers to a pack that is not live")
	ErrPackState   = errors.New("metalog: pack state does not allow this")
	ErrStreamInUse = errors.New("metalog: stream has transactions that are not settled")
)

// RejectError reports that one transaction was refused. Nothing of it is in
// the log and nothing will be.
type RejectError struct {
	Op  int // index of the refused operation, or -1
	Err error
}

func (e *RejectError) Error() string {
	if e.Op < 0 {
		return fmt.Sprintf("metalog: transaction rejected: %v", e.Err)
	}
	return fmt.Sprintf("metalog: transaction rejected at operation %d: %v", e.Op, e.Err)
}

func (e *RejectError) Unwrap() error { return e.Err }

// ID is 128 random bits. Its text form is lowercase hex.
type ID [16]byte

// NewID returns a random ID.
func NewID() ID {
	var id ID
	_, _ = rand.Read(id[:]) // never fails since Go 1.24
	return id
}

// IsZero reports whether id is unset.
func (id ID) IsZero() bool { return id == ID{} }

func (id ID) String() string { return hex.EncodeToString(id[:]) }

// MarshalText implements encoding.TextMarshaler.
func (id ID) MarshalText() ([]byte, error) { return []byte(id.String()), nil }

// UnmarshalText implements encoding.TextUnmarshaler. Like pack.ID it accepts
// only lowercase, so that a value has one spelling.
func (id *ID) UnmarshalText(b []byte) error {
	if len(b) != 2*len(id) || strings.ToLower(string(b)) != string(b) {
		return fmt.Errorf("%w: bad id %q", ErrInvalid, b)
	}
	if _, err := hex.Decode(id[:], b); err != nil {
		return fmt.Errorf("%w: bad id %q", ErrInvalid, b)
	}
	return nil
}

// TxnID identifies a transaction for good. See "Commit identity" in the
// package doc for how the caller must choose and store it.
type TxnID struct {
	Stream ID
	N      uint64
}

func (t TxnID) String() string { return fmt.Sprintf("%s/%d", t.Stream, t.N) }

// NewIno returns a random inode number. Machines need no coordination: with 1M
// live files a new number collides with probability 1e-13. For a Create use
// Log.NewIno. One with a number from here is as safe, but a partly loaded state has
// to look the number up in the checkpoint.
func NewIno() uint64 { return randomNumber(RootIno + 1) }

// NewVersion returns a random content version. Versions are only ever compared
// for equality, and only within one inode.
func NewVersion() uint64 { return randomNumber(1) }

func randomNumber(min uint64) uint64 {
	var b [8]byte
	for {
		_, _ = rand.Read(b[:])
		if n := binary.LittleEndian.Uint64(b[:]) & maxNumber; n >= min {
			return n
		}
	}
}

// FileType says what an inode is.
type FileType uint8

const (
	TypeFile    FileType = 1
	TypeDir     FileType = 2
	TypeSymlink FileType = 3
)

// Inode is one file, directory or symlink. There are no hard links, so its
// place in the tree is part of it.
type Inode struct {
	Ino    uint64
	Parent uint64 // 0 only for RootIno
	Name   string // empty only for RootIno
	Type   FileType
	Mode   uint32 // up to MaxMode
	Mtime  int64  // Unix nanoseconds

	// Files only. Content changes only together with Ver, so a State may skip
	// rewriting it when Ver is unchanged. The one exception is Tx.MoveContent.
	// An Inode that comes from a View has only Content.Size; see View.Content.
	Ver     uint64
	Origin  uint64 // for a conflict copy: the inode the writer meant to change
	Content Content

	Target string // symlinks only
}

// ChunkKind says where the bytes of a chunk are.
type ChunkKind uint8

const (
	// ChunkPacked is a range of a pack.
	ChunkPacked ChunkKind = 1
	// ChunkInline carries its bytes in the record.
	ChunkInline ChunkKind = 2
	// ChunkLegacy is a v1/v2 block, stored whole under the key
	// spaces/{space}/blocks/{hash}. Hash and Len say everything.
	ChunkLegacy ChunkKind = 3
)

// Chunk is one piece of a file. It has no embedded pack.Ref, so a chunk that
// is not in a pack cannot be mistaken for one or stored with a zero Ref.
type Chunk struct {
	Kind ChunkKind
	Hash pack.Hash // of the logical bytes
	Len  int64     // logical length, at least 1

	// ChunkPacked only.
	Pack      pack.ID
	Off       int64
	StoredLen int64
	Codec     pack.Codec
	Cipher    pack.Cipher

	Data []byte // ChunkInline only
}

// PackedChunk returns the chunk ref points to.
func PackedChunk(ref pack.Ref) Chunk {
	return Chunk{
		Kind: ChunkPacked, Hash: ref.Hash, Len: ref.Len,
		Pack: ref.Pack, Off: ref.Off, StoredLen: ref.StoredLen, Codec: ref.Codec, Cipher: ref.Cipher,
	}
}

// InlineChunk returns a chunk that carries data, which must not change later.
func InlineChunk(data []byte) Chunk {
	return Chunk{Kind: ChunkInline, Hash: pack.Sum(data), Len: int64(len(data)), Data: data}
}

// LegacyChunk returns the chunk of a v1/v2 block.
func LegacyChunk(h pack.Hash, length int64) Chunk {
	return Chunk{Kind: ChunkLegacy, Hash: h, Len: length}
}

// Ref returns the pack location. ok is false if the chunk is not in a pack.
func (c Chunk) Ref() (ref pack.Ref, ok bool) {
	if c.Kind != ChunkPacked {
		return pack.Ref{}, false
	}
	return pack.Ref{
		Hash: c.Hash, Pack: c.Pack, Off: c.Off, StoredLen: c.StoredLen, Len: c.Len,
		Codec: c.Codec, Cipher: c.Cipher,
	}, true
}

// validate checks c. ErrUnsupported marks what a newer build may write.
func (c Chunk) validate() error {
	if c.Kind != ChunkInline && c.Data != nil {
		return fmt.Errorf("%w: payload on a chunk that is not inline", ErrInvalid)
	}
	if c.Len < 1 {
		return fmt.Errorf("%w: chunk length %d", ErrInvalid, c.Len)
	}
	switch c.Kind {
	case ChunkPacked:
		ref, _ := c.Ref()
		return checkRef(ref)
	case ChunkInline:
		if c.Len > MaxInlineChunk {
			return fmt.Errorf("%w: inline chunk of %d bytes", ErrUnsupported, c.Len)
		}
		if int64(len(c.Data)) != c.Len || pack.Sum(c.Data) != c.Hash {
			return fmt.Errorf("%w: inline chunk does not match its hash and length", ErrInvalid)
		}
	case ChunkLegacy:
		if c.Len > MaxLegacyChunk {
			return fmt.Errorf("%w: legacy chunk of %d bytes", ErrUnsupported, c.Len)
		}
	default:
		return fmt.Errorf("%w: chunk kind %d", ErrUnsupported, c.Kind)
	}
	if ref := (Chunk{Pack: c.Pack, Off: c.Off, StoredLen: c.StoredLen, Codec: c.Codec, Cipher: c.Cipher}); !ref.noPack() {
		return fmt.Errorf("%w: pack location on a chunk that is not packed", ErrInvalid)
	}
	return nil
}

func (c Chunk) noPack() bool {
	return c.Pack.IsZero() && c.Off == 0 && c.StoredLen == 0 && c.Codec == 0 && c.Cipher == 0
}

// checkRef is ref.Validate with this package's errors.
func checkRef(ref pack.Ref) error {
	err := ref.Validate()
	switch {
	case err == nil && ref.Len == 0:
		return fmt.Errorf("%w: empty chunk", ErrInvalid)
	case errors.Is(err, pack.ErrUnsupported):
		return fmt.Errorf("%w: %w", ErrUnsupported, err)
	case err != nil:
		return fmt.Errorf("%w: %w", ErrInvalid, err)
	}
	return nil
}

// Content is what a file holds: either its chunks in file order, or, for a file
// with more than MaxChunks of them, pages that list the chunks. An empty file
// has neither.
type Content struct {
	Size   int64 // the sum of all chunk lengths
	Chunks []Chunk

	// Pages locate encoded chunk lists in meta packs, in file order. PagePacks
	// are all packs the listed chunks are in, sorted and without repeats, so
	// that commits and GC see every pack a file needs without reading pages.
	Pages     []Page
	PagePacks []pack.ID
}

// Page is one part of a chunk list that is stored on its own.
type Page struct {
	Ref pack.Ref // where the encoded list is
	// Len is how many bytes of the file its chunks hold, so that a reader finds
	// the page for an offset without reading the ones before.
	Len int64
}

// NewContent returns the Content of a file made of chunks.
func NewContent(chunks ...Chunk) Content {
	c := Content{Chunks: chunks}
	for _, ch := range chunks {
		c.Size += ch.Len
	}
	return c
}

// NewPagedContent returns the Content of a file whose chunk list was split with
// SplitPages. pages are all of its pages in order, with their Len from there and
// the places they were stored at.
func NewPagedContent(chunks []Chunk, pages []Page) Content {
	c := Content{Pages: pages}
	seen := map[pack.ID]struct{}{}
	for _, ch := range chunks {
		c.Size += ch.Len
		if ch.Kind == ChunkPacked {
			seen[ch.Pack] = struct{}{}
		}
	}
	for id := range seen {
		c.PagePacks = append(c.PagePacks, id)
	}
	slices.SortFunc(c.PagePacks, comparePacks)
	return c
}

func comparePacks(a, b pack.ID) int { return slices.Compare(a[:], b[:]) }

func (c *Content) validate() error {
	if len(c.Pages) == 0 {
		if len(c.PagePacks) > 0 {
			return fmt.Errorf("%w: page packs without pages", ErrInvalid)
		}
		if len(c.Chunks) > MaxChunks {
			return fmt.Errorf("%w: %d chunks, use pages above %d", ErrTooLarge, len(c.Chunks), MaxChunks)
		}
		var sum int64
		for i := range c.Chunks {
			if err := c.Chunks[i].validate(); err != nil {
				return fmt.Errorf("chunk %d: %w", i, err)
			}
			sum += c.Chunks[i].Len
		}
		if sum != c.Size {
			return fmt.Errorf("%w: size %d, chunks add up to %d", ErrInvalid, c.Size, sum)
		}
		return nil
	}
	if len(c.Chunks) > 0 || c.Size <= 0 {
		return fmt.Errorf("%w: paged content of size %d with %d direct chunks", ErrInvalid, c.Size, len(c.Chunks))
	}
	if len(c.Pages) > MaxPages {
		return fmt.Errorf("%w: %d pages", ErrTooLarge, len(c.Pages))
	}
	left := c.Size
	for i, p := range c.Pages {
		if err := checkRef(p.Ref); err != nil {
			return fmt.Errorf("page %d: %w", i, err)
		}
		if p.Len < 1 || p.Len > left {
			return fmt.Errorf("%w: page %d covers %d bytes of the last %d", ErrInvalid, i, p.Len, left)
		}
		left -= p.Len
	}
	if left > 0 {
		return fmt.Errorf("%w: no page covers the last %d of %d bytes", ErrInvalid, left, c.Size)
	}
	for i, id := range c.PagePacks {
		if id.IsZero() || i > 0 && comparePacks(c.PagePacks[i-1], id) >= 0 {
			return fmt.Errorf("%w: page packs are not sorted and distinct", ErrInvalid)
		}
	}
	return nil
}

// PackState is the life cycle of a pack. It only moves forward.
type PackState uint8

const (
	// PackLive packs may be referenced by new commits.
	PackLive PackState = 1
	// PackRetiring packs are being emptied; new commits must not use them.
	PackRetiring PackState = 2
	// PackDeleted packs may be gone from the bucket.
	PackDeleted PackState = 3
	// PackBarred packs were deleted before their owner announced them. They are
	// remembered for good, so that AddPack stays refused.
	PackBarred PackState = 4
)

// PackInfo describes one pack.
type PackInfo struct {
	ID    pack.ID
	Size  int64 // of the object
	Kind  pack.Kind
	State PackState
}

// checkName checks an entry name. Any bytes but '/' and NUL are allowed, as on
// Linux.
func checkName(name string) error {
	if name == "" || name == "." || name == ".." || len(name) > MaxName || strings.ContainsAny(name, "/\x00") {
		return fmt.Errorf("%w: name %q", ErrInvalid, name)
	}
	return nil
}

func checkNumber(what string, n, min uint64) error {
	if n < min || n > maxNumber {
		return fmt.Errorf("%w: %s %d", ErrInvalid, what, n)
	}
	return nil
}

// check checks the place of inode ino. Only the top directory has none.
func (p Place) check(ino uint64) error {
	if ino == RootIno {
		if p != (Place{}) {
			return fmt.Errorf("%w: the top directory at %+v", ErrInvalid, p)
		}
		return nil
	}
	return errors.Join(checkNumber("parent", p.Parent, RootIno), checkName(p.Name))
}

// validate checks everything about n that does not depend on a state. The root
// directory does not pass: it is never created by a record.
func (n *Inode) validate() error {
	if err := errors.Join(checkNumber("inode", n.Ino, RootIno+1), checkNumber("parent", n.Parent, RootIno), checkName(n.Name)); err != nil {
		return err
	}
	if n.Mode > MaxMode {
		return fmt.Errorf("%w: mode %o", ErrUnsupported, n.Mode)
	}
	if n.Type != TypeFile && (n.Ver != 0 || n.Origin != 0 || n.Content.Size != 0 || len(n.Content.Chunks)+len(n.Content.Pages)+len(n.Content.PagePacks) > 0) {
		return fmt.Errorf("%w: content on something that is not a file", ErrInvalid)
	}
	if n.Type != TypeSymlink && n.Target != "" {
		return fmt.Errorf("%w: target on something that is not a symlink", ErrInvalid)
	}
	switch n.Type {
	case TypeFile:
		if err := checkNumber("version", n.Ver, 1); err != nil {
			return err
		}
		if n.Origin > maxNumber || n.Origin == RootIno {
			return fmt.Errorf("%w: origin %d", ErrInvalid, n.Origin)
		}
		return n.Content.validate()
	case TypeDir:
	case TypeSymlink:
		if n.Target == "" || len(n.Target) > MaxTarget || strings.Contains(n.Target, "\x00") {
			return fmt.Errorf("%w: symlink target of %d bytes", ErrInvalid, len(n.Target))
		}
	default:
		return fmt.Errorf("%w: file type %d", ErrUnsupported, n.Type)
	}
	return nil
}
