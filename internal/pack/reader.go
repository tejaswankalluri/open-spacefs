package pack

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
)

// DefaultTailGuess is how much of the tail Open reads first. It covers the
// footers of packs with up to about 1360 chunks.
const DefaultTailGuess = 64 << 10

// ReaderAt reads ranges of one pack object. It follows the io.ReaderAt
// contract with a context added. io.EOF must mean the object really ends
// there; an interrupted transfer must return some other error, because
// io.EOF is reported to callers as ErrCorrupt and other errors are passed on.
type ReaderAt interface {
	ReadAt(ctx context.Context, p []byte, off int64) (int, error)
}

// WithoutContext adapts a local io.ReaderAt, such as a bytes.Reader.
func WithoutContext(r io.ReaderAt) ReaderAt { return plainReaderAt{r} }

type plainReaderAt struct{ r io.ReaderAt }

func (p plainReaderAt) ReadAt(ctx context.Context, b []byte, off int64) (int, error) {
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	return p.r.ReadAt(b, off)
}

// Index is the parsed footer of a pack. It is immutable, safe for concurrent
// use, and does not retain the bytes it was parsed from.
type Index struct {
	kind   Kind
	id     ID
	size   int64
	refs   []Ref
	byHash map[Hash]int
}

// ID returns the pack ID.
func (x *Index) ID() ID { return x.id }

// Kind returns the pack kind.
func (x *Index) Kind() Kind { return x.kind }

// Size returns the size of the whole object.
func (x *Index) Size() int64 { return x.size }

// Count returns the number of chunks.
func (x *Index) Count() int { return len(x.refs) }

// Refs returns a copy of all refs, in pack order.
func (x *Index) Refs() []Ref { return append([]Ref(nil), x.refs...) }

// Find returns the location of the chunk with the given hash.
func (x *Index) Find(h Hash) (Ref, bool) {
	i, ok := x.byHash[h]
	if !ok {
		return Ref{}, false
	}
	return x.refs[i], true
}

// ShortTailError is returned by ParseTail when the footer starts before the
// given bytes. Retrying with the last Need bytes of the object is enough.
type ShortTailError struct{ Need int64 }

func (e *ShortTailError) Error() string {
	return fmt.Sprintf("pack: footer needs the last %d bytes", e.Need)
}

// ParseTail parses the footer from tail, the last len(tail) bytes of an object
// of the given size stored under id. It needs no I/O, so a caller can feed it
// the result of a suffix range request, whose response also carries the size.
//
// It returns a *ShortTailError when tail is too short to hold the footer, and
// ErrCorrupt or ErrUnsupported when the pack is unusable.
func ParseTail(id ID, size int64, tail []byte) (*Index, error) {
	if id.IsZero() {
		return nil, fmt.Errorf("%w: zero pack id", ErrInvalid)
	}
	if size < minPackSize || size > MaxPackSize {
		return nil, corrupt("object size %d", size)
	}
	if int64(len(tail)) > size {
		return nil, fmt.Errorf("%w: tail of %d bytes for an object of %d", ErrInvalid, len(tail), size)
	}
	if len(tail) < trailerSize {
		return nil, &ShortTailError{Need: min(size, DefaultTailGuess)}
	}

	le := binary.LittleEndian
	trailer := tail[len(tail)-trailerSize:]
	if string(trailer[40:48]) != trailerMagic {
		return nil, corrupt("bad trailer magic")
	}
	if v := le.Uint16(trailer[36:]); v != version {
		return nil, fmt.Errorf("%w: version %d", ErrUnsupported, v)
	}
	if le.Uint16(trailer[38:]) != 0 {
		return nil, corrupt("reserved trailer bytes set")
	}
	footerLen := int64(le.Uint32(trailer[32:]))
	if footerLen < footerBaseSize+entrySize || footerLen > maxFooterSize ||
		(footerLen-footerBaseSize)%entrySize != 0 ||
		footerLen > size-HeaderSize-trailerSize {
		return nil, corrupt("footer length %d in an object of %d", footerLen, size)
	}
	need := footerLen + trailerSize
	if need > int64(len(tail)) {
		return nil, &ShortTailError{Need: need}
	}
	foot := tail[int64(len(tail))-need:]
	if sum := tailChecksum(foot); !bytes.Equal(sum[:], trailer[:checksumSize]) {
		return nil, corrupt("footer checksum mismatch")
	}

	x, err := parseFooter(id, size, foot[:footerLen])
	if err != nil {
		return nil, err
	}
	if int64(len(tail)) == size {
		var want [HeaderSize]byte
		if !bytes.Equal(appendHeader(want[:0], x.kind), tail[:HeaderSize]) {
			return nil, corrupt("bad header")
		}
	}
	return x, nil
}

// parseFooter validates a footer whose length is already known to be a whole
// number of entries within limits. It does not rely on the checksum.
func parseFooter(id ID, size int64, foot []byte) (*Index, error) {
	le := binary.LittleEndian
	kind := Kind(foot[0])
	if !kind.valid() {
		return nil, fmt.Errorf("%w: %s", ErrUnsupported, kind)
	}
	if foot[1]|foot[2]|foot[3] != 0 {
		return nil, corrupt("reserved footer bytes set")
	}
	// The length of foot bounds the allocations below, not the stored count.
	entries := foot[footerBaseSize:]
	count := len(entries) / entrySize
	if n := le.Uint32(foot[4:]); int64(n) != int64(count) {
		return nil, corrupt("count %d in a footer of %d entries", n, count)
	}
	if got := ID(foot[8:24]); got != id {
		return nil, corrupt("object %s holds pack %s", id, got)
	}

	x := &Index{
		kind:   kind,
		id:     id,
		size:   size,
		refs:   make([]Ref, count),
		byHash: make(map[Hash]int, count),
	}
	next := uint64(HeaderSize)
	for i := range x.refs {
		e := entries[i*entrySize:][:entrySize]
		h := Hash(e[:32])
		off, n := le.Uint64(e[32:]), le.Uint32(e[40:])
		if flags := le.Uint32(e[44:]); flags != 0 {
			return nil, fmt.Errorf("%w: chunk %d has flags %#x", ErrUnsupported, i, flags)
		}
		if n > MaxChunkLen {
			return nil, corrupt("chunk %d has length %d", i, n)
		}
		if off != next {
			return nil, corrupt("chunk %d at offset %d, want %d", i, off, next)
		}
		if _, dup := x.byHash[h]; dup {
			return nil, corrupt("chunk %d repeats hash %s", i, h)
		}
		next += uint64(n) // at most MaxChunks*MaxChunkLen in total: no overflow
		x.byHash[h] = i
		x.refs[i] = Ref{Hash: h, Pack: id, Off: int64(off), Len: int64(n)}
	}
	if end := uint64(size) - trailerSize - uint64(len(foot)); next != end {
		return nil, corrupt("chunks end at %d, footer starts at %d", next, end)
	}
	return x, nil
}

// Open reads and parses the footer of an object of the given size stored
// under id. It takes one read when the footer fits in the last guess bytes and
// two otherwise. A guess of zero or less means DefaultTailGuess.
func Open(ctx context.Context, r ReaderAt, id ID, size int64, guess int) (*Index, error) {
	if size < minPackSize || size > MaxPackSize {
		return nil, corrupt("object size %d", size)
	}
	if guess <= 0 {
		guess = DefaultTailGuess
	}
	tail := make([]byte, min(int64(max(guess, trailerSize)), size))
	if err := readFull(ctx, r, tail, size-int64(len(tail))); err != nil {
		return nil, fmt.Errorf("pack %s: read tail: %w", id, err)
	}
	x, err := ParseTail(id, size, tail)
	var short *ShortTailError
	if !errors.As(err, &short) {
		return x, err
	}
	// ParseTail has checked Need against the format limits and the size.
	full := make([]byte, short.Need)
	missing := len(full) - len(tail)
	copy(full[missing:], tail)
	if err := readFull(ctx, r, full[:missing], size-short.Need); err != nil {
		return nil, fmt.Errorf("pack %s: read footer: %w", id, err)
	}
	return ParseTail(id, size, full)
}

// ReadChunk reads one chunk and checks its hash.
func ReadChunk(ctx context.Context, r ReaderAt, ref Ref) ([]byte, error) {
	if err := ref.Validate(); err != nil {
		return nil, err
	}
	data := make([]byte, ref.Len)
	if err := readFull(ctx, r, data, ref.Off); err != nil {
		return nil, fmt.Errorf("pack %s: read chunk %s: %w", ref.Pack, ref.Hash, err)
	}
	if err := ref.Check(data); err != nil {
		return nil, err
	}
	return data, nil
}

// Check returns ErrCorrupt unless data is the chunk r refers to.
func (r Ref) Check(data []byte) error {
	if int64(len(data)) != r.Len {
		return corrupt("chunk %s in pack %s: got %d bytes, want %d", r.Hash, r.Pack, len(data), r.Len)
	}
	if got := Sum(data); got != r.Hash {
		return corrupt("chunk %s in pack %s: content hashes to %s", r.Hash, r.Pack, got)
	}
	return nil
}

// Verify checks every byte of a complete object: header, footer, and the hash
// of every chunk.
func Verify(id ID, object []byte) (*Index, error) {
	x, err := ParseTail(id, int64(len(object)), object)
	if err != nil {
		return nil, err
	}
	for _, ref := range x.refs {
		if err := ref.Check(object[ref.Off : ref.Off+ref.Len]); err != nil {
			return nil, err
		}
	}
	return x, nil
}

// readFull fills p from off. Reading nothing does no I/O.
func readFull(ctx context.Context, r ReaderAt, p []byte, off int64) error {
	if len(p) == 0 {
		return nil
	}
	n, err := r.ReadAt(ctx, p, off)
	switch {
	case n == len(p):
		return nil
	case err == nil:
		return fmt.Errorf("read %d of %d bytes at %d: %w", n, len(p), off, io.ErrUnexpectedEOF)
	case errors.Is(err, io.EOF):
		return corrupt("object ends before offset %d", off+int64(len(p)))
	}
	return err
}

func corrupt(format string, args ...any) error {
	return fmt.Errorf("%w: "+format, append([]any{ErrCorrupt}, args...)...)
}
