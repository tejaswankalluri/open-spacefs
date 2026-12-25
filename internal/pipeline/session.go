// Package pipeline implements the write path (architecture.md §5.2): dirty
// blocks are staged locally — in a bounded RAM pool that spills to a staging
// directory — and a bounded-parallel flusher uploads completed blocks to
// content-addressed keys. Sessions are keyed per file, never per OS handle:
// the NFS transport opens/closes a billy.File per kernel WRITE RPC (see
// specs/research/2026-08-25-go-nfs-write-validation.md), so all writable
// state lives here, behind path-keyed sessions.
package pipeline

import (
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math"
	"os"
	"path/filepath"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"github.com/tejaswankalluri/open-spacefs/internal/chunker"
	"github.com/tejaswankalluri/open-spacefs/proto"
)

// ErrNotStaged is returned by Session.ReadAt when a requested range must be
// served from the file's committed base data instead of staged state.
var ErrNotStaged = errors.New("pipeline: range not staged")

// ErrClosed is returned when operating on a released session or stopped component.
var ErrClosed = errors.New("pipeline: session closed")

type blockState uint8

const (
	blockDirty blockState = iota
	blockUploading
	blockUploaded
	// blockCommitted marks a staging block whose bytes are covered by a CDC
	// (v2) manifest commit. Unlike blockUploaded it carries no content key:
	// CDC chunks don't align with fixed staging blocks, so there is nothing
	// sound to record — but the bytes are committed, and rewrites re-dirty
	// through the shared WriteAt/Truncate path.
	blockCommitted
)

// block is one dirty unit. Bytes live either in buf (RAM) or, once spilled,
// at idx*blockSize in the session's spill file. Each mutation gives it a gen that no
// block of the session had before, so the flusher can detect a block that changed, or
// was dropped and written anew, while its upload was in flight.
type block struct {
	buf      []byte
	length   int64 // valid prefix of the block
	gen      uint32
	state    blockState
	stored   *Claim // of the uploaded content, set iff state==blockUploaded
	upGen    uint32 // gen captured by the successful upload
	resident bool
}

// become changes the state to one without an uploaded version.
func (b *block) become(state blockState) {
	b.state = state
	b.stored.Release()
	b.stored = nil
}

// Session is the staged write-state of one file. Safe for concurrent use.
// The zero value is not usable; obtain sessions via Staging.Open (v1
// fixed-block mode) or Staging.OpenCDC (CDC mode, T5-03+).
type Session struct {
	space     string
	uuid      string
	path      atomic.Value // string, the slash path in the space
	blockSize int64
	baseSize  int64 // committed size the overlay falls back against
	// cdc is nil in v1 mode. Set, the session commits v2 manifests through
	// CommitCDC and its fixed staging blocks are never flusher-uploaded
	// (their keys wouldn't match CDC chunks). Immutable after Open/OpenCDC.
	cdc *chunker.Options

	// backfill, when set, seeds a freshly-touched block with the committed
	// bytes it should inherit (partial overwrites inside existing files).
	// A non-nil error means nothing usable was loaded: the write fails unless
	// it replaces all of them.
	// lowWater is the smallest size any Truncate ever applied: committed
	// bytes at or beyond it were logically discarded and must not backfill.
	backfill atomic.Pointer[func(idx int64, dst []byte) error]
	lowWater atomic.Int64

	st     *Staging
	mu     sync.Mutex
	size   int64
	blocks map[int64]*block
	gens   uint32 // the last gen of a block
	spill  *os.File
	closed bool
	seq    uint64    // counts changes of the bytes, the size and the path
	mtime  time.Time // of the last change of the bytes or the size, or what a program has set
	// stored says that the bucket has everything. The spill file has another name
	// then, so that it is not kept if the daemon ends without cleaning up.
	stored bool
}

// SetBackfill installs the committed-data seeding hook (NFS layer). Must be
// called before the first write.
func (s *Session) SetBackfill(fn func(idx int64, dst []byte) error) {
	if fn == nil {
		s.backfill.Store(nil)
		return
	}
	s.backfill.Store(&fn)
}

// Space returns the session's space name.
func (s *Session) Space() string { return s.space }

// UUID returns the session's file UUID.
func (s *Session) UUID() string { return s.uuid }

// Path returns the slash path this session publishes the file under.
func (s *Session) Path() string { return s.path.Load().(string) }

// SetPath republishes the session under a new path (rename with an active
// write). The stored manifest picks the new path up at the next commit; a
// rename over a clean session rewrites the manifest immediately (see the NFS
// writer's rename flow).
func (s *Session) SetPath(p string) {
	s.mu.Lock()
	s.path.Store(p)
	s.seq++
	s.mu.Unlock()
}

// Seq returns a number that every change raises. A commit has everything only if it
// is still the same afterwards.
func (s *Session) Seq() uint64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.seq
}

// changed must be called before every change of the bytes or the size, under mu.
func (s *Session) changed() error {
	if s.stored && s.spill != nil {
		old := s.spillPath()
		s.stored = false
		if err := os.Rename(old, s.spillPath()); err != nil {
			s.stored = true
			return fmt.Errorf("pipeline: staging: %w", err)
		}
	}
	s.stored = false
	s.seq++
	s.mtime = time.Now()
	return nil
}

// Mtime returns when the file was changed last. It is zero if that was not here.
func (s *Session) Mtime() time.Time {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.mtime
}

// SetMtime sets it to what a program wants. The next change sets it again. A commit that
// runs may have the time before, so it does not count as having everything.
func (s *Session) SetMtime(t time.Time) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.mtime = t
	s.seq++
}

// sameTime reports whether a stored version has the time of the last change, if there was
// one here.
func (s *Session) sameTime(man *proto.Manifest) bool {
	t := s.Mtime()
	return t.IsZero() || t.Unix() == man.MtimeUnix
}

// mtimeUnix is Mtime for a manifest.
func (s *Session) mtimeUnix() int64 {
	if t := s.Mtime(); !t.IsZero() {
		return t.Unix()
	}
	return time.Now().Unix()
}

// MarkStored says that the bucket has everything up to seq.
func (s *Session) MarkStored(seq uint64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.seq != seq || s.stored || s.closed {
		return
	}
	old := s.spillPath()
	s.stored = true
	if s.spill != nil && os.Rename(old, s.spillPath()) != nil {
		s.stored = false // it is kept without need then
	}
}

// BlockSize returns the fixed block size staging was opened with.
// In CDC mode this is the chunking target: staging granularity only, with no
// fixed-block semantics attached to commits.
func (s *Session) BlockSize() int64 { return s.blockSize }

// IsCDC reports whether the session commits content-defined (v2) manifests.
func (s *Session) IsCDC() bool { return s.cdc != nil }

// Size returns the current logical EOF: max(base size, highest byte written,
// explicit truncate).
func (s *Session) Size() int64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.size
}

// FrozenBlock is the commit-time view of one staged block.
type FrozenBlock struct {
	Length int64
	Gen    uint32
	Key    string // uploaded content key; "" while dirty
	// Committed is set for blocks covered by an earlier CDC commit whose
	// bytes haven't changed since. stagedRanges skips them so idle
	// re-commits compose purely from the base manifest (no re-cutting).
	Committed bool
}

// FrozenView is a point-in-time snapshot of session state taken by
// Committer.Commit. Writes landing after the freeze belong to the next
// commit; block bytes composed during this commit are clamped to Size.
// LowWater carries the session's truncate low-water mark so CDC composition
// never inherits base bytes the application logically discarded (a v1
// blind spot: fixed composition reuses untouched base blocks even across a
// shrink-then-sparse-regrow).
type FrozenView struct {
	Size     int64
	BaseSize int64
	// LowWater is the smallest size any Truncate ever applied; base bytes at
	// or beyond it must not be inherited (read as zeros when unstaged).
	LowWater int64
	Blocks   map[int64]FrozenBlock
}

// DirtyCount reports how many blocks in the view hold uncommitted bytes.
func (fv *FrozenView) DirtyCount() int {
	n := 0
	for _, fb := range fv.Blocks {
		if fb.Key == "" {
			n++
		}
	}
	return n
}

// freeze captures a consistent view under the session lock. It is nil for a closed
// session: without its blocks, the old ones would be taken.
func (s *Session) freeze() *FrozenView {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return nil
	}
	fv := &FrozenView{
		Size:     s.size,
		BaseSize: s.baseSize,
		LowWater: s.lowWater.Load(),
		Blocks:   make(map[int64]FrozenBlock, len(s.blocks)),
	}
	for idx, b := range s.blocks {
		fb := FrozenBlock{Length: b.length, Gen: b.gen}
		if b.state == blockUploaded {
			fb.Key = b.stored.Key()
		}
		if b.state == blockCommitted {
			fb.Committed = true
		}
		fv.Blocks[idx] = fb
	}
	return fv
}

func (s *Session) nextGen() uint32 {
	s.gens++
	return s.gens
}

// uploadedIfGen returns a claim to the block's uploaded version only if it is still
// the upload made at generation gen — i.e., no rewrite/truncate touched it since.
func (s *Session) uploadedIfGen(idx int64, gen uint32) *Claim {
	s.mu.Lock()
	defer s.mu.Unlock()
	b := s.blocks[idx]
	if b == nil || b.state != blockUploaded || b.upGen != gen {
		return nil
	}
	return b.stored.again()
}

// BlockGen exposes a block's mutation generation so callers can dedupe work
// per generation without touching session internals.
func (s *Session) BlockGen(idx int64) uint32 {
	s.mu.Lock()
	defer s.mu.Unlock()
	b := s.blocks[idx]
	if b == nil {
		return 0
	}
	return b.gen
}

// backfillLen reports how many committed bytes block idx should inherit:
// the committed extent of the block, clipped to the smallest truncate ever
// applied (bytes at or beyond a shrink were logically discarded).
func (s *Session) backfillLen(idx int64) int64 {
	start := idx * s.blockSize
	committedEnd := s.baseSize - start // may be negative for blocks past EOF
	if committedEnd <= 0 {
		return 0
	}
	end := committedEnd
	if lw := s.lowWater.Load(); lw-start < end {
		end = lw - start
	}
	if end > s.blockSize {
		end = s.blockSize
	}
	return end
}

// spillPath is where this session's spilled blocks live (ADR-014).
func (s *Session) spillPath() string {
	name := s.uuid + ".staging"
	if s.stored {
		name += storedSuffix
	}
	return filepath.Join(s.st.opts.Dir, "spaces", s.space, name)
}

const storedSuffix = ".stored"

func (s *Session) spillOpen() (*os.File, error) {
	if s.spill != nil {
		return s.spill, nil
	}
	p := s.spillPath()
	if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
		return nil, fmt.Errorf("pipeline: mkdir staging: %w", err)
	}
	f, err := os.OpenFile(p, os.O_RDWR|os.O_CREATE, 0o600)
	if err != nil {
		return nil, fmt.Errorf("pipeline: open staging %s: %w", p, err)
	}
	s.spill = f
	return f, nil
}

// grow reserves a buffer able to hold [0,want) of a block, charging the
// staging pool for the delta. Returns the (possibly same) slice. What is behind the
// length of the block is zeros, also if a longer version was there before.
func (s *Session) grow(b *block, want int64) ([]byte, error) {
	if int64(cap(b.buf)) >= want {
		// Store the extended view. copy(nb, b.buf) on the next realloc uses
		// len, not b.length; a returned-only reslice dropped the 96–128 KiB
		// NFS write (cmp char 98305) when cap next doubled to 256 KiB.
		b.buf = b.buf[:want]
		if want > b.length {
			clear(b.buf[b.length:])
		}
		return b.buf, nil
	}
	// Grow geometrically but never past the block size: tiny appends should
	// not each cost a full 4 MiB of pool.
	next := int64(cap(b.buf)) * 2
	if next < 4096 {
		next = 4096
	}
	for next < want {
		next *= 2
	}
	if next > s.blockSize {
		next = s.blockSize
	}
	nb := make([]byte, want, next)
	copy(nb, b.buf[:b.length])
	s.st.take(int64(cap(nb)) - int64(cap(b.buf)))
	b.buf = nb
	b.resident = true
	return nb, nil
}

// blockForWrite returns block idx for a write of [bo, bo+want).
func (s *Session) blockForWrite(idx, bo, want int64) (*block, error) {
	b := s.blocks[idx]
	if b == nil {
		b = &block{resident: true, gen: s.nextGen()}
		s.blocks[idx] = b
		// First touch of this block in an existing file: inherit the
		// committed bytes below the low-water mark so partial overwrites
		// preserve their surroundings (dense zeros would clobber them).
		if fn := s.backfill.Load(); fn != nil {
			if n := s.backfillLen(idx); n > 0 {
				buf, err := s.grow(b, n)
				if err != nil {
					return nil, err
				}
				// Seeded bytes are valid staged data: track them so reads,
				// snapshots and spill see the full inherited prefix.
				b.length = n
				if ferr := (*fn)(idx, buf); ferr != nil {
					b.length = 0
					if bo > 0 || want < n { // zeros would take the place of the rest
						s.dropBlockLocked(idx, b)
						return nil, fmt.Errorf("pipeline: %s#%d: read what is around the change: %w", s.uuid, idx, ferr)
					}
				}
			}
		}
		return b, nil
	}
	if !b.resident {
		// Bring spilled bytes back into RAM before mutating them.
		f, err := s.spillOpen()
		if err != nil {
			return nil, err
		}
		nb := make([]byte, b.length)
		if _, err := f.ReadAt(nb, idx*s.blockSize); err != nil && !errors.Is(err, io.EOF) {
			return nil, fmt.Errorf("pipeline: spill readback %s#%d: %w", s.uuid, idx, err)
		}
		s.st.take(int64(cap(nb)))
		b.buf = nb
		b.resident = true
	}
	return b, nil
}

// spillLocked moves a block's bytes out of RAM into the spill file.
func (s *Session) spillLocked(b *block, idx int64) error {
	data := b.buf[:b.length]
	f, err := s.spillOpen()
	if err != nil {
		return err
	}
	if _, err := f.WriteAt(data, idx*s.blockSize); err != nil {
		return fmt.Errorf("pipeline: spill write %s#%d: %w", s.uuid, idx, err)
	}
	s.st.give(int64(cap(b.buf)))
	b.buf = nil
	b.resident = false
	return nil
}

// WriteAt stages p at absolute offset off, splitting across block boundaries.
// It returns the number of bytes accepted. Rewriting a block that was already
// uploaded re-dirties it (generation bump); the flusher re-uploads such
// blocks, keeping object-store content equal to the newest bytes.
func (s *Session) WriteAt(p []byte, off int64) (int64, error) {
	if off < 0 {
		return 0, fmt.Errorf("pipeline: negative offset %d", off)
	}
	if len(p) == 0 {
		return 0, nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return 0, ErrClosed
	}
	if err := s.changed(); err != nil {
		return 0, err
	}
	total := 0
	for total < len(p) {
		cur := off + int64(total)
		idx := cur / s.blockSize
		bo := cur - idx*s.blockSize
		want := int64(len(p) - total)
		if rem := s.blockSize - bo; want > rem {
			want = rem
		}
		b, err := s.blockForWrite(idx, bo, want)
		if err != nil {
			return int64(total), err
		}
		buf, err := s.grow(b, bo+want)
		if err != nil {
			return int64(total), err
		}
		copy(buf[bo:], p[total:total+int(want)])
		if bo+want > b.length {
			b.length = bo + want
		}
		b.gen = s.nextGen()
		if b.state != blockDirty {
			// An uploaded (or in-flight) version is no longer current.
			b.become(blockDirty)
		}
		total += int(want)
		if off+int64(total) > s.size {
			s.size = off + int64(total)
		}
	}
	s.st.maybeSpill(s)
	return int64(total), nil
}

// ReadAt serves the staged view of [off, off+n): dirty/uploaded bytes take
// precedence; unwritten extension area beyond the committed base size reads
// as zeros; anything else yields ErrNotStaged after filling whatever prefix
// it could, signaling the caller to fall through to the committed data.
func (s *Session) ReadAt(p []byte, off int64) (int, error) {
	if off < 0 {
		return 0, fmt.Errorf("pipeline: negative offset %d", off)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return 0, ErrClosed
	}
	total := 0
	for total < len(p) {
		cur := off + int64(total)
		if cur >= s.size {
			break
		}
		idx := cur / s.blockSize
		bo := cur - idx*s.blockSize
		span := int64(len(p) - total)
		if rem := s.size - cur; span > rem {
			span = rem
		}

		b := s.blocks[idx]
		switch {
		case b != nil && b.length > bo:
			// Serve the staged prefix of this block, possibly shortening the
			// span so the remainder is decided on the next iteration.
			have := b.length - bo
			if span > have {
				span = have
			}
			data, err := s.bytesLocked(b, idx)
			if err != nil {
				return total, err
			}
			copy(p[total:], data[bo:bo+span])
		case cur >= s.baseSize:
			// Extension hole: never committed, never written → zeros. The next
			// block may have bytes.
			span = min(span, s.blockSize-bo)
			clear(p[total : total+int(span)])
		default:
			return total, fmt.Errorf("pipeline: block %d: %w", idx, ErrNotStaged)
		}
		total += int(span)
	}
	if total < len(p) {
		return total, io.EOF
	}
	return total, nil
}

// bytesLocked returns the authoritative bytes of a block, reading through
// the spill file when the block was evicted from the RAM pool.
func (s *Session) bytesLocked(b *block, idx int64) ([]byte, error) {
	if b.resident {
		return b.buf[:b.length], nil
	}
	f, err := s.spillOpen()
	if err != nil {
		return nil, err
	}
	out := make([]byte, b.length)
	if _, err := f.ReadAt(out, idx*s.blockSize); err != nil && !errors.Is(err, io.EOF) {
		return nil, fmt.Errorf("pipeline: spill read %s#%d: %w", s.uuid, idx, err)
	}
	return out, nil
}

// DirtyBlocks returns indexes of blocks holding staged bytes, ascending.
func (s *Session) DirtyBlocks() []int64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]int64, 0, len(s.blocks))
	for idx, b := range s.blocks {
		if b.length > 0 {
			out = append(out, idx)
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i] < out[j] })
	return out
}

// CompleteBlocks returns dirty indexes whose bytes fill an entire block —
// eligible for immediate upload (the tail block usually completes at commit).
// CDC sessions report none: fixed-block uploads would land under keys no v2
// manifest references (orphans), so CDC chunks upload once, at commit time.
func (s *Session) CompleteBlocks() []int64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.cdc != nil {
		return nil
	}
	var out []int64
	for idx, b := range s.blocks {
		if b.length == s.blockSize && b.state == blockDirty {
			out = append(out, idx)
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i] < out[j] })
	return out
}

// UploadedKey reports the content key of an uploaded block version, provided
// the block has not been re-dirtied since.
func (s *Session) UploadedKey(idx int64) (string, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	b := s.blocks[idx]
	if b == nil || b.state != blockUploaded {
		return "", false
	}
	return b.stored.Key(), true
}

// Truncate adjusts the logical size. Blocks wholly past the new size are
// dropped; a block straddling the boundary is cut and re-dirtied, since any
// uploaded version of it is no longer current. Extending only moves the EOF:
// the new span is served as zeros (or committed base data) until written.
// The low-water mark records the shrink so backfill never resurrects
// discarded bytes.
func (s *Session) Truncate(n int64) error {
	if n < 0 {
		return fmt.Errorf("pipeline: negative truncate %d", n)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return ErrClosed
	}
	if err := s.changed(); err != nil {
		return err
	}
	for {
		lw := s.lowWater.Load()
		if n >= lw || s.lowWater.CompareAndSwap(lw, n) {
			break
		}
	}
	for idx, b := range s.blocks {
		if idx*s.blockSize >= n {
			s.dropBlockLocked(idx, b)
		}
	}
	if b := s.blocks[n/s.blockSize]; b != nil {
		cut := n % s.blockSize
		if cut < b.length {
			b.length = cut
			b.gen = s.nextGen()
			if b.state != blockDirty {
				b.become(blockDirty)
			}
		}
	}
	s.size = n
	return nil
}

// Reset forgets all changes up to seq. If there were others since, it does nothing. size
// is that of the committed version.
func (s *Session) Reset(size int64, seq uint64) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.seq != seq {
		return false
	}
	s.seq++
	for idx, b := range s.blocks {
		s.dropBlockLocked(idx, b)
	}
	s.size, s.baseSize = size, size
	s.lowWater.Store(math.MaxInt64)
	s.mtime = time.Time{}
	return true
}

// dropBlockLocked frees a block entirely. Spilled bytes are not punched out;
// the whole spill file dies with the session.
func (s *Session) dropBlockLocked(idx int64, b *block) {
	if b.resident {
		s.st.give(int64(cap(b.buf)))
	}
	b.stored.Release()
	delete(s.blocks, idx)
}

// snapshot copies the current bytes of one block for upload. ok is false when
// the block vanished or holds no bytes; gen lets MarkUploaded detect races
// with concurrent writes.
func (s *Session) snapshot(idx int64) (data []byte, gen uint32, ok bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	b := s.blocks[idx]
	if b == nil || b.length == 0 {
		return nil, 0, false
	}
	raw, err := s.bytesLocked(b, idx)
	if err != nil {
		slog.Error("pipeline: staged bytes cannot be read", "err", err)
		return nil, 0, false
	}
	cp := make([]byte, len(raw))
	copy(cp, raw)
	return cp, b.gen, true
}

// markUploaded records a successful upload. It reports whether the block was
// mutated while the upload ran (gen mismatch): callers must re-enqueue such
// blocks so the object store ends up matching the newest bytes. The session takes a
// claim of its own.
func (s *Session) markUploaded(idx int64, gen uint32, uploaded *Claim) (restaged bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	b := s.blocks[idx]
	if b == nil {
		return false // truncated away mid-flight; nothing to record
	}
	if b.gen != gen {
		return true
	}
	uploaded = uploaded.again() // before the old one ends, which can be the same
	b.become(blockUploaded)
	b.stored = uploaded
	b.upGen = gen
	return false
}

// markCommitted records that a CDC commit covered block idx at generation
// gen: its bytes now match the published manifest. A gen mismatch (rewrite
// raced the commit) leaves the block dirty for the next round. Unlike
// markUploaded it records no key — CDC chunks don't align with staging
// blocks — and v1 composition treats committed blocks as dirty (Key stays
// empty), so mixed-mode use stays sound.
func (s *Session) markCommitted(idx int64, gen uint32) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	b := s.blocks[idx]
	if b == nil || b.gen != gen {
		return false
	}
	b.become(blockCommitted)
	return true
}

// stagedGens snapshots mutation generations of blocks holding staged bytes
// (length > 0), for freeze validation across slow compose/upload phases.
func (s *Session) stagedGens() map[int64]uint32 {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make(map[int64]uint32, len(s.blocks))
	for idx, b := range s.blocks {
		if b.length > 0 {
			out[idx] = b.gen
		}
	}
	return out
}

// Release frees all staged state for this file (buffers, pool charge, spill
// file). Called after the manifest commit landed or the write was discarded;
// crash-left spill files are swept separately on mount (T3-03).
func (s *Session) Release() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return nil
	}
	s.closed = true
	for idx, b := range s.blocks {
		s.dropBlockLocked(idx, b)
	}
	var err error
	if s.spill != nil {
		err = s.spill.Close()
		s.spill = nil
		if rmErr := os.Remove(s.spillPath()); rmErr != nil && !os.IsNotExist(rmErr) && err == nil {
			err = rmErr
		}
	}
	return err
}
