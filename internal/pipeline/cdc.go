// CDC commit path (M5, ADR-019): content-defined v2 manifests.
//
// POSIX offers no insert syscall — only overwrites and truncates — so a new
// stream differs from its base at exactly the staged ranges plus the size
// tail, never shifted. composeCDC exploits this: base chunks outside re-cut
// spans are reused verbatim (same key/len/off), while spans covering staged
// bytes (plus shrink straddles and extension tails) are cut fresh through the
// chunker and uploaded with PUT-skip on HEAD. Cost per commit is O(dirty +
// margins), not O(file size); quality loss vs a full re-stream is bounded to
// the chunks adjacent to each dirty region (streaming cuts are causal: after
// the first cut inside a span, later cuts match a full re-stream exactly).
//
// Memory stays bounded regardless of span size (ADR-014 ethos): span bytes
// stream through a temp file in the staging spill dir (swept wholesale with
// staging on mount, so crash debris is covered) into the chunker, and each
// emitted chunk uploads synchronously before the next is cut.
package pipeline

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"sort"

	"github.com/tejaswankalluri/open-spacefs/internal/chunker"
	"github.com/tejaswankalluri/open-spacefs/proto"
)

// errStaleFreeze aborts a compose attempt whose staged bytes moved
// underneath it; CommitCDC retries with a fresh freeze (bounded, like the
// CAS loop — sustained writes racing a commit surface as a conflict error
// for the sweeper to retry, exactly as v1 behaves under a competing writer).
var errStaleFreeze = errors.New("pipeline: staged bytes changed during the commit")

// cdcChunk is one resolved chunk with absolute file placement.
type cdcChunk struct {
	off    int64
	key    string
	length int64
}

// span is a half-open byte range of the frozen stream to re-cut.
type span struct{ start, end int64 }

// EnableCDC arms content-defined commit mode for CommitCDC: opts selects the
// chunk geometry (validated eagerly — the library validates lazily) and must
// use proto-legal sizes so composed manifests pass proto.Validate. The daemon
// does not call this in T5-03 (v1 default preserved); Commit without it is
// unaffected. Call before serving; not safe to interleave with commits.
func (c *Committer) EnableCDC(opts chunker.Options) error {
	ch, err := chunker.New(opts)
	if err != nil {
		return err
	}
	c.cdc = ch
	c.cdcOpts = opts
	return nil
}

// CommitCDC freezes the session and publishes a v2 manifest, uploading only
// chunks the store lacks (Stat-skip). Sessions stay live across commits like
// v1: writes landing after the freeze belong to the next commit. Journaling
// mirrors v1 (stage_block per PUT chunk; manifest_commit stays the registry's
// job), and superseded keys flow to the same grace-window GC.
func (c *Committer) CommitCDC(ctx context.Context, s *Session) (*CommitResult, error) {
	return c.CommitCDCWhile(ctx, ctx, s)
}

// CommitCDCWhile is to CommitCDC what CommitWhile is to Commit.
func (c *Committer) CommitCDCWhile(ctx, blocks context.Context, s *Session) (*CommitResult, error) {
	if c.cdc == nil {
		return nil, fmt.Errorf("pipeline: CDC commit without EnableCDC")
	}
	claims := claimSet{}
	defer claims.release()
	for attempt := 0; attempt < maxCommitAttempts; attempt++ {
		fv := s.freeze()
		if fv == nil {
			return nil, ErrClosed
		}
		remote, err := c.fetchManifest(ctx, s)
		if err != nil {
			return nil, err
		}
		baseVersion := int64(0)
		if remote != nil {
			baseVersion = remote.Version
		}
		chunks, err := c.composeCDC(blocks, s, fv, remote, claims)
		if err != nil {
			if errors.Is(err, errStaleFreeze) {
				continue
			}
			return nil, err
		}
		man := c.buildCDC(s, fv, baseVersion+1, chunks)
		if err := man.Validate(); err != nil {
			return nil, fmt.Errorf("pipeline: composed invalid CDC manifest: %w", err)
		}
		// No-op commit: composition matches what is stored.
		if remote != nil && sameContent(man, remote) && s.sameTime(remote) {
			c.gc.stored(remote)
			c.markCommittedSpans(s, fv)
			return &CommitResult{Manifest: remote}, nil
		}
		if err := blocks.Err(); err != nil {
			return nil, err
		}
		stale := func() bool { return claims.stale(remote) }
		if stale() {
			continue // the machine has slept; composeCDC uploads them again
		}
		if err := c.putManifest(ctx, man, stale); errors.Is(err, errStale) {
			continue
		} else if err != nil {
			return nil, err
		}
		sup := supersededKeys(remote, man)
		conf, err := c.fetchManifest(ctx, s)
		if err != nil {
			c.gc.Enqueue(s.Space(), sup) // the next commit does not see them any more
			return nil, err
		}
		if conf == nil || conf.Version != man.Version {
			slog.Warn("pipeline: CDC manifest commit raced, rebasing",
				"space", s.Space(), "uuid", s.UUID(),
				"wrote", man.Version, "saw", versionOf(conf))
			continue
		}
		c.gc.stored(man)
		c.gc.Enqueue(s.Space(), sup)
		c.markCommittedSpans(s, fv)
		return &CommitResult{Manifest: man, Superseded: sup}, nil
	}
	return nil, fmt.Errorf("pipeline: CDC commit of %s/%s conflicted %d times",
		s.Space(), s.UUID(), maxCommitAttempts)
}

// composeCDC resolves every chunk of the frozen stream: base chunks outside
// re-cut spans are reused verbatim; spans are cut fresh, uploaded, and
// spliced in. A stale freeze (writes raced composition) aborts the attempt. All chunks
// but those of the base are claimed in claims.
func (c *Committer) composeCDC(ctx context.Context, s *Session, fv *FrozenView, remote *proto.Manifest, claims claimSet) ([]cdcChunk, error) {
	var base []proto.Block
	var remoteSize int64
	if remote != nil {
		base = remote.Blocks
		remoteSize = remote.Size
	}
	// Soundness gate: staged blocks hold dense buffers whose unwritten
	// prefixes read as zeros. Over existing data those zeros are undecidable
	// without the backfill discipline v1 relies on (ADR-017): the hook seeds
	// first-touched blocks with committed bytes, making staged ranges
	// complete. Sessions opened over empty space (or fully truncated since)
	// are exempt — their gaps are true zeros. Fail loudly: the alternative
	// is silently clobbering committed bytes with zeros.
	if remoteSize > 0 && s.baseSize > 0 && s.backfill.Load() == nil && fv.LowWater > 0 {
		return nil, fmt.Errorf("pipeline: CDC commit of existing data needs the backfill hook " +
			"(Session.SetBackfill): staged zero-prefixes are undecidable without it")
	}
	staged := stagedRanges(fv, s.blockSize)
	spans := cdcSpans(fv.Size, remoteSize, fv.LowWater, staged, base)

	// Cut spans left to right; a span whose tail piece comes out short
	// extends across clean base chunks (merging with the next span when they
	// meet) until the tail is legal or EOF legitimizes it.
	jobs := spans
	var done []cdcChunk
	for len(jobs) > 0 {
		j := jobs[0]
		pieces, err := c.cutUploadSpan(ctx, s, fv, remote, remoteSize, staged, j, claims)
		if err != nil {
			return nil, err
		}
		last := pieces[len(pieces)-1]
		limit := fv.Size
		if len(jobs) > 1 {
			limit = jobs[1].start
		}
		minSize := int64(c.cdcOpts.MinSize)
		switch {
		case last.length >= minSize || j.end >= limit:
			if last.length < minSize && limit < fv.Size {
				// Short tail at the next span's door: fold it in and re-cut
				// combined (prefix re-uploads skip via Stat).
				j.end = jobs[1].end
				jobs = append([]span{j}, jobs[2:]...)
				continue
			}
			done = append(done, pieces...)
			jobs = jobs[1:]
		default:
			// Extend across one more base chunk, else run to the limit.
			if nb := baseChunkAt(base, j.end); nb != nil {
				j.end = nb.Off + nb.Len
				if j.end > limit {
					j.end = limit
				}
			} else {
				j.end = limit
			}
			jobs[0] = j
		}
	}
	if err := c.checkFrozen(s, fv); err != nil {
		return nil, err
	}
	return spliceCDC(fv.Size, fv.LowWater, base, done)
}

// stagedRanges returns sorted, merged [start,end) byte ranges holding frozen
// staged bytes (committed blocks excluded), clipped to the frozen size.
func stagedRanges(fv *FrozenView, blockSize int64) [][2]int64 {
	var out [][2]int64
	for idx, fb := range fv.Blocks {
		if fb.Length <= 0 || fb.Committed {
			continue
		}
		start := idx * blockSize
		end := start + fb.Length
		if start >= fv.Size {
			continue
		}
		if end > fv.Size {
			end = fv.Size
		}
		out = append(out, [2]int64{start, end})
	}
	sort.Slice(out, func(i, j int) bool { return out[i][0] < out[j][0] })
	merged := make([][2]int64, 0, len(out))
	for _, r := range out {
		if n := len(merged); n > 0 && r[0] <= merged[n-1][1] {
			if r[1] > merged[n-1][1] {
				merged[n-1][1] = r[1]
			}
			continue
		}
		merged = append(merged, r)
	}
	return merged
}

// cdcSpans computes the frozen-stream ranges to re-cut. Seeds are staged
// ranges plus size-change tails: extension past the base size, a point seed
// at EOF on shrink (forces straddle materialization), and the
// discarded-but-live range [lowWater, min(size, base)) after a
// shrink-then-sparse-regrow (those bytes read as zeros, never stale base).
// Each seed expands to its enclosing base chunks; results merge (overlapping
// or adjacent) and clip to the frozen size. Pure function: unit-tested
// without I/O.
func cdcSpans(fvSize, remoteSize, lowWater int64, staged [][2]int64, base []proto.Block) []span {
	seeds := append([][2]int64{}, staged...)
	switch {
	case fvSize > remoteSize:
		seeds = append(seeds, [2]int64{remoteSize, fvSize})
	case fvSize < remoteSize:
		seeds = append(seeds, [2]int64{fvSize, fvSize})
	}
	if live := min(fvSize, remoteSize); lowWater < live {
		seeds = append(seeds, [2]int64{lowWater, live})
	}
	var spans []span
	for _, sd := range seeds {
		a, b := sd[0], sd[1]
		if a < 0 {
			a = 0
		}
		if b > fvSize {
			b = fvSize
		}
		if a > b {
			a = b
		}
		start, end := a, b
		covered := false
		for _, blk := range base {
			bend := blk.Off + blk.Len
			if blk.Off < b && bend > a {
				if !covered || blk.Off < start {
					start = blk.Off
				}
				if !covered || bend > end {
					end = bend
				}
				covered = true
			}
		}
		if end > fvSize {
			end = fvSize
		}
		if start < end {
			spans = append(spans, span{start, end})
		}
	}
	sort.Slice(spans, func(i, j int) bool { return spans[i].start < spans[j].start })
	merged := make([]span, 0, len(spans))
	for _, sp := range spans {
		if n := len(merged); n > 0 && sp.start <= merged[n-1].end {
			if sp.end > merged[n-1].end {
				merged[n-1].end = sp.end
			}
			continue
		}
		merged = append(merged, sp)
	}
	return merged
}

// baseChunkAt returns the base chunk starting exactly at off, if any.
func baseChunkAt(base []proto.Block, off int64) *proto.Block {
	for i := range base {
		if base[i].Off == off {
			return &base[i]
		}
	}
	return nil
}

// cutUploadSpan assembles a span's frozen bytes through a temp file, cuts
// them, and uploads each piece (skipping keys the store already has).
// Returned chunks carry absolute offsets incut order.
func (c *Committer) cutUploadSpan(ctx context.Context, s *Session, fv *FrozenView,
	remote *proto.Manifest, remoteSize int64, staged [][2]int64, j span, claims claimSet,
) ([]cdcChunk, error) {
	dir := filepath.Join(s.st.opts.Dir, "spaces", s.space)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, fmt.Errorf("pipeline: mkdir cdc spill %s: %w", dir, err)
	}
	f, err := os.CreateTemp(dir, s.uuid+".cdc-*.tmp")
	if err != nil {
		return nil, fmt.Errorf("pipeline: cdc temp file: %w", err)
	}
	tmpName := f.Name()
	defer func() {
		f.Close()
		os.Remove(tmpName) // after a crash, the next mount moves it to the unsaved files
	}()
	if err := c.assembleSpan(ctx, s, fv, remote, remoteSize, staged, j.start, j.end, f); err != nil {
		return nil, err
	}
	if _, err := f.Seek(0, io.SeekStart); err != nil {
		return nil, fmt.Errorf("pipeline: cdc temp rewind: %w", err)
	}
	var pieces []cdcChunk
	err = c.cdc.SplitFunc(f, func(chunkOff int64, data []byte) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		// data aliases the chunker scan buffer and is valid only during this
		// call; ensureChunk uploads synchronously, so no copy is needed.
		chunk, err := c.ensureChunk(ctx, s, j.start+chunkOff, data)
		if err != nil {
			return err
		}
		claims.add(chunk)
		pieces = append(pieces, cdcChunk{off: j.start + chunkOff, key: chunk.Key(), length: int64(len(data))})
		return nil
	})
	if err != nil {
		return nil, err
	}
	if len(pieces) == 0 {
		return nil, fmt.Errorf("pipeline: CDC cut produced no chunks for span [%d,%d)", j.start, j.end)
	}
	return pieces, nil
}

// assembleSpan writes frozen-stream bytes [start,end) to w from staged
// snapshots (clamped to frozen lengths), base reads for clean holes, and
// zeros past the base size. Post-freeze mutations surface as errStaleFreeze
// for a bounded retry instead of silent corruption.
func (c *Committer) assembleSpan(ctx context.Context, s *Session, fv *FrozenView,
	remote *proto.Manifest, remoteSize int64, staged [][2]int64, start, end int64, w io.Writer,
) error {
	bs := s.blockSize
	cur := start
	for cur < end {
		idx := cur / bs
		bo := cur - idx*bs
		if fb, ok := fv.Blocks[idx]; ok && bo < fb.Length {
			take := min(fb.Length-bo, end-cur)
			snap, _, ok := s.snapshot(idx)
			if !ok || int64(len(snap))-bo < take {
				return fmt.Errorf("%w: staging block %d moved", errStaleFreeze, idx)
			}
			if _, err := w.Write(snap[bo : bo+take]); err != nil {
				return fmt.Errorf("pipeline: cdc assemble write: %w", err)
			}
			cur += take
			continue
		}
		// Clean run to the next staged range or the span end. Base bytes
		// are readable only below the truncate low-water mark; discarded
		// bytes (at or beyond it) materialize as zeros.
		runEnd := end
		i := sort.Search(len(staged), func(i int) bool { return staged[i][1] > cur })
		if i < len(staged) && staged[i][0] < runEnd {
			runEnd = staged[i][0]
		}
		if remote != nil {
			bend := min(runEnd, remoteSize, fv.LowWater)
			if bend > cur {
				if err := c.copyBaseRange(ctx, s, remote, cur, bend, w); err != nil {
					return err
				}
				cur = bend
			}
		}
		if cur < runEnd {
			if err := zeroFill(w, runEnd-cur); err != nil {
				return err
			}
			cur = runEnd
		}
	}
	return nil
}

// copyBaseRange copies remote bytes [from,to) through w using the base
// manifest's chunk map (valid for v1 and v2 alike via stored offsets).
func (c *Committer) copyBaseRange(ctx context.Context, s *Session, remote *proto.Manifest,
	from, to int64, w io.Writer,
) error {
	var copied int64
	for _, b := range remote.Blocks {
		bend := b.Off + b.Len
		if b.Off >= to || bend <= from {
			continue
		}
		fs, fe := max(from, b.Off), min(to, bend)
		rc, err := c.b.Get(ctx, proto.BlockKey(s.Space(), b.Key), fs-b.Off, fe-fs)
		if err != nil {
			return fmt.Errorf("pipeline: CDC fetch base %s@%d+%d: %w", b.Key[:8], fs-b.Off, fe-fs, err)
		}
		n, cerr := io.CopyN(w, rc, fe-fs)
		rc.Close()
		if cerr != nil {
			return fmt.Errorf("pipeline: CDC read base %s: %w", b.Key[:8], cerr)
		}
		copied += n
	}
	if copied != to-from {
		return fmt.Errorf("pipeline: CDC base hole [%d,%d): %d of %d bytes covered",
			from, to, copied, to-from)
	}
	return nil
}

// zeroFill writes n zero bytes (extension holes materialize as dense zeros;
// content addressing dedupes repeated zero runs in the store).
func zeroFill(w io.Writer, n int64) error {
	var zeros [64 << 10]byte
	for n > 0 {
		k := min(n, int64(len(zeros)))
		if _, err := w.Write(zeros[:k]); err != nil {
			return fmt.Errorf("pipeline: cdc zero fill: %w", err)
		}
		n -= k
	}
	return nil
}

// ensureChunk returns a claim to a cut chunk, uploading only when the
// store lacks it, or has had it for long and may be deleting it, see BlockAge.
// Any Stat error degrades to PUT (idempotent): a transient blip costs one
// redundant PUT, never correctness. Actual PUTs are journaled for recovery
// precision; skipped keys need no entry.
func (c *Committer) ensureChunk(ctx context.Context, s *Session, ordinal int64, data []byte) (*Claim, error) {
	chunk, err := c.gc.claim(ctx, s.Space(), hashKey(data))
	if err != nil {
		return nil, err
	}
	if at, now, err := uploadTime(ctx, c.b, s.Space(), chunk.Key()); err == nil && now.Sub(at) < reuseLimit {
		chunk.uploaded = wallClock().Add(-max(now.Sub(at), 0))
		return chunk, nil
	}
	if err := c.f.putClaimed(ctx, chunk, data); err != nil {
		chunk.Release()
		return nil, err
	}
	if c.f.journal != nil {
		if jerr := c.f.journal.StageBlock(s.Space(), s.UUID(), ordinal, chunk.Key()); jerr != nil {
			slog.Warn("pipeline: CDC journal stage_block failed",
				"space", s.Space(), "uuid", s.UUID(), "err", jerr)
		}
	}
	return chunk, nil
}

// spliceCDC merges reused base chunks (outside spans) with fresh pieces into
// one ordered, contiguous chunk list. A base chunk straddling EOF without a
// covering span is an internal error — failing loudly beats writing a manifest
// whose bytes don't add up (man.Validate backstops this regardless).
// Coverage is derived from fresh-piece placement alone: spans only ever
// extend or merge during cutting, so consulting the original set would
// understate what was actually re-cut. Base chunks are reusable only below
// the truncate low-water mark: bytes at or beyond it were logically discarded
// (shrink-then-sparse-regrow must read zeros, never stale base content).
func spliceCDC(fvSize, lowWater int64, base []proto.Block, fresh []cdcChunk) ([]cdcChunk, error) {
	covered := func(off, end int64) bool {
		for _, f := range fresh {
			if off < f.off+f.length && end > f.off {
				return true
			}
		}
		return false
	}
	var out []cdcChunk
	for _, b := range base {
		end := b.Off + b.Len
		if b.Off >= fvSize {
			continue // dropped tail
		}
		if end > fvSize && !covered(b.Off, end) {
			return nil, fmt.Errorf("pipeline: uncovered straddling chunk @%d+%d vs size %d",
				b.Off, b.Len, fvSize)
		}
		if covered(b.Off, end) {
			continue
		}
		if end > lowWater {
			return nil, fmt.Errorf("pipeline: base chunk @%d+%d reaches past low-water %d outside spans",
				b.Off, b.Len, lowWater)
		}
		out = append(out, cdcChunk{off: b.Off, key: b.Key, length: b.Len})
	}
	out = append(out, fresh...)
	sort.Slice(out, func(i, j int) bool { return out[i].off < out[j].off })
	return out, nil
}

// buildCDC assembles the v2 manifest document for the frozen view.
// FileHash stays empty here (whole-file identity lands in T5-06).
func (c *Committer) buildCDC(s *Session, fv *FrozenView, version int64, chunks []cdcChunk) *proto.Manifest {
	man := &proto.Manifest{
		Version:   version,
		FileUUID:  s.UUID(),
		Space:     s.Space(),
		Path:      s.Path(),
		Size:      fv.Size,
		BlockSize: int64(c.cdcOpts.TargetSize),
		MtimeUnix: s.mtimeUnix(),
		Writer:    writerID(),
		Chunking: &proto.ChunkingParams{
			Algo:   chunker.Algorithm,
			Target: int64(c.cdcOpts.TargetSize),
			Min:    int64(c.cdcOpts.MinSize),
			Max:    int64(c.cdcOpts.MaxSize),
		},
		ChunkHash: proto.ChunkHashSHA256,
	}
	man.Blocks = make([]proto.Block, 0, len(chunks))
	for i, ch := range chunks {
		man.Blocks = append(man.Blocks, proto.Block{
			Idx: int64(i), Off: ch.off, Key: ch.key, Len: ch.length,
		})
	}
	return man
}

// checkFrozen revalidates frozen generations after slow upload phases: any
// rewrite, truncate, or new block since the freeze aborts the attempt for a
// bounded retry with a fresh view.
func (c *Committer) checkFrozen(s *Session, fv *FrozenView) error {
	cur := s.stagedGens()
	for idx, fb := range fv.Blocks {
		if fb.Length <= 0 {
			continue
		}
		g, ok := cur[idx]
		if !ok || g != fb.Gen {
			return fmt.Errorf("%w: block %d", errStaleFreeze, idx)
		}
		delete(cur, idx)
	}
	if len(cur) != 0 {
		return fmt.Errorf("%w: new staged blocks mid-commit", errStaleFreeze)
	}
	return nil
}

// markCommittedSpans records frozen staged blocks as committed so idle
// re-commits compose purely from the base manifest instead of re-cutting.
func (c *Committer) markCommittedSpans(s *Session, fv *FrozenView) {
	for idx, fb := range fv.Blocks {
		if fb.Length > 0 {
			s.markCommitted(idx, fb.Gen)
		}
	}
}
