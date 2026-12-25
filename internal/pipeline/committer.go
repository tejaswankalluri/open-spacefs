package pipeline

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"

	"github.com/tejaswankalluri/open-spacefs/internal/chunker"
	"github.com/tejaswankalluri/open-spacefs/internal/store"
	"github.com/tejaswankalluri/open-spacefs/proto"
)

// maxCommitAttempts bounds the CAS rebase loop: read remote → compose against
// it → PUT → confirm. Object storage exposes no conditional PUT through our
// Backend, so "CAS" is optimistic: a detected version drift (another writer
// landed between our PUT and the confirmation read) triggers one rebase.
// Single-daemon-per-space is the documented v1 assumption (cf. T2-D3), so
// conflicts are rare and bounded retries suffice; a real If-Match PUT is the
// upgrade path once Backend grows conditional writes.
const maxCommitAttempts = 3

// Committer turns staged session state into committed manifest versions
// (architecture §4.2 CAS rules) and hands superseded blocks to GC.
// Without EnableCDC it writes v1 fixed-block manifests (Commit); with it,
// CommitCDC cuts content-defined v2 manifests (ADR-019).
type Committer struct {
	b  store.Backend
	f  *Flusher
	gc *GC

	cdc     *chunker.Chunker
	cdcOpts chunker.Options
}

// NewCommitter wires a committer over a backend, flusher (PutBlock reuse),
// and garbage collector. All three are owned by the daemon; Close them there.
func NewCommitter(b store.Backend, f *Flusher, gc *GC) (*Committer, error) {
	if b == nil || f == nil || gc == nil {
		return nil, fmt.Errorf("pipeline: committer needs store, flusher, gc")
	}
	f.gc = gc
	return &Committer{b: b, f: f, gc: gc}, nil
}

// CommitResult reports the freshly committed (or unchanged) manifest plus
// the content keys this file dropped — already enqueued for async deletion.
type CommitResult struct {
	Manifest   *proto.Manifest
	Superseded []string
}

// Commit freezes the session, uploads whatever the frozen extent still needs,
// and publishes manifest version+1. It never releases the session: go-nfs
// gives no close signal, so the application may keep writing; blocks included
// here are marked uploaded so the next commit skips them unless rewritten.
func (c *Committer) Commit(ctx context.Context, s *Session) (*CommitResult, error) {
	return c.CommitWhile(ctx, ctx, s)
}

// CommitWhile is Commit that uploads blocks only while blocks lasts, which must end with
// ctx. The manifest is not cut off by that: it could still arrive later, after what the
// caller does next.
func (c *Committer) CommitWhile(ctx, blocks context.Context, s *Session) (*CommitResult, error) {
	claims := claimSet{}
	defer claims.release()
	var fv *FrozenView
	for attempt := 0; attempt < maxCommitAttempts; attempt++ {
		if fv == nil {
			if fv = s.freeze(); fv == nil {
				return nil, ErrClosed
			}
		}
		remote, err := c.fetchManifest(ctx, s)
		if err != nil {
			return nil, err
		}
		baseVersion := int64(0)
		if remote != nil {
			baseVersion = remote.Version
		}

		keys, err := c.compose(blocks, s, fv, remote, claims)
		if errors.Is(err, errStaleFreeze) {
			fv = nil
			continue
		}
		if err != nil {
			return nil, err
		}
		man := c.build(s, fv, baseVersion+1, keys)
		if err := man.Validate(); err != nil {
			return nil, fmt.Errorf("pipeline: composed invalid manifest: %w", err)
		}
		// No-op commit: nothing dirty and composition matches what is stored.
		if remote != nil && sameContent(man, remote) && s.sameTime(remote) {
			c.gc.stored(remote)
			return &CommitResult{Manifest: remote}, nil
		}
		if err := blocks.Err(); err != nil {
			return nil, err
		}
		stale := func() bool { return claims.stale(remote) }
		if stale() {
			continue // the machine has slept; compose uploads them again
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
			slog.Warn("pipeline: manifest commit raced, rebasing",
				"space", s.Space(), "uuid", s.UUID(),
				"wrote", man.Version, "saw", versionOf(conf))
			continue
		}

		c.gc.stored(man)
		c.gc.Enqueue(s.Space(), sup)
		for idx, fb := range fv.Blocks {
			// It was dirty at freeze time, or it is the same, perhaps uploaded again.
			if k := keys[idx]; fb.Key == "" || fb.Key == k {
				if claims[k] != nil {
					// A true return value means the block was rewritten while
					// we committed; it stays dirty for the next round.
					_ = s.markUploaded(idx, fb.Gen, claims[k])
				}
			}
		}
		return &CommitResult{Manifest: man, Superseded: sup}, nil
	}
	return nil, fmt.Errorf("pipeline: commit of %s/%s conflicted %d times",
		s.Space(), s.UUID(), maxCommitAttempts)
}

// compose resolves the content key of every logical block in the frozen view:
// uploaded keys are reused when still current, staged bytes are merged with
// their committed suffix, untouched blocks fall back to the base manifest,
// and extension holes materialize as zero-filled blocks. Only blocks whose
// content differs from the base cost an upload. All but the blocks of the base are
// claimed in claims.
func (c *Committer) compose(ctx context.Context, s *Session, fv *FrozenView,
	base *proto.Manifest, claims claimSet,
) (map[int64]string, error) {
	bs := s.BlockSize()
	nb := proto.NumBlocks(fv.Size, bs)
	out := make(map[int64]string, nb)
	zeroKey := ""

	for idx := int64(0); idx < nb; idx++ {
		start := idx * bs
		wantLen := bs
		if rem := fv.Size - start; rem < wantLen {
			wantLen = rem // final block is short
		}

		fb, staged := fv.Blocks[idx]
		if staged && fb.Key != "" && fb.Length == wantLen {
			if cur := s.uploadedIfGen(idx, fb.Gen); cur != nil {
				stored := base != nil && idx < int64(len(base.Blocks)) && base.Blocks[idx].Key == cur.Key()
				if stored || !cur.stale() {
					claims.add(cur)
					out[idx] = cur.Key()
					continue
				}
				cur.Release()
			}
			// Rewritten or truncated after upload, or uploaded too long ago: treat as
			// dirty data below.
		} else if !staged && base != nil && idx < int64(len(base.Blocks)) &&
			base.Blocks[idx].Len == wantLen {
			// Untouched block fully covered by the committed version.
			out[idx] = base.Blocks[idx].Key
			continue
		}

		data, err := c.blockBytes(ctx, s, fv, base, idx, wantLen, staged)
		if err != nil {
			return nil, err
		}
		if int64(len(data)) == bs {
			if allZero(data) {
				if zeroKey == "" {
					zeros, err := c.f.PutBlock(ctx, s.Space(), data)
					if err != nil {
						return nil, err
					}
					claims.add(zeros)
					zeroKey = zeros.Key()
				}
				out[idx] = zeroKey
				continue
			}
			zeroKey = "" // a non-zero full block invalidates nothing, but keep memo scoped
		}
		block, err := c.f.PutBlock(ctx, s.Space(), data)
		if err != nil {
			return nil, err
		}
		claims.add(block)
		out[idx] = block.Key()
	}
	return out, nil
}

// blockBytes assembles the committed content of one logical block: current
// staged bytes (clamped to the frozen extent), extended by whatever the
// committed version still owns under the frozen extent, then zeros for any
// remaining extension hole.
func (c *Committer) blockBytes(ctx context.Context, s *Session, fv *FrozenView,
	base *proto.Manifest, idx, wantLen int64, staged bool,
) ([]byte, error) {
	var data []byte
	switch {
	case staged:
		// Current staged bytes win; post-freeze rewrites inside the frozen
		// extent may leak in (documented skew — size stays frozen). If they are
		// gone, by a truncate or since the daemon ends, the committed bytes must
		// not take their place.
		snap, _, _ := s.snapshot(idx)
		if int64(len(snap)) < min(fv.Blocks[idx].Length, wantLen) {
			return nil, fmt.Errorf("%w: staging block %d is gone", errStaleFreeze, idx)
		}
		data = snap[:min(int64(len(snap)), wantLen)]
	case base != nil && idx < int64(len(base.Blocks)) && base.Blocks[idx].Len > 0:
		// No staged bytes: seed from the committed block prefix.
		take := base.Blocks[idx].Len
		if take > wantLen {
			take = wantLen
		}
		seed, err := c.fetchBaseRange(ctx, s, base.Blocks[idx].Key, 0, take)
		if err != nil {
			return nil, err
		}
		data = seed
	}
	// Merge committed bytes the staged prefix does not cover.
	if int64(len(data)) < wantLen && base != nil && idx < int64(len(base.Blocks)) {
		bl := base.Blocks[idx].Len
		from := int64(len(data))
		if from < bl {
			n := bl - from
			if n > wantLen-from {
				n = wantLen - from
			}
			more, err := c.fetchBaseRange(ctx, s, base.Blocks[idx].Key, from, n)
			if err != nil {
				return nil, err
			}
			data = append(data, more...)
		}
	}
	if int64(len(data)) < wantLen {
		data = append(data, make([]byte, wantLen-int64(len(data)))...)
	}
	return data, nil
}

func (c *Committer) fetchBaseRange(ctx context.Context, s *Session, key string, off, n int64) ([]byte, error) {
	rc, err := c.b.Get(ctx, proto.BlockKey(s.Space(), key), off, n)
	if err != nil {
		return nil, fmt.Errorf("pipeline: fetch base %s@%d+%d: %w", key[:8], off, n, err)
	}
	out := make([]byte, n)
	_, rerr := io.ReadFull(rc, out)
	rc.Close()
	if rerr != nil {
		return nil, fmt.Errorf("pipeline: read base %s@%d+%d: %w", key[:8], off, n, rerr)
	}
	return out, nil
}

// build assembles the manifest document for the frozen view.
func (c *Committer) build(s *Session, fv *FrozenView, version int64, keys map[int64]string) *proto.Manifest {
	bs := s.BlockSize()
	man := &proto.Manifest{
		Version:   version,
		FileUUID:  s.UUID(),
		Space:     s.Space(),
		Path:      s.Path(),
		Size:      fv.Size,
		BlockSize: bs,
		MtimeUnix: s.mtimeUnix(),
		Writer:    writerID(),
	}
	nb := proto.NumBlocks(fv.Size, bs)
	man.Blocks = make([]proto.Block, 0, nb)
	for idx := int64(0); idx < nb; idx++ {
		length := bs
		if rem := fv.Size - idx*bs; rem < length {
			length = rem
		}
		man.Blocks = append(man.Blocks, proto.Block{Idx: idx, Off: idx * bs, Key: keys[idx], Len: length})
	}
	return man
}

func (c *Committer) fetchManifest(ctx context.Context, s *Session) (*proto.Manifest, error) {
	rc, err := c.b.Get(ctx, proto.ManifestKey(s.Space(), s.UUID()), 0, -1)
	if err != nil {
		if store.IsNotFound(err) {
			return nil, nil // new file
		}
		return nil, fmt.Errorf("pipeline: fetch manifest %s: %w", s.UUID(), err)
	}
	defer rc.Close()
	man, err := proto.Decode(rc)
	if err != nil {
		return nil, fmt.Errorf("pipeline: decode manifest %s: %w", s.UUID(), err)
	}
	return man, nil
}

// putManifest stores man, but does not begin to once stale says so; nil never does.
func (c *Committer) putManifest(ctx context.Context, man *proto.Manifest, stale func() bool) error {
	var buf bytes.Buffer
	if err := man.Encode(&buf); err != nil {
		return err
	}
	key := proto.ManifestKey(man.Space, man.FileUUID)
	var body io.Reader = bytes.NewReader(buf.Bytes())
	if stale != nil {
		body = &freshBody{bytes.NewReader(buf.Bytes()), stale}
	}
	err := c.b.Put(ctx, key, body, int64(buf.Len()))
	c.gc.maybeStored(man) // after an error it can be there, too
	if err != nil {
		return fmt.Errorf("pipeline: put %s: %w", key, err)
	}
	return nil
}

// supersededKeys lists keys referenced by old but not by new, in old order.
func supersededKeys(old, new *proto.Manifest) []string {
	if old == nil {
		return nil
	}
	live := make(map[string]bool, len(new.Blocks))
	for _, b := range new.Blocks {
		live[b.Key] = true
	}
	var out []string
	seen := make(map[string]bool, len(old.Blocks))
	for _, b := range old.Blocks {
		if !live[b.Key] && !seen[b.Key] {
			seen[b.Key] = true
			out = append(out, b.Key)
		}
	}
	return out
}

// sameContent ignores version/mtime/writer and compares path, size + block list.
func sameContent(a, b *proto.Manifest) bool {
	if a.Path != b.Path || a.Size != b.Size || len(a.Blocks) != len(b.Blocks) {
		return false
	}
	for i := range a.Blocks {
		if a.Blocks[i].Key != b.Blocks[i].Key || a.Blocks[i].Len != b.Blocks[i].Len {
			return false
		}
	}
	return true
}

func allZero(data []byte) bool {
	for _, v := range data {
		if v != 0 {
			return false
		}
	}
	return true
}

func versionOf(m *proto.Manifest) int64 {
	if m == nil {
		return 0
	}
	return m.Version
}

// writerID stamps manifests with their producer ("ospacefsd@host").
func writerID() string {
	host, err := os.Hostname()
	if err != nil || host == "" {
		return "ospacefsd"
	}
	return "ospacefsd@" + host
}
