package pack

import (
	"bytes"
	"cmp"
	"context"
	"fmt"
	"slices"
)

const (
	// DefaultMaxGap is a sensible maxGap for Plan. A 4 KiB GET against the
	// project's R2 bucket takes about 450 ms at the median, so a request
	// costs far more than reading 512 KiB of unwanted bytes, which takes as
	// long only on a link of about 1 MiB/s.
	DefaultMaxGap = 512 << 10
	// DefaultMaxRange is a sensible maxRange for Plan.
	DefaultMaxRange = 8 << 20
)

// Range is one read that covers one or more wanted chunks of a pack.
type Range struct {
	Pack ID
	Off  int64
	Len  int64 // zero if only empty chunks are wanted: nothing to read
	// Wants are the chunks this range covers, by offset.
	Wants []Want
}

// Want is one requested chunk.
type Want struct {
	Index int // position in the refs given to Plan
	Ref   Ref
}

// Plan groups refs into reads. Chunks of the same pack share a read when at
// most maxGap unwanted bytes separate them and the read stays within maxRange;
// a single chunk longer than maxRange still gets a read of its own. For refs
// into valid packs this is the smallest possible number of reads.
//
// Refs may name several packs and may repeat; every ref appears in exactly one
// Want. Ranges are ordered by the earliest ref they serve, so a sequential
// reader can start with the first. Empty chunks never cause or widen a read.
//
// Plan is strict: one ref that fails Ref.Validate fails the whole call. A
// caller reading several files should validate the refs itself first, fail only
// the files with a bad ref, and plan the rest.
func Plan(refs []Ref, maxGap, maxRange int64) ([]Range, error) {
	if maxGap < 0 || maxRange <= 0 {
		return nil, fmt.Errorf("%w: max gap %d, max range %d", ErrInvalid, maxGap, maxRange)
	}
	wants := make([]Want, len(refs))
	for i, r := range refs {
		if err := r.Validate(); err != nil {
			return nil, fmt.Errorf("ref %d: %w", i, err)
		}
		wants[i] = Want{Index: i, Ref: r}
	}
	// Empty chunks sort first within their pack and form a zero-length range.
	slices.SortFunc(wants, func(a, b Want) int {
		return cmp.Or(
			bytes.Compare(a.Ref.Pack[:], b.Ref.Pack[:]),
			cmp.Compare(min(a.Ref.StoredLen, 1), min(b.Ref.StoredLen, 1)),
			cmp.Compare(a.Ref.Off, b.Ref.Off),
			cmp.Compare(a.Ref.StoredLen, b.Ref.StoredLen),
			cmp.Compare(a.Index, b.Index),
		)
	})

	var out []Range
	start := 0
	for i, w := range wants {
		if i > 0 {
			cur := &out[len(out)-1]
			if cur.join(w.Ref, maxGap, maxRange) {
				cur.Wants = wants[start : i+1 : i+1]
				continue
			}
		}
		start = i
		out = append(out, Range{
			Pack: w.Ref.Pack, Off: w.Ref.Off, Len: w.Ref.StoredLen,
			Wants: wants[i : i+1 : i+1],
		})
	}
	slices.SortFunc(out, func(a, b Range) int { return cmp.Compare(a.first(), b.first()) })
	return out, nil
}

// join extends r to cover ref, which sorts after everything in r, if the
// limits allow it.
func (r *Range) join(ref Ref, maxGap, maxRange int64) bool {
	if ref.Pack != r.Pack || (ref.StoredLen == 0) != (r.Len == 0) {
		return false
	}
	if ref.StoredLen == 0 {
		return true
	}
	end := r.Off + r.Len
	newLen := max(end, ref.Off+ref.StoredLen) - r.Off
	if ref.Off-end > maxGap || (newLen > r.Len && newLen > maxRange) {
		return false
	}
	r.Len = newLen
	return true
}

func (r *Range) first() int {
	m := r.Wants[0].Index
	for _, w := range r.Wants[1:] {
		m = min(m, w.Index)
	}
	return m
}

// Read fetches the bytes of the range. They are not verified; Chunk does that.
//
// On ErrCorrupt the object ends inside the range, but chunks before that point
// may be intact: fall back to ReadChunk for each of Wants, so that only the
// chunks really missing fail.
func (r *Range) Read(ctx context.Context, src ReaderAt) ([]byte, error) {
	if r.Len < 0 || r.Len > MaxPackSize {
		return nil, fmt.Errorf("%w: range length %d", ErrInvalid, r.Len)
	}
	data := make([]byte, r.Len)
	if err := readFull(ctx, src, data, r.Off); err != nil {
		return nil, fmt.Errorf("pack %s: read range: %w", r.Pack, err)
	}
	return data, nil
}

// Chunk returns the chunk of Wants[i] from data, the bytes of the range, after
// checking its hash. The result aliases data. One damaged chunk does not
// affect the others.
func (r *Range) Chunk(i int, data []byte) ([]byte, error) {
	if int64(len(data)) != r.Len {
		return nil, fmt.Errorf("%w: %d bytes for a range of %d", ErrInvalid, len(data), r.Len)
	}
	ref := r.Wants[i].Ref
	var chunk []byte
	if ref.StoredLen > 0 {
		off := ref.Off - r.Off
		chunk = data[off : off+ref.StoredLen : off+ref.StoredLen]
	}
	if err := ref.Check(chunk); err != nil {
		return nil, err
	}
	return chunk, nil
}
