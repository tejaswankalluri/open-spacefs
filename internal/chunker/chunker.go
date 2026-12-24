// Package chunker adapts content-defined chunking (ADR-019) for the write
// path and migration tooling. It wraps PlakarKorp/go-cdc-chunkers, pinned to
// the versioned algorithm fastcdc-v1.0.0, with caller-pooled scan buffers so
// peak memory scales with worker concurrency instead of chunker count.
//
// Two rules from the ADR-019 eval are structural here, not advisory:
//   - chunk bytes are always copied out before return: Next aliases an
//     internal buffer that the next call (or pool reuse) invalidates, and
//     our flusher uploads asynchronously;
//   - the exact algorithm string is recorded in manifests (T5-02): the
//     legacy unversioned "fastcdc" cuts differently at identical sizes.
package chunker

import (
	"bytes"
	"fmt"
	"io"
	"sync"

	chunkers "github.com/PlakarKorp/go-cdc-chunkers"
	_ "github.com/PlakarKorp/go-cdc-chunkers/chunkers/fastcdc" // registers fastcdc-v1.0.0
)

// Algorithm is the exact chunker name recorded in manifest v2 documents.
// Never change this string for existing data: identical params under a
// different algorithm cut different boundaries.
const Algorithm = "fastcdc-v1.0.0"

// Size defaults (M5 roadmap): 4 MiB target matching v1 fixed blocks,
// 1 MiB floor, 16 MiB ceiling. All configurable via Options.
const (
	DefaultMinSize    = 1 << 20
	DefaultTargetSize = 4 << 20
	DefaultMaxSize    = 16 << 20
)

// Absolute bounds inherited from the underlying FastCDC implementation:
// sizes must fall in 64 B..1 GiB and the target must be a power of two.
const (
	minAbsolute = 64
	maxAbsolute = 1 << 30
)

// Options configures chunk geometry. Zero values are NOT defaulted by New;
// use DefaultOptions for the M5 defaults.
type Options struct {
	MinSize    int
	TargetSize int
	MaxSize    int
}

// DefaultOptions returns the M5 defaults (4/1/16 MiB).
func DefaultOptions() Options {
	return Options{
		MinSize:    DefaultMinSize,
		TargetSize: DefaultTargetSize,
		MaxSize:    DefaultMaxSize,
	}
}

// Validate rejects sizes eagerly. The underlying library validates lazily
// (its constructor accepts odd params), so this is the enforcement point
// for config and tests.
func (o Options) Validate() error {
	for name, v := range map[string]int{
		"min_size": o.MinSize, "target_size": o.TargetSize, "max_size": o.MaxSize,
	} {
		if v < minAbsolute || v > maxAbsolute {
			return fmt.Errorf("chunker: %s %d out of range %d..%d",
				name, v, minAbsolute, maxAbsolute)
		}
	}
	if o.TargetSize&(o.TargetSize-1) != 0 {
		return fmt.Errorf("chunker: target_size %d must be a power of two", o.TargetSize)
	}
	if o.MinSize >= o.TargetSize {
		return fmt.Errorf("chunker: min_size %d must be < target_size %d", o.MinSize, o.TargetSize)
	}
	if o.MaxSize <= o.TargetSize {
		return fmt.Errorf("chunker: max_size %d must be > target_size %d", o.MaxSize, o.TargetSize)
	}
	return nil
}

// Chunk is one content-defined piece of a byte stream. Data is an owned
// copy: safe to retain, hash, and upload after Split returns.
type Chunk struct {
	Index  int   // 0-based, sequential
	Offset int64 // byte offset of Data[0] in the chunked stream
	Data   []byte
}

// Chunker splits byte streams on content boundaries. It is safe for
// concurrent use; pooled scan buffers are fetched per call.
type Chunker struct {
	opts Options
	pool sync.Pool // []byte of len MaxSize
}

// New builds a Chunker over validated options.
func New(opts Options) (*Chunker, error) {
	if err := opts.Validate(); err != nil {
		return nil, err
	}
	c := &Chunker{opts: opts}
	// Pool items are pointers (staticcheck SA6002): a []byte header stored
	// in an interface would allocate on every Put.
	c.pool.New = func() any {
		buf := make([]byte, opts.MaxSize)
		return &buf
	}
	return c, nil
}

// Split chunks data and returns owned copies with contiguous offsets.
// Empty input yields zero chunks and no error.
func (c *Chunker) Split(data []byte) ([]Chunk, error) {
	return c.SplitReader(bytes.NewReader(data))
}

// SplitReader streams r through a pooled-buffer chunker and returns owned
// copies with contiguous offsets starting at 0.
func (c *Chunker) SplitReader(r io.Reader) ([]Chunk, error) {
	bufp := c.pool.Get().(*[]byte)
	defer c.pool.Put(bufp)
	buf := *bufp
	ch, err := chunkers.NewChunkerBuffer(Algorithm, r, &chunkers.ChunkerOpts{
		MinSize:    c.opts.MinSize,
		NormalSize: c.opts.TargetSize,
		MaxSize:    c.opts.MaxSize,
	}, buf)
	if err != nil {
		return nil, fmt.Errorf("chunker: new chunker: %w", err)
	}
	var out []Chunk
	var off int64
	for {
		raw, err := ch.Next()
		if len(raw) > 0 {
			cp := append([]byte(nil), raw...)
			out = append(out, Chunk{Index: len(out), Offset: off, Data: cp})
			off += int64(len(cp))
		}
		if err == io.EOF {
			break
		}
		if err != nil {
			return nil, fmt.Errorf("chunker: next chunk at offset %d: %w", off, err)
		}
	}
	return out, nil
}

// SplitFunc streams r through a pooled-buffer chunker, calling fn once per
// chunk with its absolute offset and bytes. The bytes alias the internal scan
// buffer and are valid only for the duration of the call: fn must copy to
// retain, and must not retain the slice after returning. SplitFunc itself
// never holds more than one chunk: it exists for bounded-memory pipelines
// (e.g. CDC commit) that upload each chunk synchronously inside fn.
func (c *Chunker) SplitFunc(r io.Reader, fn func(off int64, data []byte) error) error {
	bufp := c.pool.Get().(*[]byte)
	defer c.pool.Put(bufp)
	ch, err := chunkers.NewChunkerBuffer(Algorithm, r, &chunkers.ChunkerOpts{
		MinSize:    c.opts.MinSize,
		NormalSize: c.opts.TargetSize,
		MaxSize:    c.opts.MaxSize,
	}, *bufp)
	if err != nil {
		return fmt.Errorf("chunker: new chunker: %w", err)
	}
	var off int64
	for {
		raw, err := ch.Next()
		if len(raw) > 0 {
			if ferr := fn(off, raw); ferr != nil {
				return ferr
			}
			off += int64(len(raw))
		}
		if err == io.EOF {
			return nil
		}
		if err != nil {
			return fmt.Errorf("chunker: next chunk at offset %d: %w", off, err)
		}
	}
}
