package readpath

import (
	"context"
	"fmt"
	"io"
	"sort"
	"sync"

	"github.com/tejaswankalluri/open-spacefs/internal/metalog"
	"github.com/tejaswankalluri/open-spacefs/internal/pack"
)

// maxPart bounds the chunks one ReadAt holds at a time. A longer read is served
// in parts.
const maxPart = 32 << 20

// File reads one version of a file. It is safe for concurrent use. It detects
// one sequential reader, so every open handle should have a File of its own;
// that costs little, since chunks are shared through the Fetcher.
type File struct {
	r      *Fetcher
	c      metalog.Content
	direct *page // the chunk list, nil if it is in pages

	mu     sync.Mutex
	closed bool
	starts []int64 // offsets of the pages, and the end of the last one known
	run    *run
}

// page is a list of consecutive chunks. Immutable.
type page struct {
	chunks []metalog.Chunk
	ends   []int64 // relative to the start of the page
}

func newPage(chunks []metalog.Chunk) (*page, error) {
	p := &page{chunks: chunks, ends: make([]int64, len(chunks))}
	var end int64
	for i := range chunks {
		c := &chunks[i]
		if c.Len < 1 || c.Len > metalog.MaxLegacyChunk || c.Kind == metalog.ChunkInline && int64(len(c.Data)) != c.Len {
			return nil, fmt.Errorf("%w: chunk %d has length %d", ErrInvalid, i, c.Len)
		}
		end += c.Len
		p.ends[i] = end
	}
	return p, nil
}

func (p *page) size() int64 {
	if len(p.ends) == 0 {
		return 0
	}
	return p.ends[len(p.ends)-1]
}

// find returns the chunk that holds the byte at off.
func (p *page) find(off int64) int {
	return sort.Search(len(p.ends), func(i int) bool { return p.ends[i] > off })
}

// Open returns a File for c, which must not change afterwards. It makes no
// request. It fails if c contradicts itself; a chunk that cannot be read only
// fails the reads that need it.
func (r *Fetcher) Open(c metalog.Content) (*File, error) {
	f := &File{r: r, c: c, starts: []int64{0}}
	if len(c.Pages) > 0 {
		if len(c.Chunks) > 0 || c.Size < 1 {
			return nil, fmt.Errorf("%w: paged content of size %d with %d direct chunks", ErrInvalid, c.Size, len(c.Chunks))
		}
		return f, nil
	}
	p, err := newPage(c.Chunks)
	if err != nil {
		return nil, err
	}
	if p.size() != c.Size {
		return nil, fmt.Errorf("%w: size %d, chunks add up to %d", ErrInvalid, c.Size, p.size())
	}
	f.direct = p
	return f, nil
}

// Size returns the length of the file.
func (f *File) Size() int64 { return f.c.Size }

// Close cancels the readahead. Reads in progress are not disturbed; later ones
// return ErrClosed. Close is idempotent and does not wait.
func (f *File) Close() error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.closed = true
	if f.run != nil {
		f.r.stop(f.run)
		f.run = nil
	}
	return nil
}

// ReadAt reads len(p) bytes from off with the semantics of io.ReaderAt: fewer
// bytes come only with an error, which is io.EOF at the end of the file. When
// ctx ends it returns at once.
func (f *File) ReadAt(ctx context.Context, p []byte, off int64) (int, error) {
	f.mu.Lock()
	closed := f.closed
	f.mu.Unlock()
	switch {
	case closed:
		return 0, ErrClosed
	case off < 0:
		return 0, fmt.Errorf("readpath: negative offset %d", off)
	case off >= f.c.Size:
		return 0, io.EOF
	}
	want := p[:min(int64(len(p)), f.c.Size-off)]
	n := 0
	for n < len(want) {
		if err := ctx.Err(); err != nil {
			return n, err
		}
		m, err := f.readPart(ctx, want[n:], off+int64(n))
		n += m
		if err != nil {
			return n, err
		}
	}
	if n < len(p) {
		return n, io.EOF
	}
	return n, nil
}

// readPart reads a first part of p, at least one byte unless it fails.
func (f *File) readPart(ctx context.Context, p []byte, off int64) (int, error) {
	pos, end := off, off+int64(len(p))
	var reqs []request
	var last aheadChunk
	for held := int64(0); pos < end && held < maxPart; {
		pg, base, err := f.pageFor(ctx, pos)
		if err != nil {
			if len(reqs) > 0 {
				break // the next part will report it
			}
			return 0, err
		}
		for i := pg.find(pos - base); i < len(pg.chunks) && pos < end && held < maxPart; i++ {
			c := &pg.chunks[i]
			last = aheadChunk{start: base + pg.ends[i] - c.Len, end: base + pg.ends[i]}
			q := request{off: pos - last.start, dst: p[pos-off : min(end, last.end)-off]}
			if c.Kind == metalog.ChunkInline {
				copy(q.dst, c.Data[q.off:])
				q.done = true
			} else {
				q.ref, q.err = refOf(c)
				held += c.Len
				if q.err == nil {
					last.ref = q.ref
				}
			}
			reqs = append(reqs, q)
			pos = min(end, last.end)
		}
	}
	f.r.read(ctx, reqs, func() (*run, []aheadChunk) { return f.advance(off, pos, last) })
	n := 0
	for i := range reqs {
		if reqs[i].err != nil {
			return n, reqs[i].err
		}
		n += len(reqs[i].dst)
	}
	return n, nil
}

// request is a piece of one chunk that a reader wants.
type request struct {
	ref  pack.Ref
	dst  []byte
	off  int64 // in the chunk
	done bool
	err  error
}

// read serves reqs and sets err on those it cannot. What ahead
// returns is fetched along; it may be nil.
func (r *Fetcher) read(ctx context.Context, reqs []request, ahead func() (*run, []aheadChunk)) {
	var miss []*request
	for i := range reqs {
		if q := &reqs[i]; !q.done && q.err == nil && !r.local(q) {
			miss = append(miss, q)
		}
	}
	var rn *run
	var extra []aheadChunk
	if ahead != nil {
		rn, extra = ahead()
	}
	if len(miss)+len(extra) == 0 {
		return
	}

	type wait struct {
		q *request
		c *chunk
	}
	var waits []wait
	defer func() {
		cs := make([]*chunk, len(waits))
		for i, w := range waits {
			cs[i] = w.c
		}
		r.releaseAll(cs)
	}()
	for force := false; ; force = true {
		refs := make([]pack.Ref, len(miss))
		for i, q := range miss {
			refs[i] = q.ref
		}
		cs, err := r.acquire(refs, true, force, rn, extra)
		if err != nil {
			for i := range reqs {
				if q := &reqs[i]; !q.done && q.err == nil {
					q.err = err
				}
			}
			return
		}
		rn, extra = nil, nil
		var again []*request
		for i, q := range miss {
			if cs[i] != nil {
				waits = append(waits, wait{q, cs[i]})
			} else if !r.local(q) { // evicted again already
				again = append(again, q)
			}
		}
		if len(again) == 0 {
			break
		}
		miss = again
	}
	for _, w := range waits {
		data, err := r.wait(ctx, w.c)
		if err != nil {
			w.q.err = err
			continue // returns at once for the others if ctx ended
		}
		copy(w.q.dst, data[w.q.off:])
	}
}

// wait returns the data of a held chunk.
func (r *Fetcher) wait(ctx context.Context, c *chunk) ([]byte, error) {
	select {
	case <-c.done:
	default:
		select {
		case <-c.done:
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-r.ctx.Done():
			return nil, ErrClosed
		}
	}
	if c.err != nil && r.ctx.Err() != nil {
		return nil, ErrClosed
	}
	return c.data, c.err
}

// local serves q from the table or the cache.
func (r *Fetcher) local(q *request) bool {
	r.mu.Lock()
	c := r.table[q.ref]
	if c != nil {
		var data []byte
		if c.finished { // without an error, or it would not be in the table
			data = c.data
			c.urgent = true
		}
		r.mu.Unlock()
		if data == nil {
			return false
		}
		copy(q.dst, data[q.off:])
		q.done = true
		return true
	}
	r.mu.Unlock()
	q.done = r.readCache(q.ref, q.dst, q.off)
	return q.done
}

// pageFor returns the page that holds the byte at off, and where it starts.
//
// The record does not say which part of the file a page covers. All pages before
// it have to be read once, therefore; what they cover is remembered.
func (f *File) pageFor(ctx context.Context, off int64) (*page, int64, error) {
	if f.direct != nil {
		return f.direct, 0, nil
	}
	pages := f.c.Pages
	for {
		if err := f.learn(); err != nil {
			return nil, 0, err
		}
		f.mu.Lock()
		known := len(f.starts) - 1
		i := sort.Search(known, func(i int) bool { return f.starts[i+1] > off })
		start := f.starts[i]
		f.mu.Unlock()
		if i < known {
			got, err := f.r.loadPages(ctx, pages[i:i+1])
			if err != nil {
				return nil, 0, err
			}
			return got[0], start, nil
		}
		if known == len(pages) {
			return nil, 0, fmt.Errorf("%w: no chunk at offset %d", ErrInvalid, off)
		}
		// Load up to the likely page at once instead of one after the other.
		guess := int(float64(off) / float64(f.c.Size) * float64(len(pages)))
		to := min(max(guess, known), known+keptPages/2-1, len(pages)-1) + 1
		if got, err := f.r.loadPages(ctx, pages[known:to]); len(got) == 0 {
			return nil, 0, err
		}
	}
}

// learn extends starts by all pages whose size is known.
func (f *File) learn() error {
	f.mu.Lock()
	defer f.mu.Unlock()
	for known := len(f.starts) - 1; known < len(f.c.Pages); known++ {
		size, ok := f.r.spans.Get(f.c.Pages[known].Hash)
		if !ok {
			return nil
		}
		end := f.starts[known] + size
		if end > f.c.Size || (known == len(f.c.Pages)-1) != (end == f.c.Size) {
			return fmt.Errorf("%w: size %d, chunks up to page %d add up to %d", ErrInvalid, f.c.Size, known, end)
		}
		f.starts = append(f.starts, end)
	}
	return nil
}

// loadPages returns decoded pages. With an error it returns those before the
// first bad one.
func (r *Fetcher) loadPages(ctx context.Context, refs []pack.Ref) ([]*page, error) {
	out := make([]*page, len(refs))
	var reqs []request
	var at []int
	for i, ref := range refs {
		if p, ok := r.pages.Get(ref.Hash); ok {
			out[i] = p
			continue
		}
		q := request{ref: ref}
		if err := ref.Validate(); err != nil {
			q.err = chunkError(ref, err)
		} else {
			q.dst = make([]byte, ref.Len)
		}
		reqs = append(reqs, q)
		at = append(at, i)
	}
	r.read(ctx, reqs, nil)
	for j := range reqs {
		err := reqs[j].err
		if err == nil {
			out[at[j]], err = r.decodePage(refs[at[j]], reqs[j].dst)
		}
		if err != nil {
			return out[:at[j]], fmt.Errorf("chunk list: %w", err)
		}
	}
	return out, nil
}

func (r *Fetcher) decodePage(ref pack.Ref, data []byte) (*page, error) {
	chunks, err := metalog.DecodePage(data)
	if err != nil {
		return nil, chunkError(ref, err)
	}
	p, err := newPage(chunks)
	if err != nil {
		return nil, chunkError(ref, err)
	}
	r.pages.Add(ref.Hash, p)
	r.spans.Add(ref.Hash, p.size())
	return p, nil
}

// peek returns the chunk after the window of rn, without waiting. The ref is
// empty if there is nothing to fetch for it. If the chunk list goes on in a page
// that is not here, it returns that page, with start and end the same. The caller
// holds f.mu.
func (f *File) peek(rn *run) (aheadChunk, bool) {
	pg, base := f.direct, int64(0)
	if pg == nil {
		i := sort.Search(len(f.starts)-1, func(i int) bool { return f.starts[i+1] > rn.ahead })
		if i == len(f.c.Pages) {
			return aheadChunk{}, false
		}
		ref := f.c.Pages[i]
		base = f.starts[i]
		var ok bool
		if pg, ok = f.r.pages.Get(ref.Hash); !ok {
			if ref.Validate() != nil {
				return aheadChunk{}, false
			}
			if rn.askedPage != i {
				rn.askedPage = i
				return aheadChunk{ref: ref, start: rn.ahead, end: rn.ahead}, true
			}
			if !f.r.here(ref) {
				return aheadChunk{}, false
			}
			q := request{ref: ref, dst: make([]byte, ref.Len)}
			if !f.r.local(&q) {
				return aheadChunk{}, false
			}
			var err error
			if pg, err = f.r.decodePage(ref, q.dst); err != nil {
				return aheadChunk{}, false // the reader will get the error
			}
		}
	}
	i := pg.find(rn.ahead - base)
	if i == len(pg.chunks) {
		return aheadChunk{}, false
	}
	c := &pg.chunks[i]
	a := aheadChunk{end: base + pg.ends[i]}
	a.start = a.end - c.Len
	if c.Kind != metalog.ChunkInline {
		if ref, err := refOf(c); err == nil {
			a.ref = ref
		}
	}
	return a, true
}

// here reports whether local would find ref.
func (r *Fetcher) here(ref pack.Ref) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	if c := r.table[ref]; c != nil {
		return c.finished
	}
	return r.cached(ref)
}
