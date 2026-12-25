package readpath

import (
	"context"
	"fmt"
	"io"
	"sort"
	"sync"

	"github.com/hashicorp/golang-lru/v2/simplelru"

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
	direct *page   // the chunk list, nil if it is in pages
	starts []int64 // offsets of the pages, and the end of the last one

	mu     sync.Mutex
	closed bool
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

// memory estimates what p takes: a Chunk and an offset for each entry.
func (p *page) memory() int64 { return int64(len(p.chunks)) * 128 }

// find returns the chunk that holds the byte at off.
func (p *page) find(off int64) int {
	return sort.Search(len(p.ends), func(i int) bool { return p.ends[i] > off })
}

// Open returns a File for c, which must not change afterwards. It makes no
// request. It fails if c contradicts itself; a chunk that cannot be read only
// fails the reads that need it.
func (r *Fetcher) Open(c metalog.Content) (*File, error) {
	f := &File{r: r, c: c}
	if len(c.Pages) > 0 {
		if len(c.Chunks) > 0 {
			return nil, fmt.Errorf("%w: paged content with %d direct chunks", ErrInvalid, len(c.Chunks))
		}
		f.starts = make([]int64, 1, len(c.Pages)+1)
		end := int64(0)
		for i, p := range c.Pages {
			if p.Len < 1 || p.Len > c.Size-end {
				return nil, fmt.Errorf("%w: page %d covers %d bytes at %d of %d", ErrInvalid, i, p.Len, end, c.Size)
			}
			end += p.Len
			f.starts = append(f.starts, end)
		}
		if end != c.Size {
			return nil, fmt.Errorf("%w: size %d, pages cover %d", ErrInvalid, c.Size, end)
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
				q.part = f.c.Size > smallChunk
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
	part bool  // of a file that is not small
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
		refs, part := make([]pack.Ref, len(miss)), make([]bool, len(miss))
		for i, q := range miss {
			refs[i], part[i] = q.ref, q.part
		}
		cs, err := r.acquireOf(refs, part, true, force, rn, extra)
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
	if q.done = r.readCache(q.ref, q.dst, q.off); q.done {
		r.used(q.ref, q.off, int64(len(q.dst)))
	}
	return q.done
}

// pageFor returns the page that holds the byte at off, and where it starts.
func (f *File) pageFor(ctx context.Context, off int64) (*page, int64, error) {
	if f.direct != nil {
		return f.direct, 0, nil
	}
	i := f.pageAt(off)
	pg, err := f.r.loadPage(ctx, f.c.Pages[i])
	return pg, f.starts[i], err
}

// pageAt returns the index of the page that holds the byte at off, or the number
// of pages if off is the end of the file.
func (f *File) pageAt(off int64) int {
	return sort.Search(len(f.c.Pages), func(i int) bool { return f.starts[i+1] > off })
}

// pageLoad is a page on its way, shared by all who wait for it: a full one takes
// 6 MiB and 10 ms to fetch and decode.
type pageLoad struct {
	cancel  context.CancelFunc
	done    chan struct{}
	pg      *page // pg and err are set before done is closed
	err     error
	waiters int // guarded by Fetcher.mu
}

func (r *Fetcher) loadPage(ctx context.Context, p metalog.Page) (*page, error) {
	if pg := r.pages.get(p); pg != nil {
		return pg, nil
	}
	r.mu.Lock()
	l := r.loads[p]
	if l == nil {
		if pg := r.pages.get(p); pg != nil { // it came in the meantime
			r.mu.Unlock()
			return pg, nil
		}
		if r.closed {
			r.mu.Unlock()
			return nil, ErrClosed
		}
		var lctx context.Context
		l = &pageLoad{done: make(chan struct{})}
		lctx, l.cancel = context.WithCancel(r.ctx)
		r.loads[p] = l
		r.wg.Add(1)
		go func() {
			defer r.wg.Done()
			l.pg, l.err = r.fetchPage(lctx, p)
			if l.err != nil && r.ctx.Err() != nil {
				l.err = ErrClosed
			}
			// Nobody may join a finished load: its error is for those who were
			// waiting, and a reader that comes later tries again.
			r.mu.Lock()
			if r.loads[p] == l {
				delete(r.loads, p)
			}
			r.mu.Unlock()
			close(l.done)
		}()
	}
	l.waiters++
	r.mu.Unlock()

	var err error
	select {
	case <-l.done:
	case <-ctx.Done():
		err = ctx.Err()
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if l.waiters--; l.waiters == 0 {
		l.cancel()
		if r.loads[p] == l { // it is given up, so nobody may join it
			delete(r.loads, p)
		}
	}
	if err != nil {
		return nil, err
	}
	return l.pg, l.err
}

func (r *Fetcher) fetchPage(ctx context.Context, p metalog.Page) (*page, error) {
	if err := p.Ref.Validate(); err != nil {
		return nil, fmt.Errorf("chunk list: %w", chunkError(p.Ref, err))
	}
	q := []request{{ref: p.Ref, dst: make([]byte, p.Ref.Len)}}
	r.read(ctx, q, nil)
	if q[0].err != nil {
		return nil, fmt.Errorf("chunk list: %w", q[0].err)
	}
	return r.decodePage(p, q[0].dst)
}

func (r *Fetcher) decodePage(p metalog.Page, data []byte) (*page, error) {
	chunks, err := p.Decode(data)
	if err != nil {
		return nil, fmt.Errorf("chunk list: %w", chunkError(p.Ref, err))
	}
	pg, err := newPage(chunks)
	if err != nil {
		return nil, fmt.Errorf("chunk list: %w", chunkError(p.Ref, err))
	}
	r.pages.add(p, pg)
	return pg, nil
}

// pageCache keeps decoded pages up to keptPages bytes. The key is all the record
// says about a page, so that a wrong record is not served from a good one's page.
type pageCache struct {
	mu    sync.Mutex
	lru   *simplelru.LRU[metalog.Page, *page]
	bytes int64
}

func (c *pageCache) get(p metalog.Page) *page {
	c.mu.Lock()
	defer c.mu.Unlock()
	pg, _ := c.lru.Get(p)
	return pg
}

func (c *pageCache) add(p metalog.Page, pg *page) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.lru.Contains(p) {
		return
	}
	c.lru.Add(p, pg)
	for c.bytes += pg.memory(); c.bytes > keptPages && c.lru.Len() > 1; {
		_, old, _ := c.lru.RemoveOldest()
		c.bytes -= old.memory()
	}
}

// peek returns the chunk after the window of rn, without waiting. The ref is
// empty if there is nothing to fetch for it. If the chunk list goes on in a page
// that is not here, it returns that page, with start and end the same. The caller
// holds f.mu.
func (f *File) peek(rn *run) (aheadChunk, bool) {
	pg, base := f.direct, int64(0)
	if pg == nil {
		i := f.pageAt(rn.ahead)
		if i == len(f.c.Pages) {
			return aheadChunk{}, false
		}
		p := f.c.Pages[i]
		ref := p.Ref
		base = f.starts[i]
		if pg = f.r.pages.get(p); pg == nil {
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
			if pg, err = f.r.decodePage(p, q.dst); err != nil {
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
