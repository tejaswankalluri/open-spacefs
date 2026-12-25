package readpath

import (
	"container/list"
	"context"
	"errors"
	"sync"

	"github.com/tejaswankalluri/open-spacefs/internal/chunkcache"
	"github.com/tejaswankalluri/open-spacefs/internal/pack"
)

const (
	insertBatchBytes = 8 << 20 // or a quarter of the queue
	insertBatchCount = 1024
	maxMarks         = 1024

	// The cache hashes what it is given, on one core. A batch is offered in parts
	// at the same time, or that would limit how fast anything can be cached.
	insertParts     = 4
	insertPartBytes = 1 << 20 // so that small batches stay one write
)

// enqueueInsert queues a finished chunk for the cache. A full queue gives up its
// oldest chunks, so that the latest stay in memory if the disk hangs. The caller
// holds mu.
func (r *Fetcher) enqueueInsert(c *chunk) {
	for r.inserts.Len() > 0 && r.insertBytes+c.ref.Len > r.o.InsertQueue {
		r.dequeue(r.inserts.Front())
		r.stats.NotCached++
	}
	c.holds++
	r.inserts.PushBack(c)
	r.insertBytes += c.ref.Len
	r.poke()
}

// dequeue drops the hold of the queue on a chunk. The caller holds mu.
func (r *Fetcher) dequeue(e *list.Element) {
	c := r.inserts.Remove(e).(*chunk)
	r.insertDone(c)
}

func (r *Fetcher) insertDone(c *chunk) {
	r.insertBytes -= c.ref.Len
	r.release(c)
	close(r.room)
	r.room = make(chan struct{})
}

func (r *Fetcher) poke() {
	select {
	case r.wake <- struct{}{}:
	default:
	}
}

// inserter writes chunks to the cache. It is the only goroutine that waits for
// the disk to take them.
func (r *Fetcher) inserter() {
	defer close(r.inserterEnd)
	for {
		r.mu.Lock()
		var batch []*chunk
		size := int64(0)
		for r.inserts.Len() > 0 && size < min(insertBatchBytes, r.o.InsertQueue/4+1) && len(batch) < insertBatchCount {
			c := r.inserts.Remove(r.inserts.Front()).(*chunk) // its bytes still count
			batch = append(batch, c)
			size += c.ref.Len
		}
		marks := r.marks
		r.marks = nil
		r.mu.Unlock()

		for _, ref := range marks {
			r.markRead(ref)
		}
		if len(batch) == 0 {
			select {
			case <-r.wake:
			case <-r.fetched: // nothing can be added any more
				if len(marks) == 0 {
					return
				}
			}
			continue
		}
		r.insert(batch)
		r.mu.Lock()
		for _, c := range batch {
			c.inserted = true
			r.insertDone(c)
		}
		r.mu.Unlock()
	}
}

// insert offers chunks to the cache. That can only fail for a closed cache.
func (r *Fetcher) insert(batch []*chunk) {
	if r.o.beforeInsert != nil {
		r.o.beforeInsert()
	}
	puts := make([]chunkcache.Chunk, 0, len(batch))
	for _, c := range batch {
		if c.ref.Len <= chunkcache.MaxChunkSize {
			puts = append(puts, chunkcache.Chunk{Hash: c.ref.Hash, Data: c.data})
			continue
		}
		pieces := splitLegacy(c.data)
		hashes := make([]pack.Hash, len(pieces))
		for i, p := range pieces {
			hashes[i] = p.Hash
		}
		putParts(pieces, r.o.Cache.PutBatch)
		r.pieces.Add(legacyKey{c.ref.Hash, c.ref.Len}, hashes)
	}
	putParts(puts, r.o.Cache.PutBatch)
}

func putParts(chunks []chunkcache.Chunk, put func([]chunkcache.Chunk) error) {
	total := 0
	for _, c := range chunks {
		total += len(c.Data)
	}
	limit := max(total/insertParts, insertPartBytes)
	var wg sync.WaitGroup
	for len(chunks) > 0 {
		n := 0
		for size := 0; n < len(chunks) && size < limit; n++ {
			size += len(chunks[n].Data)
		}
		part := chunks[:n]
		chunks = chunks[n:]
		wg.Add(1)
		go func() {
			defer wg.Done()
			_ = put(part)
		}()
	}
	wg.Wait()
}

// legacyKey has the length too, so that a record with a wrong one finds nothing.
type legacyKey struct {
	hash pack.Hash
	len  int64
}

// splitLegacy cuts a block of v1 or v2 that is too large for the cache into
// chunks it takes. Their hashes are only known after the whole block was read
// and checked, so the cache does not help with such a block after a restart.
func splitLegacy(data []byte) []chunkcache.Chunk {
	var out []chunkcache.Chunk
	for len(data) > 0 {
		n := min(len(data), chunkcache.MaxChunkSize)
		out = append(out, chunkcache.Chunk{Hash: pack.Sum(data[:n]), Data: data[:n]})
		data = data[n:]
	}
	return out
}

// mark arranges that the cache learns of reads that were served from the table.
// It prefers chunks that were read to those only read ahead. The caller holds mu.
func (r *Fetcher) mark(c *chunk) {
	if c.urgent && c.inserted && !c.marked && len(r.marks) < maxMarks {
		c.marked = true
		r.marks = append(r.marks, c.ref)
		r.poke()
	}
}

func (r *Fetcher) markRead(ref pack.Ref) {
	var b [1]byte
	if ref.Len <= chunkcache.MaxChunkSize && r.o.Cache.Contains(ref.Hash) {
		_, _ = r.o.Cache.ReadAt(ref.Hash, b[:], 0)
	}
}

// cached reports whether the cache holds a chunk.
func (r *Fetcher) cached(ref pack.Ref) bool {
	if ref.Len <= chunkcache.MaxChunkSize {
		return r.o.Cache.Contains(ref.Hash)
	}
	hashes, ok := r.pieces.Get(legacyKey{ref.Hash, ref.Len})
	for _, h := range hashes {
		ok = ok && r.o.Cache.Contains(h)
	}
	return ok
}

// readCache fills p from offset off of a chunk if the cache holds it. Every
// failure of the cache is a miss.
func (r *Fetcher) readCache(ref pack.Ref, p []byte, off int64) bool {
	if ref.Len <= chunkcache.MaxChunkSize {
		return r.readCached(ref.Hash, ref.Len, p, off)
	}
	hashes, ok := r.pieces.Get(legacyKey{ref.Hash, ref.Len})
	if !ok {
		return false
	}
	for len(p) > 0 {
		i, in := off/chunkcache.MaxChunkSize, off%chunkcache.MaxChunkSize
		part := p[:min(int64(len(p)), chunkcache.MaxChunkSize-in)]
		if !r.readCached(hashes[i], min(ref.Len-off+in, chunkcache.MaxChunkSize), part, in) {
			return false
		}
		p, off = p[len(part):], off+int64(len(part))
	}
	return true
}

var errNotCached = errors.New("readpath: not cached")

// readCached reads from a chunk in the cache. Only ReadOrFill compares the length,
// and a record with a wrong one must not depend on what is cached.
func (r *Fetcher) readCached(h pack.Hash, size int64, p []byte, off int64) bool {
	if !r.o.Cache.Contains(h) { // a fill costs a goroutine
		return false
	}
	n, _ := r.o.Cache.ReadOrFill(context.Background(), h, size, p, off, func(context.Context) ([]byte, error) {
		return nil, errNotCached
	})
	return n == len(p)
}

// waitForRoom waits until at most limit bytes are queued for the cache.
func (r *Fetcher) waitForRoom(ctx context.Context, limit int64) error {
	for {
		r.mu.Lock()
		if r.insertBytes <= limit {
			r.mu.Unlock()
			return nil
		}
		room := r.room
		r.mu.Unlock()
		select {
		case <-room:
		case <-ctx.Done():
			return ctx.Err()
		case <-r.ctx.Done():
			return ErrClosed
		}
	}
}
