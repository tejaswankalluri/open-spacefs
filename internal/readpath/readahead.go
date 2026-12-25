package readpath

import (
	"math"
	"time"

	"github.com/tejaswankalluri/open-spacefs/internal/pack"
)

const (
	// reorder is how far reads of one sequential reader may be out of order. The
	// kernel sends several at a time, and they arrive in any order.
	reorder = 4 << 20
	// A read further back, but not beyond maxStray, may be a late one too. The
	// window survives it unless maxStrays come without one that fits.
	maxStray  = 64 << 20
	maxStrays = 3
	// minRun is what must be read in sequence before anything is read ahead.
	minRun = 128 << 10
	// oneRead is the largest read of a program that arrives in pieces. A run has to
	// get further, or random reads would cause readahead that the next one throws
	// away. Only the start of a file up to wholeFile is exempt.
	oneRead = 1 << 20
	// Who goes on after a first read of a file of a few MiB, like a photo, mostly
	// wants all of it. This much then comes at once. Larger files are left out:
	// many programs read only their first MiB.
	wholeStep = 8 << 20
	wholeFile = 2 * wholeStep
	minWindow = 4 << 20

	// The window lasts for aheadGets times the latency of a GET, but not less
	// than minAhead. Short windows make small GETs, which nobody needs on a link
	// that is fast enough to fill longer ones.
	aheadGets = 4
	minAhead  = 500 * time.Millisecond

	// A cached chunk of at least minLoad is loaded into memory before the reader gets
	// there, maxLoads at a time. Smaller ones are quick enough without.
	minLoad  = 64 << 10
	maxLoads = 4
)

// run is a sequential pass over a file and its readahead window.
//
// The window is at most four times what was read in sequence (more for a small
// file, see wholeFile), and a fair share of the memory for all files. At first
// that is all, so it grows fast. As soon as the reader gets less than a quarter of
// what such a window could bring, the link or the reader itself is the limit. From
// then on the window holds what the reader uses during four GETs, or half a second
// if that is longer. So a slow link is not filled with data nobody needs soon. The
// speed is measured over that same time: ranges that share a link arrive together,
// so over less it goes up and down.
//
// Chunks in the window, and the one being read, are held in memory until the
// reader has passed them. Nothing can evict them, however small the cache is. That
// includes those from the cache, unless they are small.
type run struct {
	// Guarded by File.mu.
	start, head int64 // first and last offset read, start moved along by jumps
	read        int64 // bytes read, repeated ones included
	ahead       int64 // everything before it was read, held or found in the cache
	kept        int64 // every chunk before it was held if it had to be
	window      int64 // meaningless while probing
	probing     bool  // no limit was noticed yet
	markPos     int64 // head at markAt, when the speed was measured last
	markAt      time.Time
	strays      int // reads behind the window since the last one in it
	askedPage   int // page of the chunk list that was read ahead last

	// Guarded by Fetcher.mu.
	held   []heldChunk
	bytes  int64
	used   time.Time
	dead   bool
	redoAt int64 // chunks from here on were not kept in the window; or none
}

const none = math.MaxInt64

type heldChunk struct {
	end int64 // offset in the file
	c   *chunk
}

// aheadChunk is a chunk to read ahead, and its place in the file.
type aheadChunk struct {
	ref        pack.Ref
	start, end int64
}

// advance notes a read of [off, end) that ends in the chunk last, and returns the
// chunks that the window should hold in addition.
func (f *File) advance(off, end int64, last aheadChunk) (*run, []aheadChunk) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.closed {
		return nil, nil
	}
	now := f.r.o.now()
	rn := f.run
	if rn != nil && off < rn.head-reorder && off >= rn.head-maxStray && rn.strays < maxStrays {
		rn.strays++
		return nil, nil
	}
	// A jump forward inside the window is no reason to give it up.
	if rn == nil || off < rn.head-reorder || off > max(rn.head+reorder, rn.ahead) {
		if rn != nil {
			f.r.stop(rn)
		}
		rn = &run{start: off, head: off, probing: true, markPos: off, markAt: now, askedPage: -1, redoAt: none}
		f.run = rn
	}
	if off > rn.head+reorder { // what was skipped is not part of the run
		rn.start += off - rn.head
		rn.markPos += off - rn.head
	}
	rn.strays = 0
	rn.read += end - off
	rn.head = max(rn.head, end)

	passed := rn.head - min(reorder, f.r.o.Readahead/4)
	if rn.head >= f.c.Size {
		passed = none // a file left open at its end must not keep memory
	}
	latency, redoAt := f.r.pass(rn, passed, now)
	rn.ahead = max(min(rn.ahead, redoAt), last.end)
	rn.kept = min(rn.kept, redoAt)

	sequential := min(rn.read, rn.head-rn.start)
	if sequential < minRun {
		return rn, nil
	}
	var out []aheadChunk
	if last.end > max(end, rn.kept) && last.ref != (pack.Ref{}) {
		// The next read wants the rest. If the cache does not keep the chunk, it
		// would be fetched again for every piece.
		out = append(out, last)
		rn.kept = last.end
	}
	if (rn.start != 0 || f.c.Size > wholeFile) && rn.head-rn.start <= max(end-off, oneRead) {
		return rn, out
	}
	if rn.head-rn.start > 2*rn.read { // it skips most of the file
		return rn, out
	}
	rn.resize(now, latency, 4*sequential, f.r.o.StreamReadahead)
	target := 4 * sequential
	if sequential > end-off && f.c.Size <= wholeFile {
		target = max(target, wholeStep)
	}
	target = min(rn.window, target)
	// Wait until there is enough to do for a large range, not a GET per chunk.
	full := func() bool { return rn.ahead-rn.head > target-min(target/2, maxRange) }
	if full() {
		return rn, out
	}
	if target = min(target, f.r.share(rn, now)); full() {
		return rn, out
	}
	for rn.ahead < min(rn.head+target, f.c.Size) {
		a, ok := f.peek(rn)
		if !ok {
			break
		}
		if a.end == a.start { // a page of the chunk list; the rest is known later
			out = append(out, a)
			break
		}
		rn.ahead, rn.kept = a.end, a.end
		if a.ref != (pack.Ref{}) {
			out = append(out, a)
		}
	}
	return rn, out
}

// resize adapts the window to the speed of the reader.
func (rn *run) resize(now time.Time, latency time.Duration, grown, most int64) {
	if rn.probing {
		rn.window = most
	}
	took, span := now.Sub(rn.markAt), max(aheadGets*latency, minAhead)
	if took < span {
		return
	}
	uses := int64(float64(rn.head-rn.markPos) * float64(span) / float64(took))
	switch {
	case !rn.probing:
		rn.window = min(max(uses, rn.window/2, minWindow), most)
	case uses < min(grown, most)/4:
		rn.probing = false
		rn.window = min(max(uses, minWindow), most)
	}
	rn.markPos, rn.markAt = rn.head, now
}

// pass gives up the chunks of rn that end at or before the offset passed. It
// returns the latency of a GET and the offset from which on the window has to be
// filled again.
func (r *Fetcher) pass(rn *run, passed int64, now time.Time) (latency time.Duration, redoAt int64) {
	r.mu.Lock()
	defer r.mu.Unlock()
	kept := rn.held[:0]
	for _, h := range rn.held {
		if h.end <= passed {
			r.unhold(rn, h)
		} else {
			kept = append(kept, h)
		}
	}
	clear(rn.held[len(kept):])
	rn.held = kept
	if len(kept) == 0 {
		delete(r.runs, rn)
	}
	rn.used = now
	redoAt, rn.redoAt = rn.redoAt, none
	return r.latency, redoAt
}

// share returns the part of the memory for readahead that rn may use, which is
// the same for all files in use.
func (r *Fetcher) share(rn *run, now time.Time) int64 {
	r.mu.Lock()
	defer r.mu.Unlock()
	users := int64(1)
	for other := range r.runs {
		if other != rn && now.Sub(other.used) < r.o.idleAfter {
			users++
		}
	}
	return r.o.Readahead / users
}

func (r *Fetcher) unhold(rn *run, h heldChunk) {
	rn.bytes -= h.c.ref.Len
	r.aheadBy -= h.c.ref.Len
	r.release(h.c)
}

// extend puts chunks into the window of rn as long as there is memory. The caller
// holds mu.
func (r *Fetcher) extend(rn *run, ahead []aheadChunk, get func(pack.Ref, bool) *chunk) {
	if rn.dead {
		return
	}
	for _, a := range ahead {
		if r.table[a.ref] == nil && r.cached(a.ref) {
			if a.ref.Len >= minLoad && r.makeRoom(rn, a.ref.Len) {
				r.hold(rn, a, r.load(a.ref))
			}
			continue
		}
		if !r.makeRoom(rn, a.ref.Len) {
			rn.redoAt = min(rn.redoAt, a.start)
			return
		}
		r.hold(rn, a, get(a.ref, true))
	}
}

func (r *Fetcher) hold(rn *run, a aheadChunk, c *chunk) {
	rn.held = append(rn.held, heldChunk{a.end, c})
	rn.bytes += a.ref.Len
	r.aheadBy += a.ref.Len
	r.runs[rn] = struct{}{}
}

// load puts a cached chunk into the table. The first read of a chunk since the
// start makes the cache read and hash all of it, and a kernel asks for 128 KiB at a
// time and waits. So without this one CPU does all the work for a reader. If the
// cache has lost the chunk, it is fetched. The caller holds mu and gets the hold.
func (r *Fetcher) load(ref pack.Ref) *chunk {
	c := &chunk{ref: ref, loc: ref, done: make(chan struct{}), holds: 1}
	r.table[ref] = c
	f := r.newFetch([]*chunk{c})
	r.wg.Add(1)
	go func() {
		defer r.wg.Done()
		select {
		case r.loading <- struct{}{}:
		case <-f.ctx.Done(): // nobody wants it any more
			return
		}
		data := make([]byte, ref.Len)
		ok := f.ctx.Err() == nil && r.readCache(ref, data, 0)
		<-r.loading
		if !ok {
			r.place(f, f.chunks)
			return
		}
		r.mu.Lock()
		c.cached, c.inserted, c.marked = true, true, true
		r.mu.Unlock()
		r.finish(c, data, nil)
	}()
	return c
}

// makeRoom reports whether n more bytes may be read ahead. If need be it empties
// the windows of files that nobody has read for a while.
func (r *Fetcher) makeRoom(rn *run, n int64) bool {
	for r.aheadBy+n > r.o.Readahead {
		var idle *run
		for other := range r.runs {
			if other != rn && (idle == nil || other.used.Before(idle.used)) {
				idle = other
			}
		}
		if idle == nil || r.o.now().Sub(idle.used) < r.o.idleAfter {
			return false
		}
		r.empty(idle)
	}
	return true
}

// empty gives up all chunks of rn, which cancels what is still on its way.
func (r *Fetcher) empty(rn *run) {
	for _, h := range rn.held {
		r.unhold(rn, h)
	}
	rn.held, rn.redoAt = nil, 0
	delete(r.runs, rn)
}

// stop ends rn for good.
func (r *Fetcher) stop(rn *run) {
	r.mu.Lock()
	defer r.mu.Unlock()
	rn.dead = true
	r.empty(rn)
}
