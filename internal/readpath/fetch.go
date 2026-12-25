package readpath

import (
	"container/list"
	"context"
	"errors"
	"fmt"
	"io"
	"time"

	"github.com/tejaswankalluri/open-spacefs/internal/pack"
	"github.com/tejaswankalluri/open-spacefs/internal/store"
	"github.com/tejaswankalluri/open-spacefs/proto"
)

// chunk is an entry of Fetcher.table. ref, loc, moves and reread belong to the
// goroutine that works on the chunk; data and err are set before done is closed;
// the rest is guarded by Fetcher.mu.
type chunk struct {
	ref    pack.Ref // from the file record
	loc    pack.Ref // where the chunk is now
	moves  int
	lost   bool // the object at loc did not exist
	reread bool

	done chan struct{}
	data []byte
	err  error

	holds    int    // readers, windows and the insert queue
	f        *fetch // that will bring it; meaningless once finished
	finished bool
	urgent   bool // a reader waited for it or used it
	small    bool // that reader reads a small file, see sweep.go
	inserted bool // offered to the cache
	marked   bool // the cache was told that the chunk was read
	cached   bool // the data is from the cache
}

// fetch is a group of chunks on their way: first while their places are looked
// up, then as one range GET each.
type fetch struct {
	ctx    context.Context
	cancel context.CancelFunc
	chunks []*chunk // by offset, without overlaps
	off, n int64    // range in the object

	// Guarded by Fetcher.mu.
	live    int // chunks that are wanted and not finished
	urgent  bool
	countBG bool          // runs as a background fetch
	queue   *list.List    // where it waits, or nil
	elem    *list.Element // in queue
}

// acquire returns a held chunk for each ref, fetching those that are not in the
// table. A nil entry means that the cache got the chunk since the caller looked;
// with force it is fetched anyway. ahead is extra work for the window rn, see
// extend.
func (r *Fetcher) acquire(refs []pack.Ref, urgent, force bool, rn *run, ahead []aheadChunk) ([]*chunk, error) {
	return r.acquireOf(refs, nil, urgent, force, rn, ahead)
}

// acquireOf is acquire for refs of which those with part set belong to a large file.
func (r *Fetcher) acquireOf(refs []pack.Ref, part []bool, urgent, force bool, rn *run, ahead []aheadChunk) ([]*chunk, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.closed {
		return nil, ErrClosed
	}
	var fresh []*chunk
	get := func(ref pack.Ref, force bool) *chunk {
		c := r.table[ref]
		if c == nil {
			if !force && r.cached(ref) {
				return nil
			}
			c = &chunk{ref: ref, loc: ref, done: make(chan struct{})}
			r.table[ref] = c
			fresh = append(fresh, c)
		}
		c.holds++
		return c
	}
	cs := make([]*chunk, len(refs))
	for i, ref := range refs {
		c := get(ref, force)
		if c != nil && urgent {
			c.small = c.small || part == nil || !part[i]
			r.hurry(c)
		}
		cs[i] = c
	}
	if rn != nil {
		r.extend(rn, ahead, get)
	}
	if len(fresh) > 0 {
		f := r.newFetch(fresh)
		r.wg.Add(1)
		go func() {
			defer r.wg.Done()
			r.place(f, fresh)
		}()
	}
	return cs, nil
}

// hurry marks that a reader waits for c. The caller holds mu.
func (r *Fetcher) hurry(c *chunk) {
	c.urgent = true
	f := c.f
	if c.finished || f == nil || f.urgent {
		return
	}
	f.urgent = true
	if f.queue == &r.background {
		r.unqueue(f)
		r.enqueue(f)
		r.dispatch() // it may use the slots kept for readers
	}
}

// newFetch groups chunks that are held. The caller holds mu.
func (r *Fetcher) newFetch(chunks []*chunk) *fetch {
	f := &fetch{chunks: chunks, live: len(chunks)}
	f.ctx, f.cancel = context.WithCancel(r.ctx)
	for _, c := range chunks {
		c.f = f
		f.urgent = f.urgent || c.urgent
	}
	return f
}

func (r *Fetcher) releaseAll(cs []*chunk) {
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, c := range cs {
		if c != nil {
			r.release(c)
		}
	}
}

// release gives up one hold. The caller holds mu.
func (r *Fetcher) release(c *chunk) {
	if c.holds--; c.holds > 0 {
		return
	}
	if r.table[c.ref] == c {
		delete(r.table, c.ref)
	}
	if c.finished {
		r.mark(c)
		return
	}
	r.leave(c.f)
}

// leave notes that one chunk of f is finished or no longer wanted. The caller
// holds mu.
func (r *Fetcher) leave(f *fetch) {
	if f.live--; f.live == 0 {
		f.cancel()
		r.unqueue(f)
	}
}

// finish hands out a chunk, or the reason why there is none.
func (r *Fetcher) finish(c *chunk, data []byte, err error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if c.holds == 0 { // nobody is there, and release has cleaned up
		return
	}
	c.data, c.err, c.finished = data, err, true
	close(c.done)
	r.leave(c.f)
	if err != nil {
		delete(r.table, c.ref) // it is c while c is held
		if r.ctx.Err() == nil {
			r.stats.Failed++
		}
		return
	}
	if c.cached {
		return
	}
	r.stats.BytesWanted += int64(len(data))
	r.enqueueInsert(c)
}

func (r *Fetcher) finishAll(cs []*chunk, err error) {
	for _, c := range cs {
		r.finish(c, nil, chunkError(c.loc, err))
	}
}

// place looks up where chunks of f are now and queues the GETs for them.
func (r *Fetcher) place(f *fetch, chunks []*chunk) {
	defer f.cancel() // the chunks are in other fetches by then
	var packed []*chunk
	var ready [][]*chunk
	for _, c := range chunks {
		if isLegacy(c.ref) {
			ready = append(ready, []*chunk{c})
			continue
		}
		packed = append(packed, c)
	}
	ready = append(ready, r.plan(f, packed)...)
	ready = r.swept(f, ready)

	r.mu.Lock()
	defer r.mu.Unlock()
	for _, group := range ready {
		kept := group[:0]
		for _, c := range group {
			if c.holds > 0 {
				f.live--
				kept = append(kept, c)
			}
		}
		if len(kept) == 0 {
			continue
		}
		g := r.newFetch(kept)
		g.off = kept[0].loc.Off
		last := kept[len(kept)-1].loc
		g.n = last.Off + last.StoredLen - g.off
		r.enqueue(g)
	}
	r.dispatch()
}

// plan resolves chunks and groups them into ranges. Chunks that cannot be read
// are finished with an error, so that they do not fail the others.
func (r *Fetcher) plan(f *fetch, chunks []*chunk) [][]*chunk {
	if len(chunks) == 0 {
		return nil
	}
	locs := make([]pack.Ref, len(chunks))
	for i, c := range chunks {
		locs[i] = c.ref
	}
	if r.o.Locator != nil {
		err := guard("log state", func() error { return r.o.Locator.Resolve(f.ctx, locs) })
		if err != nil {
			r.finishAll(chunks, fmt.Errorf("find its place: %w", err))
			return nil
		}
	}
	var good []*chunk
	var refs []pack.Ref
	for i, c := range chunks {
		old, lost := c.loc, c.lost
		c.loc, c.lost = locs[i], false
		if c.loc != old {
			c.reread = false // the other copy was not read yet
		}
		err := c.loc.Validate()
		switch {
		case err != nil:
		case c.loc.Hash != c.ref.Hash || c.loc.Len != c.ref.Len:
			err = fmt.Errorf("%w: the log names chunk %s as its new place", ErrInvalid, c.loc.Hash)
		case lost && c.loc == old:
			err = r.whyLost(f.ctx, c.loc.Pack)
			r.missing.Add(c.loc.Pack, lostPack{time.Now(), err})
		}
		if err != nil {
			r.finish(c, nil, chunkError(c.loc, err))
			continue
		}
		good = append(good, c)
		refs = append(refs, c.loc)
	}
	ranges, err := pack.Plan(refs, maxGap, maxRange)
	if err != nil { // cannot happen: all refs are valid
		r.finishAll(good, err)
		return nil
	}
	var out [][]*chunk
	for _, rg := range ranges {
		// A stream cannot go back. Chunks of a real pack never overlap, but two
		// refs from bad records, or for one place under two hashes, may.
		var group []*chunk
		end := int64(-1)
		for _, w := range rg.Wants {
			c := good[w.Index]
			if w.Ref.Off < end {
				out = append(out, []*chunk{c})
				continue
			}
			end = w.Ref.Off + w.Ref.StoredLen
			group = append(group, c)
		}
		out = append(out, group)
	}
	return out
}

// enqueue puts f in the queue of its kind. The caller holds mu.
func (r *Fetcher) enqueue(f *fetch) {
	f.queue = &r.background
	if f.urgent {
		f.queue = &r.urgent
	}
	f.elem = f.queue.PushBack(f)
}

func (r *Fetcher) unqueue(f *fetch) {
	if f.queue != nil {
		f.queue.Remove(f.elem)
		f.queue, f.elem = nil, nil
	}
}

// dispatch starts fetches as far as the limits allow. The caller holds mu.
func (r *Fetcher) dispatch() {
	for !r.closed {
		var f *fetch
		if e := r.urgent.Front(); e != nil {
			f = e.Value.(*fetch)
		} else if e := r.background.Front(); e != nil {
			f = e.Value.(*fetch)
			// Background fetches leave a quarter of everything to readers.
			if r.runningBG >= max(r.o.Fetches*3/4, 1) ||
				r.runningBG > 0 && r.runBytesB+f.n > r.o.FetchBytes*3/4 {
				return
			}
		}
		if f == nil || r.running >= r.o.Fetches || r.running > 0 && r.runBytes+f.n > r.o.FetchBytes {
			return
		}
		f.countBG = !f.urgent
		r.unqueue(f)
		r.count(f, 1)
		r.wg.Add(1)
		go r.run(f)
	}
}

func (r *Fetcher) count(f *fetch, by int) {
	r.running += by
	r.runBytes += int64(by) * f.n
	if f.countBG {
		r.runningBG += by
		r.runBytesB += int64(by) * f.n
	}
}

// run performs one GET with everything that may follow from it.
func (r *Fetcher) run(f *fetch) {
	defer r.wg.Done()
	s := stream{r: r, f: f}
	s.read()

	r.mu.Lock()
	r.count(f, -1)
	r.stats.Reread += int64(len(s.damaged))
	r.stats.Moved += int64(len(s.gone))
	r.dispatch()
	r.mu.Unlock()

	// From here on without a slot. place ends f.ctx, so there is one call.
	again := s.damaged
	if len(s.gone) > 0 {
		if err := r.follow(f.ctx, s.goneAt); err != nil {
			r.finishAll(s.gone, fmt.Errorf("%w, and catching up with the log failed: %w", ErrMissing, err))
		} else {
			again = append(again, s.gone...)
		}
	}
	r.place(f, again)
}

// catchUp is one run of Locator.CatchUp, shared by all who wait for it.
type catchUp struct {
	start   time.Time
	ctx     context.Context
	cancel  context.CancelFunc
	done    chan struct{}
	err     error // set before done is closed
	waiters int   // guarded by Fetcher.mu
}

// follow makes sure that the log was read since the given time. Who comes while
// somebody else reads it shares the outcome. A success counts only if it began
// late enough, a failure always, because the next attempt would hardly do better.
// Only after one that hung there is a second attempt.
func (r *Fetcher) follow(ctx context.Context, since time.Time) error {
	for hung := false; ; {
		r.mu.Lock()
		if r.caughtUp.After(since) {
			r.mu.Unlock()
			return nil
		}
		if time.Now().Before(r.catchAgain) {
			defer r.mu.Unlock()
			return r.catchError
		}
		a := r.catching
		if a == nil {
			if r.closed {
				r.mu.Unlock()
				return ErrClosed
			}
			a = &catchUp{start: time.Now(), done: make(chan struct{})}
			a.ctx, a.cancel = context.WithTimeout(r.ctx, r.o.catchUpLimit)
			r.catching = a
			r.wg.Add(1)
			go r.runCatchUp(a)
		}
		a.waiters++
		r.mu.Unlock()

		var err error
		select {
		case <-a.done:
			err = a.err
		case <-ctx.Done():
			err = ctx.Err()
		}
		r.mu.Lock()
		if a.waiters--; a.waiters == 0 {
			a.cancel()
			if r.catching == a { // nobody may join it any more
				r.catching = nil
			}
		}
		r.mu.Unlock()
		if errors.Is(err, errHung) && !hung {
			hung = true
			continue
		}
		if err != nil {
			return err
		}
	}
}

func (r *Fetcher) runCatchUp(a *catchUp) {
	defer r.wg.Done()
	result := make(chan error, 1)
	r.wg.Add(1)
	go func() { // on its own, in case it ignores its context
		defer r.wg.Done()
		result <- guard("log", func() error { return r.o.Locator.CatchUp(a.ctx) })
	}()
	select {
	case a.err = <-result:
	case <-a.ctx.Done():
		a.err = a.ctx.Err()
	}
	if a.err != nil && errors.Is(a.ctx.Err(), context.DeadlineExceeded) {
		a.err = fmt.Errorf("%w for %v", errHung, r.o.catchUpLimit)
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.catching == a { // otherwise it was given up
		r.catching = nil
		switch {
		case a.err == nil:
			r.caughtUp = a.start
		case !errors.Is(a.err, errHung):
			r.catchError, r.catchAgain = a.err, time.Now().Add(r.o.catchUpPause)
		}
	}
	close(a.done)
}

// lostPack is a pack that was not found, and the log knew no other place.
type lostPack struct {
	at  time.Time
	err error // what the read failed with
}

// notFound returns an error if a pack was missing a moment ago, and the log knew no
// other place. Then the log is not read again. The GET is, since it costs little
// and may work.
func (r *Fetcher) notFound(id pack.ID) error {
	if l, ok := r.missing.Get(id); ok && time.Since(l.at) < r.o.missingFor {
		return l.err
	}
	return nil
}

// whyLost returns the error for a pack that is not in the store. The log was read since
// that was found out, and knows no other place for what was in it.
func (r *Fetcher) whyLost(ctx context.Context, id pack.ID) error {
	deleted := false
	err := guard("log state", func() (err error) { deleted, err = r.o.Locator.Deleted(ctx, id); return err })
	switch {
	case err != nil:
		return fmt.Errorf("%w: %w; and it is not known why: %w", ErrMissing, store.ErrNotFound, err)
	case deleted:
		return fmt.Errorf("%w: %w", ErrDeleted, store.ErrNotFound)
	}
	return fmt.Errorf("%w, and the log knows no other place: %w", ErrMissing, store.ErrNotFound)
}

// stream reads the range of a fetch and finishes its chunks as they arrive.
type stream struct {
	r *Fetcher
	f *fetch

	next int    // index of the chunk being read
	buf  []byte // for it, or nil
	have int    // bytes in buf

	got     int64    // bytes since the last time the connection broke
	damaged []*chunk // to be read again
	gone    []*chunk // whose pack is missing
	goneAt  time.Time
}

var (
	// errBroken marks a body that ended early although the object goes on.
	errBroken = errors.New("connection broke")
	// errSilent marks a request that got no answer, or no more data.
	errSilent = errors.New("no data")
	// errHung marks a catch-up that did not end in time.
	errHung = errors.New("no end of the log")
)

func (s *stream) read() {
	drops, stalls := 0, 0
	began := time.Now()
	for resumes := 0; ; resumes++ {
		err := guard("backend", func() error { return s.attempt(resumes > 0) })
		if err == nil {
			return
		}
		rest := s.f.chunks[s.next:]
		if s.f.ctx.Err() != nil { // nobody wants the rest
			s.r.finishAll(rest, s.f.ctx.Err())
			return
		}
		if store.IsNotFound(err) {
			s.lost(rest, err)
			return
		}
		if !errors.Is(err, errBroken) && store.IsTransient(err) && time.Since(began) < s.r.o.Outage && s.f.waitedFor(s.r) {
			resumes = 0 // not a broken body
			select {
			case <-time.After(outagePause):
			case <-s.f.ctx.Done():
			}
			continue
		}
		if s.got >= progress {
			drops = 0
		}
		drops++
		s.got = 0
		if errors.Is(err, errSilent) {
			stalls++
		}
		if !errors.Is(err, errBroken) || drops > maxDrops || stalls >= maxStalls || resumes >= maxResumes {
			s.r.finishAll(rest, err)
			return
		}
		select {
		case <-time.After(s.r.o.retryDelay << (drops - 1)):
		case <-s.f.ctx.Done():
		}
	}
}

// waitedFor reports whether a reader waits for f.
func (f *fetch) waitedFor(r *Fetcher) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	return f.urgent
}

// lost sorts out chunks whose object does not exist.
func (s *stream) lost(rest []*chunk, err error) {
	s.goneAt = time.Now()
	for _, c := range rest {
		if isLegacy(c.ref) || s.r.o.Locator == nil || c.moves >= maxMoves {
			s.r.finish(c, nil, chunkError(c.loc, fmt.Errorf("%w: %w", ErrMissing, err)))
			continue
		}
		if err := s.r.notFound(c.loc.Pack); err != nil {
			s.r.finish(c, nil, chunkError(c.loc, err))
			continue
		}
		c.moves++
		c.lost = true
		s.gone = append(s.gone, c)
	}
}

// attempt sends one GET for what is missing and reads as far as it gets.
func (s *stream) attempt(resumed bool) error {
	r, f := s.r, s.f
	first := f.chunks[s.next].loc
	pos, end := first.Off+int64(s.have), f.off+f.n
	key := pack.Key(r.o.Space, first.Pack)
	if isLegacy(first) {
		key = proto.BlockKey(r.o.Space, first.Hash.String())
	}
	r.mu.Lock()
	r.stats.Gets++
	if resumed {
		r.stats.Resumed++
	}
	r.mu.Unlock()

	ctx, cancel := context.WithCancel(f.ctx)
	defer cancel()
	// The client waits a minute for an answer, ten times over, and has no limit on
	// the time between two pieces of a body. So a server that says nothing would
	// hold up the read, and one of the few GETs, for very long.
	timer := time.AfterFunc(r.o.stallTimeout, cancel)
	defer timer.Stop()
	silent := func() bool { return ctx.Err() != nil } // or nobody listens any more
	start := time.Now()
	body, info, err := r.o.Backend.GetWithInfo(ctx, key, pos, end-pos)
	if errors.Is(err, store.ErrOutOfRange) {
		return s.tooShort(pos)
	}
	if err != nil {
		if silent() { // err is only our own cancellation, which readers must not see
			err = fmt.Errorf("%w: %w for %v from %s", errBroken, errSilent, r.o.stallTimeout, key)
		}
		return err
	}
	defer body.Close()
	r.missing.Remove(first.Pack) // if it was remembered, that was a wrong answer
	in := &watched{ctx: ctx, r: body, timer: timer, limit: r.o.stallTimeout, first: func() { r.noteLatency(time.Since(start)) }}

	fail := func(err error) error {
		switch {
		case err == io.EOF && pos >= info.Size:
			return s.tooShort(pos)
		case silent():
			err = fmt.Errorf("%w for %v", errSilent, r.o.stallTimeout)
		case err == io.EOF:
			err = io.ErrUnexpectedEOF
		}
		return fmt.Errorf("%w at offset %d of %s: %w", errBroken, pos, key, err)
	}
	for s.next < len(f.chunks) {
		c := f.chunks[s.next]
		n, err := io.CopyN(io.Discard, in, c.loc.Off+int64(s.have)-pos)
		pos += n
		s.got += n
		if err != nil {
			return fail(err)
		}
		if s.buf == nil {
			s.buf = make([]byte, c.loc.StoredLen)
		}
		m, err := io.ReadFull(in, s.buf[s.have:])
		s.have += m
		pos += int64(m)
		s.got += int64(m)
		if err != nil {
			if err == io.ErrUnexpectedEOF { // ReadFull's word for an early EOF
				err = io.EOF
			}
			return fail(err)
		}
		s.complete(c)
	}
	return nil
}

// complete checks the chunk in buf. No codec exists yet (Ref.Validate), so the
// stored bytes are the logical ones.
func (s *stream) complete(c *chunk) {
	data := s.buf
	s.next++
	s.buf, s.have = nil, 0
	err := c.loc.Check(data)
	switch {
	case err == nil:
		s.r.finish(c, data, nil)
	case c.reread:
		s.r.finish(c, nil, chunkError(c.loc, err))
	default:
		c.reread = true
		s.damaged = append(s.damaged, c)
	}
}

// tooShort fails the chunks that reach past the end of the object.
func (s *stream) tooShort(size int64) error {
	return fmt.Errorf("%w: object ends at %d, inside or before this chunk", pack.ErrCorrupt, size)
}

// watched restarts a timer whenever data arrives. It ends with ctx even if the
// body does not, so that nothing is downloaded that nobody wants any more.
type watched struct {
	ctx   context.Context
	r     io.Reader
	timer *time.Timer
	limit time.Duration
	first func() // called once, for the first data
}

func (w *watched) Read(p []byte) (int, error) {
	if err := w.ctx.Err(); err != nil {
		return 0, err
	}
	n, err := w.r.Read(p)
	if n > 0 {
		w.timer.Reset(w.limit)
		if w.first != nil {
			w.first()
			w.first = nil
		}
	}
	return n, err
}

// noteLatency keeps an estimate that follows a lower value at once and a higher
// one slowly, since a busy link makes answers late without being longer.
func (r *Fetcher) noteLatency(d time.Duration) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.latency == 0 || d < r.latency {
		r.latency = d
	} else {
		r.latency += (d - r.latency) / 32
	}
}
