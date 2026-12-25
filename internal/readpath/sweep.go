package readpath

import (
	"context"
	"errors"
	"fmt"
	"io"
	"sync/atomic"
	"time"

	"github.com/tejaswankalluri/open-spacefs/internal/chunkcache"
	"github.com/tejaswankalluri/open-spacefs/internal/pack"
	"github.com/tejaswankalluri/open-spacefs/internal/store"
)

// Files that are read together were mostly written together, so they lie in the
// same pack. Reading a folder of small files one after the other would still take
// a round trip each. So the second miss in a pack within missWindow starts a sweep:
// one GET for the whole pack, all of whose chunks go to the cache.
//
// Only misses of small files count. Large files are read ahead, and a random read in
// one, or a look at its end, says nothing about its neighbours.

const (
	// smallChunk is the shortest chunk of a file that is cut into several.
	smallChunk = 256 << 10
	// sweepBytes is what one sweep fetches. Every pack that a Builder makes fits; a
	// larger one is swept in sections of this size.
	sweepBytes = pack.TargetSize

	missWindow = 10 * time.Second
	maxSweeps  = 2 // at the same time, each with a buffer of sweepBytes

	// sweepNear is how far the wanted bytes may be ahead of a sweep for a reader to
	// wait for it, whatever its speed. A reader further ahead sends its own GET.
	sweepNear = 512 << 10

	sweepAgain = 10 * time.Minute // until the same section may be swept again
	sweepRetry = time.Minute      // the same after one that failed
	sweepStall = 5 * time.Second
	// A line that needs longer than sweepLimit for a sweep is better left to the
	// readers. Then there is none for slowPause.
	sweepLimit = 30 * time.Second
	slowPause  = 5 * time.Minute

	// Once sweeps have fetched sweepWaste in an hour, they go on only if at least one
	// byte in sweepUse was read. That ends them for programs that read a little of
	// each pack.
	sweepWaste = 1 << 30
	sweepUse   = 16

	keptSections = 1 << 12
)

var errSlow = errors.New("line is too slow to fetch whole packs")

// packBuffer takes a section or an uploaded pack. At most maxSweeps+maxKeeps are in
// use. They are used again, as otherwise they would be garbage as fast as packs come,
// and the process would grow to several times what it uses.
type packBuffer [sweepBytes + smallChunk]byte

const keepBuffers = 10 * time.Second // after the last use

func (r *Fetcher) takeBuffer() *packBuffer {
	r.mu.Lock()
	defer r.mu.Unlock()
	if n := len(r.sweeps.spare); n > 0 {
		b := r.sweeps.spare[n-1]
		r.sweeps.spare = r.sweeps.spare[:n-1]
		return b
	}
	return new(packBuffer)
}

// giveBuffer is called with mu held.
func (r *Fetcher) giveBuffer(b *packBuffer) {
	if r.o.reuse != nil {
		r.o.reuse(b[:])
	}
	r.sweeps.spare = append(r.sweeps.spare, b)
	if r.sweeps.drop == nil {
		r.sweeps.drop = time.AfterFunc(keepBuffers, func() {
			r.mu.Lock()
			defer r.mu.Unlock()
			r.sweeps.spare = nil
		})
	}
	r.sweeps.drop.Reset(keepBuffers)
}

// section is the part of a pack that one sweep fetches. Packs of up to sweepBytes
// have only section 0.
type section struct {
	pack pack.ID
	n    int64
}

func sectionOf(ref pack.Ref) section { return section{ref.Pack, ref.Off / sweepBytes} }

// sweptSection is a section that was swept, or the old place of chunks from one.
type sweptSection struct {
	again time.Time // when it may be swept again; guarded by Fetcher.mu
	// used has a bit for each usedUnit of the section that was read.
	used [(sweepBytes+smallChunk)/usedUnit/64 + 1]atomic.Uint64
}

// usedUnit is what each part of a section counts for when it is read.
const usedUnit = 4 << 10

// sweep fetches one section. Fetcher.mu guards what is below; the bytes in
// buf[:got] do not change any more.
type sweep struct {
	at  section
	off int64 // in the object

	buf     []byte
	got     int64
	first   time.Time // when the first bytes came
	over    bool      // no more bytes will come
	waiting []*chunk  // whose bytes are still to come
	readers int       // that copy from buf without the lock, except for the sweep itself
}

// has reports whether the bytes of ref are there.
func (s *sweep) has(ref pack.Ref) bool { return ref.Off+ref.StoredLen-s.off <= s.got }

// soon reports whether to wait for ref rather than to send a GET that takes
// latency.
func (s *sweep) soon(ref pack.Ref, latency time.Duration) bool {
	ahead := ref.Off + ref.StoredLen - s.off - s.got
	if ahead <= 0 {
		return true
	}
	reach := int64(sweepNear)
	if s.got > 0 {
		perSecond := float64(s.got) / max(time.Since(s.first), time.Millisecond).Seconds()
		reach = max(reach, int64(perSecond*latency.Seconds()))
	}
	return !s.over && ahead <= reach
}

// sweeps is the state of all sweeps, guarded by Fetcher.mu.
type sweeps struct {
	running map[section]*sweep
	bytes   int64     // fetched since since
	since   time.Time // reset every hour
	pause   time.Time // none before that

	spare []*packBuffer
	drop  *time.Timer // clears spare
}

// swept takes those chunks out of groups that a sweep brings, and starts one if it
// is time for that. The chunks belong to f.
func (r *Fetcher) swept(f *fetch, groups [][]*chunk) [][]*chunk {
	var take, here []*chunk
	var from []*sweep // of here
	var missed map[section]bool
	r.mu.Lock()
	for i, group := range groups {
		kept := group[:0:0]
		for _, c := range group {
			if isLegacy(c.ref) || c.loc.StoredLen > smallChunk || c.reread || c.holds == 0 {
				kept = append(kept, c)
				continue
			}
			at := sectionOf(c.loc)
			s := r.sweeps.running[at]
			if s == nil && c.urgent && c.small && !missed[at] {
				if missed == nil {
					missed = map[section]bool{}
				}
				missed[at] = true // one read counts once
				s = r.miss(at)
			}
			if s == nil || !s.soon(c.loc, r.latency) {
				kept = append(kept, c)
				continue
			}
			take = append(take, c)
			if s.has(c.loc) {
				here, from = append(here, c), append(from, s)
				s.readers++
			} else {
				s.waiting = append(s.waiting, c)
			}
			if old := sectionOf(c.ref); old != at && !r.sections.Contains(old) {
				r.sections.Add(old, &sweptSection{}) // so that reads by the old place count, see used
			}
		}
		groups[i] = kept
	}
	if len(take) > 0 {
		f.live -= len(take)
		r.newFetch(take) // it only counts who still wants them
	}
	r.mu.Unlock()
	for i, c := range here {
		r.serve(from[i], c)
		r.mu.Lock()
		from[i].readers--
		r.mu.Unlock()
	}
	return groups
}

// miss notes that a reader has to wait for a chunk in at, and starts a sweep if it
// is the second time. The caller holds mu.
func (r *Fetcher) miss(at section) *sweep {
	now := time.Now()
	last, ok := r.misses.Get(at)
	r.misses.Add(at, now)
	if !ok || now.Sub(last) > missWindow || r.closed || len(r.sweeps.running) >= maxSweeps ||
		r.o.sweeps < 0 || r.o.sweeps == 0 && !r.maySweep(at, now) {
		return nil
	}
	s := &sweep{at: at, off: at.n * sweepBytes}
	r.sweeps.running[at] = s
	r.sections.Add(at, &sweptSection{})
	r.stats.Sweeps++
	r.wg.Add(1)
	go r.sweep(s)
	return s
}

// maySweep checks the limits. The caller holds mu.
func (r *Fetcher) maySweep(at section, now time.Time) bool {
	if old, ok := r.sections.Peek(at); ok && now.Before(old.again) || now.Before(r.sweeps.pause) {
		return false
	}
	if now.Sub(r.sweeps.since) > time.Hour {
		r.sweeps.since, r.sweeps.bytes = now, 0
		r.sweptUsed.Store(0)
	}
	if r.sweeps.bytes-sweepUse*r.sweptUsed.Load() > sweepWaste {
		return false
	}
	// It counts as a background fetch.
	return r.running < r.o.Fetches && r.runBytes+sweepBytes <= r.o.FetchBytes &&
		r.runningBG < r.o.Fetches*3/4 && r.runBytesB+sweepBytes <= r.o.FetchBytes*3/4 && r.o.Cache.TakesUnread()
}

// used notes that n bytes at off of a chunk were served without a GET. Reading them
// again does not count, or a few files could lift the limit for unused data.
func (r *Fetcher) used(ref pack.Ref, off, n int64) {
	if ref.StoredLen > smallChunk || isLegacy(ref) || n <= 0 {
		return
	}
	at := sectionOf(ref)
	s, ok := r.sections.Peek(at)
	if !ok {
		return
	}
	off += ref.Off - at.n*sweepBytes
	for u := off / usedUnit; u <= (off+n-1)/usedUnit; u++ {
		if bit := uint64(1) << (u % 64); s.used[u/64].Load()&bit == 0 && s.used[u/64].Or(bit)&bit == 0 {
			r.sweptUsed.Add(usedUnit)
		}
	}
}

func (r *Fetcher) sweep(s *sweep) {
	defer r.wg.Done()
	slot := &fetch{n: sweepBytes, countBG: true}
	r.mu.Lock()
	r.count(slot, 1)
	r.stats.Gets++
	r.mu.Unlock()
	var size int64
	space := r.takeBuffer()
	err := guard("backend", func() (err error) {
		size, err = r.loadSection(s, space[:])
		return err
	})

	r.mu.Lock()
	r.count(slot, -1)
	r.dispatch()
	s.over = true
	rest := s.waiting // after an error, or their place is wrong
	s.waiting = nil
	r.sweeps.bytes += s.got
	if errors.Is(err, errSlow) {
		r.sweeps.pause = time.Now().Add(slowPause)
	}
	r.mu.Unlock()
	r.again(rest)

	if err == nil {
		err = guard("cache", func() error { return r.keepSection(s, size) })
	}
	next := sweepAgain
	if err != nil {
		next = sweepRetry
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	delete(r.sweeps.running, s.at)
	if at, ok := r.sections.Peek(s.at); ok {
		at.again = time.Now().Add(next)
	}
	if err == nil && s.readers == 0 { // nobody finds s any more
		r.giveBuffer(space)
	}
}

// loadSection fetches the section and hands out chunks as their bytes come. It returns
// the size of the object. There are no further attempts: who waits sends a GET.
func (r *Fetcher) loadSection(s *sweep, space []byte) (int64, error) {
	ctx, cancel := context.WithCancel(r.ctx)
	defer cancel()
	limit := min(sweepStall, r.o.stallTimeout)
	timer := time.AfterFunc(limit, cancel)
	defer timer.Stop()
	start := time.Now()
	// The last chunk of a section may reach into the next one.
	body, info, err := r.o.Backend.GetWithInfo(ctx, pack.Key(r.o.Space, s.at.pack), s.off, sweepBytes+smallChunk)
	if err != nil {
		return 0, err
	}
	defer body.Close()
	in := &watched{ctx: ctx, r: body, timer: timer, limit: limit, first: func() { r.noteLatency(time.Since(start)) }}
	buf := space[:max(min(int64(len(space)), info.Size-s.off), 0)]
	var first time.Time
	for got := 0; got < len(buf); {
		n, err := in.Read(buf[got:])
		if n > 0 {
			if got == 0 {
				first = time.Now()
			}
			got += n
			r.arrived(s, buf, int64(got), first)
		}
		if got == len(buf) {
			break
		}
		if err != nil {
			if err == io.EOF {
				err = io.ErrUnexpectedEOF
			}
			return 0, err
		}
		if d := time.Since(first); got > 0 && d > 2*time.Second && d*time.Duration(len(buf)/got) > sweepLimit {
			return 0, errSlow
		}
	}
	return info.Size, nil
}

// arrived makes buf[:got] known and serves those who waited for it.
func (r *Fetcher) arrived(s *sweep, buf []byte, got int64, first time.Time) {
	var here []*chunk
	r.mu.Lock()
	s.buf, s.got, s.first = buf, got, first
	rest := s.waiting[:0]
	for _, c := range s.waiting {
		if s.has(c.loc) {
			here = append(here, c)
		} else {
			rest = append(rest, c)
		}
	}
	clear(s.waiting[len(rest):])
	s.waiting = rest
	r.mu.Unlock()
	for _, c := range here {
		r.serve(s, c)
	}
}

// serve finishes a chunk whose bytes are there. If they are damaged it is read
// again, as after any other GET.
func (r *Fetcher) serve(s *sweep, c *chunk) {
	r.mu.Lock()
	buf := s.buf
	r.mu.Unlock()
	from := c.loc.Off - s.off
	data := append([]byte(nil), buf[from:from+c.loc.StoredLen]...) // buf is not to live longer because of it
	if c.loc.Check(data) == nil {
		r.used(c.loc, 0, int64(len(data)))
		r.finish(c, data, nil)
		return
	}
	c.reread = true
	r.mu.Lock()
	r.stats.Reread++
	r.mu.Unlock()
	r.again([]*chunk{c})
}

// again sends chunks of a sweep the usual way.
func (r *Fetcher) again(chunks []*chunk) {
	r.mu.Lock()
	var kept []*chunk
	for _, c := range chunks {
		if c.holds > 0 {
			r.leave(c.f)
			kept = append(kept, c)
		}
	}
	if len(kept) == 0 {
		r.mu.Unlock()
		return
	}
	f := r.newFetch(kept)
	r.mu.Unlock()
	r.place(f, kept)
}

// keepSection puts all chunks of a section into the cache. The footer says where
// they are. The cache checks each one and leaves out the damaged ones.
func (r *Fetcher) keepSection(s *sweep, size int64) error {
	var idx *pack.Index
	err := error(&pack.ShortTailError{})
	if s.off+s.got == size && s.got >= pack.MinTail {
		idx, err = pack.ParseTail(s.at.pack, size, s.buf)
	}
	if short := (*pack.ShortTailError)(nil); errors.As(err, &short) {
		ctx, cancel := context.WithTimeout(r.ctx, r.o.stallTimeout)
		defer cancel()
		idx, err = pack.Open(ctx, objectReader{r, pack.Key(r.o.Space, s.at.pack)}, s.at.pack, size, 0)
	}
	if err != nil {
		return err
	}
	if r.o.beforeInsert != nil {
		r.o.beforeInsert()
	}
	r.keepChunks(idx, s.buf, s.off, r.o.Cache.PutAhead)
	return nil
}

// keepChunks caches the chunks of a pack that are in data, which begins at off.
func (r *Fetcher) keepChunks(idx *pack.Index, data []byte, off int64, put func([]chunkcache.Chunk) error) {
	var puts []chunkcache.Chunk
	for _, ref := range idx.Refs() {
		from, to := ref.Off-off, ref.Off+ref.StoredLen-off
		if from >= 0 && to > from && to <= int64(len(data)) && !r.cached(ref) {
			puts = append(puts, chunkcache.Chunk{Hash: ref.Hash, Data: data[from:to:to]})
		}
	}
	putParts(puts, put)
}

// objectReader is a pack.ReaderAt. A pack that needs it is larger than any that a
// Builder makes now.
type objectReader struct {
	r   *Fetcher
	key string
}

func (o objectReader) ReadAt(ctx context.Context, p []byte, off int64) (int, error) {
	o.r.mu.Lock()
	o.r.stats.Gets++
	o.r.mu.Unlock()
	body, _, err := o.r.o.Backend.GetWithInfo(ctx, o.key, off, int64(len(p)))
	if errors.Is(err, store.ErrOutOfRange) {
		return 0, io.EOF
	}
	if err != nil {
		return 0, err
	}
	defer body.Close()
	n, err := io.ReadFull(body, p)
	if err != nil {
		return n, fmt.Errorf("%s: %w", o.key, io.ErrUnexpectedEOF)
	}
	return n, nil
}

const (
	maxKeeps = 1 // packs of Keep in memory
	keepWait = 2 * time.Second
)

// Keep caches the chunks of a pack that was uploaded here, so that what was saved
// on this computer can be read without the network. It copies body and returns before
// the cache has it. If the cache is much too slow, the pack is left out, and so are the
// next ones, without waiting again, until the cache has taken the one it is at.
func (r *Fetcher) Keep(id pack.ID, body []byte) {
	idx, err := pack.ParseTail(id, int64(len(body)), body)
	if err != nil {
		return // impossible: a Builder made it
	}
	select {
	case r.keeps <- struct{}{}:
	default:
		if r.keepStuck.Load() {
			return
		}
		wait := time.NewTimer(keepWait)
		defer wait.Stop()
		select {
		case r.keeps <- struct{}{}:
		case <-wait.C:
			r.keepStuck.Store(true)
			return
		case <-r.ctx.Done():
			return
		}
	}
	space := r.takeBuffer()
	data := append(space[:0], body...)
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.closed {
		<-r.keeps
		return
	}
	r.wg.Add(1)
	go func() {
		defer r.wg.Done()
		defer func() {
			r.keepStuck.Store(false)
			<-r.keeps
		}()
		_ = guard("cache", func() error { r.keepChunks(idx, data, 0, r.o.Cache.PutSaved); return nil })
		r.mu.Lock()
		defer r.mu.Unlock()
		r.giveBuffer(space)
	}()
}
