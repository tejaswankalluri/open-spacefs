package ingest

import (
	"context"
	"errors"
	"io"
	"sync"
	"time"

	"github.com/tejaswankalluri/open-spacefs/internal/metalog"
	"github.com/tejaswankalluri/open-spacefs/internal/pack"
)

const (
	putTimeout = 10 * time.Minute // for a pack on a very slow line
	backoffMin = time.Second
	backoffMax = time.Minute
)

// packer puts chunks into packs and uploads them, several at once. The number of
// builders bounds its memory: add waits while all of them are being uploaded.
type packer struct {
	g    *Ingest
	kind pack.Kind
	free chan *pack.Builder // nil for one that was not made yet

	mu      sync.Mutex
	cur     *outPack
	chunks  map[pack.Hash]packed // in packs that a pending change uses
	flushed time.Time
	timer   *time.Timer
	stopped bool
}

type packed struct {
	ref pack.Ref
	p   *outPack
}

// outPack is a pack of this process. packer.mu guards it.
type outPack struct {
	id     pack.ID
	from   *packer
	b      *pack.Builder
	size   int64
	hashes []pack.Hash
	// users counts the changes that need the pack. Once there are none, its chunks
	// are found in the Index or not at all.
	users  int
	stored chan struct{} // closed once it is in the store
	// announced: its AddPack is in a transaction. dead: the log does not take it,
	// or not any more.
	announced, dead bool
}

func (p *outPack) isStored() bool {
	select {
	case <-p.stored:
		return true
	default:
		return false
	}
}

func newPacker(g *Ingest, kind pack.Kind, builders int) *packer {
	p := &packer{g: g, kind: kind, free: make(chan *pack.Builder, builders), chunks: map[pack.Hash]packed{}}
	for range builders {
		p.free <- nil
	}
	return p
}

func (p *packer) stop() {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.stopped = true
	if p.timer != nil {
		p.timer.Stop()
	}
}

// find returns a chunk that is on its way already, and keeps its pack for uses.
func (p *packer) find(h pack.Hash, uses packSet) (pack.Ref, bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.findLocked(h, uses)
}

func (p *packer) findLocked(h pack.Hash, uses packSet) (pack.Ref, bool) {
	c, ok := p.chunks[h]
	if ok {
		uses.add(c.p)
	}
	return c.ref, ok
}

// packSet are the packs one change uses. It counts as one user of each.
type packSet map[*outPack]struct{}

func (s packSet) add(p *outPack) { // packer.mu is held
	if _, ok := s[p]; !ok {
		s[p] = struct{}{}
		p.users++
	}
}

// add stores a chunk in the current pack.
func (p *packer) add(ctx context.Context, h pack.Hash, data []byte, uses packSet) (pack.Ref, error) {
	for {
		p.mu.Lock()
		if ref, ok := p.findLocked(h, uses); ok {
			p.mu.Unlock()
			return ref, nil
		}
		if p.cur != nil {
			ref, err := p.cur.b.AddHashed(h, data)
			if err == nil {
				p.cur.hashes = append(p.cur.hashes, h)
				p.chunks[h] = packed{ref, p.cur}
				uses.add(p.cur)
				p.mu.Unlock()
				return ref, nil
			}
			if !errors.Is(err, pack.ErrFull) {
				p.mu.Unlock()
				return pack.Ref{}, err
			}
			p.seal()
		}
		p.mu.Unlock()

		var b *pack.Builder
		select {
		case b = <-p.free:
		case <-ctx.Done():
			return pack.Ref{}, ctx.Err()
		}
		if b == nil {
			var err error
			if b, err = pack.NewBuilder(p.kind); err != nil {
				p.free <- nil
				return pack.Ref{}, err
			}
		}
		p.mu.Lock()
		if p.cur == nil {
			p.cur = &outPack{id: b.ID(), from: p, b: b, stored: make(chan struct{})}
			b = nil
		}
		p.mu.Unlock()
		if b != nil { // someone else was faster
			p.free <- b
		}
	}
}

// flush uploads the current pack although it is not full.
func (p *packer) flush() {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.flushLocked()
}

func (p *packer) flushLocked() {
	if p.cur != nil {
		p.flushed = time.Now()
		if p.cur.users > 0 {
			p.g.credit.take(p.flushed)
		}
		p.seal()
	}
}

// isCurrent reports whether the pack that is being filled is one of uses.
func (p *packer) isCurrent(uses packSet) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	_, ok := uses[p.cur]
	return ok
}

// want flushes soon, but not more often than once per interval and as credit
// allows. Until then other files can join the pack.
func (p *packer) want(uses packSet) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if _, ok := uses[p.cur]; !ok || p.stopped {
		return
	}
	if p.timer != nil {
		p.timer.Stop()
	}
	p.flushIn(p.cur, p.g.cfg.Interval-time.Since(p.flushed))
}

func (p *packer) flushIn(cur *outPack, d time.Duration) {
	p.timer = time.AfterFunc(d, func() {
		p.mu.Lock()
		defer p.mu.Unlock()
		if p.cur != cur || p.stopped {
			return
		}
		if d := p.g.credit.wait(time.Now()); d > 0 {
			p.flushIn(cur, d)
			return
		}
		p.flushLocked()
	})
}

// seal hands the current pack to the upload. p.mu is held.
func (p *packer) seal() {
	o := p.cur
	p.cur = nil
	if o.users == 0 { // all files it was for are gone
		p.drop(o)
		o.b.Reset()
		p.free <- o.b
		return
	}
	body, err := o.b.Seal()
	if err != nil { // impossible: a pack in use has chunks
		panic(err)
	}
	o.size = int64(len(body))
	if !p.stopped {
		p.g.wg.Go(func() { p.upload(o, body) })
	}
}

// upload stores the pack, however long that takes. The key is new and the body
// always the same, so repeating it is harmless, and so is an old attempt that
// arrives late. The store client has its own retries; this loop is only for
// outages longer than those.
func (p *packer) upload(o *outPack, body []byte) {
	for wait := backoffMin; ; wait = min(2*wait, backoffMax) {
		ctx, cancel := context.WithTimeout(p.g.ctx, putTimeout)
		r := &bodyReader{b: body}
		err := p.g.cfg.Backend.Put(ctx, pack.Key(p.g.cfg.Space, o.id), r, int64(len(body)))
		cancel()
		r.detach()
		if err == nil {
			break
		}
		if p.g.ctx.Err() != nil {
			return
		}
		p.g.failed("upload pack", err)
		if !p.g.pause(wait) {
			return
		}
	}
	p.mu.Lock()
	b := o.b
	o.b = nil
	close(o.stored)
	p.mu.Unlock()
	p.g.kick()
	if p.g.cfg.OnStored != nil {
		p.g.cfg.OnStored(o.id, body)
	}
	b.Reset()
	p.free <- b
}

// bodyReader is the body of an upload. An HTTP client may go on reading after a
// request was cancelled, so the buffer is taken away from it before it is used
// again.
type bodyReader struct {
	mu  sync.Mutex
	b   []byte
	off int64
}

var errDetached = errors.New("ingest: upload has ended")

func (r *bodyReader) detach() {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.b = nil
}

func (r *bodyReader) Read(p []byte) (int, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.b == nil {
		return 0, errDetached
	}
	if r.off >= int64(len(r.b)) {
		return 0, io.EOF
	}
	n := copy(p, r.b[r.off:])
	r.off += int64(n)
	return n, nil
}

func (r *bodyReader) Seek(off int64, whence int) (int64, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	switch whence {
	case io.SeekCurrent:
		off += r.off
	case io.SeekEnd:
		off += int64(len(r.b))
	}
	if off < 0 || r.b == nil {
		return 0, errDetached
	}
	r.off = off
	return off, nil
}

// release ends the use of packs by one change.
func (p *packer) release(uses packSet) {
	p.mu.Lock()
	defer p.mu.Unlock()
	for o := range uses {
		if o.users--; o.users == 0 && o != p.cur {
			p.drop(o)
		}
	}
	clear(uses)
}

// kill makes sure that no change starts to use o any more.
func (p *packer) kill(o *outPack) {
	p.mu.Lock()
	defer p.mu.Unlock()
	o.dead = true
	p.drop(o)
}

func (p *packer) drop(o *outPack) {
	for _, h := range o.hashes {
		if p.chunks[h].p == o {
			delete(p.chunks, h)
		}
	}
	o.hashes = nil
}

// usable reports whether all of uses are stored and may be used. If one is dead,
// the content has to be built again.
func (p *packer) usable(uses packSet) (stored, dead bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	stored = true
	for o := range uses {
		stored = stored && o.isStored()
		dead = dead || o.dead
	}
	return stored, dead
}

// announce returns the packs of uses that are not in the log and whose AddPack is
// not on its way.
func (p *packer) announce(uses packSet) []*outPack {
	p.mu.Lock()
	defer p.mu.Unlock()
	var out []*outPack
	for o := range uses {
		if !o.announced {
			o.announced = true
			out = append(out, o)
		}
	}
	return out
}

func (p *packer) unannounce(o *outPack) {
	p.mu.Lock()
	defer p.mu.Unlock()
	o.announced = false
}

// share makes to a user of all packs in from.
func (p *packer) share(from, to packSet) {
	p.mu.Lock()
	defer p.mu.Unlock()
	for o := range from {
		to.add(o)
	}
}

// keep makes to a user of the packs in from that may still be used, and ends its use of
// those that may not.
func (p *packer) keep(from, to packSet) {
	p.mu.Lock()
	defer p.mu.Unlock()
	for o := range from {
		if !o.dead {
			to.add(o)
		}
	}
	for o := range to {
		if !o.dead {
			continue
		}
		delete(to, o)
		if o.users--; o.users == 0 && o != p.cur {
			p.drop(o)
		}
	}
}

func (o *outPack) op(kind pack.Kind) *metalog.AddPack {
	return &metalog.AddPack{Pack: o.id, Size: o.size, Kind: kind}
}

// pause waits. It returns false after Close.
func (g *Ingest) pause(d time.Duration) bool {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-t.C:
	case <-g.ctx.Done():
		return false
	}
	return true
}

func (g *Ingest) failed(what string, err error) {
	g.cfg.Logger.Warn("ingest: "+what+" failed, trying again", "err", err)
	g.mu.Lock()
	defer g.mu.Unlock()
	g.lastErr = err
}
