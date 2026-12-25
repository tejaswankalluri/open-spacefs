package ingest

import (
	"cmp"
	"errors"
	"fmt"
	"slices"
	"time"

	"golang.org/x/sync/errgroup"

	"github.com/tejaswankalluri/open-spacefs/internal/metalog"
	"github.com/tejaswankalluri/open-spacefs/internal/pack"
	"github.com/tejaswankalluri/open-spacefs/internal/wal"
)

const (
	// What one commit takes at most. The metadata log splits it into segments of
	// about this size anyway, and more would only make the first files wait.
	maxGroupSteps = 20_000
	maxGroupBytes = 4 << 20
	// smallBytes is the most payload of small files that is in memory.
	smallBytes = 32 << 20
	// maxFolders is the most new folders in one transaction, see makers.
	maxFolders = 500
	// maxExtents bounds the bookkeeping of a file with many small random writes.
	maxExtents = 1 << 14
	// lastN is the floor of a stream that has ended. It fits a signed integer.
	lastN = 1<<63 - 1
)

// txn is one transaction of a commit. Its intent is in the WAL.
type txn struct {
	id       metalog.TxnID
	seq      uint64 // of the intent
	ops      []metalog.Op
	steps    []*step  // whose changes it makes; none for a pack
	pack     *outPack // the pack it announces, if this process made it
	from     *packer
	certain  bool // cannot be refused with ErrPackNotLive
	index    int  // in the group
	resubmit bool

	done    bool
	res     metalog.Result
	err     error
	effects []metalog.Effect
	taken   map[uint64]bool // numbers, see findTaken
	shows   []bool          // see whereIs; only for those that may have landed earlier
}

// eligible reports whether a change to an open file need not wait for more.
// g.mu is held.
func (g *Ingest) eligible(s *step, now time.Time) bool {
	n := s.node
	if n.handles == 0 || g.pressure || s.seqs[0] <= g.flushTo || now.UnixNano()-s.since >= int64(g.cfg.MaxAge) {
		return true
	}
	if s.w == nil {
		return false
	}
	return s.w.frozen || s != n.last() || s.w.bytes >= g.cfg.FlushBytes || len(s.w.ext) >= maxExtents
}

// buildable reports whether the content of s can be made now.
func (g *Ingest) buildable(s *step, now time.Time) bool {
	return s.kind == stepWrite && s.state == stepPending && s.held == nil && !s.w.building && s.w.prep == nil &&
		s.w.retry <= now.UnixNano() && s.node.firstWrite() == s && g.eligible(s, now)
}

// isRaw reports whether s waits for prepareSmall to decide where its content goes.
func (s *step) isRaw() bool {
	return s.w != nil && s.state == stepPending && s.w.prep != nil && s.w.prep.isRaw
}

// wait sleeps until there is something to do: a call to kick, or the next look at
// open files if anything is pending. It returns false after Close.
func (g *Ingest) wait(c chan struct{}) bool {
	g.mu.Lock()
	busy := g.haltErr != nil || g.pending > g.parked || len(g.finished) > 0 || g.pressure || len(g.open) > 0
	g.mu.Unlock()
	var tick <-chan time.Time
	if busy {
		t := time.NewTimer(g.cfg.Interval)
		defer t.Stop()
		tick = t.C
	}
	select {
	case <-c:
	case <-tick:
	case <-g.ctx.Done():
	}
	return g.ctx.Err() == nil
}

// planLoop starts the chunking of large files and looks after the WAL.
func (g *Ingest) planLoop() {
	var lastDone, lastTold time.Time
	for g.wait(g.plan) {
		start := time.Now()
		g.mu.Lock()
		g.steps = slices.DeleteFunc(g.steps, func(s *step) bool { return s.state == stepSettled })
		g.replaceParked(start)
		if g.parked > 0 && start.Sub(lastTold) >= waitingAfter/4 {
			lastTold = start
			g.tellWaiting(start)
		}
		for _, s := range g.steps {
			if g.building >= g.cfg.Builders {
				break
			}
			if g.buildable(s, start) && !g.isSmall(s) && (s.w.size > MinChunk || g.rawBytes < smallBytes) {
				s.w.frozen, s.w.building = true, true
				g.building++
				base := s.node.base.content
				g.wg.Go(func() { g.runBuild(s, &base) })
			}
		}
		finished := len(g.finished) > 0
		g.mu.Unlock()

		// Usually a commit does this. But without a network there is none, and the
		// WAL would fill up with files that were deleted again.
		if finished && time.Since(lastDone) >= g.cfg.Interval && g.doneMu.TryLock() {
			lastDone = time.Now()
			if err := g.saveDone(); err != nil {
				g.failed("tidy the write log", err)
			}
			g.doneMu.Unlock()
		}
		g.tidy()
		// So that looking through many changes takes little of the time.
		if !g.pause(max(5*time.Millisecond, 10*time.Since(start))) {
			return
		}
	}
}

// tidy frees disk space that is held by a few live records.
func (g *Ingest) tidy() {
	g.mu.Lock()
	pressure := g.pressure
	g.mu.Unlock()
	st := g.cfg.WAL.Stats()
	share := 0.5
	if pressure || st.Blocked > 0 {
		share = 0.95
	} else if st.UsedBytes < st.MaxBytes/2 || st.LiveBytes > st.UsedBytes/2 {
		return
	}
	if _, err := g.cfg.WAL.Compact(g.ctx, share); g.noteWAL(err) != nil && g.ctx.Err() == nil {
		g.cfg.Logger.Warn("ingest: compact the write log", "err", err)
	}
	g.mu.Lock()
	g.progress()
	g.mu.Unlock()
}

// progress wakes all that wait for room or for the end of a commit. g.mu is held.
func (g *Ingest) progress() {
	close(g.room)
	g.room = make(chan struct{})
}

// isSmall reports whether a commit can make the content of s by itself.
func (g *Ingest) isSmall(s *step) bool {
	return s.w.size <= MinChunk && !needsBase(&s.w.layer, &s.node.base.content)
}

func (g *Ingest) runBuild(s *step, base *metalog.Content) {
	p, err := g.prepare(g.ctx, s.node.base.id, base, &s.w.layer)
	if err != nil && !errors.Is(err, errDamaged) && g.isFatal(err) {
		g.halt(err)
	}
	g.mu.Lock()
	g.building--
	s.w.building = false
	switch {
	case s.state == stepSettled || s.held != nil || g.ctx.Err() != nil: // deleted meanwhile
		if p != nil {
			p.isRaw = false // was not counted yet
			g.releasePrep(p)
		}
	case err != nil:
		g.mu.Unlock()
		if errors.Is(err, errDamaged) {
			g.park(s, err)
		} else {
			g.postpone(s, "prepare upload", err)
		}
		g.mu.Lock()
	default:
		s.w.fails = 0
		s.w.prep = p
		if p.isRaw {
			g.rawBytes += int64(len(p.raw))
		} else {
			g.releaseKept(s)
		}
		g.data.want(p.packs)
		g.meta.want(p.meta)
	}
	g.mu.Unlock()
	g.kick()
}

// delayedAfter is how many failures in a row are reported with a Delayed event.
// That is after about three minutes.
const delayedAfter = 8

// postpone notes that the content of s cannot be made now. Others go on.
func (g *Ingest) postpone(s *step, what string, err error) {
	g.failed(what, err)
	g.mu.Lock()
	wait := backoffMax
	if s.w.fails < 6 {
		wait = min(backoffMin<<s.w.fails, backoffMax)
	}
	s.w.fails++
	s.w.retry = time.Now().Add(wait).UnixNano()
	report := s.w.fails == delayedAfter && s.state != stepSettled
	e := g.event(Delayed, s, err)
	g.mu.Unlock()
	if report {
		g.cfg.OnEvent(e)
	}
}

// park gives up on s until the next Open, but keeps its data.
func (g *Ingest) park(s *step, err error) {
	g.mu.Lock()
	if s.state == stepSettled {
		g.mu.Unlock()
		return
	}
	g.parkLocked(s, err)
	if g.replaceParkedStep(s, time.Now()) {
		g.mu.Unlock()
		return
	}
	e := g.event(Parked, s, err)
	g.progress()
	g.mu.Unlock()
	g.cfg.Logger.Error("ingest: a change cannot be uploaded and stays in the write log", "ino", e.Ino, "name", e.Name, "op", e.Op, "err", err)
	g.cfg.OnEvent(e)
}

// event describes s as the caller knows it. g.mu is held.
func (g *Ingest) event(kind EventKind, s *step, err error) Event {
	i := g.callerIno(s.node.base.logIno)
	return Event{Kind: kind, Op: s.kind.String(), Ino: i, NewIno: i, Parent: g.callerIno(s.node.base.parent), Name: s.node.base.name, Err: err}
}

func (g *Ingest) parkLocked(s *step, err error) {
	if s.state != stepSettled {
		s.state, g.why[s] = stepParked, err
		g.parked++
		g.lastErr = err
		g.releaseKept(s)
	}
}

// unpark is called before s gets another state. It reports whether it was parked.
func (g *Ingest) unpark(s *step) bool {
	if s.state != stepParked {
		return false
	}
	g.parked--
	delete(g.why, s)
	return true
}

// commitLoop puts what is ready into the log, one group after the other. As the
// log takes about a commit per second, whatever arrives meanwhile shares the
// next one. With one group at a time, an error concerns only the group.
func (g *Ingest) commitLoop() {
	var last time.Time
	for first := true; first || g.wait(g.commit); first = false {
		g.report()
		g.mu.Lock()
		halt, unsaved := g.haltErr, g.unsaved
		g.mu.Unlock()
		if unsaved {
			g.doneMu.Lock()
			ok := g.store()
			g.doneMu.Unlock()
			if !ok {
				return
			}
			g.tellNumbers()
		}
		if halt != nil && !g.stop(halt) {
			return
		}
		if g.isOpen() {
			// From before the restart. Nothing new may be sent before the outcome of
			// these is known.
			if !g.finishGroup() {
				return
			}
			continue
		}
		now := time.Now()
		g.mu.Lock()
		urgent := g.urgent(now)
		if urgent {
			g.hurry(now)
		}
		work := slices.ContainsFunc(g.steps, func(s *step) bool { return s.isRaw() || g.ready(s, now) || g.buildable(s, now) && g.isSmall(s) })
		g.mu.Unlock()
		if !work {
			// So that looking through many changes takes little of the time.
			if !g.pause(10 * time.Since(now)) {
				return
			}
			continue
		}
		if !urgent && g.credit.wait(now) > 0 {
			if !g.pause(10 * time.Since(now)) {
				return
			}
			continue // look again soon, as it may become urgent
		}
		wait := max(g.cfg.Linger, g.cfg.Interval-now.Sub(last))
		if urgent {
			wait = 0
		}
		if !g.linger(wait) {
			return
		}
		if !g.prepareSmall() || !g.checkNumbers() {
			continue
		}
		g.checkPacks()
		start := time.Now()
		if g.formGroup(); g.isOpen() {
			last = start
			if !g.finishGroup() {
				return
			}
			kick(g.commit) // there may be more
		} else {
			g.checkCircle()
		}
	}
}

// linger waits for d, or until the upload is urgent. It returns false after Close.
func (g *Ingest) linger(d time.Duration) bool {
	if d <= 0 {
		return true
	}
	t := time.NewTimer(d)
	defer t.Stop()
	for {
		select {
		case <-t.C:
			return true
		case <-g.commit:
			now := time.Now()
			g.mu.Lock()
			urgent := g.urgent(now)
			g.mu.Unlock()
			if urgent {
				return true
			}
			if !g.pause(10 * time.Since(now)) { // see commitLoop
				return false
			}
		case <-g.ctx.Done():
			return false
		}
	}
}

// urgent reports whether the upload must not wait for more credit. g.mu is held.
//
// It must not stay urgent because of changes that cannot go, or each save would
// be a commit of its own for as long as that lasts. So a Flush counts only if
// something that it waits for can go now, and a WAL that is full of such changes
// does not count: then others wait for credit too, which with the defaults is less
// than Config.FullWait.
func (g *Ingest) urgent(now time.Time) bool {
	return g.flushing > 0 && slices.ContainsFunc(g.steps, func(s *step) bool { return s.state == stepPending && s.seqs[0] <= g.flushTo && g.canGo(s, now) }) ||
		(g.pressure || g.nearlyFull()) && !g.stuck()
}

// canGo reports whether a commit, or the upload of a pack that is not full, is all
// that s needs. g.mu is held.
func (g *Ingest) canGo(s *step, now time.Time) bool {
	if g.ready(s, now) || s.isRaw() || g.buildable(s, now) && g.isSmall(s) {
		return true
	}
	return s.w != nil && s.state == stepPending && s.held == nil && s.w.prep != nil &&
		(g.data.isCurrent(s.w.prep.packs) || g.meta.isCurrent(s.w.prep.meta))
}

// stuck reports whether more than half of the room is taken by changes that do not
// go on: parked, set aside, delayed for minutes, or waiting for one of these. g.mu
// is held.
func (g *Ingest) stuck() bool {
	st := g.cfg.WAL.Stats()
	bytes, recs, steps := g.asideSize.bytes, g.asideSize.recs, 0
	for s := range g.blocked(func(s *step) bool { return s.w != nil && s.w.fails >= delayedAfter }) {
		steps++
		recs += len(s.seqs)
		if s.w != nil {
			bytes += s.w.bytes
		}
	}
	return bytes > g.most(st)/2 || recs > st.MaxRecords/2 || steps > g.cfg.MaxPending/2
}

// hurry uploads the packs that are not full, if that is urgent and no other file
// of which this is true can still be added. g.mu is held.
func (g *Ingest) hurry(now time.Time) {
	all := g.pressure || g.nearlyFull()
	data, meta := false, false
	for _, s := range g.steps {
		if s.w == nil || s.state != stepPending || s.held != nil || !all && s.seqs[0] > g.flushTo {
			continue
		}
		if s.w.building || g.buildable(s, now) && !g.isSmall(s) {
			return
		}
		if p := s.w.prep; p != nil {
			data, meta = data || g.data.isCurrent(p.packs), meta || g.meta.isCurrent(p.meta)
		}
	}
	if data {
		g.data.flush()
	}
	if meta {
		g.meta.flush()
	}
}

// report tells the user what was noted under the lock.
func (g *Ingest) report() {
	g.mu.Lock()
	notices := g.notices
	g.notices = nil
	g.mu.Unlock()
	var told []uint64
	for _, n := range notices {
		e := n.Event
		text := "ingest: a change cannot be uploaded and stays in the write log"
		switch e.Kind {
		case Refused:
			text = "ingest: a change is not carried out"
		case Delayed, Waiting:
			text = "ingest: a change is not uploaded yet"
		}
		g.cfg.Logger.Error(text, "ino", e.Ino, "name", e.Name, "op", e.Op, "err", e.Err)
		g.cfg.OnEvent(e)
		told = append(told, n.seqs...)
	}
	if len(told) > 0 { // only now, as changes wait until this is stored
		g.mu.Lock()
		g.finish(told...)
		g.unsaved = true // so that it is not told again
		g.mu.Unlock()
	}
}

// notice is an event to be sent by commitLoop.
type notice struct {
	Event
	seqs []uint64 // of records that are only needed until then
}

func (g *Ingest) tell(e Event) { g.notices = append(g.notices, notice{Event: e}) }

func (g *Ingest) isOpen() bool {
	g.mu.Lock()
	defer g.mu.Unlock()
	return len(g.open) > 0
}

// prepareSmall reads all small files that wait, and decides together for them
// whether they travel in the log or in a pack.
func (g *Ingest) prepareSmall() bool {
	now := time.Now()
	var fresh, small []*step
	var bases []metalog.Content
	g.mu.Lock()
	total, most := g.rawBytes, int64(0)
	for _, s := range g.steps {
		if s.w == nil || s.state != stepPending {
			continue
		}
		if s.isRaw() {
			small = append(small, s)
			most = max(most, s.w.size)
		} else if g.buildable(s, now) && g.isSmall(s) && total+s.w.size <= smallBytes && len(fresh) < maxGroupSteps {
			s.w.frozen, s.w.building = true, true
			total += s.w.size
			fresh, bases = append(fresh, s), append(bases, s.node.base.content)
			most = max(most, s.w.size)
		}
	}
	g.mu.Unlock()

	preps, errs := make([]*prep, len(fresh)), make([]error, len(fresh))
	var eg errgroup.Group
	eg.SetLimit(8)
	const batch = 64
	for from := 0; from < len(fresh); from += batch {
		eg.Go(func() error {
			for i := from; i < min(from+batch, len(fresh)); i++ {
				preps[i], errs[i] = g.prepare(g.ctx, fresh[i].node.base.id, &bases[i], &fresh[i].w.layer)
			}
			return nil
		})
	}
	_ = eg.Wait()
	for i, s := range fresh {
		g.mu.Lock()
		s.w.building = false
		dropped := s.state == stepSettled || s.held != nil
		if errs[i] == nil && !dropped {
			s.w.prep = preps[i]
			g.rawBytes += int64(len(preps[i].raw))
			small = append(small, s)
		}
		g.mu.Unlock()
		if errs[i] == nil || dropped || g.ctx.Err() != nil {
			continue
		}
		if errors.Is(errs[i], errDamaged) {
			g.park(s, errs[i])
		} else {
			g.postpone(s, "read saved data", errs[i])
		}
	}

	// Under the lock, as a file may be deleted at any time.
	g.mu.Lock()
	small = slices.DeleteFunc(small, func(s *step) bool { return !s.isRaw() })
	if most <= metalog.MaxInlineChunk && total <= g.cfg.InlineBytes {
		for _, s := range small {
			p := s.w.prep
			p.certain = true
			if len(p.raw) > 0 {
				p.content = metalog.NewContent(metalog.InlineChunk(p.raw))
			}
			g.cooked(p)
			g.releaseKept(s)
		}
		g.mu.Unlock()
		return true
	}
	preps, raws := make([]*prep, len(small)), make([][]byte, len(small))
	for i, s := range small {
		preps[i], raws[i] = s.w.prep, s.w.prep.raw
	}
	g.mu.Unlock()
	return g.packSmall(small, preps, raws)
}

// cooked notes that the raw bytes of p are not needed any more. g.mu is held.
func (g *Ingest) cooked(p *prep) {
	g.rawBytes -= int64(len(p.raw))
	p.raw, p.isRaw = nil, false
}

// packSmall stores small files in packs and waits for these, as nothing else is
// likely to be ready earlier.
func (g *Ingest) packSmall(small []*step, preps []*prep, raws [][]byte) bool {
	hashes := make([]pack.Hash, len(raws))
	for i, b := range raws {
		hashes[i] = pack.Sum(b)
	}
	found, err := g.cfg.Index.FindChunks(g.ctx, hashes)
	if err != nil {
		if err = fmt.Errorf("find chunks: %w", err); g.isFatal(err) {
			return g.stop(err)
		}
		g.failed("prepare upload", err)
		return true // others may be ready
	}
	all := packSet{}
	for i, s := range small {
		uses := packSet{}
		var c []metalog.Chunk
		if len(raws[i]) > 0 {
			ref, ok := found[hashes[i]]
			if !ok || ref.Len != int64(len(raws[i])) {
				if ref, err = g.data.add(g.ctx, hashes[i], raws[i], uses); err != nil {
					g.data.release(all)
					return g.ctx.Err() == nil
				}
			}
			c = append(c, metalog.PackedChunk(ref))
		}
		g.mu.Lock()
		if p := preps[i]; s.w.prep != p { // deleted meanwhile
			g.data.release(uses)
		} else {
			p.content, p.packs, p.certain = metalog.NewContent(c...), uses, len(c) == 0
			g.cooked(p)
			g.data.share(uses, all)
			g.releaseKept(s)
		}
		g.mu.Unlock()
	}
	g.data.flush()
	defer g.data.release(all)
	for o := range all {
		select {
		case <-o.stored:
		case <-g.ctx.Done():
			return false
		}
	}
	return true
}

// ready reports whether s can go into a commit, apart from its deps. g.mu is
// held.
func (g *Ingest) ready(s *step, now time.Time) bool {
	if s.state != stepPending || s.held != nil {
		return false
	}
	switch s.kind {
	case stepCreate:
		n := s.node
		if n.base.typ != metalog.TypeFile {
			return true
		}
		// With its first content, so that nobody sees it empty.
		if w := n.steps[1:]; len(w) > 0 && w[0].kind == stepWrite {
			return w[0].held != nil || g.ready(w[0], now)
		}
		return g.eligible(s, now)
	case stepWrite:
		p := s.w.prep
		if p == nil || s.isRaw() {
			return false
		}
		stored, dead := g.data.usable(p.packs)
		metaStored, metaDead := g.meta.usable(p.meta)
		if dead || metaDead {
			g.rebuild(s)
			return false
		}
		return stored && metaStored
	}
	return true
}

// rebuild throws away the content of s, so that it is made again. Those of its packs
// that are fine are kept until then, so that only the rest is uploaded again. If all of a
// large file were, some pack of it could be too old each time on a slow line.
func (g *Ingest) rebuild(s *step) {
	if s.w == nil || s.w.prep == nil {
		return
	}
	kept := s.w.rare().kept
	if kept == nil {
		kept = &prep{packs: packSet{}, meta: packSet{}}
	}
	g.data.keep(s.w.prep.packs, kept.packs)
	g.meta.keep(s.w.prep.meta, kept.meta)
	s.w.rarely().kept = nil
	g.discard(s)
	s.w.seldom.kept = kept
	kick(g.plan)
}

// refusedAfter is how many contents of a write have to be made in vain until there is a
// Delayed event.
const refusedAfter = 5

// packsRefused is rebuild for a content that cannot land because of its packs. g.mu is
// held.
func (g *Ingest) packsRefused(s *step, err error) {
	if s.w == nil || s.w.prep == nil {
		return
	}
	g.rebuild(s)
	r := s.w.rarely()
	r.refused++
	if n := r.refused - 3; n >= 0 { // usually the second one lands
		s.w.retry = time.Now().Add(min(backoffMin<<min(n, 6), backoffMax)).UnixNano()
	}
	if r.refused >= refusedAfter {
		g.lastErr = fmt.Errorf("%w, %d times: %v", ErrPacksLost, r.refused, err)
		g.repeated = g.lastErr
	}
	if r.refused == refusedAfter {
		g.tell(g.event(Delayed, s, g.lastErr))
	}
}

// checkPacks looks for contents that the log would refuse, as far as this machine
// knows, because a pack that they use is not live any more. They are made again. If they
// were sent, their other packs would be in the log without a use, and the collector gives
// such packs up much sooner than those that nobody has announced.
func (g *Ingest) checkPacks() {
	now := time.Now()
	type content struct {
		s *step
		p *prep
	}
	var all []content
	own := map[pack.ID]*outPack{}
	g.mu.Lock()
	for _, s := range g.steps {
		if s.w == nil || !g.ready(s, now) || s.w.prep.certain {
			continue
		}
		all = append(all, content{s, s.w.prep})
		for _, packs := range []packSet{s.w.prep.packs, s.w.prep.meta} {
			for o := range packs {
				own[o.id] = o
			}
		}
	}
	g.mu.Unlock()
	if len(all) == 0 {
		return
	}

	bad := map[pack.ID]bool{}
	var refused []content
	err := g.cfg.State.View(g.ctx, func(v metalog.View) error {
		isBad := func(id pack.ID) (bool, error) {
			b, ok := bad[id]
			if ok {
				return b, nil
			}
			p, err := v.Pack(id)
			if err != nil {
				return false, err
			}
			if p == nil {
				b = own[id] == nil // ours are announced with the content
			} else {
				b = p.State != metalog.PackLive
			}
			bad[id] = b
			return b, nil
		}
		for _, c := range all {
			b, err := usesAny(&c.p.content, isBad)
			if err != nil {
				return err
			}
			if b {
				refused = append(refused, c)
			}
		}
		return nil
	})
	if err != nil { // the log finds out
		g.failed("look up packs", err)
	}
	if len(refused) == 0 {
		return
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	for id, b := range bad {
		if o := own[id]; b && o != nil {
			o.from.kill(o)
		}
	}
	for _, c := range refused {
		if c.s.state == stepPending && c.s.w.prep == c.p {
			g.packsRefused(c.s, metalog.ErrPackNotLive)
		}
	}
}

// usesAny reports whether is holds for a pack that c uses. It asks for each of them.
func usesAny(c *metalog.Content, is func(pack.ID) (bool, error)) (any bool, err error) {
	var last pack.ID // neighbours are often in the same one
	ask := func(id pack.ID) {
		if err == nil && id != last {
			var b bool
			b, err = is(id)
			any, last = any || b, id
		}
	}
	for i := range c.Chunks {
		if ref, ok := c.Chunks[i].Ref(); ok {
			ask(ref.Pack)
		}
	}
	for _, p := range c.Pages {
		ask(p.Ref.Pack)
	}
	for _, id := range c.PagePacks {
		ask(id)
	}
	return any, err
}

// replaceParked lets the writes go on that are parked but do not matter any more, as a
// later save of the file has all of it. g.mu is held.
func (g *Ingest) replaceParked(now time.Time) {
	if g.parked == 0 {
		return
	}
	for _, s := range g.steps {
		if s.state == stepParked {
			g.replaceParkedStep(s, now)
		}
	}
}

func (g *Ingest) replaceParkedStep(s *step, now time.Time) bool {
	n := s.node
	if s.held != nil || !g.replaceWrites(n, slices.Index(n.steps, s), func(by *step) bool { return g.eligible(by, now) }) {
		return false
	}
	g.cfg.Logger.Info("ingest: a change that could not be uploaded is replaced by a later save", "ino", g.callerIno(n.base.logIno), "name", n.view.name)
	return true
}

// replaceWrites gives the writes of n from the given step on the content of the last one
// that has all of the file and for which ok holds. They are sent with it. So each still has
// its place among the changes of the file, and covers only its own records, as before. These
// are released once what replaces them is in the log. If the process ends before that, the
// next one tries again what they were. It returns false if that changes nothing.
func (g *Ingest) replaceWrites(n *node, from int, ok func(*step) bool) bool {
	to := len(n.steps) - 1
	for ; to > from; to-- {
		if x := n.steps[to]; x.kind == stepWrite && x.state == stepPending && x.held == nil && x.w.isWhole() && ok(x) {
			break
		}
	}
	if to <= from {
		return false
	}
	by := n.steps[to]
	last := by.seqs[len(by.seqs)-1]
	all := n.steps[from:to]
	if slices.ContainsFunc(all, func(x *step) bool {
		return x.state != stepPending && x.state != stepParked || x.held != nil || x.w != nil && x.w.building
	}) || !slices.ContainsFunc(all, func(x *step) bool { return x.w != nil && x.w.rare().by < last }) { // or it was tried with this one
		return false
	}
	for _, x := range all {
		if x.w != nil {
			g.discard(x)
			r := x.w.rarely()
			if r.own == nil {
				own := x.w.layer
				r.own = &own
			}
			x.w.layer = layer{ext: slices.Clone(by.w.ext), size: by.w.size}
			r.by, x.w.frozen = last, true
			x.w.retry, x.w.fails = 0, 0
		}
		if g.unpark(x) {
			x.state = stepPending
		}
	}
	n.refresh()
	return true
}

// waitingAfter is how long a change waits for a parked one until the user is told. By then
// a save that is made in several steps is complete.
const waitingAfter = time.Minute

// tellWaiting tells the user of the files with changes that could go, if they did not wait
// for a parked one. Such a change can be about another file, for example the new one that
// has the name now. g.mu is held.
func (g *Ingest) tellWaiting(now time.Time) {
	blocked := g.blocked(func(*step) bool { return false })
	still := map[*node]bool{}
	for _, s := range g.steps {
		if _, ok := blocked[s]; !ok || s.state != stepPending || s.held != nil {
			continue
		}
		n := s.node
		if s.kind == stepCreate && n.base.typ == metalog.TypeFile && len(n.steps) > 1 && n.steps[1].state == stepParked {
			continue // the event was about both
		}
		if still[n] = true; n.waits || !g.eligible(s, now) || now.UnixNano()-s.since < int64(waitingAfter) {
			continue
		}
		n.waits = true
		err := ErrWaits
		if p := g.waitsFor(s); p != nil {
			err = fmt.Errorf("%w: %q: %w", ErrWaits, p.node.base.name, g.why[p])
		}
		g.tell(g.event(Waiting, s, err))
		kick(g.commit) // it tells
	}
	for _, s := range g.steps {
		if s.node.waits && !still[s.node] {
			s.node.waits = false
		}
	}
}

// waitsFor returns a parked change that s waits for, if it finds one.
func (g *Ingest) waitsFor(s *step) *step {
	seen := map[*step]bool{s: true}
	for todo := []*step{s}; len(todo) > 0; todo = todo[1:] {
		at := todo[0]
		if at.state == stepParked {
			return at
		}
		next := slices.Clone(at.deps)
		if at.kind == stepCreate && len(at.node.steps) > 1 && at.node.steps[0] == at {
			next = append(next, at.node.steps[1]) // goes with its content
		}
		if at.held != nil {
			next = append(next, at.held)
		}
		for _, d := range next {
			if d.state != stepSettled && !seen[d] {
				seen[d] = true
				todo = append(todo, d)
			}
		}
	}
	return nil
}

// isWhole reports whether nothing of the content below shows.
func (l *layer) isWhole() bool {
	whole := true
	l.pieces(0, l.size, func(p piece) { whole = whole && p.kind != pieceBelow })
	return whole
}

// seen is the version of a file that the next operation of a group builds on.
type seen struct {
	ver   uint64
	inLog bool
}

var errCircle = errors.New("ingest: changes wait for each other and are not uploaded; this is a mistake in the program, a restart may help")

// checkCircle reports if changes wait and none of them can ever go. That must not
// happen, and nobody would hear of it.
func (g *Ingest) checkCircle() {
	g.mu.Lock()
	defer g.mu.Unlock()
	if len(g.open) > 0 {
		return
	}
	waiting := 0
	parked := g.blocked(func(*step) bool { return false })
	for _, s := range g.steps {
		if _, ok := parked[s]; ok || s.state == stepSettled {
			continue
		}
		if s.held == nil && s.before(func(*step) bool { return false }) {
			waiting = 0
			break
		}
		waiting++
	}
	switch {
	case waiting == 0:
		g.circle = false
	case !g.circle:
		g.circle = true
		g.cfg.Logger.Error(errCircle.Error(), "changes", waiting)
		fallthrough
	default:
		g.lastErr = errCircle
	}
}

// makers returns the creations without an outcome of all that s names by its number:
// its file, the folder it goes to, and the folder it replaces. If the number is taken, the
// creation is refused, and what names it would happen to the file or folder of
// somebody else. So s may only go into the transaction of the creation, which is
// refused as a whole, or has to wait. g.mu is held.
func (g *Ingest) makers(s *step) (all []*step) {
	add := func(c *step) {
		if c != nil && c != s && c.state != stepSettled && !slices.Contains(all, c) {
			all = append(all, c)
		}
	}
	if s.node.created() {
		add(s.node.steps[0])
	}
	// A file is replaced only if it has the content that ours has, so theirs is safe.
	// That matters, as each of many saves by an editor replaces the one before it.
	if o := s.other; o != nil && o.created() && o.steps[0].held != s && o.base.typ != metalog.TypeFile {
		add(o.steps[0])
	}
	if s.kind == stepCreate || s.kind == stepRename || s.kind == stepWrite {
		if u := g.dirs[g.logIno(s.parent)]; u != nil {
			add(u.maker)
		}
	}
	return all
}

// joinMaker returns the transaction of the group that has the creations s depends on,
// if s may be a part of it. ok is false if s has to wait for their outcome.
//
// New folders go with the folder they are in, so that a deep tree does not take a commit
// for each level. A new file goes with its content, name and attributes, as before: a
// save by an editor takes one commit, and nobody sees half of it. Files in new folders
// wait. If they went along, a content or a name that is refused would hold up the whole
// tree.
func (g *Ingest) joinMaker(s *step, in map[*step]*txn) (join *txn, ok bool) {
	for _, c := range g.makers(s) {
		t := in[c]
		if t == nil || join != nil && join != t || c.node.solo {
			return nil, false
		}
		join = t
	}
	n := s.node
	switch {
	case join == nil:
		return nil, true
	case n.solo:
		return nil, false
	case s.kind == stepCreate:
		return join, n.base.typ == metalog.TypeDir && len(join.ops) < maxFolders
	default:
		return join, n.base.typ != metalog.TypeDir && n.created() && in[n.steps[0]] == join && (s.kind == stepRename || s.kind == stepAttr)
	}
}

// split takes the content of a new file out of its creation, so that there is an
// operation for each step. More can follow then.
func (t *txn) split() {
	if len(t.ops) == len(t.steps) {
		return
	}
	c, s := *t.ops[0].(*metalog.Create), t.steps[1]
	w := &metalog.Write{
		Ino: c.Inode.Ino, Base: metalog.NewVersion(), Ver: c.Inode.Ver, Mtime: c.Inode.Mtime, Content: c.Inode.Content,
		Parent: c.Inode.Parent, Name: c.Inode.Name, ParentName: c.ParentName, Mode: c.Inode.Mode,
	}
	c.Inode.Ver, c.Inode.Content, c.Inode.Mtime = w.Base, metalog.Content{}, s.node.base.mtime
	t.ops = []metalog.Op{&c, w}
}

// inOrder puts the creations of folders into the order of their records, in which each
// comes after the folder it is in. The record of a commit does not say which operation
// is for which change.
func (t *txn) inOrder() {
	if len(t.steps) != len(t.ops) || slices.ContainsFunc(t.steps, func(s *step) bool { return s.kind != stepCreate }) {
		return
	}
	ops := map[*step]metalog.Op{}
	for i, s := range t.steps {
		ops[s] = t.ops[i]
	}
	slices.SortFunc(t.steps, func(a, b *step) int { return cmp.Compare(a.seqs[0], b.seqs[0]) })
	for i, s := range t.steps {
		t.ops[i] = ops[s]
	}
}

// formGroup turns what is ready into transactions, stores them in the WAL and
// makes them the open group.
//
// Changes go in the order they were made. One is left for a later commit if a
// change it depends on is not in the log or in this group before it. It also has
// to wait for a content that may be refused (ErrPackNotLive), because that would
// be sent again and come after it. Only changes of attributes and name go into
// the transaction of the content itself, so that a save by an editor takes one
// commit. And nothing goes ahead that names something new by its number, see
// makers.
func (g *Ingest) formGroup() {
	now := time.Now()
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.unsaved {
		// Something was given up just now (Discard). What comes after it must not be sent
		// before that is stored: the next process would have it in front of that again.
		kick(g.commit)
		return
	}
	if g.stream.IsZero() {
		// It has to be stored before its first use; the group is synced as a whole.
		id := metalog.NewID()
		loc, err := g.append(wal.Header{Type: recStream}, encodeStream(id))
		if err != nil {
			g.noRoom(err)
			return
		}
		g.stream, g.streamSeq = id, loc.Seq
	}

	var packs, group []*txn // packs go first, as whoever uses one can be anywhere
	in := map[*step]*txn{}
	vers := map[*node]seen{}
	ver := func(n *node) seen {
		if v, ok := vers[n]; ok {
			return v
		}
		return seen{n.base.ver, n.base.inLog}
	}
	bytes, steps := 0, 0
	add := func(t *txn) {
		t.index = len(group)
		group = append(group, t)
		for _, s := range t.steps {
			in[s] = t
		}
	}
	writeOp := func(n *node, s *step, base uint64) *metalog.Write {
		p := s.w.prep
		for _, from := range []*packer{g.data, g.meta} {
			uses := p.packs
			if from == g.meta {
				uses = p.meta
			}
			for _, o := range from.announce(uses) {
				// Not certain, but whoever uses the pack is refused with it.
				packs = append(packs, &txn{pack: o, from: from, ops: []metalog.Op{o.op(from.kind)}, certain: true})
			}
		}
		bytes += 110 * (len(p.content.Chunks) + len(p.content.Pages))
		w := &metalog.Write{
			Ino: n.base.logIno, Base: base, Ver: metalog.NewVersion(), Mtime: s.w.mtime, Content: p.content,
			Parent: g.logIno(s.parent), Name: s.name, ParentName: s.parentName, Mode: n.base.mode,
		}
		vers[n] = seen{ver: w.Ver}
		return w
	}
	for _, s := range g.steps {
		if bytes >= maxGroupBytes || steps >= maxGroupSteps {
			break
		}
		if in[s] != nil || !g.ready(s, now) || s.kind == stepCreate && s.node.unsure {
			continue
		}
		n := s.node
		join, ok := g.joinMaker(s, in)
		if !ok {
			continue
		}
		if k := len(n.steps); join == nil && !n.solo && n.base.typ == metalog.TypeFile && (s.kind == stepAttr || s.kind == stepRename) && k > 0 {
			if i := slices.Index(n.steps, s); i > 0 {
				if t := in[n.steps[i-1]]; t != nil && !t.certain {
					join = t
				}
			}
		}
		if !s.before(func(d *step) bool {
			t := in[d]
			return t != nil && (t == join || t.certain && (join == nil || t.index < join.index))
		}) {
			continue
		}

		t := &txn{steps: []*step{s}, certain: true}
		var op metalog.Op
		v := ver(n)
		switch s.kind {
		case stepCreate:
			i := metalog.Inode{
				Ino: g.createIno(n), Parent: g.logIno(s.parent), Name: s.name, Type: n.base.typ,
				Mode: n.base.mode, Mtime: n.base.mtime, Target: s.target,
			}
			if i.Type == metalog.TypeFile {
				i.Ver = metalog.NewVersion()
				if len(n.steps) > 1 {
					if w := n.steps[1]; w.kind == stepWrite && w.held == nil && w.w.prep.certain {
						i.Content, i.Mtime = w.w.prep.content, w.w.mtime
						t.steps = append(t.steps, w)
						bytes += int(i.Content.Size)
					}
				}
			}
			vers[n] = seen{ver: i.Ver}
			// If the number is taken, it comes after what only follows its name.
			t.certain = !n.foreign
			op = &metalog.Create{Inode: i, ParentName: s.parentName}
			if len(n.steps) > 1 && len(t.steps) == 1 && !n.solo && i.Type == metalog.TypeFile {
				w := n.steps[1]
				if w.kind == stepWrite && w.held == nil && w.before(func(d *step) bool { return d == s }) {
					t.ops = []metalog.Op{op, writeOp(n, w, i.Ver)}
					t.steps, t.certain = append(t.steps, w), false
				}
			}
		case stepWrite:
			_, again := vers[n]
			w := writeOp(n, s, v.ver)
			if n.hidden && !again {
				w.Base = metalog.NewVersion() // which no file has
				// If the file is gone, its name can be free, and is so for the user.
				w.Name = besideName(s.name, n.base.typ, 1)
			}
			t.certain = s.w.prep.certain
			op = w
		case stepAttr:
			op = &metalog.SetAttr{Ino: n.base.logIno, Seen: v.ver, SeenInLog: v.inLog, Mode: s.attr.mode, Mtime: s.attr.mtime}
		case stepRename:
			r := &metalog.Rename{
				Ino: n.base.logIno, Seen: v.ver, SeenInLog: v.inLog,
				Parent: g.logIno(s.parent), Name: s.name, ParentName: s.parentName,
			}
			if s.other != nil && !(s.other.created() && s.other.steps[0].held == s) { // then nobody has ever seen it
				r.Replace, r.ReplaceSeen = s.other.base.logIno, ver(s.other).ver
			}
			op = r
		case stepRemove:
			op = &metalog.Remove{Ino: n.base.logIno, Seen: v.ver}
		}
		bytes += 100
		steps += len(t.steps)
		if join != nil {
			join.split()
			join.ops, join.steps = append(join.ops, op), append(join.steps, s)
			in[s] = join
			continue
		}
		if t.ops == nil {
			t.ops = []metalog.Op{op}
		}
		add(t)
	}
	for _, t := range group {
		t.inOrder()
	}
	group = append(packs, group...)
	if len(group) == 0 {
		return
	}
	g.credit.take(now)
	outcome := g.outcomeSize()
	for i, t := range group {
		t.id = metalog.TxnID{Stream: g.stream, N: g.nextN}
		if err := g.intend(t, &outcome); err != nil {
			// What is stored counts as sent. The rest was not, and is formed again.
			for _, t := range group[i:] {
				if t.pack != nil {
					t.from.unannounce(t.pack)
				}
			}
			if errors.Is(err, wal.ErrTooLarge) { // never fits, so let the others pass
				for _, s := range t.steps {
					g.parkLocked(s, err)
				}
				g.tell(g.event(Parked, t.steps[0], err))
			} else {
				g.noRoom(err)
			}
			break
		}
		g.nextN++
		g.open = append(g.open, t)
	}
}

// demand is what records take of the WAL.
type demand struct {
	bytes int64
	recs  int
}

// outcomeSize is about what the next done record and the bases with it take at
// most, without what a group adds to it.
func (g *Ingest) outcomeSize() demand {
	n := demand{4<<10 + 4*int64(len(g.live)) + 32*int64(len(g.inside)), 2 + len(g.rebased)}
	for x := range g.rebased {
		n.bytes += baseSize(&x.base)
	}
	return n
}

// baseSize is about what a base takes in a record, or more.
func baseSize(i *info) int64 {
	n := 250 + int64(len(i.name)+len(i.parentName))
	return n + contentSize(&i.content)
}

func contentSize(c *metalog.Content) int64 {
	n := 110 * int64(len(c.Chunks)+len(c.Pages))
	for _, c := range c.Chunks {
		n += int64(len(c.Data))
	}
	return n
}

// intend stores t in the WAL. From then on its fate is open until there is an
// outcome. For that too there must be room, or nothing could ever be released
// again. outcome is what it takes so far.
func (g *Ingest) intend(t *txn, outcome *demand) error {
	// Two transactions must never create the same inode. The WAL has every open
	// one, so this is where it would show, whatever went wrong before.
	if err := g.checkCreates(t.id, t.ops); err != nil {
		for _, s := range t.steps {
			if s.kind == stepCreate {
				g.renumber(s.node)
				g.unsaved = true
			}
		}
		return err
	}
	r := intentRec{wal: g.cfg.WAL.ID(), id: t.id, credit: g.credit.state(), ops: t.ops}
	for _, s := range t.steps {
		r.covers = append(r.covers, s.seqs...)
	}
	slices.Sort(r.covers)
	b, err := r.encode()
	if err != nil {
		return err
	}
	need := *outcome
	need.bytes += 4
	for _, s := range t.steps {
		need.recs++ // its file may get a new base, and so may the one it replaces
		if s.other != nil {
			need.recs++
			need.bytes += baseSize(&s.other.base)
		}
		need.bytes += 32 + baseSize(&s.node.base) + int64(len(s.name)+len(s.parentName)) // 32 for a new inode number
		if s.w != nil && s.w.prep != nil {
			need.bytes += contentSize(&s.w.prep.content)
		}
	}
	if st := g.cfg.WAL.Stats(); st.UsedBytes+int64(len(b))+need.bytes > st.MaxBytes || st.LiveRecords+need.recs > st.MaxRecords {
		return errNoRoom
	}
	loc, err := g.append(wal.Header{Type: recIntent}, b)
	if err != nil {
		return err
	}
	*outcome = need
	t.seq = loc.Seq
	for _, s := range t.steps {
		s.state = stepGrouped
		if s.kind == stepCreate {
			s.node.spent = true
		}
	}
	return g.holdCreates(t.id, t.ops, loc.Seq)
}

var errInoTwice = errors.New("ingest: another transaction creates this inode")

func (g *Ingest) checkCreates(id metalog.TxnID, ops []metalog.Op) error {
	for _, op := range ops {
		if c, ok := op.(*metalog.Create); ok {
			if held, ok := g.creates[c.Inode.Ino]; ok && held.id != id {
				return fmt.Errorf("%w: %d in %s and %s", errInoTwice, c.Inode.Ino, held.id, id)
			}
		}
	}
	return nil
}

// holdCreates notes what the transaction in record seq creates, until that is
// released.
func (g *Ingest) holdCreates(id metalog.TxnID, ops []metalog.Op, seq uint64) error {
	if err := g.checkCreates(id, ops); err != nil {
		return err
	}
	for _, op := range ops {
		if c, ok := op.(*metalog.Create); ok {
			g.creates[c.Inode.Ino] = createTxn{id, seq}
		}
	}
	return nil
}

func (g *Ingest) noRoom(err error) {
	g.lastErr = fmt.Errorf("ingest: store commit in the write log: %w", err)
	g.cfg.Logger.Warn("ingest: store commit in the write log failed, trying again", "err", err)
	if errors.Is(err, errNoRoom) {
		g.pressure = true
	}
	if errors.Is(err, wal.ErrSyncFailed) {
		g.stopErr = fmt.Errorf("%w: %w", ErrStopped, err)
	}
}

// createIno returns the inode number to create n under. A number belongs to one
// transaction for good: if two of them published it, every machine that knows the
// first would stop at the second. So this is the only place that hands one out
// for a Create, intend marks it as spent together with the transaction, and a
// spent one is replaced here or, durably, when the outcome is stored.
func (g *Ingest) createIno(n *node) uint64 {
	if n.spent {
		g.renumber(n)
	}
	return n.base.logIno
}

// renumber gives n a new number in the log. Its pending changes follow, because
// they get the number from n.base when they are sent. The caller is told before that,
// see tellNumbers.
func (g *Ingest) renumber(n *node) {
	n.spent, n.foreign = false, false
	g.setIno(n, g.cfg.Log.NewIno(), true)
}

// stop reports a failure that trying again cannot solve, and waits for Resume.
func (g *Ingest) stop(err error) bool {
	g.cfg.Logger.Error("ingest: upload stopped, changes are kept in the write log", "err", err)
	g.mu.Lock()
	g.stopErr = fmt.Errorf("%w: %w", ErrStopped, err)
	g.lastErr = err
	if g.resumed == nil {
		g.resumed = make(chan struct{})
	}
	g.progress()
	g.mu.Unlock()
	select {
	case <-g.resume:
	case <-g.ctx.Done():
		return false
	}
	g.mu.Lock()
	g.stopErr, g.haltErr = nil, nil
	close(g.resumed)
	g.resumed = nil
	g.mu.Unlock()
	return true
}

// halt is stop for other goroutines than that of commitLoop, which it tells.
func (g *Ingest) halt(err error) {
	g.mu.Lock()
	g.haltErr = err
	if g.resumed == nil {
		g.resumed = make(chan struct{})
	}
	c := g.resumed
	g.mu.Unlock()
	kick(g.commit)
	select {
	case <-c:
	case <-g.ctx.Done():
	}
}

// checkNumbers looks up the numbers of new files and folders that are from an earlier
// process, if the State holds only a part. The metadata log does so as well, but there
// a damaged page would stop all of them. They were never sent, so they can have another
// number. It returns false if that did not work or the process ends; it waited then.
func (g *Ingest) checkNumbers() bool {
	loader, _ := g.cfg.State.(metalog.Loader)
	var nodes []*node
	var need []*metalog.NotLoadedError
	more := false
	g.mu.Lock()
	for _, s := range g.steps {
		if s.kind != stepCreate || !s.node.unsure || s.state == stepSettled {
			continue
		}
		if more = len(nodes) == maxGroupSteps; more {
			break
		}
		nodes = append(nodes, s.node)
		need = append(need, &metalog.NotLoadedError{Ino: s.node.base.logIno})
	}
	g.mu.Unlock()
	if len(nodes) == 0 {
		return true
	}
	if more {
		defer kick(g.commit)
	}

	bad := map[uint64]bool{}
	var look func(need []*metalog.NotLoadedError) error
	look = func(need []*metalog.NotLoadedError) error {
		err := loader.Load(g.ctx, need)
		switch {
		case err == nil || !g.isDamaged(err):
			return err
		case len(need) == 1:
			g.cfg.Logger.Warn("ingest: cannot look up an inode number, so a new file gets another one", "err", err)
			bad[need[0].Ino] = true
			return nil
		}
		half := len(need) / 2
		return errors.Join(look(need[:half]), look(need[half:]))
	}
	err := g.cfg.State.View(g.ctx, func(v metalog.View) error {
		var err error
		need = slices.DeleteFunc(need, func(m *metalog.NotLoadedError) bool {
			_, e := v.Inode(m.Ino)
			if !errors.Is(e, metalog.ErrNotLoaded) {
				err = cmp.Or(err, e)
				return true
			}
			return false
		})
		return err
	})
	if err == nil && len(need) > 0 {
		err = look(need)
	}
	switch {
	case g.ctx.Err() != nil:
		return false
	case err != nil && g.isFatal(err):
		g.stop(err)
		kick(g.commit)
		return false
	case err != nil:
		g.failed("look up inode numbers", err)
		g.pauseOrResume(10 * time.Second)
		kick(g.commit)
		return false
	}
	g.mu.Lock()
	for _, n := range nodes {
		n.unsure = false
		if bad[n.base.logIno] {
			g.taken[n.base.logIno] = true
			g.renumber(n)
			g.unsaved = true
		}
	}
	g.mu.Unlock()
	if len(bad) > 0 {
		g.doneMu.Lock()
		ok := g.store()
		g.doneMu.Unlock()
		if !ok {
			return false
		}
		g.tellNumbers()
	}
	return true
}

func (g *Ingest) isDamaged(err error) bool { return g.cfg.Damaged != nil && g.cfg.Damaged(err) }

func (g *Ingest) isFatal(err error) bool {
	for _, e := range []error{
		metalog.ErrNeedCheckpoint, metalog.ErrForked, metalog.ErrGap, metalog.ErrDiverged, metalog.ErrCorrupt,
		metalog.ErrUnsupported, metalog.ErrWriterReused, metalog.ErrClosed, metalog.ErrNoLog, metalog.ErrNotLoaded,
		wal.ErrSyncFailed, wal.ErrClosed, wal.ErrTooLarge,
	} {
		if errors.Is(err, e) {
			return true
		}
	}
	return g.cfg.Fatal(err)
}

// finishGroup brings the open group to its end. It returns false after Close; the
// group then stays open for the next process.
func (g *Ingest) finishGroup() bool {
	// Before anything is sent, its intent must survive a power loss. Otherwise the
	// change could be sent again under another TxnID and land twice.
	for {
		err := g.noteWAL(g.cfg.WAL.Sync(g.ctx))
		if err == nil {
			break
		}
		if g.ctx.Err() != nil || !g.stop(fmt.Errorf("sync write log: %w", err)) {
			return false
		}
	}
	if !g.send() {
		return false
	}
	if !g.settle() {
		return false
	}
	g.mu.Lock()
	g.lastErr = g.repeated
	g.progress()
	g.mu.Unlock()
	g.kick()
	return true
}

// send submits the open group until every transaction has an outcome. After any
// error that is not an outcome it waits for all tickets and submits what is left
// in the old order. The metadata log keeps the rest from going ahead.
func (g *Ingest) send() bool {
	g.tellNumbers()
	segments := map[uint64]struct{}{} // the log may write a commit as several
	defer func() { g.credit.takeMore(len(segments)-1, time.Now()) }()
	for wait := backoffMin; ; wait = min(2*wait, backoffMax) {
		var sent []*txn
		var tickets []*metalog.Ticket
		for _, t := range g.open {
			if !t.done {
				sent = append(sent, t)
				tickets = append(tickets, g.cfg.Log.Submit(metalog.Request{ID: t.id, Ops: t.ops, Resubmit: t.resubmit}))
			}
		}
		var failed error
		for i, t := range sent {
			res, err := tickets[i].Wait(g.ctx)
			var refused *metalog.RejectError
			if err == nil || errors.As(err, &refused) || errors.Is(err, metalog.ErrTxnSettled) {
				g.mu.Lock()
				t.done, t.res, t.err = true, res, err
				g.mu.Unlock()
				if err == nil && !res.Duplicate {
					segments[res.Seq] = struct{}{}
				}
				continue
			}
			t.resubmit = true
			if failed == nil || g.isFatal(err) && !g.isFatal(failed) {
				failed = err
			}
		}
		switch {
		case failed == nil:
			return true
		case g.ctx.Err() != nil:
			return false
		case g.isFatal(failed):
			if !g.stop(failed) {
				return false
			}
			wait = backoffMin
		default:
			g.failed("commit", failed)
			if !g.pauseOrResume(wait) {
				return false
			}
		}
	}
}

func (g *Ingest) pauseOrResume(d time.Duration) bool {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-t.C:
	case <-g.resume:
	case <-g.ctx.Done():
		return false
	}
	return true
}
