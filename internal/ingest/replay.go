package ingest

import (
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/tejaswankalluri/open-spacefs/internal/metalog"
	"github.com/tejaswankalluri/open-spacefs/internal/wal"
)

// replayer rebuilds the pending state from the WAL.
//
// A record that does not fit must not keep all others from the user. So it is
// isolated: it stays in the WAL, is reported as Parked, and is a parked step of
// its file, which the later changes of that file wait for. Nothing is ever
// uploaded that was built without knowing all of it.
type replayer struct {
	g    *Ingest
	ids  map[uint64]*node
	txns map[uint64]*txn // by the seq of the intent
	// barrier is the last done record that cannot be read. It is not known which of
	// the records before it are finished and what the others build on, so all of
	// them are isolated.
	barrier uint64
}

// replay runs before any other goroutine knows g. An error means that the WAL
// cannot be read at all at the moment.
func (g *Ingest) replay() error {
	g.replaying = true
	defer func() { g.replaying = false }()
	r := &replayer{g: g, ids: map[uint64]*node{}, txns: map[uint64]*txn{}}
	recs, err := r.unfinished()
	if err != nil {
		return err
	}

	// What pending changes are based on, and the transactions that may have landed.
	covers := map[uint64]uint64{}
	var order []*txn
	lost := map[uint64]wal.Record{} // the last base of an inode, if unreadable
	why := map[uint64]error{}
	guess := false
	creates := map[uint64]bool{}
	for _, rec := range recs {
		switch rec.Type {
		case recCreate:
			id, _ := parseDataHeader(rec.Header)
			creates[id] = true
			continue
		case recBase, recNext, recIntent, recStream:
		default:
			continue
		}
		b, err := g.cfg.WAL.Read(rec.Location)
		if errors.Is(err, wal.ErrClosed) {
			return err
		}
		switch rec.Type {
		case recBase, recNext:
			var n info
			id, _ := parseDataHeader(rec.Header)
			if creates[id] {
				// The process ended when the inode had landed, but not yet the done record
				// that would say so. It is known from the beginning.
				g.finish(rec.Seq)
				continue
			}
			if err == nil {
				if n, err = decodeBase(b); err == nil && n.id != id {
					err = fmt.Errorf("%w: base of inode %d for %d", errRecord, n.id, id)
				}
			}
			if err == nil && rec.Seq < r.barrier {
				err = errBarrier
			}
			if old, ok := lost[id]; ok {
				g.finish(old.Seq) // this one replaces it
				delete(lost, id)
			}
			if err != nil {
				lost[id], why[id] = rec, err
				continue
			}
			x := r.ids[id]
			if x == nil {
				x = &node{}
				r.ids[id] = x
			}
			x.base = n
			x.refresh()
			g.setIntro(x, rec.Seq)
		case recIntent:
			var i intentRec
			if err == nil {
				i, err = decodeIntent(b)
			}
			if err != nil {
				// What it covers may have landed, or not. It is sent again as new changes,
				// with new inode numbers.
				guess = true
				r.report(rec, "commit", 0, err)
				continue
			}
			g.credit.restore(i.credit, time.Now())
			t := &txn{id: i.id, seq: rec.Seq, ops: i.ops, resubmit: true}
			// It may have been submitted, so its numbers are taken.
			if err := g.holdCreates(i.id, i.ops, rec.Seq); err != nil {
				r.report(rec, "commit", 0, err)
				t.err = err
			}
			r.txns[rec.Seq], order = t, append(order, t)
			for _, seq := range i.covers {
				covers[seq] = rec.Seq
			}
		case recStream:
			var id metalog.ID
			if err == nil {
				id, err = decodeStream(b)
			}
			if err != nil {
				r.report(rec, stepUnread.String(), 0, err)
				continue
			}
			g.old = append(g.old, oldStream{id: id, seq: rec.Seq, next: lastN})
		}
	}
	for id, rec := range lost {
		r.ids[id] = nil
		r.isolate(rec, id, why[id])
	}

	for _, rec := range recs {
		g.replayIntent = covers[rec.Seq]
		id, _ := parseDataHeader(rec.Header)
		err := r.op(rec, id)
		if errors.Is(err, wal.ErrClosed) {
			return err
		}
		if err != nil {
			r.isolate(rec, id, err)
		}
	}
	g.replayIntent = 0

	for _, s := range g.steps {
		if t := r.txns[s.intent]; t != nil && s.state != stepSettled {
			t.steps = append(t.steps, s)
		}
	}
	for _, t := range order {
		if t.err != nil || !t.fits() {
			r.abandon(t)
			continue
		}
		g.open = append(g.open, t)
		for _, s := range t.steps {
			if s.w != nil {
				s.w.frozen = true
			}
			if s.kind == stepCreate {
				g.setIno(s.node, t.ops[0].(*metalog.Create).Inode.Ino, true)
				s.node.spent = true
			}
		}
	}
	if guess {
		for i := range g.old {
			g.old[i].next = 1
		}
	}
	for _, n := range r.ids {
		g.forget(n) // unless it has steps
	}
	for _, s := range g.steps {
		if s.state == stepSettled {
			continue
		}
		if guess && s.kind == stepCreate {
			s.node.spent = true
		}
		// Of two nodes of one file the newer one counts, the other is about to end.
		if !s.node.unknown {
			g.nodes[s.node.base.logIno] = s.node
		}
	}
	if g.pending == 0 {
		clear(g.moved)
		clear(g.callers)
	}
	return nil
}

var errBarrier = fmt.Errorf("%w: a later one that says whether it is finished is lost", errRecord)

// unfinished returns the records that are still needed. The last done record says
// which. That matters after a power loss, which can bring back released records.
// Older done records are finished themselves, unless one could not be read before
// and now can; what they say is true for good.
func (r *replayer) unfinished() ([]wal.Record, error) {
	g := r.g
	recs := g.cfg.WAL.Live()
	type done struct {
		doneRec
		seq uint64
	}
	var dones []done
	for _, rec := range slices.Backward(recs) {
		g.opened = max(g.opened, rec.Seq)
		if rec.Type != recDone {
			continue
		}
		var d doneRec
		b, err := g.cfg.WAL.Read(rec.Location)
		if errors.Is(err, wal.ErrClosed) {
			return nil, err
		}
		if err == nil {
			d, err = decodeDone(b)
		}
		if err != nil {
			r.barrier = max(r.barrier, rec.Seq)
			r.report(rec, stepUnread.String(), 0, err)
			continue
		}
		if g.lastDone == 0 {
			g.lastDone = rec.Seq
			g.credit.restore(d.credit, time.Now())
			for _, m := range d.moved {
				g.moved[m.from], g.callers[m.to] = m.to, m.from
			}
		}
		dones = append(dones, done{d, rec.Seq})
	}
	var live []wal.Record
	for _, rec := range recs {
		g.live = append(g.live, rec.Seq)
		finished := slices.ContainsFunc(dones, func(d done) bool { return rec.Seq < d.seq && !d.isLive(rec.Seq) })
		switch {
		case finished, rec.Type == recNext && rec.Seq > max(g.lastDone, r.barrier): // the done record it was for is missing
			g.finish(rec.Seq)
		case rec.Type == recDone:
			if rec.Seq != g.lastDone && slices.ContainsFunc(dones, func(d done) bool { return d.seq == rec.Seq }) {
				g.finish(rec.Seq)
			}
		default:
			live = append(live, rec)
		}
	}
	return live, nil
}

// report tells the user about a record that is kept but not used.
func (r *replayer) report(rec wal.Record, op string, id uint64, err error) {
	err = fmt.Errorf("record %d of type %d: %w", rec.Seq, rec.Type, err)
	r.g.lastErr = err
	r.g.notices = append(r.g.notices, Event{Kind: Parked, Op: op, Ino: id, NewIno: id, Err: err})
}

// isolate makes a parked step of a record that cannot be used.
func (r *replayer) isolate(rec wal.Record, id uint64, err error) {
	g := r.g
	if id == 0 { // not about an inode, or by a build that does not follow the rules
		r.report(rec, stepUnread.String(), 0, err)
		return
	}
	n := r.ids[id]
	if n == nil || n.dead {
		n = &node{unknown: true, base: info{id: id, typ: metalog.TypeFile, logIno: id}}
		n.refresh()
		r.ids[id] = n
	}
	if !slices.ContainsFunc(n.steps, func(s *step) bool { return s.kind == stepUnread }) {
		r.report(rec, stepUnread.String(), g.callerIno(n.base.logIno), err)
	}
	s := &step{kind: stepUnread, node: n, seqs: []uint64{rec.Seq}}
	g.addStep(s)
	g.parkLocked(s, err)
	if n.unknown && rec.Type == recCreate { // what is inside, if it is a folder, waits too
		g.dirs[id] = &dirUse{maker: s, users: map[*step]struct{}{}}
	}
}

// fits reports whether the operations of t are the changes it covers. If not, a
// change it covers is isolated.
func (t *txn) fits() bool {
	if len(t.steps) == 0 {
		return !slices.ContainsFunc(t.ops, func(op metalog.Op) bool { _, ok := op.(*metalog.AddPack); return !ok })
	}
	if n := len(t.steps) - len(t.ops); len(t.ops) == 0 || n != 0 && (n != 1 || len(t.ops) != 1 || !isCreate(t.ops[0])) {
		return false
	}
	for i, s := range t.steps {
		ok := false
		switch op := t.ops[min(i, len(t.ops)-1)].(type) {
		case *metalog.Create:
			ok = i == 0 && s.kind == stepCreate || i == 1 && s.kind == stepWrite && s.node == t.steps[0].node
			ok = ok && op.Inode.Type == s.node.base.typ
		case *metalog.Write:
			ok = s.kind == stepWrite
		case *metalog.SetAttr:
			ok = s.kind == stepAttr
		case *metalog.Rename:
			ok = s.kind == stepRename
		case *metalog.Remove:
			ok = s.kind == stepRemove
		}
		if !ok {
			return false
		}
	}
	return true
}

// abandon does not submit t again, although it may have landed. What it covers is
// sent as new changes, at worst as a second copy.
func (r *replayer) abandon(t *txn) {
	keep := false
	for _, s := range t.steps {
		s.intent = 0
		if s.kind == stepUnread {
			keep = true
			continue
		}
		s.state = stepPending
		if s.kind == stepCreate {
			s.node.spent = true
		}
		if s.w != nil {
			s.w.frozen = true
		}
	}
	// If the record can be read one day, this says that its number was used.
	if !keep {
		r.g.finish(t.seq)
		return
	}
	for i := range r.g.old {
		if o := &r.g.old[i]; o.id == t.id.Stream {
			o.next = min(o.next, t.id.N)
		}
	}
}

// op applies the record of one change.
func (r *replayer) op(rec wal.Record, id uint64) error {
	g := r.g
	switch rec.Type {
	case recStream, recBase, recNext, recIntent:
		return nil
	case recData, recTruncate, recCreate, recAttr, recRename, recRemove:
	default:
		return fmt.Errorf("%w: unknown type", errRecord)
	}
	if rec.Seq < r.barrier {
		return errBarrier
	}
	var b []byte
	var err error
	if rec.Type != recData { // that would be too much; build and ReadAt check it
		if b, err = g.cfg.WAL.Read(rec.Location); err != nil {
			return err
		}
	}
	n := r.ids[id]
	if rec.Type != recCreate && (n == nil || n.dead || n.unknown) {
		return fmt.Errorf("%w: nothing is known about inode %d", errRecord, id)
	}
	same := func(got uint64) error {
		if got != id {
			return fmt.Errorf("%w: change of inode %d for %d", errRecord, got, id)
		}
		return nil
	}
	switch rec.Type {
	case recCreate:
		c, err := decodeCreate(b)
		if err = errors.Join(err, same(c.id)); err != nil {
			return err
		}
		if n != nil {
			return fmt.Errorf("%w: inode %d is known already", errRecord, id)
		}
		r.ids[id] = g.applyCreate(&c, rec.Seq)
	case recData:
		_, mtime := parseDataHeader(rec.Header)
		if rec.Length < 1 || rec.Header.Offset < 0 || rec.Header.Offset > MaxFileSize-rec.Length {
			return errRecord
		}
		g.applyData(n, rec.Location, rec.Header.Offset, mtime)
	case recTruncate:
		_, mtime := parseDataHeader(rec.Header)
		if err := dataVersion(b); err != nil {
			return err
		}
		if len(b) != 1 || rec.Header.Offset < 0 || rec.Header.Offset > MaxFileSize {
			return errRecord
		}
		g.applyTruncate(n, rec.Seq, rec.Header.Offset, mtime)
	case recAttr:
		a, err := decodeAttr(b)
		if err = errors.Join(err, same(a.id)); err != nil {
			return err
		}
		g.applyAttr(n, &a, rec.Seq)
	case recRename:
		a, err := decodeRename(b)
		if err = errors.Join(err, same(a.id)); err != nil {
			return err
		}
		// The replaced file is unknown if all of it was dropped, see renameUnsent.
		old := r.ids[a.replaced]
		if old != nil && old.unknown {
			return fmt.Errorf("%w: nothing is known about the replaced inode %d", errRecord, a.replaced)
		}
		if old != nil && old.dead {
			old = nil
		}
		g.applyRename(n, old, &a, rec.Seq)
	case recRemove:
		a, err := decodeRemove(b)
		if err = errors.Join(err, same(a.id)); err != nil {
			return err
		}
		g.applyRemove(n, a.from, rec.Seq)
	}
	return nil
}
