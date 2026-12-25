package ingest

import (
	"cmp"
	"errors"
	"fmt"
	"maps"
	"math"
	"slices"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/tejaswankalluri/open-spacefs/internal/metalog"
	"github.com/tejaswankalluri/open-spacefs/internal/wal"
)

// replayer rebuilds the pending state from the WAL. The package doc has the rules
// for what cannot be read.
type replayer struct {
	g    *Ingest
	recs []entry // that are still needed, ascending
	// barrier is the last done record that cannot be read.
	barrier uint64
	// aside are the inodes that this process leaves alone, and why. It only grows.
	aside map[uint64]error
	known map[uint64]bool // the inodes that recs are about
	was   uint64          // g.sent as the done records had it
	fresh bool            // g.late has something new
	// void is set if an intent cannot be trusted, and why.
	void error
	// landed are the inodes in the State under the numbers of those whose creation is
	// not known to have an outcome.
	landed map[uint64]*metalog.Inode

	// Of the inodes that are not set aside:
	ids     map[uint64]*node
	txns    []*txn
	refused []refusal
	// again are changes that may have been sent in a commit that is not known any more.
	// They are sent as new ones.
	again map[*step]bool
}

// refusal is a change that is not carried out because it was set aside once.
type refusal struct {
	seqs []uint64 // its record, and that of the base if nothing else needs it
	kind stepKind
	node *node
}

// entry is a record and what was read of it.
type entry struct {
	wal.Record
	id uint64 // the inode it is about, or 0
	op any    // *info, *createRec, *attrRec, *renameRec, *removeRec or *intentRec
}

// voidIntent is the step.intent of changes that a transaction may have covered
// that is not known any more.
const voidIntent = math.MaxUint64

var (
	errBarrier = fmt.Errorf("%w: what says whether it is finished is lost", errRecord)
	errTied    = fmt.Errorf("%w: it belongs to a change that cannot be read", errRecord)
)

// replay runs before any other goroutine knows g. An error means that the WAL
// cannot be read at all at the moment.
func (g *Ingest) replay() error {
	g.replaying = true
	defer func() { g.replaying = false }()
	r := &replayer{g: g, aside: map[uint64]error{}, known: map[uint64]bool{}}
	if err := r.outcomes(); err != nil {
		return err
	}
	if err := r.read(); err != nil {
		return err
	}
	if err := r.look(); err != nil {
		return err
	}

	// What does not fit shows only when it is applied. Then all begins again
	// without it.
	finished, inside := slices.Clone(g.finished), maps.Clone(g.inside)
	for {
		g.reset()
		g.finished, g.inside = slices.Clone(finished), maps.Clone(inside)
		r.spread()
		r.decide()
		n, void := len(r.aside), r.void
		r.apply()
		if len(r.aside) == n && r.void == void {
			break
		}
	}
	r.open()
	r.report()
	for old := range g.inside { // nobody knows whether the caller was told
		now := old
		for x := g.inside[old]; x.before != 0; x = g.inside[now] {
			now = x.to
		}
		if now != old {
			g.repeat = append(g.repeat, movedIno{from: old, to: now})
		}
	}
	if g.pending == 0 && len(r.aside) == 0 && r.barrier == 0 {
		clear(g.inside)
	}
	return nil
}

// outcomes reads the done records and finds the records that are still needed.
// The last done record says which. That matters after a power loss, which can
// bring back released records. An older one that it says is finished was taken
// over into it. Others are from before one that some process could not read, and
// count too.
func (r *replayer) outcomes() error {
	g := r.g
	type done struct {
		doneRec
		seq uint64
	}
	var dones []done
	finished := func(seq uint64) bool {
		return slices.ContainsFunc(dones, func(d done) bool { return seq < d.seq && !d.isLive(seq) })
	}
	recs := g.cfg.WAL.Live()
	for _, rec := range slices.Backward(recs) {
		g.opened = max(g.opened, rec.Seq)
		if rec.Type != recDone || finished(rec.Seq) {
			continue
		}
		var d doneRec
		b, err := g.cfg.WAL.Read(rec.Location)
		if errors.Is(err, wal.ErrClosed) {
			return err
		}
		if err == nil {
			d, err = decodeDone(b)
		}
		if err == nil {
			err = g.isOurs(d.wal)
		}
		if err != nil {
			if r.barrier == 0 {
				r.barrier = rec.Seq
			}
			r.note(rec, err)
			continue
		}
		dones = append(dones, done{d, rec.Seq})
		r.was = max(r.was, d.sent)
		for _, seq := range d.late {
			g.late[seq] = struct{}{}
		}
		g.credit.restore(d.credit, time.Now())
		for _, m := range d.moved {
			if m.before == 0 {
				m.before = rec.Seq
			}
			if _, ok := g.inside[m.from]; !ok && follow(g.inside, m.to) != m.from { // or else a newer one knows better
				g.inside[m.from] = m
			}
		}
		if g.lastDone == 0 && rec.Seq > r.barrier {
			g.lastDone = rec.Seq
		}
	}
	for _, rec := range recs {
		g.live = append(g.live, rec.Seq)
		id, _ := parseIDs(rec.Header)
		switch {
		case rec.Seq <= r.barrier:
			// Nothing of this is finished here, not even what another done record says
			// is: it was so already for whoever can read this one.
			if id != 0 {
				r.aside[id] = errBarrier
			}
		case finished(rec.Seq),
			rec.Type == recNext && rec.Seq > g.lastDone: // the done record it was for is missing
			g.finish(rec.Seq)
			continue
		case rec.Type == recDone:
			if rec.Seq != g.lastDone {
				g.finish(rec.Seq)
			}
			continue
		}
		r.recs = append(r.recs, entry{Record: rec, id: id})
		r.known[id] = true
	}
	return nil
}

// isOurs refuses what refers to records of another WAL.
func (g *Ingest) isOurs(id uint64) error {
	if id != g.cfg.WAL.ID() {
		return fmt.Errorf("%w: made for write log %x, this is %x", errRecord, id, g.cfg.WAL.ID())
	}
	return nil
}

// read decodes all records but those of data, and sets aside the inodes of which
// one cannot be used.
func (r *replayer) read() error {
	g := r.g
	created, based := map[uint64]bool{}, map[uint64]int{}
	for i := range r.recs {
		e := &r.recs[i]
		if e.Type == recCreate && created[e.id] {
			r.setAside(e.id, fmt.Errorf("%w: inode %d is created twice", errRecord, e.id))
		}
		created[e.id] = created[e.id] || e.Type == recCreate
	}
	for i := range r.recs {
		e := &r.recs[i]
		if e.Seq <= r.barrier {
			continue
		}
		switch e.Type {
		case recBase, recNext:
			if created[e.id] {
				// The process ended when the inode had landed, but not yet the done record
				// that would say so. It is known from the beginning.
				continue
			}
			based[e.id] = i
		case recData:
			if e.Length < 1 || e.Header.Offset < 0 || e.Header.Offset > MaxFileSize-e.Length {
				r.setAside(e.id, errRecord)
			}
			continue // that would be too much; build and ReadAt check it
		}
		b, err := g.cfg.WAL.Read(e.Location)
		if errors.Is(err, wal.ErrClosed) {
			return err
		}
		if err == nil {
			err = r.decode(e, b)
		}
		switch {
		case err == nil:
		case e.Type == recIntent:
			r.void = err
		case e.id == 0: // for a newer build
			r.note(e.Record, err)
		default:
			r.setAside(e.id, err)
		}
	}
	for _, e := range r.recs {
		if _, ok := based[e.id]; e.id != 0 && !ok && !created[e.id] {
			r.setAside(e.id, fmt.Errorf("%w: nothing is known about inode %d", errRecord, e.id))
		}
	}
	return nil
}

// look finds the new files and folders whose number is in the State. If they had an
// intent they have landed, as a number is used for one transaction only. Or else it is
// taken.
//
// It also looks for those whose creation cannot be read, for spread.
func (r *replayer) look() error {
	r.landed = map[uint64]*metalog.Inode{}
	return r.g.cfg.State.View(r.g.ctx, func(v metalog.View) error {
		for _, e := range r.recs {
			if e.Type == recCreate && e.id != 0 {
				if i, err := r.g.follow(v, r.g.numberIn(e.id, e.Seq)); err != nil && !errors.Is(err, metalog.ErrNotLoaded) {
					return err
				} else if i != nil {
					r.landed[e.id] = i
				}
			}
		}
		return nil
	})
}

func (r *replayer) decode(e *entry, b []byte) error {
	g := r.g
	id := e.id
	var err error
	switch e.Type {
	case recStream:
		var s metalog.ID
		if s, err = decodeStream(b); err == nil {
			g.old = append(g.old, oldStream{id: s, seq: e.Seq})
		}
	case recIntent:
		var x intentRec
		if x, err = decodeIntent(b); err == nil {
			if err = g.isOurs(x.wal); err == nil {
				g.credit.restore(x.credit, time.Now())
			}
		}
		e.op = &x
	case recBase, recNext:
		var x info
		x, err = decodeBase(b)
		e.op, id = &x, x.id
	case recCreate:
		var x createRec
		x, err = decodeCreate(b)
		x.parent = g.numberIn(x.parent, e.Seq)
		e.op, id = &x, x.id
	case recAttr:
		var x attrRec
		x, err = decodeAttr(b)
		e.op, id = &x, x.id
	case recRename:
		var x renameRec
		x, err = decodeRename(b)
		x.from.Parent, x.parent = g.numberIn(x.from.Parent, e.Seq), g.numberIn(x.parent, e.Seq)
		e.op, id = &x, x.id
	case recRemove:
		var x removeRec
		x, err = decodeRemove(b)
		x.from.Parent = g.numberIn(x.from.Parent, e.Seq)
		e.op, id = &x, x.id
	case recTruncate:
		if err = dataVersion(b); err == nil && (len(b) != 1 || e.Header.Offset < 0 || e.Header.Offset > MaxFileSize) {
			err = errRecord
		}
	default:
		err = fmt.Errorf("%w: unknown type", errRecord)
	}
	if err == nil && id != e.id {
		err = fmt.Errorf("%w: change of inode %d for %d", errRecord, id, e.id)
	}
	return err
}

func (r *replayer) setAside(id uint64, err error) {
	if r.aside[id] == nil {
		r.aside[id] = err
	}
}

// spread sets aside all that belongs to what is: both inodes of a rename that
// replaces one, and what was put into a new folder.
//
// If the folder is in the State, nothing needs its creation. The user sees it there and
// puts new files into it, whatever becomes of that record. Those must go on after the
// next start too.
func (r *replayer) spread() {
	g := r.g
	for more := true; more; {
		more = false
		folders := map[uint64]bool{} // by their numbers in the log
		for _, e := range r.recs {
			if e.Type == recCreate && r.aside[e.id] != nil && r.landed[e.id] == nil {
				folders[g.numberIn(e.id, e.Seq)] = true
			}
		}
		for _, e := range r.recs {
			if e.id == 0 {
				continue
			}
			bad := r.aside[e.id] != nil
			var into uint64
			switch op := e.op.(type) {
			case *createRec:
				into = op.parent
			case *renameRec:
				into = op.parent
			}
			_, other := parseIDs(e.Header)
			if e.Type == recData || e.Type == recTruncate {
				other = 0 // it is a time
			}
			if !bad && (other != 0 && r.aside[other] != nil || into != 0 && folders[into]) {
				r.aside[e.id], bad, more = errTied, true, true
				if e.Type == recCreate && r.landed[e.id] == nil {
					folders[g.numberIn(e.id, e.Seq)] = true
				}
			}
			if bad && other != 0 && r.aside[other] == nil && r.known[other] {
				r.aside[other], more = errTied, true
			}
		}
	}
}

// decide notes for good what this process does not know. If it is something new,
// no transaction is submitted again that a process before has left open: they
// build on each other, and it is not known which changes the lost one covered, or
// what a later process would make of those that were set aside.
func (r *replayer) decide() {
	g := r.g
	fresh := r.fresh || r.void != nil || r.barrier > r.was
	for _, e := range r.recs {
		if r.aside[e.id] == nil || e.id == 0 {
			continue
		}
		fresh = fresh || e.Seq > r.was
		switch e.Type {
		case recBase, recNext, recCreate, recData, recTruncate:
		default:
			if _, ok := g.late[e.Seq]; !ok {
				g.late[e.Seq], r.fresh = struct{}{}, true
			}
		}
	}
	fresh = fresh || r.fresh
	if g.sent = r.was; fresh {
		g.sent, g.unsaved = g.opened, true
	}
}

// apply makes the pending state of all that is not set aside. If it finds more to
// set aside, or an intent that does not fit, the result is of no use.
func (r *replayer) apply() {
	g := r.g
	r.ids, r.txns, r.refused, r.again = map[uint64]*node{}, nil, nil, map[*step]bool{}
	at := func(seq uint64) *entry {
		i, ok := slices.BinarySearchFunc(r.recs, seq, func(e entry, seq uint64) int { return cmp.Compare(e.Seq, seq) })
		if !ok {
			return nil
		}
		return &r.recs[i]
	}
	covers := map[uint64]uint64{}
	for _, e := range r.recs {
		if e.Type != recIntent || e.Seq <= r.barrier {
			continue
		}
		if e.Seq <= g.sent {
			g.finish(e.Seq)
			continue
		}
		i := e.op.(*intentRec)
		t := &txn{id: i.id, seq: e.Seq, ops: i.ops, resubmit: true}
		for _, seq := range i.covers {
			c := at(seq)
			if c == nil {
				r.void = fmt.Errorf("%w: transaction of a change that is not there", errRecord)
				return
			}
			covers[seq] = e.Seq
		}
		// It may have been submitted, so its numbers are taken.
		if err := g.holdCreates(i.id, i.ops, e.Seq); err != nil {
			r.void = fmt.Errorf("%w: %w", errRecord, err)
			return
		}
		r.txns = append(r.txns, t)
	}

	// What the changes are based on: the last base of each inode.
	based := map[uint64]uint64{}
	for _, e := range r.recs {
		if r.aside[e.id] != nil {
			continue
		}
		switch e.Type {
		case recCreate:
			based[e.id] = 0
		case recBase, recNext:
			if seq, ok := based[e.id]; ok && seq == 0 {
				g.finish(e.Seq) // see read
				continue
			}
			x := r.ids[e.id]
			if x == nil {
				x = &node{}
				r.ids[e.id] = x
			}
			x.base = *e.op.(*info)
			x.refresh()
			g.setIntro(x, e.Seq)
			if e.Type == recBase {
				based[e.id] = e.Seq
			}
		}
	}
	// The records after g.sent were written by a process to which all void changes were
	// pending ones again. What it made of the later ones depends on that: whether a new
	// file is folded into a rename, or a write is dropped with its file. So they become
	// pending here too, before the first of those records.
	// foldOf counts the renames of a commit: those that it has no operation for were a
	// part of the creation, and these are the first ones.
	// Several changes of attributes can be one operation too, or not, if one of them came
	// while the other was on its way and the commit was refused. So they are counted as
	// well, those between two renames for themselves. Which of them were together makes
	// no difference, as they take effect at once and only the last ones count.
	type count struct{ recs, ops int }
	type sent struct {
		renames count
		attrs   map[int]*count // by how many operations of the commit that are renames come after
	}
	sents := map[uint64]*sent{}
	attrs := func(n *sent) *count {
		after := min(n.renames.recs, n.renames.ops)
		if n.attrs[after] == nil {
			n.attrs[after] = &count{}
		}
		return n.attrs[after]
	}
	for _, t := range r.txns {
		n := &sent{attrs: map[int]*count{}}
		for _, op := range slices.Backward(t.ops) {
			switch op.(type) {
			case *metalog.Rename:
				n.renames.ops++
				n.renames.recs++ // for attrs, set to 0 below
			case *metalog.SetAttr:
				attrs(n).ops++
			}
		}
		n.renames.recs = 0
		sents[t.seq] = n
	}
	for _, e := range slices.Backward(r.recs) {
		switch n := sents[covers[e.Seq]]; {
		case n == nil:
		case e.Type == recRename:
			n.renames.recs++
		case e.Type == recAttr:
			attrs(n).recs++
		}
	}
	foldOf := func(e entry) fold {
		n := sents[covers[e.Seq]]
		if n == nil {
			return foldOpen
		}
		fold := false
		switch e.Type {
		case recRename:
			n.renames.recs--
			fold = n.renames.recs >= n.renames.ops
		case recAttr:
			c := attrs(n)
			c.recs--
			fold = c.recs >= c.ops-1 // the first one is an operation itself
		default:
			return foldOpen
		}
		if fold {
			return foldDone
		}
		return foldNot
	}
	atSent := false
	passSent := func() {
		atSent = true
		for _, s := range g.steps {
			if s.intent != voidIntent || s.state == stepSettled {
				continue
			}
			s.state, s.intent = stepPending, 0
			if s.w != nil {
				s.w.frozen = true
			}
			r.again[s] = true
		}
		for _, s := range g.steps {
			if s.other != nil && s.state != stepSettled {
				g.holdReplaced(s.other)
			}
		}
	}
	for _, e := range r.recs {
		if !atSent && e.Seq > g.sent {
			passSent()
		}
		if e.id == 0 || r.aside[e.id] != nil || e.Type == recBase || e.Type == recNext {
			continue
		}
		g.replayIntent = covers[e.Seq]
		if g.replayIntent == 0 && e.Seq <= g.sent {
			g.replayIntent = voidIntent
			if (e.Type == recData || e.Type == recTruncate) && e.Seq < based[e.id] {
				// A base in the middle is stored with the first write after all others had
				// their outcome, so it has this one. To write it again on top of that would
				// make a content that never was.
				g.finish(e.Seq)
				continue
			}
		}
		g.replayFold = foldOf(e)
		if err := r.op(e); err != nil {
			r.setAside(e.id, err)
		}
	}
	g.replayIntent, g.replayFold = 0, foldOpen
	if !atSent {
		passSent()
	}

	txns := map[uint64]*txn{}
	for _, t := range r.txns {
		txns[t.seq] = t
	}
	for _, s := range g.steps {
		if t := txns[s.intent]; t != nil && s.state != stepSettled {
			t.steps = append(t.steps, s)
		}
	}
	for _, t := range r.txns {
		if len(t.steps) > 1 && t.steps[1].kind == stepCreate { // see inOrder
			slices.SortFunc(t.steps, func(a, b *step) int { return cmp.Compare(a.seqs[0], b.seqs[0]) })
		}
		if !t.fits() {
			var kinds []string
			for _, s := range t.steps {
				kinds = append(kinds, s.kind.String())
			}
			r.void = fmt.Errorf("%w: transaction of record %d has %d operations and is for %v", errRecord, t.seq, len(t.ops), kinds)
			return
		}
	}
}

// open puts the result of apply to use.
func (r *replayer) open() {
	g := r.g
	for _, t := range r.txns {
		g.open = append(g.open, t)
		for i, s := range t.steps {
			if s.w != nil {
				s.w.frozen, s.node.resent = true, true
			}
			if s.kind == stepCreate {
				i := t.ops[i].(*metalog.Create).Inode
				g.setIno(s.node, i.Ino, s.node.base.typ == metalog.TypeDir) // see below
				s.node.spent = true
				if s.name != i.Name { // by beside
					g.putAt(s, i.Name)
				}
			}
		}
	}
	for _, s := range g.steps {
		if s.kind != stepCreate || s.state != stepPending {
			continue
		}
		switch _, partly := g.cfg.State.(metalog.Loader); {
		case r.again[s]:
			// It may have landed all the same. At worst there is a second copy.
			if !g.isNewer(s.node.base.id, g.sent) {
				g.taken[s.node.base.logIno] = true
				g.renumber(s.node)
				g.unsaved = true
			}
		case r.landed[s.node.base.id] != nil:
			g.tell(g.noteTaken(s))
			g.unsaved = true
		default:
			s.node.unsure, s.node.foreign = partly && g.cfg.Damaged != nil, true
		}
	}
	for i := range slices.Backward(r.refused) {
		if x := &r.refused[i]; len(x.node.steps) == 0 && x.node.intro != 0 {
			x.seqs = append(x.seqs, x.node.intro) // the last one needs it until it is reported
			x.node.intro = 0
		}
	}
	for _, n := range r.ids {
		g.forget(n) // unless it has steps
	}
	for _, s := range g.steps {
		// Of two nodes of one file the newer one counts, the other is about to end.
		if s.state != stepSettled {
			g.nodes[s.node.base.logIno] = s.node
		}
	}
	for _, s := range g.steps {
		// If the older one is late, the user has gone on without its content. That holds
		// also if it is in a commit, as that can come back.
		n := s.node
		n.hidden = n.hidden || s.kind == stepWrite && s.state != stepSettled && !n.created() && g.nodes[n.base.logIno] != n
	}
	for _, s := range slices.Clone(g.steps) {
		if s.kind == stepCreate && s.state == stepPending && s.intent == 0 {
			r.beside(s.node)
		}
	}
}

// beside gives n, which is not in the log yet, another name if a newer change is
// about the one it has. The user made that without seeing n, or n would be gone. If n
// were sent under this name, it would show up there once the newer change has
// landed, under the hands of a user for whom the name is free.
func (r *replayer) beside(n *node) {
	g := r.g
	i := slices.IndexFunc(n.steps, func(s *step) bool { return s.intent != 0 }) // is sent again as it is
	if n.gone || i >= 0 {
		return
	}
	names := g.names[g.logIno(n.view.parent)]
	edits := names[n.view.name]
	if len(edits) == 0 || edits[len(edits)-1].step.node == n {
		return
	}
	var s *step // which gave it the name
	for _, x := range n.steps {
		if x.kind == stepCreate || x.kind == stepRename {
			s = x
		}
	}
	for i := 1; ; i++ {
		if name := besideName(n.view.name, n.base.typ, i); len(names[name]) == 0 && !g.hasName(n.view.parent, name) {
			g.putAt(s, name)
			break
		}
	}
	e := g.event(Conflict, s, nil)
	e.Parent, e.Name = g.callerIno(n.view.parent), n.view.name
	g.tell(e)
}

// hasName reports whether the State has an entry with this name. If it does not know,
// the metadata log finds out when the change is sent.
func (g *Ingest) hasName(dir uint64, name string) bool {
	ino := uint64(0)
	_ = g.cfg.State.View(g.ctx, func(v metalog.View) (err error) {
		ino, err = g.childInLog(v, dir, name)
		return err
	})
	return ino != 0
}

// putAt changes the name that s, a creation or rename, gives to its file.
func (g *Ingest) putAt(s *step, name string) {
	n := s.node
	g.leave(s, metalog.Place{Parent: s.parent, Name: s.name})
	s.name = name
	if s.kind == stepCreate {
		n.base.name = name
	}
	for _, x := range n.steps[slices.Index(n.steps, s)+1:] {
		if x.kind != stepWrite && x.kind != stepAttr {
			break
		}
		x.name = name
	}
	if s.kind == stepRename {
		g.useDir(s, s.from.Parent) // both can be the same
	}
	g.useDir(s, s.parent)
	g.editName(s, s.parent, name, n)
	n.refresh()
}

// besideName returns a name for what goes beside a file. It looks like those that
// the metadata log makes, which adds one of its own if this one is taken there.
func besideName(name string, typ metalog.FileType, i int) string {
	ext := ""
	if dot := strings.LastIndexByte(name, '.'); typ != metalog.TypeDir && dot > 0 && len(name)-dot <= 16 && !strings.Contains(name[dot:], " ") {
		name, ext = name[:dot], name[dot:]
	}
	suffix := " (conflict set aside " + time.Now().UTC().Format(time.DateOnly)
	if i > 1 {
		suffix += fmt.Sprint(" ", i)
	}
	suffix += ")" + ext
	if most := metalog.MaxName - len(suffix); len(name) > most {
		for most > 0 && !utf8.RuneStart(name[most]) {
			most--
		}
		name = name[:most]
	}
	return name + suffix
}

// report tells the user what was set aside, once for each inode.
func (r *replayer) report() {
	g := r.g
	if r.void != nil {
		g.lastErr = r.void
		g.tell(Event{Kind: Parked, Op: "commit", Err: r.void})
	}
	for _, x := range r.refused {
		s := &step{kind: x.kind, node: x.node}
		g.notices = append(g.notices, notice{g.event(Refused, s, errLate), x.seqs})
		g.refused(s, errLate)
	}
	names := map[uint64]any{}
	for i := range r.recs {
		e := &r.recs[i]
		if e.id == 0 || r.aside[e.id] == nil || names[e.id] != nil {
			continue
		}
		if e.Type != recBase && e.Type != recNext && e.Type != recCreate {
			continue
		}
		if e.op == nil { // nothing before a barrier was read
			if b, err := g.cfg.WAL.Read(e.Location); err != nil || r.decode(e, b) != nil {
				continue
			}
		}
		names[e.id] = e.op
	}
	told := map[uint64]bool{}
	for _, e := range r.recs {
		err := r.aside[e.id]
		if e.id == 0 || err == nil {
			continue
		}
		g.asideSize.bytes += e.Length
		g.asideSize.recs++
		if told[e.id] {
			continue
		}
		told[e.id] = true
		ev := Event{Kind: Parked, Op: "unreadable", Ino: e.id, NewIno: e.id, Err: err}
		switch op := names[e.id].(type) {
		case *info:
			ev.Ino = g.callerIno(op.logIno)
			ev.NewIno, ev.Parent, ev.Name = ev.Ino, g.callerIno(op.parent), op.name
		case *createRec:
			ev.Parent, ev.Name = g.callerIno(op.parent), op.name
		}
		g.lastErr = err
		g.tell(ev)
	}
	if g.aside = len(told); g.aside > 0 {
		g.asideErr = fmt.Errorf("ingest: changes of %d files are set aside: %w", g.aside, g.lastErr)
	}
}

// note reports a record that is about no inode.
func (r *replayer) note(rec wal.Record, err error) {
	err = fmt.Errorf("record %d of type %d: %w", rec.Seq, rec.Type, err)
	r.g.lastErr = err
	r.g.tell(Event{Kind: Parked, Op: "unreadable", Err: err})
}

// fits reports whether the operations of t are the changes it covers.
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
			ok = i < len(t.ops) && s.kind == stepCreate || i == 1 && s.kind == stepWrite && s.node == t.steps[0].node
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

// errLate is why a rename, removal or change of attributes is only reported.
var errLate = errors.New("ingest: not carried out, because it was set aside for a while and the file may have been used since")

// op applies the record of one change.
//
// One that was set aside once is late. Meanwhile the user has seen the inode
// without it, and may have gone on. The version of a file tells the log only
// about its content. So of an inode that is in the log, a late rename, removal or
// change of attributes is not carried out, only reported, and a late rename does
// not replace such a file. Then nothing late can remove anything. An inode that
// was never in the log has not been seen meanwhile. What is carried out for that
// reason is not late any more once the inode is in the log, see seen.
func (r *replayer) op(e entry) error {
	g := r.g
	n := r.ids[e.id]
	switch op := e.op.(type) {
	case *createRec:
		if i := r.landed[e.id]; i != nil && i.Type == metalog.TypeDir && op.typ == i.Type && g.replayIntent == voidIntent {
			// A second one would hide this one, as both have the same number here.
			n = &node{base: infoOf(i), intro: e.Seq}
			n.base.id, n.base.logIno, n.base.parentName = e.id, g.numberIn(e.id, e.Seq), op.parentName
			g.setIno(n, i.Ino, true)
			n.refresh()
			g.changedBase(n)
			r.ids[e.id] = n
			return nil
		}
		r.ids[e.id] = g.applyCreate(op, e.Seq)
		return nil
	}
	if n == nil || n.dead {
		return fmt.Errorf("%w: change of inode %d, which is gone or not there yet", errRecord, e.id)
	}
	_, late := g.late[e.Seq]
	// A process that found the inode new has carried it out, if a commit has it.
	sent := g.replayIntent != 0 && g.replayIntent != voidIntent
	if late && !n.created() && !sent {
		kind := map[uint16]stepKind{recAttr: stepAttr, recRename: stepRename, recRemove: stepRemove}[e.Type]
		r.refused = append(r.refused, refusal{[]uint64{e.Seq}, kind, n})
		return nil
	}
	_, mtime := parseDataHeader(e.Header)
	switch op := e.op.(type) {
	case *attrRec:
		g.applyAttr(n, op, e.Seq)
	case *renameRec:
		// The replaced file is unknown if all of it was dropped, see renameUnsent.
		old, spares := r.ids[op.replaced], false
		if old != nil && (old.dead || late && !old.created()) {
			old, spares = nil, !old.dead
		}
		g.applyRename(n, old, op, e.Seq)
		if s := n.last(); spares && s != nil && s.kind == stepRename {
			s.spares = true
		}
	case *removeRec:
		g.applyRemove(n, op.from, e.Seq)
	default:
		// Anything but data that comes here has not been decoded, and must never
		// become content.
		switch {
		case e.Type != recData && e.Type != recTruncate:
			return fmt.Errorf("%w: type %d is not a change", errRecord, e.Type)
		case n.base.typ != metalog.TypeFile:
			return fmt.Errorf("%w: content for inode %d, which is not a file", errRecord, e.id)
		case e.Type == recTruncate:
			g.applyTruncate(n, e.Seq, e.Header.Offset, mtime)
		default:
			g.applyData(n, e.Location, e.Header.Offset, mtime)
		}
	}
	return nil
}
