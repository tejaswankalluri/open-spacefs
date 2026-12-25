package ingest

import (
	"errors"
	"fmt"
	"maps"
	"slices"

	"github.com/tejaswankalluri/open-spacefs/internal/metalog"
	"github.com/tejaswankalluri/open-spacefs/internal/pack"
	"github.com/tejaswankalluri/open-spacefs/internal/wal"
)

// settle takes the outcomes of the open group over into the pending state, stores
// them, and only then releases what they finish. It returns false after Close.
func (g *Ingest) settle() bool {
	g.doneMu.Lock() // no other done record between the outcomes and their events
	defer g.doneMu.Unlock()

	var dead []*outPack
	for wait := backoffMin; ; wait = min(2*wait, backoffMax) {
		var err error
		if dead, err = g.examine(); err == nil {
			break
		}
		if g.ctx.Err() != nil {
			return false
		}
		if g.isFatal(err) {
			if !g.stop(err) {
				return false
			}
			continue
		}
		g.failed("read state", err)
		if !g.pauseOrResume(wait) {
			return false
		}
	}

	var events []Event
	var refs []pack.Ref
	g.mu.Lock()
	g.repeated = nil
	for _, o := range dead {
		o.from.kill(o)
	}
	touched := map[*node]bool{}
	for _, t := range g.open {
		landed := t.err == nil
		for _, s := range t.steps {
			touched[s.node] = true
			if s.other != nil {
				touched[s.other] = true
			}
			if landed && s.w != nil && s.w.prep != nil {
				refs = append(refs, s.w.prep.refs...)
			}
		}
		events = append(events, g.outcome(t)...)
		g.finish(t.seq)
	}
	if slices.ContainsFunc(g.open, func(t *txn) bool { return t.id.Stream == g.stream && errors.Is(t.err, metalog.ErrTxnSettled) }) {
		// The folder with the WAL was copied while this process ran, and the copy is in
		// use: it has ended the stream, as it takes it for that of its own past. Go on
		// in a new one, which the copy does not know.
		g.cfg.Logger.Warn("ingest: a copy of this write log is in use elsewhere")
		g.old = append(g.old, oldStream{id: g.stream, seq: g.streamSeq})
		g.stream = metalog.ID{}
	}
	g.open = nil
	g.wakeLanding()
	for n := range touched {
		if n.resent {
			n.resent = false
			g.replaceWrites(n, 0, func(*step) bool { return true })
		}
		n.refresh()
		if len(n.steps) > 0 {
			g.changedBase(n)
		}
		g.forget(n)
	}
	stream, next := g.stream, g.nextN
	g.stepped()
	g.mu.Unlock()

	for _, e := range events {
		g.cfg.OnEvent(e)
	}
	if !g.store() {
		return false
	}
	g.tellNumbers()

	// Only now that all outcomes are stored may the log forget them.
	for _, o := range g.oldStreams() {
		g.cfg.Log.Settled(o.id, lastN)
	}
	if !stream.IsZero() {
		g.cfg.Log.Settled(stream, next)
	}
	if len(refs) > 0 {
		if err := g.cfg.Index.AddChunks(g.ctx, refs); err != nil {
			g.cfg.Logger.Warn("ingest: chunks of a long file are not in the dedup index", "err", err)
		}
	}
	return true
}

// store calls saveDone until it works. It returns false after Close. g.doneMu is
// held.
func (g *Ingest) store() bool {
	for wait := backoffMin; ; wait = min(2*wait, backoffMax) {
		err := g.saveDone()
		if err == nil {
			return true
		}
		if g.ctx.Err() != nil {
			return false
		}
		if g.isFatal(err) {
			if !g.stop(fmt.Errorf("store outcome: %w", err)) {
				return false
			}
			wait = backoffMin / 2
			continue
		}
		// Such as a full disk. Nothing else can go on before this is stored.
		g.failed("store outcome", err)
		if errors.Is(err, errNoRoom) {
			_, _ = g.cfg.WAL.Compact(g.ctx, 0.95)
			wait = backoffMin
		}
		if !g.pauseOrResume(wait) {
			return false
		}
	}
}

func (g *Ingest) oldStreams() []oldStream {
	g.mu.Lock()
	defer g.mu.Unlock()
	return slices.Clone(g.old)
}

// examine asks the State about outcomes that do not say all, and for packs that
// new content must not use any more.
func (g *Ingest) examine() (dead []*outPack, err error) {
	g.mu.Lock()
	old := g.old // only changed under doneMu, which is held
	g.mu.Unlock()
	ended := make([]bool, len(old))
	loader, _ := g.cfg.State.(metalog.Loader) // if it holds only a part
	var need []*metalog.NotLoadedError
	for range 4 { // the inode, its alias or copy, and that one
		need = nil
		if dead, err = g.examineIn(old, ended, &need); err != nil || len(need) == 0 || loader == nil {
			break
		}
		if err := loader.Load(g.ctx, need); err != nil && !g.isDamaged(err) {
			return nil, fmt.Errorf("look up what became of older changes: %w", err)
		} else if err != nil {
			// That must not stop everything: what is not found is sent again, at worst as
			// a second copy.
			g.cfg.Logger.Warn("ingest: cannot look up what became of older changes", "inodes", len(need), "err", err)
			break
		}
	}
	if err == nil {
		g.mu.Lock()
		for i := range old {
			old[i].ended = ended[i]
		}
		g.mu.Unlock()
	}
	return dead, err
}

// examineIn does the work of examine in one View. need gets what the State would
// have to load to be sure.
func (g *Ingest) examineIn(old []oldStream, ended []bool, need *[]*metalog.NotLoadedError) (dead []*outPack, err error) {
	err = g.cfg.State.View(g.ctx, func(v metalog.View) error {
		seen := map[*outPack]bool{}
		notOurs := map[uint64]bool{}
		for at, t := range g.open {
			t.effects = t.res.Effects
			if errors.Is(t.err, metalog.ErrInodeExists) {
				if err := t.findTaken(v, need); err != nil {
					return err
				}
			}
			if t.err == nil && t.res.Duplicate || errors.Is(t.err, metalog.ErrTxnSettled) {
				t.effects = make([]metalog.Effect, len(t.ops))
				t.shows = make([]bool, len(t.ops))
				for i := range t.ops {
					if ino := inoOf(t.ops[i]); ino != 0 && notOurs[ino] {
						continue // this was for ours
					}
					if t.effects[i], t.shows[i], err = whereIs(v, withoutLater(g.open, at, i), renamedAfter(g.open, at, i), need); err != nil {
						return err
					}
					if c, ok := t.ops[i].(*metalog.Create); ok && t.err != nil && t.shows[i] {
						ours, err := isLanded(v, g.open, &c.Inode, need)
						if err != nil {
							return err
						}
						if !ours {
							notOurs[c.Inode.Ino], t.shows[i] = true, false
						}
					}
				}
			}
			if !errors.Is(t.err, metalog.ErrPackNotLive) {
				continue
			}
			for _, s := range t.steps {
				if s.w == nil || s.w.prep == nil {
					continue
				}
				for _, packs := range []packSet{s.w.prep.packs, s.w.prep.meta} {
					for o := range packs {
						if seen[o] {
							continue
						}
						seen[o] = true
						if p, err := v.Pack(o.id); err != nil {
							return err
						} else if p == nil || p.State != metalog.PackLive {
							dead = append(dead, o)
						}
					}
				}
			}
		}
		for i, o := range old {
			n, err := v.Floor(o.id)
			if err != nil {
				return err
			}
			ended[i] = n >= lastN
		}
		return nil
	})
	return dead, err
}

func inoOf(op metalog.Op) uint64 {
	switch o := op.(type) {
	case *metalog.Create:
		return o.Inode.Ino
	case *metalog.Write:
		return o.Ino
	case *metalog.Rename:
		return o.Ino
	case *metalog.SetAttr:
		return o.Ino
	case *metalog.Remove:
		return o.Ino
	}
	return 0
}

// isLanded reports whether the inode that the State has for new is the one which group
// has created. A copy of this write log can have used the number for the same new file,
// and with another content. So a file has to have a version that the group gave it. If it
// is ours and others have written to it since, it lands a second time; to take theirs
// for ours would lose what was written here.
func isLanded(v metalog.View, group []*txn, new *metalog.Inode, need *[]*metalog.NotLoadedError) (bool, error) {
	vers := []uint64{new.Ver}
	for _, t := range group {
		for _, op := range t.ops {
			if w, ok := op.(*metalog.Write); ok && w.Ino == new.Ino {
				vers = append(vers, w.Ver)
			}
		}
	}
	n, err := v.Inode(new.Ino)
	if m := (*metalog.NotLoadedError)(nil); errors.As(err, &m) {
		*need, err = append(*need, m), nil
	}
	if err != nil {
		return false, err
	}
	if n != nil {
		if n.Type != new.Type {
			return false, nil
		} else if n.Type != metalog.TypeFile || slices.Contains(vers, n.Ver) {
			return true, nil
		}
	}
	if new.Type != metalog.TypeFile {
		return true, nil // a folder that was merged
	}
	for _, ver := range vers { // a repair of the log has made a copy of it
		if c, err := v.CopyOf(new.Ino, ver); err != nil || c != 0 {
			return c != 0, err
		}
	}
	return false, nil
}

// findTaken finds out which of the numbers in t have made the log refuse it. The other
// ones are not in use. If none is any more, all count as taken.
func (t *txn) findTaken(v metalog.View, need *[]*metalog.NotLoadedError) error {
	t.taken = map[uint64]bool{}
	for _, op := range t.ops {
		c, ok := op.(*metalog.Create)
		if !ok {
			continue
		}
		n, err := v.Inode(c.Inode.Ino)
		if m := (*metalog.NotLoadedError)(nil); errors.As(err, &m) {
			*need, err = append(*need, m), nil
		}
		if err != nil {
			return err
		}
		to, err := v.Alias(c.Inode.Ino)
		if err != nil {
			return err
		}
		if n != nil || to != 0 {
			t.taken[c.Inode.Ino] = true
		}
	}
	return nil
}

// renamedAfter reports whether a later operation of the group moves the inode
// that operation op of transaction txn is about.
func renamedAfter(group []*txn, txn, op int) bool {
	var ino uint64
	switch o := group[txn].ops[op].(type) {
	case *metalog.Create:
		ino = o.Inode.Ino
	case *metalog.Rename:
		ino = o.Ino
	}
	for i, t := range group[txn:] {
		for j, o := range t.ops {
			if r, ok := o.(*metalog.Rename); ok && r.Ino == ino && (i > 0 || j > op) {
				return true
			}
		}
	}
	return false
}

// withoutLater returns operation op of transaction txn. Of a change of attributes it
// leaves out what a later one of the group sets again, of which there is no trace.
func withoutLater(group []*txn, txn, op int) metalog.Op {
	a, ok := group[txn].ops[op].(*metalog.SetAttr)
	if !ok {
		return group[txn].ops[op]
	}
	c := *a
	for i, t := range group[txn:] {
		for j, o := range t.ops {
			if x, ok := o.(*metalog.SetAttr); ok && x.Ino == c.Ino && (i > 0 || j > op) {
				if x.Mode != nil {
					c.Mode = nil
				}
				if x.Mtime != nil {
					c.Mtime = nil
				}
			}
		}
	}
	return &c
}

// whereIs finds out what became of op, which may have landed long ago. shows says
// that the State has its result. If not, it never landed, or someone has changed
// it since. If renamed is set, we did. An inode that is not loaded counts as gone
// and is added to need.
func whereIs(v metalog.View, op metalog.Op, renamed bool, need *[]*metalog.NotLoadedError) (e metalog.Effect, shows bool, err error) {
	inode := func(ino uint64) (*metalog.Inode, error) {
		n, err := v.Inode(ino)
		var m *metalog.NotLoadedError
		if errors.As(err, &m) {
			*need, err = append(*need, m), nil
		}
		return n, err
	}
	// The file with content ver: ino itself or its conflict copy.
	find := func(ino, ver uint64) (n *metalog.Inode, exact bool, err error) {
		if n, err = inode(ino); err != nil || n != nil && (n.Type != metalog.TypeFile || n.Ver == ver) || ver == 0 {
			return n, n != nil, err
		}
		c, err := v.CopyOf(ino, ver)
		if err != nil || c == 0 {
			return n, false, err
		}
		n, err = inode(c)
		return n, n != nil, err
	}
	at := func(n *metalog.Inode, ino uint64, asked metalog.Place) metalog.Effect {
		// Someone may have renamed it since. That looks like a conflict, and to say
		// so once too often is better than never.
		return metalog.Effect{
			Ino: n.Ino, Parent: n.Parent, Name: n.Name,
			Diverted: n.Ino != ino || !renamed && asked != (metalog.Place{}) && asked != metalog.Place{Parent: n.Parent, Name: n.Name},
		}
	}
	switch o := op.(type) {
	case *metalog.Create:
		// If a repair of the log has found the number twice, ours can be a copy now.
		// Without a copy it is under its number, with a content that was written
		// since. Only if the copy has been written to as well, the other file is taken
		// for ours: nothing tells them apart. See also isLanded.
		n, _, err := find(o.Inode.Ino, o.Inode.Ver)
		if err != nil {
			return e, false, err
		}
		if n == nil { // a folder that was merged?
			to, err := v.Alias(o.Inode.Ino)
			if err != nil || to == 0 {
				return e, false, err
			}
			if n, err = inode(to); err != nil || n == nil {
				return metalog.Effect{Ino: to, Diverted: true, Parent: o.Inode.Parent, Name: o.Inode.Name}, true, err
			}
		}
		return at(n, o.Inode.Ino, metalog.Place{Parent: o.Inode.Parent, Name: o.Inode.Name}), true, nil
	case *metalog.Write:
		n, exact, err := find(o.Ino, o.Ver)
		if err != nil || !exact {
			return e, false, err
		}
		return at(n, o.Ino, metalog.Place{}), true, nil
	case *metalog.Rename:
		n, _, err := find(o.Ino, o.Seen)
		if err != nil || n == nil {
			return e, false, err
		}
		e = at(n, n.Ino, metalog.Place{Parent: o.Parent, Name: o.Name})
		return e, !e.Diverted, nil
	case *metalog.SetAttr:
		n, _, err := find(o.Ino, o.Seen)
		if err != nil || n == nil {
			return e, false, err
		}
		return at(n, n.Ino, metalog.Place{}), (o.Mode == nil || *o.Mode == n.Mode) && (o.Mtime == nil || *o.Mtime == n.Mtime), nil
	case *metalog.Remove:
		// If it is still there with another content, the removal was refused.
		n, _, err := find(o.Ino, o.Seen)
		return e, n == nil, err
	case *metalog.AddPack:
		p, err := v.Pack(o.Pack)
		return e, p != nil, err
	}
	return e, true, nil
}

// outcome applies what became of t. g.mu is held.
func (g *Ingest) outcome(t *txn) (events []Event) {
	again := func(s *step) {
		s.state = stepPending
		if s.kind == stepCreate && s.node.spent {
			// Somebody else can have the old number, or get it later: a copy of this write
			// log. So it must not lead to ours for longer than until the caller is told.
			g.taken[s.node.base.logIno] = true
			g.renumber(s.node)
		}
		if s.tries = min(s.tries+1, 100); s.tries >= 3 {
			g.repeated = fmt.Errorf("ingest: %v of %q was sent %d times: %w", s.kind, s.node.view.name, s.tries, t.err)
		}
	}
	defer func() {
		for _, s := range t.steps {
			if s.kind == stepCreate && s.state != stepSettled {
				g.holdReplaced(s.node)
			}
		}
	}()
	if t.err == nil || errors.Is(t.err, metalog.ErrTxnSettled) {
		for i, s := range t.steps {
			later := t.steps[i+1:]
			i = min(i, len(t.ops)-1) // the content of a new file is part of the Create
			if t.err != nil && !t.shows[i] {
				// It may have landed, but there is no trace of it. It is sent as a new
				// change: at worst there is a second copy.
				again(s)
				continue
			}
			e := g.landed(s, t.ops[i], t.effects[i])
			if e != nil && (s.kind == stepCreate || s.kind == stepRename) && slices.ContainsFunc(later, func(x *step) bool { return x.kind == stepRename && x.node == s.node }) {
				continue // nobody ever sees it under this name
			}
			if e != nil {
				events = append(events, *e)
			}
		}
		return events
	}

	if t.pack != nil { // refused: whoever uses it is refused too
		t.from.kill(t.pack)
	}
	if len(t.steps) == 0 {
		return nil
	}
	s := t.steps[0]
	switch {
	case errors.Is(t.err, metalog.ErrPackNotLive) || errors.Is(t.err, metalog.ErrPackExists):
		for _, s := range t.steps {
			again(s)
			g.packsRefused(s, t.err)
		}
	case errors.Is(t.err, metalog.ErrInodeExists):
		for _, s := range t.steps {
			if s.kind == stepCreate && (len(t.taken) == 0 || t.taken[s.node.base.logIno]) {
				events = append(events, g.noteTaken(s))
			}
		}
		for _, s := range t.steps {
			again(s)
		}
	case s.kind != stepCreate && s.w == nil && s.node.created(), // the creation was refused, this was for theirs
		errors.Is(t.err, metalog.ErrChanged) && s.w == nil && g.decideAgain(t):
		for _, s := range t.steps {
			again(s)
		}
	case (s.kind == stepWrite || s.kind == stepCreate) && len(t.ops) > 1:
		// It was not the content, or the new file, that was refused. Send it without the
		// rest.
		for _, s := range t.steps {
			s.node.solo = true
			again(s)
		}
	case s.kind == stepCreate || s.kind == stepWrite:
		for _, s := range t.steps {
			again(s)
			g.parkLocked(s, t.err)
		}
		events = append(events, g.event(Parked, s, t.err))
	default:
		events = append(events, g.event(Refused, s, t.err))
		g.refused(s, t.err)
		if s.kind == stepRemove {
			g.unhold(s.node, s, false)
		} else if s.other != nil {
			g.unhold(s.other, s, false)
		}
		g.drop(s)
	}
	return events
}

// noteTaken gives what s creates another number, as somebody else has used the one it
// has, such as a copy of this folder. Theirs can be elsewhere by now, so that nobody
// would hear of a second one without the event.
func (g *Ingest) noteTaken(s *step) Event {
	e := g.event(Conflict, s, nil)
	g.taken[s.node.base.logIno] = true
	g.renumber(s.node)
	e.NewIno = s.node.base.logIno
	return e
}

// landed applies s to the base of its file and returns an event if it went
// elsewhere than it was meant to. e is zero if that is not known.
func (g *Ingest) landed(s *step, op metalog.Op, e metalog.Effect) (ev *Event) {
	n := s.node
	known := g.callerIno(n.base.logIno)
	n.solo = false
	// Attributes follow the content, whose event says where that is.
	if e.Diverted && s.kind != stepAttr && (s.kind != stepWrite || !isCreate(op)) {
		x := g.event(Conflict, s, nil)
		ev = &x
	}
	n.base.apply(s)
	switch o := op.(type) {
	case *metalog.Create:
		if s.kind == stepWrite {
			break
		}
		n.base.ver, n.base.inLog, n.spent = o.Inode.Ver, true, false
		if n.base.typ == metalog.TypeFile {
			n.base.content, n.base.size, n.base.mtime = o.Inode.Content, o.Inode.Content.Size, o.Inode.Mtime
		}
		g.seen(n)
		n.dead = false  // it was, if something before it removed the file
		if e.Ino != 0 { // a file with another number is a copy, see whereIs
			g.setIno(n, e.Ino, n.base.typ == metalog.TypeDir)
		}
	case *metalog.Write:
		// The size can be another one than that of the records, see replaceWrites.
		n.base.content, n.base.hasContent, n.base.size = o.Content, true, o.Content.Size
		n.base.ver, n.base.inLog = o.Ver, e.Ino != 0
		n.dead, n.hidden = false, false
		if !n.created() {
			if e.Ino != 0 {
				g.setIno(n, e.Ino, false)
			}
			break
		}
		// There is no trace of the creation, as the file was deleted and this brought
		// it back. An empty file must not take its place.
		if e.Ino != 0 {
			g.setIno(n, e.Ino, true)
		}
		g.seen(n)
		c := n.steps[0]
		n.spent = false
		g.finish(c.seqs...)
		for _, p := range c.places() {
			g.took(c, p)
		}
		g.settled(c)
	case *metalog.Rename:
		if s.other != nil {
			s.other.dead = true
			g.unhold(s.other, s, true)
		}
	case *metalog.Remove:
		n.dead = true
		g.unhold(n, s, true)
	}
	if e.Diverted {
		n.base.parent, n.base.name = e.Parent, e.Name
	}
	if ev != nil {
		ev.NewIno, ev.Parent, ev.Name = e.Ino, g.callerIno(e.Parent), e.Name
	}
	g.finish(s.seqs...)
	for _, p := range s.places() {
		g.took(s, p)
	}
	g.settled(s)
	l := Landing{Result: Landed, Op: s.kind.String(), Ino: known, Now: e.Ino, Parent: g.callerIno(n.base.parent), Name: n.base.name}
	if e.Diverted {
		l.Result = Diverted
	}
	switch o := op.(type) {
	case *metalog.Create:
		if n.base.typ == metalog.TypeFile {
			l.Ver, l.Content = o.Inode.Ver, o.Inode.Content
		}
	case *metalog.Write:
		l.Ver, l.Content = o.Ver, o.Content
	}
	g.cfg.OnLanded(l)
	if now := g.callerIno(n.base.logIno); now != known {
		g.numbers.Add(1) // after the caller knows it
	}
	return ev
}

// refused tells the caller that s is given up.
func (g *Ingest) refused(s *step, err error) {
	ino := g.callerIno(s.node.base.logIno)
	g.cfg.OnLanded(Landing{Result: RefusedChange, Op: s.kind.String(), Ino: ino, Now: ino, Parent: g.callerIno(s.node.base.parent), Name: s.node.base.name, Err: err})
}

// seen is called when the creation of n lands. The late changes of n are carried out,
// as it was new, and the user has seen it with them since. The next process must not
// refuse them, though it finds n in the log. A rename that spares a file stays late, or
// it would replace that after all.
func (g *Ingest) seen(n *node) {
	for _, s := range n.steps {
		if s.kind != stepWrite && !s.spares {
			for _, seq := range s.seqs {
				delete(g.late, seq)
			}
		}
	}
}

func isCreate(op metalog.Op) bool { _, ok := op.(*metalog.Create); return ok }

// decideAgain reports whether a rename or change of attributes that was refused
// makes sense now. It was sent together with the content it follows. Someone
// changed the file in between, but as the content has an outcome, it is clear
// which file is meant.
func (g *Ingest) decideAgain(t *txn) bool {
	sentInLog := true
	switch o := t.ops[0].(type) {
	case *metalog.Rename:
		sentInLog = o.SeenInLog
	case *metalog.SetAttr:
		sentInLog = o.SeenInLog
	}
	return !sentInLog && t.steps[0].node.base.inLog
}

// saveDone stores which records are still needed, and then releases the others.
// g.doneMu is held.
//
// The new bases go first, each in a record of its own, because all of them
// together can be larger than a record may be. They count only with the done
// record after them.
func (g *Ingest) saveDone() error {
	g.mu.Lock()
	for _, o := range g.old {
		if o.ended {
			g.finish(o.seq)
		}
	}
	g.old = slices.DeleteFunc(g.old, func(o oldStream) bool { return o.ended })
	if len(g.finished) == 0 && len(g.rebased) == 0 && !g.unsaved {
		g.mu.Unlock()
		return nil
	}
	for n := range g.rebased {
		if len(n.steps) == 0 || n.created() { // its create record says all
			delete(g.rebased, n)
			continue
		}
		if n.staged != 0 { // by an attempt that failed
			continue
		}
		b, err := encodeBase(&n.base)
		if err == nil {
			var loc wal.Location
			if loc, err = g.append(recHeader(recNext, n.base.id, 0), b); err == nil {
				n.staged, n.stagedFull = loc.Seq, n.base.hasContent
			}
		}
		if err != nil {
			g.stepped()
			g.mu.Unlock()
			return err
		}
	}
	finished := slices.Clone(g.finished)
	for n := range g.rebased {
		if n.intro != 0 {
			finished = append(finished, n.intro)
		}
	}
	if g.lastDone != 0 {
		finished = append(finished, g.lastDone)
	}
	gone := make(map[uint64]struct{}, len(finished))
	for _, seq := range finished {
		gone[seq] = struct{}{}
	}
	d := doneRec{wal: g.cfg.WAL.ID(), credit: g.credit.state(), sent: g.sent}
	for _, x := range g.inside {
		d.moved = append(d.moved, x)
	}
	d.live = slices.DeleteFunc(slices.Clone(g.live), func(seq uint64) bool { _, ok := gone[seq]; return ok })
	for _, seq := range slices.Sorted(maps.Keys(g.late)) {
		if d.isLive(seq) {
			d.late = append(d.late, seq)
		}
	}
	loc, err := g.append(wal.Header{Type: recDone}, d.encode())
	if err != nil {
		g.stepped()
		g.mu.Unlock()
		return err
	}
	g.live = append(d.live, loc.Seq)
	g.lastDone = loc.Seq
	for from, x := range g.inside {
		if x.before == 0 {
			x.before = loc.Seq
			g.inside[from] = x
		}
	}
	for n := range g.rebased {
		n.intro, n.staged, n.full = n.staged, 0, n.stagedFull
	}
	clear(g.rebased)
	g.finished = finished
	g.stepped()
	g.mu.Unlock()

	// The caller of a failed sync tries again with a new record, or never, if the
	// WAL has failed for good. Nothing was released then.
	if err := g.noteWAL(g.cfg.WAL.Sync(g.ctx)); err != nil {
		return err
	}
	if err := g.cfg.WAL.Release(slices.Collect(maps.Keys(gone))...); err != nil {
		// They count as released all the same, and the done record says so too.
		g.cfg.Logger.Warn("ingest: release records", "err", err)
	}
	g.mu.Lock()
	g.unsaved = false
	g.finished = slices.Clone(g.finished[len(finished):])
	for ino, c := range g.creates {
		if _, ok := gone[c.seq]; ok {
			delete(g.creates, ino)
		}
	}
	if g.pressure && g.hasRoom(0) {
		g.pressure = false // who still waits for more says so again
	}
	g.progress()
	g.mu.Unlock()
	return nil
}
