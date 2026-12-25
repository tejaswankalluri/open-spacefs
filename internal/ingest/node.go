package ingest

import (
	"cmp"
	"errors"
	"maps"
	"slices"
	"time"

	"github.com/tejaswankalluri/open-spacefs/internal/metalog"
	"github.com/tejaswankalluri/open-spacefs/internal/wal"
)

type stepKind uint8

const (
	stepCreate stepKind = iota + 1
	stepWrite
	stepAttr
	stepRename
	stepRemove
)

func (k stepKind) String() string {
	return [...]string{"?", "create", "write", "setattr", "rename", "remove"}[k]
}

type stepState uint8

const (
	stepPending stepState = iota
	stepGrouped           // part of a transaction without an outcome
	stepParked            // failed for good, kept in the WAL
	stepSettled           // has an outcome, or was dropped before it was sent
)

// step is one pending change. See "From a write to its release" in the package
// doc.
type step struct {
	kind  stepKind
	node  *node
	other *node // the inode a rename replaces; the step is in its chain too
	seqs  []uint64
	state stepState
	tries uint8 // so many times it was sent and did not land
	// spares: a late rename that does not replace the file that had the name.
	spares bool
	// deps are the changes that have to be in the log before this one, and some
	// that are settled. next is the opposite: steps that may have this one in deps.
	deps, next []*step
	// was has the names that a new file had before the renames that are folded into its
	// creation. What came first under one of them stays in front of it.
	was []oldName
	// held is the removal or replacement of the file that makes this change
	// pointless, see hold. holds is the opposite: steps that may have this one in held.
	held  *step
	holds []*step
	// intent is the seq of the transaction that covered the step when the process
	// ended, 0 if there was none.
	intent uint64

	// Create, rename: the place it asks for. Write: where the file was.
	parent           uint64
	name, parentName string
	from             metalog.Place // rename, remove: the place it leaves

	since  int64   // Unix nanoseconds
	target string  // create
	attr   attrRec // setattr
	w      *write  // write
}

// write is what a step of kind stepWrite adds.
type write struct {
	layer
	mtime int64
	bytes int64 // in the WAL
	// frozen is set when the upload begins. Later writes go to a new step.
	frozen   bool
	building bool
	prep     *prep
	// After a failure the next attempt is at retry.
	retry  int64
	fails  int
	seldom *seldom // read it with rare
}

// seldom has what few writes need. There can be very many small ones.
type seldom struct {
	// kept are packs of a content that was refused. They are fine themselves, so what
	// is made in its place finds its chunks there. refused counts the refusals.
	kept    *prep
	refused int
	// If the write was parked, and a later save has all of the file, it is sent with
	// the content of that save, see replaceWrites. own is what it wrote itself, and by
	// is the last record of that save.
	own *layer
	by  uint64
}

func (w *write) rare() seldom {
	if w.seldom == nil {
		return seldom{}
	}
	return *w.seldom
}

// rarely is rare for a caller that changes it.
func (w *write) rarely() *seldom {
	if w.seldom == nil {
		w.seldom = &seldom{}
	}
	return w.seldom
}

// nameEdit says what a pending change put under a name; nil removes the entry.
type nameEdit struct {
	step *step
	node *node
	seq  uint64 // of the record that did it
	// left: the file was here before it was sent, see renameUnsent. Nothing has to
	// wait for that.
	left bool
}

type oldName struct {
	metalog.Place
	seq uint64 // as in nameEdit
}

// dirUse has the pending changes that need a directory to exist.
type dirUse struct {
	maker *step
	users map[*step]struct{}
}

// node is an inode with pending changes or open files.
//
// The rule for the records of its base. A node that has pending changes and was not
// created here has a record that says what they build on:
//
//   - intro is the newest record that counts, the one a restart now would find. full
//     is set if that very record has the content. Nothing is derived from base for
//     either, as the content can become known later (openFile).
//   - With a pending write, intro has the content.
//     A folder that is found in the log by replayer.op has its creation there.
//   - If base is newer than intro, n is in g.rebased. The next done record then puts a
//     new record of type 11 in the place of intro. That record is written before the
//     done record, and is staged until the done record is there. If base changes
//     meanwhile, or intro, the staged one is dropped, and a new one is written.
//   - A record of type 2 says that all writes before it have landed and are in it. If
//     there are older ones that are not, n is in g.rebased, or its creation has no
//     done record.
//
// checkBases in the tests looks at all this after every step.
type node struct {
	base info // with all settled changes
	view info // with the pending ones on top; no content
	// gone is set once it is deleted or replaced here, dead once that is in the
	// log or n was never sent.
	gone, dead bool
	steps      []*step // not settled, in order
	handles    int
	// intro is the seq of the record that holds base, 0 if there is none.
	intro uint64
	// full says that the record has the content too.
	full bool
	// stagedFull says so of staged.
	stagedFull bool
	// staged is the seq of a record with a newer base. It takes the place of intro
	// with the next done record.
	staged uint64
	// solo keeps transactions of this file to one operation, after one with several
	// was refused.
	solo bool
	// spent is set once base.logIno was used to create n, see createIno.
	spent bool
	// unsure is set if the metadata log would have to look logIno up, see checkNumbers.
	unsure bool
	// foreign is set if logIno is of an earlier process and n is not in the log yet.
	// Then somebody else can have the number, such as a copy of the WAL.
	foreign bool
	// hidden is set if the user sees a newer node of the same file, without the
	// content that is pending here. So it must go beside the file.
	hidden bool
	// waits is set while the user knows that changes of the file wait, see tellWaiting.
	waits bool
	// resent is set until the outcome of a write that an earlier process has sent. It can
	// have the content of a later save, see replaceWrites, and those between them do not
	// fit on that.
	resent bool
	// landing is set, only until load returns to its caller, if n is a copy that a
	// change from here has just become, see Ingest.copyLanding.
	landing *LandingError
}

func (n *node) last() *step {
	if len(n.steps) == 0 {
		return nil
	}
	return n.steps[len(n.steps)-1]
}

// created reports whether the log has no outcome for the creation of n yet.
func (n *node) created() bool {
	return len(n.steps) > 0 && n.steps[0].kind == stepCreate && n.steps[0].node == n
}

// firstWrite returns the write that may be built: the content of a later one
// is based on what this one became.
func (n *node) firstWrite() *step {
	for _, s := range n.steps {
		if s.kind == stepWrite {
			return s
		}
	}
	return nil
}

// refresh computes view from base and the pending steps.
func (n *node) refresh() {
	n.view = n.base
	n.view.content = metalog.Content{}
	n.gone = n.dead
	for _, s := range n.steps {
		n.show(s)
	}
}

// show applies s to view.
func (n *node) show(s *step) {
	if s.other == n || s.kind == stepRemove {
		n.gone = true
		return
	}
	n.view.apply(s)
}

func (i *info) apply(s *step) {
	switch s.kind {
	case stepWrite:
		i.size, i.mtime = s.w.size, s.w.mtime
	case stepAttr:
		if s.attr.mode != nil {
			i.mode = *s.attr.mode
		}
		if s.attr.mtime != nil {
			i.mtime = *s.attr.mtime
		}
	case stepRename:
		i.parent, i.name, i.parentName = s.parent, s.name, s.parentName
	}
}

// The functions from here on change the pending state. They run both when an
// operation is called and when its record is replayed after a restart, so they
// must depend on nothing but the records and what is in memory. g.mu is held.

// addStep appends s to the chain of its node and orders it after the last
// pending change of that.
func (g *Ingest) addStep(s *step) {
	n := s.node
	s.since = time.Now().UnixNano()
	if s.intent = g.replayIntent; s.intent != 0 {
		s.state = stepGrouped
	}
	s.follow(n)
	n.steps = append(n.steps, s)
	if s.other != nil {
		s.follow(s.other)
		s.other.steps = append(s.other.steps, s)
		s.other.show(s)
	}
	n.show(s)
	g.remember(n)
	g.steps = append(g.steps, s)
	g.pending++
}

// follow puts s after the last change of n that it does not hold.
func (s *step) follow(n *node) {
	i := len(n.steps) - 1
	for ; i >= 0 && n.steps[i].held == s; i-- {
	}
	if i >= 0 {
		s.after(n.steps[i])
	}
}

// before reports whether ok holds for all changes without an outcome that have to
// be in the log before s.
func (s *step) before(ok func(*step) bool) bool {
	return !slices.ContainsFunc(s.deps, func(d *step) bool { return d.state != stepSettled && !ok(d) })
}

// after makes s wait for d. A step that is held waits too, for what becomes of the one
// that holds it, and may never be sent. So if d waits for s in such a way, what came
// after the held step now comes after those before it instead.
func (s *step) after(d *step) {
	if d == nil || d == s || d.state == stepSettled || slices.Contains(s.deps, d) {
		return
	}
	for {
		way := s.wayTo(d)
		if way == nil {
			s.need(d)
			return
		}
		at := 1
		for at < len(way) && way[at].held != way[at-1] {
			at++
		}
		if at == len(way) {
			return // d comes after s without that
		}
		held, x := way[at], s
		if at+1 < len(way) {
			x = way[at+1]
			x.deps = slices.DeleteFunc(x.deps, func(d *step) bool { return d == held })
		}
		for _, d := range slices.Clone(held.deps) {
			x.after(d)
		}
		if x == s {
			return
		}
	}
}

// wayTo returns steps from s to d, each of which waits for the one before it, or nil.
func (s *step) wayTo(d *step) []*step {
	if len(s.next) == 0 && len(s.holds) == 0 {
		return nil // as usual: s is new
	}
	from := map[*step]*step{s: nil}
	todo := []*step{s}
	for len(todo) > 0 {
		at := todo[0]
		todo = todo[1:]
		if at == d {
			var way []*step
			for ; at != nil; at = from[at] {
				way = append(way, at)
			}
			slices.Reverse(way)
			return way
		}
		see := func(x *step) {
			if _, ok := from[x]; !ok && x.state != stepSettled {
				from[x] = at
				todo = append(todo, x)
			}
		}
		for _, x := range at.holds {
			if x.held == at {
				see(x)
			}
		}
		for _, x := range at.next {
			if slices.Contains(x.deps, at) {
				see(x)
			}
		}
	}
	return nil
}

// need is after for a d that is pending and not in deps.
func (s *step) need(d *step) {
	s.deps = append(s.deps, d)
	if len(d.next) == cap(d.next) {
		d.next = slices.DeleteFunc(d.next, (*step).isSettled)
		if len(d.next) > cap(d.next)/2 {
			d.next = slices.Grow(d.next, len(d.next))
		}
	}
	d.next = append(d.next, s)
}

func (s *step) isSettled() bool { return s.state == stepSettled }

// editName puts s after the last change of a directory entry and makes it the
// last.
func (g *Ingest) editName(s *step, dir uint64, name string, n *node) {
	dir = g.logIno(dir)
	names := g.names[dir]
	if names == nil {
		names = map[string][]nameEdit{}
		g.names[dir] = names
	}
	edits := names[name]
	for _, e := range slices.Backward(edits) {
		if e.left {
			continue
		}
		s.after(e.step)
		break
	}
	names[name] = append(edits, nameEdit{step: s, node: n, seq: s.placed()})
}

// placed is the seq of the last record that gave s the place it has.
func (s *step) placed() uint64 {
	if s.kind == stepCreate { // and the renames that are folded into it
		return s.seqs[len(s.seqs)-1]
	}
	return s.seqs[0]
}

// useDir puts s after the creation of dir, and the removal of dir after s.
func (g *Ingest) useDir(s *step, dir uint64) {
	dir = g.logIno(dir)
	u := g.dirs[dir]
	if u == nil {
		u = &dirUse{users: map[*step]struct{}{}}
		g.dirs[dir] = u
	}
	s.after(u.maker)
	u.users[s] = struct{}{}
}

// emptied puts s, which removes dir, after all that happened inside.
func (g *Ingest) emptied(s *step, dir *node) {
	if u := g.dirs[dir.base.logIno]; u != nil {
		for o := range u.users {
			if o != s && o.state != stepSettled {
				s.need(o)
			}
		}
	}
}

func (g *Ingest) applyCreate(r *createRec, seq uint64) *node {
	n := &node{}
	n.base = info{
		id: r.id, typ: r.typ, parent: r.parent, name: r.name, parentName: r.parentName,
		mode: r.mode, mtime: r.mtime, logIno: g.logIno(g.numberIn(r.id, seq)), hasContent: r.typ == metalog.TypeFile,
	}
	n.view = n.base
	s := &step{kind: stepCreate, node: n, seqs: []uint64{seq}, parent: r.parent, name: r.name, parentName: r.parentName, target: r.target}
	g.useDir(s, r.parent)
	g.editName(s, r.parent, r.name, n)
	if r.typ == metalog.TypeDir {
		g.dirs[n.base.logIno] = &dirUse{maker: s, users: map[*step]struct{}{}}
	}
	g.addStep(s)
	return n
}

// joins reports whether a new record can become part of s, the last step of its
// file. During Open a step has the records its transaction covered, no others.
func (g *Ingest) joins(s *step) bool {
	return s.intent == g.replayIntent && (s.state == stepPending || g.replayIntent != 0)
}

// writeStep returns the write that new data of n belongs to.
func (g *Ingest) writeStep(n *node) *step {
	if s := n.last(); s != nil && s.kind == stepWrite && g.joins(s) && !s.w.frozen {
		return s
	}
	s := &step{kind: stepWrite, node: n, parent: n.view.parent, name: n.view.name, parentName: n.view.parentName}
	s.w = &write{layer: layer{cut: n.view.size, size: n.view.size}, mtime: n.view.mtime}
	g.addStep(s)
	return s
}

func (g *Ingest) applyData(n *node, loc wal.Location, off, mtime int64) *step {
	s := g.writeStep(n)
	size := loc.Length - 1 // after the version byte
	s.w.write(extent{off: off, n: size, loc: loc, skip: 1})
	s.w.bytes += size
	g.wrote(n, s, loc.Seq, mtime)
	return s
}

func (g *Ingest) applyTruncate(n *node, seq uint64, size, mtime int64) *step {
	s := g.writeStep(n)
	s.w.truncate(size)
	g.wrote(n, s, seq, mtime)
	return s
}

func (g *Ingest) wrote(n *node, s *step, seq uint64, mtime int64) {
	s.seqs = append(s.seqs, seq)
	s.w.mtime = mtime
	n.show(s)
}

func (g *Ingest) applyAttr(n *node, r *attrRec, seq uint64) {
	if s := n.last(); s != nil && s.kind == stepAttr && g.joins(s) && g.replayFold != foldNot {
		if r.mode != nil {
			s.attr.mode = r.mode
		}
		if r.mtime != nil {
			s.attr.mtime = r.mtime
		}
		s.seqs = append(s.seqs, seq)
		n.show(s)
		return
	}
	g.addStep(&step{kind: stepAttr, node: n, seqs: []uint64{seq}, attr: *r})
}

func (g *Ingest) applyRename(n, old *node, r *renameRec, seq uint64) {
	if g.renameUnsent(n, old, r, seq) {
		return
	}
	s := &step{kind: stepRename, node: n, other: old, seqs: []uint64{seq}, parent: r.parent, name: r.name, parentName: r.parentName}
	s.from = r.from
	if old != nil {
		g.hold(old, s)
	}
	g.useDir(s, s.from.Parent)
	g.useDir(s, r.parent)
	g.editName(s, s.from.Parent, s.from.Name, nil)
	g.editName(s, r.parent, r.name, n)
	if n.base.typ == metalog.TypeDir {
		// Moves of folders depend on each other in ways that are hard to see, so
		// they keep their order.
		s.after(g.lastDirMove)
		g.lastDirMove = s
		if s.other != nil {
			g.emptied(s, s.other)
		}
	}
	g.addStep(s)
}

// fold says whether a rename is a part of the creation of its file, see renameUnsent, or
// a change of attributes one of the change before it.
// That depends on what else was pending, and on what was known of the numbers of
// folders. After a restart both can look different. So what was sent is read as it was
// sent, and only the rest is decided anew.
type fold int

const (
	foldOpen fold = iota // not sent yet
	foldDone
	foldNot
)

func (g *Ingest) applyRemove(n *node, from metalog.Place, seq uint64) {
	if g.dropAll(n) {
		g.finish(seq) // nobody else ever saw it
		return
	}
	s := &step{kind: stepRemove, node: n, seqs: []uint64{seq}, from: from}
	g.hold(n, s)
	g.useDir(s, from.Parent)
	g.editName(s, from.Parent, from.Name, nil)
	if n.base.typ == metalog.TypeDir {
		g.emptied(s, n)
	}
	g.addStep(s)
}

// renameUnsent moves a file of which nothing was sent yet: it is created under
// the new name right away. An unsent file that had this name is dropped. That is
// safe because a Create, other than a rename, always lands. Without this, each
// save of an editor in an outage would keep all the earlier ones in the WAL.
func (g *Ingest) renameUnsent(n, old *node, r *renameRec, seq uint64) bool {
	if n.base.typ == metalog.TypeDir || !n.created() || !g.joins(n.steps[0]) || n.steps[0].held != nil || g.replayFold == foldNot {
		return false
	}
	sure := g.replayFold == foldDone // whatever it looks like now
	if old != nil && !sure && !g.unsent(old) {
		return false
	}
	for _, s := range n.steps[1:] {
		if s.kind != stepWrite && s.kind != stepAttr {
			return false
		}
	}
	c := n.steps[0]
	others := func(s *step) bool { return s.state != stepSettled && s.node != n }
	if sure {
		// They do not wait, as for the process that did this there was nothing to wait for.
		for _, s := range c.next {
			if others(s) {
				s.deps = slices.DeleteFunc(s.deps, func(d *step) bool { return d == c })
			}
		}
		c.next = slices.DeleteFunc(c.next, others)
	} else if slices.ContainsFunc(c.next, others) {
		// Another file waits for the name that n has. This happens if one of them was
		// set aside when the other was made, see replayer. The new name of n may have
		// to wait for that file in turn.
		return false
	}
	if old != nil {
		g.dropAll(old)
	}
	// The old name stays free until c is in the log, as with any other rename. Or
	// else a file of another machine, which the user has not seen, could show up
	// there, and the next save would replace it. After a restart everyone looks
	// again, and it is not known what has landed under that name since.
	from, since := metalog.Place{Parent: c.parent, Name: c.name}, c.placed()
	g.leave(c, from)
	c.was = append(c.was, oldName{from, since})
	if !g.replaying {
		g.left[c] = append(g.left[c], from)
		dir := g.logIno(from.Parent)
		if g.names[dir] == nil {
			g.names[dir] = map[string][]nameEdit{}
		}
		g.names[dir][from.Name] = append(g.names[dir][from.Name], nameEdit{step: c, seq: since, left: true})
	}
	c.parent, c.name, c.parentName = r.parent, r.name, r.parentName
	n.base.parent, n.base.name, n.base.parentName = r.parent, r.name, r.parentName
	for _, s := range n.steps[1:] {
		s.parent, s.name, s.parentName = r.parent, r.name, r.parentName
	}
	n.refresh()
	c.seqs = append(c.seqs, seq)
	deps := len(c.deps)
	g.useDir(c, r.parent)
	g.editName(c, r.parent, r.name, n)
	if len(c.deps) > deps { // these are later in g.steps, which has to be in order
		i := len(g.steps) - 1
		for g.steps[i] != c {
			i--
		}
		rest := slices.DeleteFunc(g.steps[i:], func(s *step) bool { return s.node == n && s.state != stepSettled })
		g.steps = append(g.steps[:i+len(rest)], n.steps...)
	}
	return true
}

// unsent reports whether nothing of n was sent, or can be needed by what was.
func (g *Ingest) unsent(n *node) bool {
	if !n.created() {
		return false
	}
	for _, s := range n.steps {
		if s.state != stepPending && s.state != stepParked || s.other != nil {
			return false
		}
	}
	if u := g.dirs[n.base.logIno]; u != nil {
		for s := range u.users { // changes that made it empty
			if s.state != stepSettled {
				return false
			}
		}
	}
	return true
}

// dropAll forgets an inode of which nothing was sent yet.
func (g *Ingest) dropAll(n *node) bool {
	if !g.unsent(n) {
		return false
	}
	for len(n.steps) > 0 {
		g.drop(n.last())
	}
	n.gone, n.dead = true, true
	g.forget(n)
	return true
}

// hold keeps back the unsent changes at the end of the chain of n, because s is
// about to remove or replace n. They must stay in the WAL: s may still be refused,
// and then they go on. unhold drops them once s has landed.
func (g *Ingest) hold(n *node, s *step) {
	from := len(n.steps)
	for from > 0 {
		w := n.steps[from-1]
		if w.state != stepPending && w.state != stepParked || w.held != nil {
			break
		}
		if w.kind != stepWrite && w.kind != stepAttr && (w.kind != stepCreate || n.base.typ == metalog.TypeDir) {
			break
		}
		from--
	}
	if from == 1 && n.created() && n.steps[0].state == stepPending && n.base.typ != metalog.TypeDir {
		return // the create takes its content along
	}
	for _, w := range n.steps[from:] {
		w.held = s
		s.holds = append(s.holds, w)
		g.discard(w)
	}
}

// holdReplaced is hold for a new file that was sent and has not landed, if a rename has
// replaced it meanwhile. That rename, which can be on its way, did not hold it. If the
// file were sent again, it would come back beside the one that has replaced it.
func (g *Ingest) holdReplaced(n *node) {
	i := slices.IndexFunc(n.steps, func(s *step) bool { return s.other == n })
	if i <= 0 || !n.created() || n.base.typ == metalog.TypeDir {
		return
	}
	s := n.steps[i]
	if slices.ContainsFunc(n.steps[:i], func(w *step) bool {
		return w.state != stepPending && w.state != stepParked || w.held != nil && w.held != s || w.kind == stepRename || w.kind == stepRemove
	}) {
		return
	}
	for _, w := range n.steps[:i] {
		if w.held == s {
			continue // what was written after the creation was sent
		}
		w.held = s
		s.holds = append(s.holds, w)
		g.discard(w)
	}
	// s comes after what the held ones came after.
	deps := s.deps
	s.deps = nil
	for seen := map[*step]bool{}; len(deps) > 0; {
		d := deps[0]
		deps = deps[1:]
		if seen[d] {
			continue
		}
		seen[d] = true
		if d.held == s {
			deps = append(slices.Clone(d.deps), deps...)
		} else {
			s.after(d)
		}
	}
}

// unhold ends what hold began. gone says that s has landed. s is still in the
// chain of n.
func (g *Ingest) unhold(n *node, s *step, gone bool) {
	i := slices.Index(n.steps, s)
	if i < 0 {
		return
	}
	var held []*step
	for _, w := range n.steps[:i] {
		if w.held == s {
			w.held = nil
			held = append(held, w)
		}
	}
	if len(held) == 0 {
		return
	}
	// Only after a restart that has to find out about s again there can be changes
	// after it. They build on those before it.
	if gone && i == len(n.steps)-1 {
		for _, w := range slices.Backward(held) {
			g.drop(w)
		}
		return
	}
	if i < len(n.steps)-1 {
		n.steps[i+1].after(held[len(held)-1])
	}
	// What came after s because of its name now comes after the file that has the name
	// again. The next process, which does not see s any more, orders them like that too.
	if c := held[0]; c.kind == stepCreate {
		for _, x := range s.next {
			if x.state != stepSettled && x.node != n && slices.ContainsFunc(x.places(), func(p metalog.Place) bool {
				return p.Name == c.name && g.logIno(p.Parent) == g.logIno(c.parent)
			}) {
				x.after(c)
			}
		}
	}
}

// drop ends a step that was not sent, or was refused.
func (g *Ingest) drop(s *step) {
	g.finish(s.seqs...)
	g.settled(s)
}

// settled takes s out of everything that refers to it. What was to come after it now
// comes after its deps. Also a step that has landed can have some: those before it were
// sent with it, and must be sent again. The next process does not see s any more, and
// orders the others by the records alone.
func (g *Ingest) settled(s *step) {
	s.deps = slices.DeleteFunc(s.deps, (*step).isSettled)
	if len(s.deps) > 0 {
		for _, x := range s.next {
			if x.state == stepSettled || x == s {
				continue
			}
			x.deps = slices.DeleteFunc(x.deps, func(d *step) bool { return d == s || d.state == stepSettled })
			for _, d := range s.deps {
				x.after(d)
			}
		}
	}
	g.unpark(s)
	s.state = stepSettled
	s.deps, s.next, s.holds = nil, nil, nil
	g.pending--
	g.discard(s)
	for _, n := range []*node{s.node, s.other} {
		if n == nil {
			continue
		}
		if i := slices.Index(n.steps, s); i >= 0 {
			n.steps = slices.Delete(n.steps, i, i+1)
		}
	}
	for _, p := range append(s.places(), g.left[s]...) {
		g.leave(s, p)
	}
	delete(g.left, s)
	if s.kind == stepCreate {
		g.unuse(s, s.node.base.logIno)
	}
	if g.lastDirMove == s {
		g.lastDirMove = nil
		for _, x := range slices.Backward(g.steps) { // those before it can still be pending, if s was dropped
			if x.kind == stepRename && x.state != stepSettled && x.node.base.typ == metalog.TypeDir {
				g.lastDirMove = x
				break
			}
		}
	}
}

// discard throws away the content that was made for s.
func (g *Ingest) discard(s *step) {
	if s.w != nil && s.w.prep != nil {
		g.releasePrep(s.w.prep)
		s.w.prep = nil
	}
	g.releaseKept(s)
}

// releaseKept ends the use of what rebuild has kept, now that the content is made or is
// not needed any more.
func (g *Ingest) releaseKept(s *step) {
	if s.w != nil && s.w.rare().kept != nil {
		g.releasePrep(s.w.seldom.kept)
		s.w.seldom.kept = nil
	}
}

// took notes that a name is in the log as s wants it. A file that was there
// before, without the log knowing, does not hide it any longer.
func (g *Ingest) took(s *step, p metalog.Place) {
	names := g.names[g.logIno(p.Parent)]
	edits := names[p.Name]
	if i := slices.IndexFunc(edits, func(e nameEdit) bool { return e.step == s && !e.left }); i > 0 {
		n := 0
		edits = slices.DeleteFunc(edits, func(e nameEdit) bool { n++; return n <= i && e.left })
		names[p.Name] = edits
	}
}

// leave undoes editName and useDir.
func (g *Ingest) leave(s *step, p metalog.Place) {
	dir := g.logIno(p.Parent)
	names := g.names[dir]
	if edits := slices.DeleteFunc(names[p.Name], func(e nameEdit) bool { return e.step == s }); len(edits) > 0 {
		names[p.Name] = edits
	} else if delete(names, p.Name); len(names) == 0 {
		delete(g.names, dir)
	}
	g.unuse(s, dir)
}

func (g *Ingest) unuse(s *step, dir uint64) {
	dir = g.logIno(dir)
	if u := g.dirs[dir]; u != nil {
		delete(u.users, s)
		if u.maker == s {
			u.maker = nil
		}
		if u.maker == nil && len(u.users) == 0 {
			delete(g.dirs, dir)
		}
	}
}

// places lists the directory entries s changes.
func (s *step) places() []metalog.Place {
	to := metalog.Place{Parent: s.parent, Name: s.name}
	switch s.kind {
	case stepCreate:
		return []metalog.Place{to}
	case stepRename:
		return []metalog.Place{s.from, to}
	case stepRemove:
		return []metalog.Place{s.from}
	}
	return nil
}

// forget drops n if nothing needs it any more.
func (g *Ingest) forget(n *node) {
	if len(n.steps) > 0 {
		return
	}
	g.finishBase(n)
	if (n.handles == 0 || n.gone) && g.nodes[n.base.logIno] == n {
		delete(g.nodes, n.base.logIno)
	}
}

// remember makes n known under its number.
func (g *Ingest) remember(n *node) {
	if g.nodes[n.base.logIno] == nil {
		g.nodes[n.base.logIno] = n
	}
}

// setIno notes that the log has n under the number to. If same is set it is the
// same inode for the caller, who can use the old number until tellNumbers: it had to
// be created again, or it is a folder that was merged with another. Otherwise it is a
// conflict copy, and the old number belongs to the file of someone else.
func (g *Ingest) setIno(n *node, to uint64, same bool) {
	from := n.base.logIno
	if from == to {
		return
	}
	if g.nodes[from] == n {
		delete(g.nodes, from)
	}
	n.base.logIno = to
	n.view.logIno = to
	g.remember(n)
	if !same {
		return
	}
	known := from
	if k, ok := g.callers[from]; ok {
		known = k
		delete(g.callers, from)
	}
	g.untold[known], g.callers[to] = true, known
	link(g.moved, from, to)
	link(g.inside, from, to)
	if n.base.typ != metalog.TypeDir {
		return // nothing is in it; there can be very many
	}
	if names := g.names[from]; names != nil {
		delete(g.names, from)
		if g.names[to] == nil {
			g.names[to] = names
		} else {
			for name, edits := range names {
				g.names[to][name] = joinEdits(g.names[to][name], edits)
			}
		}
	}
	defer g.orderSteps() // after what follows
	for _, s := range g.steps {
		if s.state == stepSettled {
			continue
		}
		for _, w := range s.was {
			if g.logIno(w.Parent) != to {
				continue
			}
			for _, e := range slices.Backward(g.names[to][w.Name]) {
				if !e.left && e.seq < w.seq && e.step != s {
					s.after(e.step)
					break
				}
			}
		}
	}
	if u := g.dirs[from]; u != nil {
		delete(g.dirs, from)
		if o := g.dirs[to]; o != nil {
			maps.Copy(o.users, u.users)
			if o.maker == nil {
				o.maker = u.maker
			}
			// What removes the folder comes after all that was done in both before.
			for _, x := range g.steps {
				if x.state == stepSettled || !(x.kind == stepRemove && x.node.base.logIno == to || x.other != nil && x.other.base.logIno == to) {
					continue
				}
				for s := range o.users {
					if s.placed() < x.placed() {
						x.after(s)
					}
				}
			}
		} else {
			g.dirs[to] = u
		}
	}
}

// joinEdits puts the changes of a name in two folders, which have become one, into the
// order in which they were made. The last one says which file has the name now. After a
// restart it is the same, as then there is one folder from the beginning.
func joinEdits(a, b []nameEdit) []nameEdit {
	if len(a) == 0 || len(b) == 0 {
		return append(a, b...)
	}
	all := slices.Concat(a, b)
	slices.SortStableFunc(all, func(x, y nameEdit) int { return cmp.Compare(x.seq, y.seq) })
	var last *step
	for _, e := range all {
		if e.left { // see step.was
			continue
		}
		if last != nil {
			e.step.after(last)
		}
		last = e.step
	}
	return all
}

// orderSteps puts every step behind those it comes after, and leaves the rest as it is.
func (g *Ingest) orderSteps() {
	all, done := make([]*step, 0, len(g.steps)), make(map[*step]bool, len(g.steps))
	var add func(*step)
	add = func(s *step) {
		if done[s] || s.state == stepSettled {
			return
		}
		done[s] = true
		for _, d := range s.deps {
			add(d)
		}
		all = append(all, s)
	}
	for _, s := range g.steps {
		add(s)
	}
	g.steps = all
}

// link makes from lead to to, and all that led to from. If from has got a number back
// that led to it before, that does not lead away any more.
func link(m map[uint64]movedIno, from, to uint64) {
	if old, ok := m[to]; ok && follow(m, to) == from {
		delete(m, to)
		for ino := old.to; ino != from; {
			x := m[ino]
			m[ino] = movedIno{ino, to, x.before}
			ino = x.to
		}
	}
	m[from] = movedIno{from: from, to: to}
}

func follow(m map[uint64]movedIno, ino uint64) uint64 {
	for {
		x, ok := m[ino]
		if !ok {
			return ino
		}
		ino = x.to
	}
}

// logIno returns the number the log has for an inode of the caller.
func (g *Ingest) logIno(ino uint64) uint64 { return follow(g.moved, ino) }

// numberIn returns the number the log has for the one in record seq.
func (g *Ingest) numberIn(ino, seq uint64) uint64 {
	for {
		x, ok := g.inside[ino]
		if !ok || x.before != 0 && seq >= x.before {
			return ino
		}
		ino = x.to
	}
}

// isNewer reports whether what had the number id got the one it has now after record
// seq, so that no transaction up to there can have it.
func (g *Ingest) isNewer(id, seq uint64) bool {
	var last movedIno
	for x, ok := g.inside[id]; ok; x, ok = g.inside[x.to] {
		last = x
	}
	return last.before > seq
}

// isStored reports whether a done record has all that leads on from ino.
func (g *Ingest) isStored(ino uint64) bool {
	for {
		x, ok := g.inside[ino]
		if !ok || x.before == 0 {
			return !ok
		}
		ino = x.to
	}
}

// callerIno is the opposite: the number the caller knows.
func (g *Ingest) callerIno(ino uint64) uint64 {
	ino = g.logIno(ino)
	if known, ok := g.callers[ino]; ok {
		return known
	}
	return ino
}

// tellNumbers tells the caller which numbers have changed. An old one that belongs
// to somebody else leads there from then on.
func (g *Ingest) tellNumbers() {
	g.telling.Lock()
	defer g.telling.Unlock()
	g.mu.Lock()
	news := map[uint64]uint64{}
	for old := range g.untold {
		if g.isStored(old) {
			news[old] = g.logIno(old)
		}
	}
	g.mu.Unlock()
	if len(news) == 0 {
		return
	}
	for old, now := range news {
		if old != now {
			g.cfg.OnNumber(old, now)
		}
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	for old, told := range news {
		delete(g.untold, old)
		now := g.logIno(old)
		if g.callers[now] == old {
			delete(g.callers, now)
		}
		if now != told { // meanwhile it has changed once more
			g.untold[told], g.callers[now] = true, told
		}
	}
	g.fixParents()
	for old := range news {
		if g.taken[old] {
			delete(g.moved, old)
			delete(g.taken, old)
		}
	}
	g.numbers.Add(1)
}

// fixParents gives all steps the numbers in the log for their parents, so that they do
// not need g.moved.
func (g *Ingest) fixParents() {
	nodes := map[*node]struct{}{}
	for _, s := range g.steps {
		if s.state != stepSettled {
			s.parent, s.from.Parent = g.logIno(s.parent), g.logIno(s.from.Parent)
			nodes[s.node] = struct{}{}
		}
	}
	for _, n := range g.nodes {
		nodes[n] = struct{}{}
	}
	for n := range nodes {
		n.base.parent, n.view.parent = g.logIno(n.base.parent), g.logIno(n.view.parent)
	}
	for _, places := range g.left {
		for i := range places {
			places[i].Parent = g.logIno(places[i].Parent)
		}
	}
}

// recIno is the number of a folder for a record. As long as no done record has a new
// one, a restart would not know it, or put the changes under the old and those under
// the new one in the wrong order.
func (g *Ingest) recIno(dir uint64) uint64 {
	dir = g.logIno(dir)
	for again := true; again; {
		again = false
		for from, x := range g.inside { // hardly ever has anything
			if x.to == dir && x.before == 0 {
				dir, again = from, true
				break
			}
		}
	}
	return dir
}

// setIntro notes that the record seq, of type 2, holds the base of n now. A staged
// one is older, and may be without the content. n stays in g.rebased if it is there:
// there can be changes from before seq that are not in this base, and only a record
// of type 11 says so.
func (g *Ingest) setIntro(n *node, seq uint64) {
	for _, old := range []uint64{n.intro, n.staged} {
		if old != 0 {
			g.finish(old)
		}
	}
	n.intro, n.staged, n.full = seq, 0, n.base.hasContent
}

// changedBase notes that no record has the base of n as it is now.
func (g *Ingest) changedBase(n *node) {
	if n.staged != 0 {
		g.finish(n.staged)
		n.staged = 0
	}
	g.rebased[n] = struct{}{}
}

// finishBase notes that no pending change needs the base of n.
func (g *Ingest) finishBase(n *node) {
	for _, seq := range []uint64{n.intro, n.staged} {
		if seq != 0 {
			g.finish(seq)
		}
	}
	n.intro, n.staged, n.full = 0, 0, false
	delete(g.rebased, n)
}

// finish notes that records are not needed after the next done record.
func (g *Ingest) finish(seqs ...uint64) { g.finished = append(g.finished, seqs...) }

// Merged reads of pending and committed state. g.mu is held.

// dirInLog returns the directory that the State knows for dir.
func (g *Ingest) dirInLog(v metalog.View, dir uint64) (*metalog.Inode, error) {
	return g.follow(v, g.logIno(dir))
}

func (g *Ingest) follow(v metalog.View, dir uint64) (*metalog.Inode, error) {
	for range 1000 {
		n, err := v.Inode(dir)
		if n != nil || err != nil && !errors.Is(err, metalog.ErrNotLoaded) {
			return n, err
		}
		to, aliasErr := v.Alias(dir)
		if aliasErr != nil {
			return nil, aliasErr
		}
		if to == 0 {
			return nil, err
		}
		dir = to
	}
	return nil, errors.New("ingest: aliases without end")
}

// pendingDir reports whether dir is not in the log yet.
func (g *Ingest) pendingDir(dir uint64) bool {
	u := g.dirs[g.logIno(dir)]
	return u != nil && u.maker != nil
}

// named returns the node that a name has after these edits, nil if none.
//
// After a restart there may be two nodes of a new file that had landed: if it was
// changed through a new handle before that was stored, it has two ids in the WAL.
// The edit has the older one, and the newer one counts, see replayer.open.
func (g *Ingest) named(edits []nameEdit) *node {
	n := edits[len(edits)-1].node
	if n == nil {
		return nil
	}
	if x := g.nodes[n.base.logIno]; x != nil {
		n = x
	}
	if n.gone {
		return nil
	}
	return n
}

// child returns the node of an entry, nil if there is none.
//
// An entry in the State can have the number of something new from here. Then somebody
// else has taken that number, and here it still means ours, until the caller was told of
// another one. So their entry is not there yet, as if the State had not heard of it. Or
// else the user would open theirs, and write to ours. (If it is ours after all, as it has
// just landed, it is among the pending changes until the outcome is known.)
func (g *Ingest) child(v metalog.View, dir uint64, name string) (*node, error) {
	if edits := g.names[g.logIno(dir)][name]; len(edits) > 0 {
		return g.named(edits), nil
	}
	ino, err := g.childInLog(v, dir, name)
	if err != nil || ino == 0 {
		return nil, err
	}
	if n := g.nodes[ino]; n != nil && n.created() || g.logIno(ino) != ino {
		return nil, nil
	}
	return g.load(v, ino)
}

func (g *Ingest) childInLog(v metalog.View, dir uint64, name string) (uint64, error) {
	if g.pendingDir(dir) {
		return 0, nil
	}
	d, err := g.dirInLog(v, dir)
	if err != nil || d == nil {
		return 0, err
	}
	return v.Child(d.Ino, name)
}

// empty reports whether a directory has no entries.
func (g *Ingest) empty(v metalog.View, dir uint64) (bool, error) {
	count := int64(0)
	if !g.pendingDir(dir) {
		d, err := g.dirInLog(v, dir)
		if err != nil {
			return false, err
		}
		if d != nil {
			if count, err = v.ChildCount(d.Ino); err != nil {
				return false, err
			}
		}
	}
	for name, edits := range g.names[g.logIno(dir)] {
		old, err := g.childInLog(v, dir, name)
		if err != nil {
			return false, err
		}
		if old != 0 {
			count--
		}
		if g.named(edits) != nil {
			count++
		}
	}
	return count == 0, nil
}

// load returns the node of an inode by its number in the log, without content. It is nil if there is no
// such inode. The node is not remembered.
func (g *Ingest) load(v metalog.View, ino uint64) (*node, error) {
	if n := g.nodes[ino]; n != nil {
		if n.gone {
			return nil, nil
		}
		return n, nil
	}
	i, err := g.follow(v, ino) // a file has no alias
	if err != nil || i == nil {
		return nil, err
	}
	n := &node{base: infoOf(i)}
	if p, err := g.dirName(v, i.Parent); err == nil {
		n.base.parentName = p
	}
	n.refresh()
	n.landing = g.copyLanding(i)
	return n, nil
}

// copyLanding returns an error for who wants to change i, if that is the conflict copy
// that a change from here has become, and the outcome is not taken over yet. The file
// that was changed is known under its old number until then, and gets that of i. If i was
// changed meanwhile, there would be two for one number, and a program that has the file
// open could go on in the wrong one.
//
// In a commit of an earlier process that only matters if the file is open again, or still,
// see Config.InUse. Without that, nobody has to wait for the network after a restart.
func (g *Ingest) copyLanding(i *metalog.Inode) *LandingError {
	if i.Origin == 0 {
		return nil
	}
	for _, t := range g.open {
		for _, op := range t.ops {
			w, ok := op.(*metalog.Write)
			if !ok || w.Ino != i.Origin || w.Ver != i.Ver || w.Ino == i.Ino {
				continue
			}
			if n := g.nodes[w.Ino]; t.id.Stream != g.stream && (n == nil || n.handles == 0) && !(g.cfg.InUse != nil && g.cfg.InUse(w.Ino)) {
				return nil
			}
			if g.landing == nil {
				g.landing = make(chan struct{})
			}
			return &LandingError{g, g.landing}
		}
	}
	return nil
}

func infoOf(i *metalog.Inode) info {
	return info{
		id: metalog.NewIno(), typ: i.Type, parent: i.Parent, name: i.Name, mode: i.Mode, mtime: i.Mtime,
		size: i.Content.Size, logIno: i.Ino, ver: i.Ver, inLog: true,
	}
}

// dirName returns what a directory is called, "" if it is gone or the top one.
func (g *Ingest) dirName(v metalog.View, dir uint64) (string, error) {
	if n := g.nodes[g.logIno(dir)]; n != nil {
		return n.view.name, nil
	}
	d, err := g.dirInLog(v, dir)
	if err != nil || d == nil {
		return "", err
	}
	return d.Name, nil
}
