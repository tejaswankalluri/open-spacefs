package ingest

import (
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
	// deps are the changes that have to be in the log before this one.
	deps []*step
	// dropped: it was never sent. What was to come after it now has to come after
	// its deps, see before.
	dropped bool
	// intent is the seq of the transaction that covered the step when the process
	// ended, 0 if there was none.
	intent uint64

	// Create, rename: the place it asks for. Write: where the file was.
	parent           uint64
	name, parentName string
	from             metalog.Place // rename, remove: the place it leaves

	since  time.Time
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
}

// nameEdit says what a pending change put under a name; nil removes the entry.
type nameEdit struct {
	step *step
	node *node
}

// dirUse has the pending changes that need a directory to exist.
type dirUse struct {
	maker *step
	users map[*step]struct{}
}

// node is an inode with pending changes or open files.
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
	// rebased is set if base is newer than that record.
	rebased bool
	// solo keeps transactions of this file to one operation, after one with several
	// was refused.
	solo bool
	// spent is set once base.logIno was used to create n, see createIno.
	spent bool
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
	s.since = time.Now()
	if s.intent = g.replayIntent; s.intent != 0 {
		s.state = stepGrouped
	}
	s.after(n.last())
	n.steps = append(n.steps, s)
	if s.other != nil {
		s.after(s.other.last())
		s.other.steps = append(s.other.steps, s)
		s.other.show(s)
	}
	n.show(s)
	g.remember(n)
	g.steps = append(g.steps, s)
	g.pending++
}

// before reports whether ok holds for all changes without an outcome that have to
// be in the log before s.
func (s *step) before(ok func(*step) bool) bool {
	return !slices.ContainsFunc(s.deps, func(d *step) bool {
		if d.state == stepSettled {
			return d.dropped && !d.before(ok)
		}
		return !ok(d)
	})
}

func (s *step) after(d *step) {
	if d != nil && d != s && d.state != stepSettled && !slices.Contains(s.deps, d) {
		s.deps = append(s.deps, d)
	}
}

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
	if len(edits) > 0 {
		s.after(edits[len(edits)-1].step)
	}
	names[name] = append(edits, nameEdit{s, n})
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
				s.deps = append(s.deps, o)
			}
		}
	}
}

func (g *Ingest) applyCreate(r *createRec, seq uint64) *node {
	n := &node{}
	n.base = info{
		id: r.id, typ: r.typ, parent: r.parent, name: r.name, parentName: r.parentName,
		mode: r.mode, mtime: r.mtime, logIno: g.logIno(r.id), hasContent: r.typ == metalog.TypeFile,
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
	if s := n.last(); s != nil && s.kind == stepAttr && g.joins(s) {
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
	s := &step{kind: stepRename, node: n, other: old, seqs: []uint64{seq}, parent: r.parent, name: r.name, parentName: r.parentName}
	s.from = r.from
	if old != nil && n.created() {
		// The new file takes the place of old whatever others do, so what was not
		// uploaded of old is not needed. If n were in the log already, someone could
		// delete it, and then old stays.
		if g.dropAll(old) {
			s.other = nil
		} else {
			g.dropTail(old)
		}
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

func (g *Ingest) applyRemove(n *node, from metalog.Place, seq uint64) {
	if g.dropAll(n) {
		g.finish(seq) // nobody else ever saw it
		return
	}
	g.dropTail(n)
	s := &step{kind: stepRemove, node: n, seqs: []uint64{seq}, from: from}
	g.useDir(s, from.Parent)
	g.editName(s, from.Parent, from.Name, nil)
	if n.base.typ == metalog.TypeDir {
		g.emptied(s, n)
	}
	g.addStep(s)
}

// dropAll forgets an inode of which nothing was sent yet.
func (g *Ingest) dropAll(n *node) bool {
	if !n.created() {
		return false
	}
	for _, s := range n.steps {
		if s.state != stepPending || s.other != nil {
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
	for len(n.steps) > 0 {
		g.drop(n.last())
	}
	n.gone, n.dead = true, true
	g.forget(n)
	return true
}

// dropTail drops the changes at the end of the chain that are pointless because
// n is about to go.
func (g *Ingest) dropTail(n *node) {
	for s := n.last(); s != nil && s.state == stepPending && (s.kind == stepWrite || s.kind == stepAttr); s = n.last() {
		g.drop(s)
	}
}

// drop ends a step that was not sent.
func (g *Ingest) drop(s *step) {
	s.dropped = true
	g.finish(s.seqs...)
	g.settled(s)
}

// settled takes s out of everything that refers to it.
func (g *Ingest) settled(s *step) {
	if s.state == stepParked {
		g.parked--
	}
	s.state = stepSettled
	if !s.dropped {
		s.deps = nil
	}
	g.pending--
	if s.w != nil && s.w.prep != nil {
		g.releasePrep(s.w.prep)
		s.w.prep = nil
	}
	for _, n := range []*node{s.node, s.other} {
		if n == nil {
			continue
		}
		if i := slices.Index(n.steps, s); i >= 0 {
			n.steps = slices.Delete(n.steps, i, i+1)
		}
	}
	unname := func(dir uint64, name string) {
		dir = g.logIno(dir)
		names := g.names[dir]
		if edits := slices.DeleteFunc(names[name], func(e nameEdit) bool { return e.step == s }); len(edits) > 0 {
			names[name] = edits
		} else if delete(names, name); len(names) == 0 {
			delete(g.names, dir)
		}
	}
	unuse := func(dir uint64) {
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
	for _, p := range s.places() {
		unname(p.Parent, p.Name)
		unuse(p.Parent)
	}
	if s.kind == stepCreate {
		unuse(s.node.base.logIno)
	}
	if g.lastDirMove == s {
		g.lastDirMove = nil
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
	g.setIntro(n, 0)
	n.rebased = false
	delete(g.rebased, n)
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
// same inode for the caller, who goes on using the old number: it had to be
// created again, or it is a folder that was merged with another. Otherwise it is a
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
	g.moved[from], g.callers[to] = to, from
	if names := g.names[from]; names != nil {
		delete(g.names, from)
		if g.names[to] == nil {
			g.names[to] = names
		} else {
			for name, edits := range names {
				g.names[to][name] = append(g.names[to][name], edits...)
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
		} else {
			g.dirs[to] = u
		}
	}
}

// logIno returns the number the log has for an inode of the caller.
func (g *Ingest) logIno(ino uint64) uint64 {
	for {
		to, ok := g.moved[ino]
		if !ok {
			return ino
		}
		ino = to
	}
}

// callerIno is the opposite: the number the caller got first.
func (g *Ingest) callerIno(ino uint64) uint64 {
	for {
		from, ok := g.callers[ino]
		if !ok {
			return ino
		}
		ino = from
	}
}

// setIntro notes that the record seq holds the base of n now.
func (g *Ingest) setIntro(n *node, seq uint64) {
	if n.intro == seq {
		return
	}
	if old := n.intro; old != 0 {
		if g.intros[old]--; g.intros[old] == 0 {
			delete(g.intros, old)
			if old != g.lastDone {
				g.finish(old)
			}
		}
	}
	n.full = n.base.hasContent
	if n.intro = seq; seq != 0 {
		g.intros[seq]++
	}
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

// child returns the node of an entry, nil if there is none.
func (g *Ingest) child(v metalog.View, dir uint64, name string) (*node, error) {
	if edits := g.names[g.logIno(dir)][name]; len(edits) > 0 {
		n := edits[len(edits)-1].node
		if n != nil && n.gone {
			n = nil
		}
		return n, nil
	}
	ino, err := g.childInLog(v, dir, name)
	if err != nil || ino == 0 {
		return nil, err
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
		if n := edits[len(edits)-1].node; n != nil && !n.gone {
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
	return n, nil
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
