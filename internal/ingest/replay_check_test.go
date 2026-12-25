package ingest

import (
	"fmt"
	"maps"
	"os"
	"slices"
	"strings"
	"sync/atomic"

	"github.com/tejaswankalluri/open-spacefs/internal/metalog"
)

// checkReplay replays a copy of the write log and compares what comes out with the
// running process: which changes are pending, into which steps they are folded, in which
// transaction they are, under which names and numbers, on which bases, and what has to
// wait for what. Later commits are read by that rule after a crash, so if both differ, a
// sound commit does not fit any more, or something removed comes back.
//
// It runs with g.mu held: before each commit is sent, as from then on others have it,
// and after some of the steps of all tests.
//
// These differences are in order:
//
//   - While outcomes are taken over, and until the done record has them, the WAL is
//     behind (settled).
//   - What was sent, or was being sent, while the user went on, and came back without
//     an outcome that ends it, is folded less here than after a restart: a running
//     commit must not change, and later nobody looks again. The same goes for what is
//     parked. When a later commit has them, replay reads there how they were sent, and
//     they are compared again.
//     So nodes with such a step, and those they are tied to, are only compared by their
//     records (loose).
//   - A late rename that spares a file is not repeated by the next process: it is
//     refused, as the user has seen the file without it (loose, too).
//   - A write that is being built is frozen, so what follows is a step of its own. After
//     a restart both are one, unless a commit has the first (merge).
//   - What was done to a new file or folder is held back by its removal only if the
//     creation is on its way already. After a restart that seems so for what was removed
//     before, too. Then it is not sent, though it could be (held).
//   - The removal of a new folder that was not sent drops it, unless something pending has
//     to do with it, such as the move of another folder out of it. If that is dropped
//     later, a restart finds nothing that stands in the way, and drops the folder, while
//     the running process creates and removes it in the log. What is there in the end is
//     the same (brief).
//   - A change can wait for more here than after a restart: what was before something
//     that has ended by now, or that was dropped. So a rename of a new file is a step of
//     its own more often here than there, see renameUnsent, and a commit with a part of
//     what would be one step is understood. The other way round it is not, so whatever
//     is waited for after a restart has to be waited for here (after).
//   - The content of a base can have been looked up after its record was written. That
//     has none then, see node.full (content).
//   - The number of something unsent can be in the State already, as others have taken
//     it. Open sees that, while the running process hears of it with its commit (taken).
//   - Others have removed a folder, and the record with which it was made here cannot be
//     read. As long as the State had it, that record did not matter. Now Open cannot
//     tell that it ever landed, so what was put into it since is set aside with it, and
//     its commits do not count. That is the safe way: it is uploaded, at worst twice,
//     when the record can be read. A commit that is sound counts as unreadable then, so
//     files that have nothing to do with the folder can land twice too (gone folder).
//   - A file is gone in the log, and older content of it has to be sent again, as nobody
//     knows whether it was there before. That brings the file back. Until then it does
//     not show here, but after a restart it does (dead).
//   - Late content is hidden by a newer change of the file. Once that is settled, the
//     next process does not know of it. If it was a write, the log has a newer version,
//     so the late one goes beside the file all the same. If not, it goes into the file,
//     and nothing is lost by that (hidden).
//   - A renamed new file keeps its old name free until it is sent, but only for the
//     process in which that happened, see renameUnsent (left).
//   - What an earlier process has given another name because of a newer file is looked
//     at again, and by then the newer one can be gone. So can the State. A commit has
//     the name in it, so nothing depends on this (beside).
func checkReplay(g *Ingest) {
	checkOrder(g)
	mem := memOf(g.cfg.WAL)
	if mem == nil || !settled(g, mem) {
		replaySkipped.Add(1)
		return
	}
	mem.mu.Lock()
	if most := 200; !*modelCheck && len(mem.recs) > most || len(mem.recs) > 10*most {
		mem.mu.Unlock()
		return
	}
	w := newMemWAL()
	w.id, w.last, w.synced = mem.id, mem.last, mem.last
	w.maxBytes, w.maxRecords, w.maxPayload = mem.maxBytes, mem.maxRecords, mem.maxPayload
	w.recs = maps.Clone(mem.recs)
	mem.mu.Unlock()
	cfg := g.cfg
	cfg.WAL, cfg.Log, cfg.Logger = w, numbersOnly{}, quiet()
	cfg.OnEvent, cfg.OnNumber, cfg.OnLanded = func(Event) {}, func(uint64, uint64) {}, func(Landing) {}
	x := newIngest(cfg)
	defer x.cancel()
	fail := func(format string, args ...any) {
		text := fmt.Sprintf("checkReplay: "+format+"\nsent %d late %v; after a restart sent %d late %v aside %d %v, last error %v; finished %v, live %v, inside %v", append(args, g.sent, slices.Sorted(maps.Keys(g.late)), x.sent, slices.Sorted(maps.Keys(x.late)), x.aside, x.asideErr, x.lastErr, g.finished, g.live, g.inside)...)
		mem.describe(func(s string) { text += "\n" + s })
		fmt.Fprintln(os.Stderr, text) // see checkBases
		panic(text)
	}
	if err := x.replay(); err != nil {
		if g.ctx.Err() != nil {
			return
		}
		fail("%v", err)
	}
	if x.aside > g.aside && inGoneFolder(g) {
		replaySkipped.Add(1)
		return
	}
	have, want := pendingOf(x), pendingOf(g)
	loose := map[uint64]bool{}
	_ = g.cfg.State.View(g.ctx, func(v metalog.View) error {
		for _, s := range g.steps {
			if s.kind != stepCreate || s.state == stepSettled || s.state == stepGrouped {
				continue
			}
			if n, _ := v.Inode(s.node.base.logIno); n != nil {
				loose[s.node.base.id] = true
			}
		}
		return nil
	})
	for changed := true; changed; {
		changed = false
		for _, p := range []*pendingState{have, want} {
			for id, n := range p.nodes {
				if (n.loose || slices.ContainsFunc(n.tied, func(id uint64) bool { return loose[id] })) && !loose[id] {
					loose[id], changed = true, true
				}
			}
		}
	}
	replayChecked.Add(1)
	replayNodes.Add(int64(len(want.nodes)))
	replayLoose.Add(int64(len(loose)))
	for _, id := range slices.Sorted(maps.Keys(maps.Collect(func(yield func(uint64, bool) bool) {
		for _, p := range []*pendingState{have, want} {
			for id := range p.nodes {
				if !yield(id, true) {
					return
				}
			}
		}
	}))) {
		a, b := have.nodes[id], want.nodes[id]
		if loose[id] || a == nil && b.brief {
			continue
		}
		if a == nil || b == nil || a.text != b.text || a.hidden && !b.hidden || !a.waits(b) || a.content != b.content && a.content != "" && b.content != "" {
			ties := ""
			for _, p := range []*pendingState{want, have} {
				for _, x := range []*pendingNode{a, b} {
					if x != nil {
						for _, id := range x.tied {
							ties += fmt.Sprintf("\ntied to %d %v", id, p.nodes[id])
						}
					}
				}
			}
			for i, p := range []*pendingState{want, have} {
				for other, x := range p.nodes {
					if y := []*pendingNode{b, a}[i]; y != nil && other != id && x.ino == y.ino {
						ties += fmt.Sprintf("\nsame file: %d %v", other, x)
					}
				}
			}
			fail("inode %d is %v\nafter a restart\n%v%s", id, b, a, ties)
		}
	}
	if have.sent != want.sent || have.txns != want.txns {
		fail("sent %d, %s\nafter a restart %d, %s", want.sent, want.txns, have.sent, have.txns)
	}
}

var replayChecked, replaySkipped, replayNodes, replayLoose atomic.Int64

// numbersOnly is a Log for a replay that sends nothing.
type numbersOnly struct{ Log }

func (numbersOnly) NewIno() uint64 { return metalog.NewIno() }

// settled reports whether the WAL has all that happened.
func settled(g *Ingest, mem *memWAL) bool {
	if g.unsaved || len(g.rebased) > 0 || g.replaying || g.closed {
		return false
	}
	open := map[uint64]bool{}
	for _, t := range g.open {
		if t.seq == 0 || t.done {
			return false
		}
		open[t.seq] = true
	}
	mem.mu.Lock()
	defer mem.mu.Unlock()
	for seq, r := range mem.recs {
		if r.Type == recIntent && seq > g.sent && !open[seq] && slices.Contains(g.live, seq) {
			return false
		}
	}
	return true
}

type pendingState struct {
	nodes map[uint64]*pendingNode
	sent  uint64
	txns  string
}

type pendingNode struct {
	text    string
	content string // of the base, if it is known
	loose   bool
	hidden  bool
	brief   bool // created and removed again, and nothing of it was sent
	tied    []uint64
	after   [][]uint64 // for each step
	ino     uint64
}

// waits reports whether all that n waits for after a restart holds up m as well.
func (n *pendingNode) waits(m *pendingNode) bool {
	return slices.EqualFunc(n.after, m.after, func(a, b []uint64) bool {
		return !slices.ContainsFunc(a, func(seq uint64) bool { return !slices.Contains(b, seq) })
	})
}

func (n *pendingNode) String() string {
	if n == nil {
		return "not pending"
	}
	return fmt.Sprintf("%s%safter %v, hidden %v", n.content, n.text, n.after, n.hidden)
}

// checkOrder panics if a change can never be sent, because it waits for itself.
func checkOrder(g *Ingest) {
	const open, done = 1, 2
	at := map[*step]int{}
	way := ""
	var walk func(*step)
	walk = func(s *step) {
		defer func(old string) { way = old }(way)
		way += fmt.Sprintf("; %v %v of %q in %d, state %v", s.kind, s.seqs, s.node.view.name, s.node.view.parent, s.state)
		if at[s] == open {
			panic("a change waits for itself" + way)
		}
		if at[s] == done || s.state == stepSettled {
			return
		}
		at[s] = open
		for _, d := range s.deps {
			walk(d)
		}
		if s.held != nil {
			way += " (held)"
			walk(s.held)
		}
		at[s] = done
	}
	for _, s := range g.steps {
		walk(s)
	}
}

func pendingOf(g *Ingest) *pendingState {
	p := &pendingState{nodes: map[uint64]*pendingNode{}, sent: g.sent}
	in := map[*step]uint64{}
	for _, t := range g.open {
		p.txns += fmt.Sprintf("%d %v; ", t.seq, t.id)
		for _, s := range t.steps {
			in[s] = t.seq
		}
	}
	// first names a step by its first record, and that of the one it is merged into.
	first := map[*step]uint64{}
	name := func(s *step) uint64 {
		if seq, ok := first[s]; ok {
			return seq
		}
		return s.seqs[0]
	}
	var nodes []*node
	seen := map[*node]bool{}
	files := map[uint64]int{} // how many nodes there are of an inode
	for _, s := range g.steps {
		if s.state == stepSettled || seen[s.node] {
			continue
		}
		seen[s.node] = true
		nodes = append(nodes, s.node)
		files[s.node.base.logIno]++
		for i, x := range s.node.steps {
			if i > 0 && merges(s.node.steps[i-1], x, in) {
				first[x] = name(s.node.steps[i-1])
			}
		}
	}
	for _, n := range nodes {
		out := &pendingNode{ino: n.base.logIno}
		var b strings.Builder
		at := func(i *info) string {
			return fmt.Sprintf("%v %d %q in %d mode %o time %d size %d", i.typ, i.logIno, i.name, g.logIno(i.parent), i.mode, i.mtime, i.size)
		}
		base := n.base
		if base.hasContent {
			out.content = fmt.Sprintf("size %d version %d %v; ", base.size, base.ver, base.inLog)
		}
		view := n.view
		if base.size = 0; n.firstWrite() == nil {
			view.size = 0 // is that of the base
		}
		if strings.Contains(view.name, "(conflict set aside ") {
			out.loose = true
		}
		fmt.Fprintf(&b, "%s, gone %v; shows %s\n", at(&base), n.gone && !(n.dead && n.firstWrite() != nil), at(&view))
		out.hidden = n.hidden && files[n.base.logIno] > 1
		out.brief = n.base.typ == metalog.TypeDir && n.created() && n.last().kind == stepRemove &&
			!slices.ContainsFunc(n.steps, func(s *step) bool { return s.state != stepPending || s.tries > 0 || s.node != n || s.other != nil })
		for i, s := range n.steps {
			if s.tries > 0 || s.spares || s.state == stepParked || s.state == stepGrouped && in[s] == 0 {
				out.loose = true
			}
			if s.other != nil {
				out.tied = append(out.tied, s.other.base.id)
			}
			if s.node != n {
				out.tied = append(out.tied, s.node.base.id)
				fmt.Fprintf(&b, "  replaced by %d\n", name(s))
				continue
			}
			if i+1 < len(n.steps) && merges(s, n.steps[i+1], in) {
				continue
			}
			var seqs []uint64
			for j := i; j >= 0 && name(n.steps[j]) == name(s); j-- {
				seqs = append(seqs, n.steps[j].seqs...)
			}
			slices.Sort(seqs)
			fmt.Fprintf(&b, "  %v %v in transaction %d", s.kind, seqs, in[s])
			switch s.kind {
			case stepCreate:
				fmt.Fprintf(&b, " as %d/%q %q", g.logIno(s.parent), s.name, s.target)
			case stepRename:
				fmt.Fprintf(&b, " from %d/%q to %d/%q", g.logIno(s.from.Parent), s.from.Name, g.logIno(s.parent), s.name)
			case stepRemove:
				fmt.Fprintf(&b, " from %d/%q", g.logIno(s.from.Parent), s.from.Name)
			case stepWrite:
				fmt.Fprintf(&b, " size %d time %d", s.w.size, s.w.mtime)
			}
			if s.held != nil {
				if s.kind == stepCreate || !sending(n) {
					fmt.Fprintf(&b, " held by %d", name(s.held))
				}
				out.tied = append(out.tied, s.held.node.base.id)
			}
			var after []uint64
			for d := range allDeps(s) {
				if d.node != s.node {
					after = append(after, name(d))
					out.tied = append(out.tied, d.node.base.id)
				}
			}
			slices.Sort(after)
			b.WriteByte('\n')
			out.after = append(out.after, slices.Compact(after))
		}
		out.text = b.String()
		if old := p.nodes[n.base.id]; old != nil { // a late one and the newer
			old.text, old.content, old.loose, old.tied = old.text+out.text, old.content+out.content, old.loose || out.loose, append(old.tied, out.tied...)
			old.after = append(old.after, out.after...)
			continue
		}
		p.nodes[n.base.id] = out
	}
	return p
}

// inGoneFolder reports whether something pending is in a folder that is neither in the
// State nor about to be created.
func inGoneFolder(g *Ingest) (gone bool) {
	makes := map[uint64]bool{metalog.RootIno: true}
	for _, s := range g.steps {
		if s.kind == stepCreate && s.state != stepSettled {
			makes[s.node.base.logIno] = true
		}
	}
	_ = g.cfg.State.View(g.ctx, func(v metalog.View) error {
		for _, s := range g.steps {
			for _, p := range s.places() {
				if dir := g.logIno(p.Parent); s.state != stepSettled && !makes[dir] {
					if n, _ := v.Inode(dir); n == nil {
						gone = true
					}
				}
			}
		}
		return nil
	})
	return gone
}

// sending reports whether the creation of n is on its way.
func sending(n *node) bool { return n.created() && n.steps[0].state == stepGrouped }

// merges reports whether b would be a part of a after a restart.
func merges(a, b *step, in map[*step]uint64) bool {
	return a.node == b.node && a.kind == b.kind && (a.kind == stepWrite || a.kind == stepAttr) && in[a] == 0 && in[b] == 0
}

func allDeps(s *step) map[*step]bool {
	all := map[*step]bool{}
	todo := []*step{s}
	for len(todo) > 0 {
		x := todo[len(todo)-1]
		todo = todo[:len(todo)-1]
		for _, d := range x.deps {
			if d.state != stepSettled && !all[d] {
				all[d] = true
				todo = append(todo, d)
			}
		}
	}
	return all
}
