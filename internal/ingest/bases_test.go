package ingest

import (
	"bytes"
	"fmt"
	"slices"
	"strings"
	"sync/atomic"

	"github.com/tejaswankalluri/open-spacefs/internal/metalog"
)

func init() { afterStep = checkBases }

var stepsMade atomic.Uint64

// checkBases panics if the records of a base break the rule at node. It runs with
// g.mu held after every step of every test.
func checkBases(g *Ingest) {
	gw, _ := g.cfg.WAL.(gatedWAL)
	mem, _ := gw.WAL.(*memWAL)
	if mem == nil {
		return
	}
	if len(g.steps) > 200 && stepsMade.Add(1)%256 != 0 {
		return // it would take most of the time of the load tests
	}
	nodes := map[*node]bool{}
	for _, s := range g.steps {
		if s.state != stepSettled {
			nodes[s.node] = true
		}
	}
	mem.mu.Lock()
	defer mem.mu.Unlock()
	for n := range nodes {
		if err := checkBase(g, mem, n); err != nil {
			records := ""
			mem.describe(func(s string) {
				if strings.Contains(s, fmt.Sprint(n.base.id)) || strings.Contains(s, "type 10") || strings.Contains(s, "type 9") {
					records += "\n" + s
				}
			})
			panic(fmt.Sprintf("the base of %q, inode %d in the write log: %v; barrier or late %v, finished %v%s", n.view.name, n.base.id, err, g.late, g.finished, records))
		}
	}
}

func checkBase(g *Ingest, mem *memWAL, n *node) error {
	_, rebased := g.rebased[n]
	if n.created() {
		if seq := n.steps[0].seqs[0]; mem.recs[seq] == nil || slices.Contains(g.finished, seq) {
			return fmt.Errorf("its creation, record %d, is finished", seq)
		}
		return nil
	}
	// look compares a record with the base. If the record is without content, the
	// content and its version can have become known later.
	look := func(what string, seq uint64, full, current bool) error {
		rec := mem.recs[seq]
		if rec == nil || slices.Contains(g.finished, seq) {
			return fmt.Errorf("%s, record %d, is finished", what, seq)
		}
		if rec.Type == recCreate && rebased && n.base.typ == metalog.TypeDir {
			return nil // see replayer.op
		}
		x, err := decodeBase(rec.data)
		if err != nil {
			return fmt.Errorf("%s, record %d: %w", what, seq, err)
		}
		if x.id != n.base.id || x.hasContent != full {
			return fmt.Errorf("%s, record %d, is of %d and has content: %v, want %v", what, seq, x.id, x.hasContent, full)
		}
		if !current {
			return nil
		}
		want := n.base
		if !full {
			want.hasContent, want.ver, want.inLog, want.size = false, x.ver, x.inLog, x.size
		}
		if b, err := encodeBase(&want); err != nil || !bytes.Equal(b, rec.data) {
			return fmt.Errorf("%s, record %d, has %+v, not %+v", what, seq, x, want)
		}
		return nil
	}
	if n.intro == 0 && !rebased {
		return fmt.Errorf("there is no record")
	}
	if n.intro != 0 {
		if err := look("intro", n.intro, n.full, !rebased); err != nil {
			return err
		}
	}
	if n.staged != 0 {
		if !rebased {
			return fmt.Errorf("record %d is staged for nothing", n.staged)
		}
		if err := look("staged", n.staged, n.stagedFull, true); err != nil {
			return err
		}
	}
	for _, s := range n.steps {
		if s.kind != stepWrite {
			continue
		}
		if !n.base.hasContent || n.intro != 0 && !n.full {
			return fmt.Errorf("there is a write, and no content that it is based on")
		}
		// One that is on its way can have landed, and the base has it then.
		if s.intent == 0 && s.state == stepPending && n.intro != 0 && !rebased && mem.recs[n.intro].Type == recBase && slices.Min(s.seqs) < n.intro {
			return fmt.Errorf("record %d claims to have the write of record %d", n.intro, slices.Min(s.seqs))
		}
	}
	return nil
}
