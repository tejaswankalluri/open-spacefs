package ingest

import (
	"bytes"
	"fmt"
	"maps"
	"os"
	"reflect"
	"slices"
	"strings"
	"sync/atomic"

	"github.com/tejaswankalluri/open-spacefs/internal/metalog"
	"github.com/tejaswankalluri/open-spacefs/internal/wal"
)

func init() {
	afterStep = func(g *Ingest) {
		checkBases(g)
		if *modelCheck || len(g.steps) < 50 && stepsMade.Add(1)%32 == 0 {
			checkReplay(g)
		}
	}
}

var stepsMade atomic.Uint64

// checkBases panics if the records of a base break the rule at node. It runs with
// g.mu held after every step of every test.
func checkBases(g *Ingest) {
	mem := memOf(g.cfg.WAL)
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
			// First, as the panic can hang: whoever cleans up waits for g.mu.
			text := fmt.Sprintf("the base of %q, inode %d in the write log: %v; barrier or late %v, finished %v%s", n.view.name, n.base.id, err, g.late, g.finished, records)
			fmt.Fprintln(os.Stderr, "checkBases:", text)
			panic(text)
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
	if last, ok := baseAfterRestart(mem, n.base.id); ok && last != n.intro {
		return fmt.Errorf("a restart would find record %d, not %d", last, n.intro)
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

// baseAfterRestart returns the record that the next process would take as the base of
// inode id, by the rules of replayer.outcomes and not by what g has noted. ok is false
// if that cannot be said, or is its creation.
func baseAfterRestart(mem *memWAL, id uint64) (last uint64, ok bool) {
	type done struct {
		seq uint64
		doneRec
	}
	var dones []done
	alive := func(seq uint64) bool {
		return !slices.ContainsFunc(dones, func(d done) bool { return seq < d.seq && !d.isLive(seq) })
	}
	seqs := slices.Sorted(maps.Keys(mem.recs))
	for _, seq := range slices.Backward(seqs) {
		if rec := mem.recs[seq]; rec.Type == recDone && alive(seq) {
			d, err := decodeDone(rec.data)
			if err != nil {
				return 0, false
			}
			dones = append(dones, done{seq, d})
		}
	}
	for _, seq := range seqs {
		rec := mem.recs[seq]
		if x, _ := parseIDs(rec.Header); x != id || !alive(seq) {
			continue
		}
		switch {
		case rec.Type == recCreate:
			return 0, false
		case rec.Type == recBase, rec.Type == recNext && len(dones) > 0 && seq < dones[0].seq:
			last = seq
		}
	}
	return last, true
}

// memOf returns the memWAL inside of w, or nil if it is a real one or its process has
// been killed.
func memOf(w WAL) *memWAL {
	mem, _ := memOrDead(w)
	return mem
}

// memOrDead is memOf, and says which of the two it is if that is nil.
func memOrDead(w WAL) (mem *memWAL, dead bool) {
	for {
		switch x := w.(type) {
		case *memWAL:
			return x, false
		case *wal.Log:
			return nil, false
		case gatedWAL:
			if w = x.WAL; x.g.isDead() {
				return nil, true
			}
			continue
		}
		f := reflect.Indirect(reflect.ValueOf(w))
		if f.Kind() == reflect.Struct {
			f = f.FieldByName("WAL")
		}
		inner, ok := f.Interface().(WAL)
		if !ok {
			panic(fmt.Sprintf("checkBases does not know the write log in a %T", w))
		}
		w = inner
	}
}
