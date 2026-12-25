package ingest

import (
	"fmt"
	"slices"

	"github.com/tejaswankalluri/open-spacefs/internal/metalog"
	"github.com/tejaswankalluri/open-spacefs/internal/wal"
)

// replay rebuilds the pending state from the WAL. Before it starts, no other
// goroutine knows g.
func (g *Ingest) replay() error {
	recs := g.cfg.WAL.Live()
	bad := func(r wal.Record, err error) error {
		return fmt.Errorf("ingest: replay record %d of type %d: %w", r.Seq, r.Type, err)
	}

	// The last done record says what is finished. That matters after a power loss,
	// which can bring back released records.
	var done doneRec
	for _, r := range slices.Backward(recs) {
		if r.Type != recDone {
			continue
		}
		b, err := g.cfg.WAL.Read(r.Location)
		if err == nil {
			done, err = decodeDone(b)
		}
		if err != nil {
			return bad(r, err)
		}
		g.lastDone = r.Seq
		break
	}
	for _, m := range done.moved {
		g.moved[m.from], g.callers[m.to] = m.to, m.from
	}
	live := recs[:0]
	for _, r := range recs {
		g.live = append(g.live, r.Seq)
		if r.Seq < g.lastDone && !done.isLive(r.Seq) {
			g.finish(r.Seq)
			continue
		}
		live = append(live, r)
	}

	// What pending changes are based on, and the transactions that may have landed.
	ids := map[uint64]*node{}
	covers := map[uint64]uint64{}
	txns := map[uint64]*txn{}
	var order []*txn
	for _, r := range live {
		if r.Type != recBase && r.Type != recDone && r.Type != recIntent && r.Type != recStream {
			continue
		}
		b, err := g.cfg.WAL.Read(r.Location)
		if err != nil {
			return bad(r, err)
		}
		switch r.Type {
		case recBase:
			var n info
			if n, err = decodeBase(b); err == nil {
				g.replayBase(ids, n, r.Seq)
			}
		case recDone:
			var d doneRec
			if d, err = decodeDone(b); err == nil {
				for _, n := range d.bases {
					g.replayBase(ids, n, r.Seq)
				}
				if len(d.bases) == 0 && r.Seq != g.lastDone {
					g.finish(r.Seq)
				}
			}
		case recIntent:
			var i intentRec
			if i, err = decodeIntent(b); err == nil {
				// Whatever is known of it: it may have been submitted.
				if err := g.holdCreates(i.id, i.ops, r.Seq); err != nil {
					return bad(r, err)
				}
				t := &txn{id: i.id, seq: r.Seq, ops: i.ops, resubmit: true}
				txns[r.Seq], order = t, append(order, t)
				for _, seq := range i.covers {
					covers[seq] = r.Seq
				}
			}
		case recStream:
			var id metalog.ID
			if id, err = decodeStream(b); err == nil {
				g.old = append(g.old, oldStream{id: id, seq: r.Seq})
			}
		}
		if err != nil {
			return bad(r, err)
		}
	}

	for _, r := range live {
		g.replayIntent = covers[r.Seq]
		if err := g.replayOp(ids, r); err != nil {
			return bad(r, err)
		}
	}
	g.replayIntent = 0
	for _, s := range g.steps {
		if t := txns[s.intent]; t != nil && s.state != stepSettled {
			t.steps = append(t.steps, s)
			if s.w != nil {
				s.w.frozen = true
			}
			if c, ok := t.ops[0].(*metalog.Create); ok && s.kind == stepCreate {
				g.setIno(s.node, c.Inode.Ino, true)
				s.node.spent = true
			}
		}
	}
	g.open = order
	for _, n := range ids {
		g.forget(n) // unless it has steps
	}
	// Of two nodes of one file the newer one counts, the other is about to end.
	for _, s := range g.steps {
		if s.state != stepSettled {
			g.nodes[s.node.base.logIno] = s.node
		}
	}
	if g.pending == 0 {
		clear(g.moved)
		clear(g.callers)
	}
	return nil
}

func (g *Ingest) replayBase(ids map[uint64]*node, i info, seq uint64) {
	n := ids[i.id]
	if n == nil {
		n = &node{}
		ids[i.id] = n
	}
	n.base = i // records come in order, so the newest stays
	n.refresh()
	g.setIntro(n, seq)
}

func (g *Ingest) replayOp(ids map[uint64]*node, r wal.Record) error {
	var b []byte
	var err error
	switch r.Type {
	case recStream, recBase, recDone, recIntent:
		return nil
	case recData, recTruncate:
	case recCreate, recAttr, recRename, recRemove:
		if b, err = g.cfg.WAL.Read(r.Location); err != nil {
			return err
		}
	default:
		return errRecord
	}
	find := func(id uint64) (*node, error) {
		if n := ids[id]; n != nil && !n.gone {
			return n, nil
		}
		return nil, fmt.Errorf("%w: nothing is known about inode %d", errRecord, id)
	}
	switch r.Type {
	case recCreate:
		c, err := decodeCreate(b)
		if err != nil {
			return err
		}
		ids[c.id] = g.applyCreate(&c, r.Seq)
	case recData, recTruncate:
		id, mtime := parseDataHeader(r.Header)
		n, err := find(id)
		if err != nil {
			return err
		}
		if r.Type == recData {
			g.applyData(n, r.Location, r.Header.Offset, mtime)
		} else {
			g.applyTruncate(n, r.Seq, r.Header.Offset, mtime)
		}
	case recAttr:
		a, err := decodeAttr(b)
		if err != nil {
			return err
		}
		n, err := find(a.id)
		if err != nil {
			return err
		}
		g.applyAttr(n, &a, r.Seq)
	case recRename:
		a, err := decodeRename(b)
		if err != nil {
			return err
		}
		n, err := find(a.id)
		if err != nil {
			return err
		}
		// The replaced file is unknown if all of it was dropped, see applyRename.
		old := ids[a.replaced]
		if old != nil && old.gone {
			old = nil
		}
		g.applyRename(n, old, &a, r.Seq)
	case recRemove:
		a, err := decodeRemove(b)
		if err != nil {
			return err
		}
		n, err := find(a.id)
		if err != nil {
			return err
		}
		g.applyRemove(n, a.from, r.Seq)
	}
	return nil
}
