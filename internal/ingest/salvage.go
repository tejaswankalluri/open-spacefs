package ingest

import (
	"cmp"
	"context"
	"fmt"
	"maps"
	"math"
	"slices"

	"github.com/tejaswankalluri/open-spacefs/internal/wal"
)

// Salvaged describes a write log that wal.Salvage.Rewrite has made.
type Salvaged struct {
	// ID is that of the damaged log, Seqs the new Seq of each record by its old one.
	ID   uint64
	Seqs map[uint64]uint64
	// Gone has the records of the damaged log that are not in the new one: released,
	// damaged, or left out. Type is 0 if the header is lost too.
	Gone []wal.Record
	// Missing is that of wal.SalvageReport.
	Missing []wal.SeqRange
}

// Adopt makes a salvaged write log usable. Its records have new Seqs, so what the
// old ones say about other records means nothing any more, and Open would set
// aside everything. Call it once, after Rewrite and before the first Open; best
// before Replace, so that a crash cannot leave a log that was not adopted.
//
// An inode of which a change may be missing between others is set aside, because
// what is left would make a content that nobody wrote. Adopt returns how many
// there are; Open reports each. Transactions without an outcome are not submitted
// again: their changes are sent as new ones, at worst as second copies. If the last
// done record may be lost, renames, removals and changes of attributes of files
// that are in the log are only reported, as nobody knows whether they are old.
func Adopt(ctx context.Context, w WAL, s Salvaged) (lost int, err error) {
	old := make(map[uint64]uint64, len(s.Seqs)) // the opposite of Seqs
	for from, to := range s.Seqs {
		old[to] = from
	}
	recs := w.Live()
	for _, rec := range recs {
		if _, ok := old[rec.Seq]; !ok {
			return 0, fmt.Errorf("%w: record %d is not from the salvaged log", ErrInvalid, rec.Seq)
		}
	}
	d := doneRec{wal: w.ID()}
	dones := map[uint64]doneRec{} // by their old Seqs
	last := uint64(0)             // the newest
	// Whether a done record that is still there says that a record is finished. A
	// later one may be lost. Then more seems to be needed than is.
	finished := func(seq uint64) bool {
		for by, d := range dones {
			if seq < by && !d.isLive(seq) {
				return true
			}
		}
		return false
	}
	foreign := uint64(0) // the last done record that says nothing about this log
	late, moved := map[uint64]bool{}, map[uint64]bool{}
	for _, rec := range slices.Backward(recs) {
		seq := old[rec.Seq]
		d.sent = max(d.sent, rec.Seq)
		if rec.Type != recDone || finished(seq) {
			continue
		}
		// One that cannot be read makes no sense in another log for any build, so this
		// has to be done by one that can.
		b, err := w.Read(rec.Location)
		if err != nil {
			return 0, err
		}
		x, err := decodeDone(b)
		if err != nil {
			return 0, err
		}
		if x.wal != s.ID {
			// This log was salvaged before, and what Adopt wrote then is lost.
			foreign = max(foreign, seq)
			continue
		}
		dones[seq], last = x, max(last, seq)
		d.credit = max(d.credit, x.credit)
		for _, seq := range x.late {
			late[s.Seqs[seq]] = true
		}
		for _, m := range x.moved {
			if !moved[m.from] { // or else a newer one knows better
				moved[m.from] = true
				if m.before == 0 {
					m.before = seq
				}
				d.moved = append(d.moved, m)
			}
		}
	}

	// A commit with the new number of an inode may be lost, so each has to count as
	// older than what may have been sent, see Ingest.isNewer.
	d.sent++
	for i, m := range d.moved {
		// recs are in the same order as in the old log.
		at, _ := slices.BinarySearchFunc(recs, m.before, func(rec wal.Record, seq uint64) int { return cmp.Compare(old[rec.Seq], seq) })
		if d.moved[i].before = d.sent; at < len(recs) {
			d.moved[i].before = recs[at].Seq
		}
	}

	// span is where the records of an inode are, by their old Seqs, from start to last.
	// No others from before first are needed.
	type span struct{ start, first, last uint64 }
	broken, marked := map[uint64]bool{}, map[uint64]bool{}
	spans := map[uint64]span{}
	for _, rec := range recs {
		seq := old[rec.Seq]
		if finished(seq) || rec.Type == recDone || rec.Type == recIntent || rec.Type == recNext && seq > last {
			delete(late, rec.Seq)
			continue
		}
		d.live = append(d.live, rec.Seq)
		if id, _ := parseIDs(rec.Header); id != 0 {
			if rec.Type == recLost {
				broken[id], marked[id] = true, true
			}
			x, ok := spans[id]
			if !ok {
				x.start = seq
				if rec.Type == recCreate || rec.Type == recBase { // a recNext is later than what it is for
					x.first = seq
				}
			}
			x.last = seq
			spans[id] = x
		}
	}

	var known []uint64 // what became of these is known
	for seq := range s.Seqs {
		known = append(known, seq)
	}
	end := uint64(0) // no record from here on is lost
	doneLost := false
	for _, rec := range s.Gone {
		if rec.Type == 0 { // not even the header is left
			end = max(end, rec.Seq+1)
			continue
		}
		known = append(known, rec.Seq)
		doneLost = doneLost || rec.Type == recDone && rec.Seq > last
		id, _ := parseIDs(rec.Header)
		if _, ok := spans[id]; ok && !finished(rec.Seq) {
			broken[id] = true
		}
	}
	for _, m := range s.Missing {
		end = max(end, min(m.Last, math.MaxUint64-1)+1)
	}
	doneLost = doneLost || end > last+1 || foreign > last
	slices.Sort(known)
	index := func(seq uint64) int { i, _ := slices.BinarySearch(known, seq); return i }

	// Nobody knows which inode a lost record was about, so it may be any that has
	// some before and after it. Up to the last done record it is at least known
	// which ones were needed. After that it can be any number that is not known,
	// also below those in Missing, see wal.SalvageReport.
	for _, d := range dones {
		for _, seq := range d.live {
			if _, ok := slices.BinarySearch(known, seq); ok || finished(seq) {
				continue
			}
			// One that was set aside can be a recLost, which is always the last.
			_, isLate := slices.BinarySearch(d.late, seq)
			for id, x := range spans {
				if x.first < seq && (seq < x.last || isLate) {
					broken[id] = true
				}
			}
		}
	}
	for id, x := range spans {
		from, to := max(x.first, last)+1, min(x.last, end)
		if x.start < foreign || from < to && uint64(index(to)-index(from)) < to-from {
			broken[id] = true
		}
	}

	if doneLost {
		// Then these may have been carried out long ago.
		for _, rec := range recs {
			if d.isLive(rec.Seq) && (rec.Type == recAttr || rec.Type == recRename || rec.Type == recRemove) {
				late[rec.Seq] = true
			}
		}
	}
	for _, id := range slices.Sorted(maps.Keys(broken)) {
		if marked[id] {
			continue
		}
		loc, err := w.Append(ctx, recHeader(recLost, id, 0), []byte{recVersion})
		if err != nil {
			return 0, err
		}
		d.live = append(d.live, loc.Seq)
		late[loc.Seq] = true
	}
	delete(late, 0) // those that are not in the new log
	d.late = slices.Sorted(maps.Keys(late))
	if _, err := w.Append(ctx, wal.Header{Type: recDone}, d.encode()); err != nil {
		return 0, err
	}
	return len(broken), w.Sync(ctx)
}
