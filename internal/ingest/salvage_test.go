package ingest

import (
	"fmt"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"github.com/tejaswankalluri/open-spacefs/internal/metalog"
	"github.com/tejaswankalluri/open-spacefs/internal/wal"
)

// salvage does what the command will do with a damaged log.
func salvage(t *testing.T, dir, to string, drop func(wal.SalvagedRecord) bool) Salvaged {
	t.Helper()
	s, err := wal.OpenSalvage(dir, wal.SalvageOptions{})
	check(t, err)
	defer s.Close()
	out := Salvaged{ID: s.Report().ID, Seqs: map[uint64]uint64{}, Missing: s.Report().Missing}
	_, err = s.Rewrite(bg, to, func(r wal.SalvagedRecord) bool {
		if r.State != wal.StateLive || drop(r) {
			out.Gone = append(out.Gone, r.Record)
			return false
		}
		return true
	}, func(r wal.SalvagedRecord, l wal.Location) { out.Seqs[r.Seq] = l.Seq })
	check(t, err)
	return out
}

// TestAdopt salvages a real WAL.
func TestAdopt(t *testing.T) {
	opt := wal.Options{SegmentSize: 1 << 20, MaxBytes: 64 << 20}
	for _, how := range []string{"nothing lost", "rename lost", "not adopted"} {
		t.Run(how, func(t *testing.T) {
			b := newStore(t)
			m := newMachine(t, b, func(c *Config) { c.Interval, c.Linger = 20*time.Millisecond, time.Millisecond })
			m.stop()
			dir := t.TempDir()
			w, err := wal.Open(filepath.Join(dir, "wal"), opt)
			check(t, err)
			m.wal, m.mem = w, nil
			check(t, m.start(&gate{}))
			for i := range 5 {
				m.save(root, fmt.Sprint("old", i), []byte("x"))
			}
			m.flush()
			b.down.Store(true)
			for i := range 5 {
				m.save(root, fmt.Sprint("new", i), []byte(fmt.Sprint("content ", i)))
			}
			// Something is finished offline, so there is a done record after these.
			m.save(root, "gone", []byte("x"))
			check(t, m.in.Remove(bg, root, "gone", false))
			for stored := false; !stored; time.Sleep(time.Millisecond) {
				m.in.mu.Lock()
				stored = len(m.in.finished) == 0
				m.in.mu.Unlock()
			}
			check(t, m.in.Rename(bg, root, "old1", root, "moved"))
			f := m.open(root, "moved")
			m.write(f, 1, []byte("y"))
			check(t, f.Close())
			check(t, m.in.Sync(bg))
			want := m.seen()
			m.crash()
			check(t, w.Close())

			s := salvage(t, filepath.Join(dir, "wal"), filepath.Join(dir, "new"), func(r wal.SalvagedRecord) bool {
				return how == "rename lost" && r.Type == recRename
			})
			w, err = wal.Open(filepath.Join(dir, "new"), opt)
			check(t, err)
			defer w.Close()
			lost := 0
			if how != "not adopted" {
				lost, err = Adopt(bg, w, s)
				check(t, err)
			}
			m.wal = w
			b.down.Store(false)
			check(t, m.start(&gate{}))
			defer m.stop()
			switch how {
			case "nothing lost":
				m.flush()
				if s := diff(logTree(t, b), want); s != "" || lost != 0 {
					t.Errorf("%d are said to be lost\n%s", lost, s)
				}
			case "rename lost":
				wantErr(t, m.in.Flush(bg), errRecord)
				have := logTree(t, b)
				if lost != 1 || m.in.Stats().Parked != 1 || have["old1"] == "" || have["moved"] != "" || len(have) != len(want) {
					t.Errorf("%d lost, %+v, the log has %v", lost, m.in.Stats(), have)
				}
			default:
				wantErr(t, m.in.Flush(bg), errRecord)
				if st := m.in.Stats(); st.Parked < 5 || len(logTree(t, b)) != 5 {
					t.Errorf("%+v", st)
				}
			}
		})
	}
}

// TestAdoptGaps: which inodes are set aside if a record is lost.
func TestAdoptGaps(t *testing.T) {
	const a, b = 100, 200
	base := func(id uint64) []byte {
		p, err := encodeBase(&info{id: id, typ: metalog.TypeFile, parent: root, name: "f", logIno: id, inLog: true})
		check(t, err)
		return p
	}
	data := []byte{recVersion, 'x'}
	type rec struct {
		wal.Header
		data []byte
	}
	const log = 7
	done := func(live ...uint64) rec {
		d := doneRec{wal: log, live: live}
		return rec{wal.Header{Type: recDone}, d.encode()}
	}
	recs := map[uint64]rec{ // 1, 2 and 6 are finished
		3:  {recHeader(recBase, a, 0), base(a)},
		4:  {dataHeader(recData, a, 0, 1), data},
		5:  {dataHeader(recData, b, 0, 1), data},
		7:  {recHeader(recNext, b, 0), base(b)}, // for 5
		8:  done(3, 4, 5, 7),
		10: {dataHeader(recData, a, 1, 1), data},
		12: {dataHeader(recData, b, 1, 1), data},
		13: {dataHeader(recData, a, 2, 1), data},
	}
	run := func(t *testing.T, from uint64, recs map[uint64]rec, tell func(s *Salvaged), lose ...uint64) (w *memWAL, s Salvaged, lost []uint64) {
		w = newMemWAL()
		s = Salvaged{ID: from, Seqs: map[uint64]uint64{}}
		for seq := range uint64(20) {
			if r, ok := recs[seq]; ok && !slices.Contains(lose, seq) {
				loc, err := w.Append(bg, r.Header, r.data)
				check(t, err)
				s.Seqs[seq] = loc.Seq
			}
		}
		tell(&s)
		n, err := Adopt(bg, w, s)
		check(t, err)
		for _, r := range w.Live() {
			if r.Type == recLost {
				id, _ := parseIDs(r.Header)
				lost = append(lost, id)
			}
		}
		if len(lost) != n {
			t.Errorf("%d are lost, not %d", len(lost), n)
		}
		return w, s, lost
	}
	missing := func(first, last uint64) func(*Salvaged) {
		return func(s *Salvaged) { s.Missing = append(s.Missing, wal.SeqRange{First: first, Last: last}) }
	}
	gone := func(seq uint64, h wal.Header) func(*Salvaged) {
		return func(s *Salvaged) {
			s.Gone = append(s.Gone, wal.Record{Header: h, Location: wal.Location{Seq: seq}})
		}
	}
	nothing := func(*Salvaged) {}
	for _, c := range []struct {
		name string
		tell func(*Salvaged)
		lose []uint64
		want []uint64
	}{
		{"nothing", nothing, nil, nil},
		{"finished ones", missing(1, 2), nil, nil},
		{"a finished one, by its header", gone(2, recHeader(recBase, a, 0)), nil, nil},
		{"one whose header is left", gone(4, recs[4].Header), []uint64{4}, []uint64{a}},
		{"the last, whose header is left", gone(13, recs[13].Header), []uint64{13}, []uint64{a}},
		{"one that the done record names", missing(4, 4), []uint64{4}, []uint64{a, b}},
		{"the same, had it been moved", missing(30, 30), []uint64{4}, []uint64{a, b}},
		{"one before a base that came later", missing(5, 5), []uint64{5}, []uint64{a, b}},
		{"one that no done record names", missing(10, 10), []uint64{10}, []uint64{a, b}},
		{"not even its number is sure", missing(14, 14), []uint64{10}, []uint64{a, b}},
		{"without a header", gone(10, wal.Header{}), []uint64{10}, []uint64{a, b}},
		{"the last", missing(13, 13), []uint64{13}, []uint64{a, b}}, // 9 may be one too
	} {
		t.Run(c.name, func(t *testing.T) {
			_, _, lost := run(t, log, recs, c.tell, c.lose...)
			if !slices.Equal(lost, c.want) {
				t.Errorf("%v are lost, want %v", lost, c.want)
			}
		})
	}

	// The done record is lost: what may be old is not carried out.
	renames := map[uint64]rec{1: recs[3], 2: {recHeader(recRemove, a, 0), nil}, 3: done(1, 2)}
	w, s, _ := run(t, log, renames, missing(3, 3), 3)
	last := func(w *memWAL) doneRec {
		live := w.Live()
		d, err := decodeDone(w.recs[live[len(live)-1].Seq].data)
		check(t, err)
		return d
	}
	if d := last(w); !slices.Contains(d.late, s.Seqs[2]) || d.wal != w.id || d.sent < s.Seqs[2] {
		t.Errorf("%+v", d)
	}
	if w, s, _ = run(t, log, renames, nothing); len(last(w).late) != 0 {
		t.Error("late although nothing is lost")
	}

	// Salvaged twice. The first loses a record of a, the second the mark for that.
	w, _, _ = run(t, log, recs, gone(4, recs[4].Header), 4)
	again := map[uint64]rec{}
	mark, adopted := uint64(0), uint64(0)
	for i, r := range w.Live() {
		again[uint64(i)] = rec{r.Header, w.recs[r.Seq].data}
	}
	for i, r := range w.Live() { // the numbers are not the ones of w
		if r.Type == recLost {
			mark = uint64(i)
		} else if r.Type == recDone {
			adopted = uint64(i)
		}
	}
	d := last(w)
	number := map[uint64]uint64{}
	for i, r := range w.Live() {
		number[r.Seq] = uint64(i)
	}
	for _, l := range [][]uint64{d.live, d.late} {
		for i := range l {
			l[i] = number[l[i]]
		}
	}
	again[adopted] = rec{wal.Header{Type: recDone}, d.encode()}
	if _, _, lost := run(t, w.id, again, missing(mark, mark), mark); !slices.Contains(lost, a) {
		t.Errorf("%v are lost", lost)
	}
	// Or it loses what the first call of Adopt noted. The old done record is no help.
	if _, _, lost := run(t, w.id, again, missing(adopted, adopted), adopted); !slices.Equal(lost, []uint64{a, b}) {
		t.Errorf("%v are lost", lost)
	}

	w = newMemWAL()
	_, err := w.Append(bg, recHeader(recData, a, 0), data)
	check(t, err)
	_, err = Adopt(bg, w, Salvaged{ID: log})
	wantErr(t, err, ErrInvalid)
}

// TestAdoptNumbers: what was created has another inode number since a commit could not
// be read. Then that may have been sent with the new one, and the salvage loses the
// intent. So it needs a third, and what is inside the folder has to follow.
func TestAdoptNumbers(t *testing.T) {
	for _, last := range []uint64{0, 1000} { // the new log starts after it
		t.Run(fmt.Sprint(last), func(t *testing.T) {
			bubble(t, nil, func(t *testing.T, b *netStore, m *machine) {
				b.down.Store(true)
				had := map[string][]uint64{}
				number := func(when string) {
					t.Helper()
					for _, name := range []string{"dir", "f"} {
						now := m.lookup(root, name).LogIno
						if slices.Contains(had[name], now) {
							t.Errorf("%s: %s has number %d again, after %v", when, name, now, had[name])
						}
						had[name] = append(had[name], now)
					}
				}
				sent := func() {
					for !m.in.isOpen() {
						time.Sleep(time.Millisecond)
					}
				}
				dir, err := m.in.Mkdir(bg, root, "dir", 0o755, 0)
				check(t, err)
				m.save(dir, "in", []byte("inside"))
				m.save(root, "f", []byte("text"))
				sent()
				number("at first")
				m.crash()
				spoil(t, m, ofType(recIntent))
				check(t, m.start(&gate{}))
				number("intent not readable")
				sent()
				m.crash()

				m.salvage(func(typ uint16) bool { return typ == recIntent }, last)
				check(t, m.start(&gate{}))
				number("salvaged")
				b.down.Store(false)
				m.flush()
				if have := slices.Sorted(slices.Values(contents(t, b))); !slices.Equal(have, []string{"inside", "text"}) {
					t.Errorf("the log has %q", have)
				}
				if s := m.lookup(m.lookup(root, "dir").Ino, "in"); s.Size != 6 {
					t.Errorf("the file inside is %+v", s)
				}
			})
		})
	}
}

// salvage puts all records but those of the types that lose names into a new log, whose
// Seqs begin after last. m must not run.
func (m *machine) salvage(lose func(typ uint16) bool, last ...uint64) {
	m.t.Helper()
	from, to := m.mem, newMemWAL()
	if len(last) > 0 {
		to.last = last[0]
	}
	to.maxBytes, to.maxRecords, to.maxPayload = from.maxBytes, from.maxRecords, from.maxPayload
	s := Salvaged{ID: from.id, Seqs: map[uint64]uint64{}}
	for _, rec := range from.Live() {
		if lose(rec.Type) {
			s.Gone = append(s.Gone, rec)
			continue
		}
		loc, err := to.Append(bg, rec.Header, from.recs[rec.Seq].data)
		check(m.t, err)
		s.Seqs[rec.Seq] = loc.Seq
	}
	_, err := Adopt(bg, to, s)
	check(m.t, err)
	m.wal, m.mem = to, to
}
