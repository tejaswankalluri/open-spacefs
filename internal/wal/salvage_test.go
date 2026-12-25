package wal

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"io/fs"
	"maps"
	"math"
	"math/rand/v2"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"syscall"
	"testing"
)

// readOnlyFS fails the test when anything is modified.
type readOnlyFS struct {
	fsys
	t testing.TB
}

type readOnlyFile struct {
	file
	t testing.TB
}

func (r readOnlyFS) OpenFile(path string, flag int) (file, error) {
	if flag != os.O_RDONLY {
		r.t.Errorf("%s opened with flags %#x", path, flag)
	}
	f, err := r.fsys.OpenFile(path, flag)
	if err != nil {
		return nil, err
	}
	return readOnlyFile{f, r.t}, nil
}

func (r readOnlyFS) Lock(path string, create bool) (io.Closer, error) {
	if create {
		r.t.Error("lock file may be created")
	}
	return r.fsys.Lock(path, create)
}

func (r readOnlyFS) MkdirAll(string) error       { r.t.Error("MkdirAll"); return errDead }
func (r readOnlyFS) Rename(string, string) error { r.t.Error("Rename"); return errDead }
func (r readOnlyFS) Exchange(a, b string) error  { return r.Rename(a, b) }
func (r readOnlyFS) Remove(string) error         { r.t.Error("Remove"); return errDead }
func (r readOnlyFS) SyncDir(string) error        { r.t.Error("SyncDir"); return errDead }

func (f readOnlyFile) WriteVec([][]byte, int64) (int, error) { f.t.Error("write"); return 0, errDead }
func (f readOnlyFile) Truncate(int64) error                  { f.t.Error("truncate"); return errDead }
func (f readOnlyFile) Sync() error                           { f.t.Error("sync"); return errDead }

func (s *simFS) files() map[string][]byte {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := map[string][]byte{}
	for name, ino := range s.names {
		out[name] = slices.Clone(ino.cache)
	}
	return out
}

func mustSalvage(t testing.TB, fsys fsys) *Salvage {
	t.Helper()
	s, err := OpenSalvage("/wal", SalvageOptions{fs: readOnlyFS{fsys, t}})
	if err != nil {
		t.Fatal(err)
	}
	return s
}

func salvaged(t testing.TB, s *Salvage) map[uint64]SalvagedRecord {
	t.Helper()
	out := map[uint64]SalvagedRecord{}
	last := uint64(0)
	noErr(t, s.Records(func(r SalvagedRecord) error {
		if r.Seq <= last {
			t.Fatalf("record %d after %d", r.Seq, last)
		}
		last = r.Seq
		out[r.Seq] = r
		return nil
	}))
	return out
}

// examine opens, lists and closes.
func examine(t testing.TB, fsys fsys) (map[uint64]SalvagedRecord, SalvageReport) {
	t.Helper()
	s := mustSalvage(t, fsys)
	defer s.Close()
	return salvaged(t, s), s.Report()
}

// trueFrame is a frame of an intact log, found by walking from the header.
type trueFrame struct {
	path     string
	off, end int
	lsn, seq uint64
}

func trueFrames(files map[string][]byte) (out []trueFrame) {
	for _, path := range slices.Sorted(maps.Keys(files)) {
		if !strings.HasSuffix(path, ".wal") {
			continue
		}
		b := files[path]
		h, _, _ := decodeSegHeader(b, segMagic)
		for off := int(h.size()); off < len(b); {
			f, ok := decodeFrameHeader(b[off:])
			if !ok {
				panic("not intact")
			}
			end := off + frameHeaderSize + int(f.length)
			out = append(out, trueFrame{path, off, end, f.lsn, f.seq})
			off = end
		}
	}
	return out
}

type salvageTruth struct {
	recs   map[uint64]*modelRec
	synced bool
	files  map[string][]byte
	frames []trueFrame
}

// salvageLog makes a log with gaps, relocations, releases, reopens and payloads
// that are pieces of the log itself.
func salvageLog(t testing.TB, rng *rand.Rand) (*simFS, salvageTruth) {
	fs := newSimFS()
	l := mustOpen(t, fs, 2048, 1<<30)
	truth := salvageTruth{recs: map[uint64]*modelRec{}}
	add := func() {
		r := &modelRec{payload: make([]byte, rng.IntN(300)), hdr: Header{Type: uint16(rng.Uint32()), Offset: int64(rng.Uint64())}}
		for i := range r.payload {
			r.payload[i] = byte(rng.Uint32())
		}
		if rng.IntN(3) == 0 { // a copy of one of our own files, or a part of it
			b := fs.files()["/wal/"+segName(1+rng.Uint64N(l.nextSegID))]
			if len(b) > 0 && rng.IntN(3) == 0 {
				b = b[rng.IntN(len(b)):]
			}
			r.payload = slices.Concat(r.payload[:min(len(r.payload), rng.IntN(20))], b)
			r.payload = r.payload[:min(len(r.payload), 200+rng.IntN(1600))]
		}
		loc, err := l.Append(bg, r.hdr, r.payload)
		noErr(t, err)
		truth.recs[loc.Seq] = r
	}
	some := func() (seqs []uint64) {
		live := l.Live()
		for range rng.IntN(8) {
			if len(live) > 0 {
				seqs = append(seqs, live[rng.IntN(len(live))].Seq)
			}
		}
		return seqs
	}
	for range 20 + rng.IntN(60) {
		switch p := rng.IntN(100); {
		case p < 65:
			add()
		case p < 80:
			seqs := some()
			noErr(t, l.Release(seqs...))
			for _, seq := range seqs {
				truth.recs[seq].released = true
			}
		case p < 90:
			noErr(t, l.Relocate(bg, some()...))
		case p < 96:
			_, err := l.Compact(bg, rng.Float64())
			noErr(t, err)
		default:
			noErr(t, l.Close())
			l = mustOpen(t, fs, 2048, 1<<30)
		}
	}
	add()
	if truth.synced = rng.IntN(2) == 0; truth.synced {
		noErr(t, l.Sync(bg))
	}
	l.background.Wait()
	fs.processCrash()
	truth.files = fs.files()
	truth.frames = trueFrames(truth.files)
	return fs, truth
}

// damageFiles returns the paths it changed, and those in which it wrote a block
// to a wrong place.
func damageFiles(fs *simFS, rng *rand.Rand) (hit, misplaced map[string]bool) {
	hit, misplaced = map[string]bool{}, map[string]bool{}
	names := slices.Sorted(maps.Keys(fs.files()))
	names = append(names, slices.DeleteFunc(slices.Clone(names), func(s string) bool { return !strings.HasSuffix(s, ".wal") })...)
	for range 1 + rng.IntN(5) {
		path := names[rng.IntN(len(names))]
		b := fs.files()[path]
		if len(b) == 0 {
			continue
		}
		hit[path] = true
		at := rng.IntN(len(b))
		if rng.IntN(4) == 0 {
			at = rng.IntN(min(len(b), 200)) // headers
		}
		switch rng.IntN(9) {
		case 8:
			size := 64 << rng.IntN(5)
			from, to := rng.IntN(len(b))/size*size, at/size*size
			copy(b[to:], slices.Clone(b[from:min(len(b), from+size)]))
			misplaced[path] = true
		case 0:
			delete(fs.names, path)
			continue
		case 1:
			b = b[:at]
		case 2, 3:
			clear(b[at:min(len(b), at+1+rng.IntN(1000))])
		case 4: // length of a frame
			if i := bytes.Index(b[at:], []byte(frameMagic)); i >= 0 && at+i+36 < len(b) {
				b[at+i+32+rng.IntN(4)] ^= byte(1 + rng.IntN(255))
				break
			}
			fallthrough
		default:
			for range 1 + rng.IntN(4) {
				b[at] ^= 1 << rng.IntN(8)
				at = min(len(b)-1, at+rng.IntN(100))
			}
		}
		fs.set(path, b)
	}
	return hit, misplaced
}

// headerIntact reports whether one of the two files of a segment has its header.
func headerIntact(files map[string][]byte, path string) bool {
	_, wal, _ := decodeSegHeader(files[path], segMagic)
	_, rel, _ := decodeSegHeader(files[strings.TrimSuffix(path, ".wal")+".rel"], relMagic)
	return wal || rel
}

// marksVanished reports whether the end of a file of release marks was lost in a
// way that looks like marks never written.
func marksVanished(was, is []byte) bool {
	if len(is) < relInitialSize || len(is)%relSlotSize != 0 || len(is) > relInitialSize && !bytes.ContainsFunc(is[len(is)-relSlotSize:], func(r rune) bool { return r != 0 }) {
		return false
	}
	is = bytes.TrimRight(is, "\x00")
	return bytes.HasPrefix(was, is) && len(is) < len(bytes.TrimRight(was, "\x00"))
}

func TestSalvageRandomDamage(t *testing.T) {
	var states [3]int
	doubtful, nested, certain := 0, 0, 0
	for i := range 8 * *modelRuns {
		seed := uint64(*modelFirst + i)
		if t.Failed() && !*modelKeep {
			return
		}
		t.Run("", func(t *testing.T) {
			var hitNames []string
			defer func() {
				if t.Failed() {
					t.Logf("seed %d, damaged %v", seed, hitNames)
				}
			}()
			rng := rand.New(rand.NewPCG(seed, 5))
			fs, truth := salvageLog(t, rng)
			hit, misplaced := map[string]bool{}, map[string]bool{}
			if rng.IntN(8) != 0 {
				hit, misplaced = damageFiles(fs, rng)
				hitNames = slices.Sorted(maps.Keys(hit))
			}
			before := fs.files()
			s := mustSalvage(t, fs)
			got := salvaged(t, s)
			rep := s.Report()

			// What must be found.
			intact := map[uint64]trueFrame{} // newest intact copy
			newest := map[uint64]trueFrame{}
			lostLSN := map[uint64]bool{}
			for _, f := range truth.frames {
				b := before[f.path]
				if len(b) >= f.end && bytes.Equal(b[f.off:f.end], truth.files[f.path][f.off:f.end]) {
					intact[f.seq] = f
				} else {
					lostLSN[f.lsn] = true
				}
				newest[f.seq] = f
			}
			for seq, f := range intact {
				if _, ok := got[seq]; ok {
					continue
				}
				// A misplaced block can hide some if nothing says where the segment
				// starts, but not without a trace.
				named := slices.ContainsFunc(rep.Damaged, func(r SalvagedRecord) bool { return r.Seq == seq }) ||
					slices.ContainsFunc(rep.Missing, func(r SeqRange) bool { return r.First <= f.lsn && f.lsn <= r.Last })
				if !misplaced[f.path] || headerIntact(before, f.path) || !named {
					t.Errorf("record %d at %s:%d not found", seq, f.path, f.off)
				}
			}

			marksHit, headersHit, vanished := false, false, false
			for path := range hit {
				if strings.HasSuffix(path, ".rel") {
					marksHit = true
					vanished = vanished || marksVanished(truth.files[path], before[path])
				} else if h, ok, _ := decodeSegHeader(before[path], segMagic); strings.HasSuffix(path, ".wal") && (!ok || !h.valid()) {
					headersHit = true
				}
			}
			for seq, r := range got {
				states[r.State]++
				want := truth.recs[seq]
				if want == nil {
					t.Errorf("false record %d", seq)
					continue
				}
				if b, err := s.Read(r); err != nil || !bytes.Equal(b, want.payload) || r.Header != want.hdr {
					t.Errorf("record %d differs: %v", seq, err)
				}
				i := slices.IndexFunc(truth.frames, func(f trueFrame) bool {
					return filepath.Base(f.path) == segName(r.Segment) && int64(f.off) == r.Location.Offset-frameHeaderSize
				})
				switch {
				case r.Doubtful:
					doubtful++
					if r.State == StateLive {
						t.Errorf("doubtful record %d reported as live", seq)
					}
				case i < 0:
					// A copy inside a payload passes only in place of a lost original.
					nested++
					f, err := s.file(s.segs[func() int { i, _ := s.find(r.Segment); return i }()])
					noErr(t, err)
					h, _ := decodeFrameHeader(f.peek(r.Location.Offset - frameHeaderSize))
					if !misplaced[f.path] && !lostLSN[h.lsn] {
						t.Errorf("record %d found inside a payload", seq)
					}
					if !slices.ContainsFunc(truth.frames, func(t trueFrame) bool { return t.path == f.path && t.lsn == h.lsn }) {
						t.Errorf("record %d is from another segment", seq)
					}
				}
				switch {
				case want.released && r.State == StateLive && !vanished:
					t.Errorf("released record %d reported as live", seq)
				case !want.released && r.State == StateReleased:
					t.Errorf("live record %d reported as released", seq)
				case r.State == StateUnknown && r.Why == "":
					t.Errorf("record %d: no reason", seq)
				case len(hit) == 0 && r.State == StateUnknown && !want.released:
					t.Errorf("live record %d unknown in an intact log: %s", seq, r.Why)
				case !marksHit && !headersHit && r.State == StateUnknown && intact[seq] == newest[seq] && !want.released:
					t.Errorf("live record %d unknown: %s", seq, r.Why)
				}
				if r.State != StateUnknown {
					certain++
				}
			}

			// What must be reported.
			for path := range hit {
				if bytes.Equal(before[path], truth.files[path]) && before[path] != nil || marksVanished(truth.files[path], before[path]) {
					continue
				}
				if strings.HasSuffix(path, ".rel") && s.explained.contains(func() uint64 { id, _ := parseID(filepath.Base(path)); return id }()) {
					continue
				}
				named := slices.ContainsFunc(rep.Damage, func(d Damage) bool {
					// Missing segments are reported as a range.
					return d.Path == path || before[path] == nil && strings.Contains(d.Reason, "missing")
				})
				// The end can be cut off unnoticed if nothing refers to it.
				if !named && !hit["/wal/synced"] && truth.synced && len(rep.Missing) == 0 {
					t.Errorf("damage to %s not reported: %+v", path, rep.Damage)
				}
			}
			if len(hit) == 0 && (len(rep.Damage)+len(rep.Damaged)+len(rep.Missing) > 0 || rep.SyncedLoss) {
				t.Errorf("intact log: %+v", rep)
			}
			if truth.synced && !hit["/wal/synced"] {
				for seq, want := range truth.recs {
					if _, ok := got[seq]; ok || want.released {
						continue
					}
					named := slices.ContainsFunc(rep.Damaged, func(r SalvagedRecord) bool { return r.Seq == seq }) ||
						slices.ContainsFunc(rep.Missing, func(r SeqRange) bool { return r.First <= newest[seq].lsn && newest[seq].lsn <= r.Last })
					if !named || !rep.SyncedLoss {
						t.Errorf("loss of %d not reported (synced loss: %v): %+v", seq, rep.SyncedLoss, rep.Missing)
					}
				}
			}
			if rep.Live+rep.Released+rep.Unknown != len(got) {
				t.Errorf("%d records, report %+v", len(got), rep)
			}
			noErr(t, s.Close())
			if !maps.EqualFunc(before, fs.files(), bytes.Equal) {
				t.Error("files changed")
			}
		})
	}
	t.Logf("unknown/live/released %v, %d doubtful, %d nested", states, doubtful, nested)
}

// The payload of a damaged record is searched for frames, and may contain some.
func TestSalvageIgnoresFramesInPayloads(t *testing.T) {
	other := newSimFS()
	mustAppend(t, mustOpen(t, other, 64<<10, 1<<20), []byte("other log"))

	fs := newSimFS()
	l := mustOpen(t, fs, 64<<10, 1<<20)
	mustAppend(t, l, []byte("old"))
	mustAppend(t, l, []byte("live"))
	noErr(t, l.Release(1))
	copied := slices.Concat(fs.get(seg1), other.get(seg1), fs.get(seg1)[:segHeaderSize+frameHeaderSize+1])
	mustAppend(t, l, copied)
	loc := mustAppend(t, l, copied)
	mustAppend(t, l, []byte("last"))
	noErr(t, l.Sync(bg))
	l.background.Wait()
	fs.processCrash()

	at := int(loc.Offset)
	for name, damage := range map[string]func(b []byte){
		"payload start": func(b []byte) { b[at] ^= 1 },
		"payload end":   func(b []byte) { b[at+len(copied)-1] ^= 1 },
		"length":        func(b []byte) { b[at-frameHeaderSize+32] ^= 1 },
		"long length":   func(b []byte) { b[at-frameHeaderSize+34] ^= 1 },
		"magic":         func(b []byte) { b[at-frameHeaderSize] ^= 1 },
		"two records":   func(b []byte) { b[at-frameHeaderSize] ^= 1; b[at-2*frameHeaderSize-len(copied)] ^= 1 },
	} {
		damaged := fs.clone()
		b := slices.Clone(damaged.get(seg1))
		damage(b)
		damaged.set(seg1, b)
		s := mustSalvage(t, damaged)
		got := salvaged(t, s)
		want := []uint64{1, 2, 3, 5}
		if name == "two records" {
			want = []uint64{1, 2, 5}
		}
		if seqs := slices.Sorted(maps.Keys(got)); !slices.Equal(seqs, want) {
			t.Errorf("%s: found %v, want %v", name, seqs, want)
		}
		if got[1].State != StateReleased || got[2].State != StateLive || got[5].State != StateLive {
			t.Errorf("%s: %+v", name, got)
		}
		rep := s.Report()
		if strings.HasPrefix(name, "payload") {
			if len(rep.Damaged) != 1 || rep.Damaged[0].Seq != 4 || rep.Damaged[0].State != StateLive || len(rep.Missing) != 0 {
				t.Errorf("%s: %+v", name, rep)
			}
		} else if len(rep.Damaged) != 0 || len(rep.Missing) != 1 || rep.Missing[0].Last != 4 {
			t.Errorf("%s: %+v", name, rep)
		}
		if len(rep.Damage) != 1 || !rep.SyncedLoss {
			t.Errorf("%s: %+v", name, rep)
		}
	}
}

// With nothing left that says where a segment starts, an old record inside a
// payload cannot be told from a real one.
func TestSalvageDoubtful(t *testing.T) {
	fs := newSimFS()
	l := mustOpen(t, fs, 1024, 1<<20)
	mustAppend(t, l, []byte("anchor"))
	mustAppend(t, l, fill(700, 'x'))
	old := mustAppend(t, l, fill(300, 'o')) // segment 2, soon deleted
	copied := fs.get("/wal/" + segName(old.Segment))[segHeaderSize:]
	mustAppend(t, l, fill(500, 'x'))
	loc := mustAppend(t, l, slices.Clone(copied)) // starts segment 3
	mustAppend(t, l, []byte("real"))
	noErr(t, l.Release(old.Seq, old.Seq+1))
	noErr(t, l.Close())
	if loc.Segment != 3 || loc.Offset != segHeaderSize+frameHeaderSize || fs.names["/wal/"+segName(2)] != nil {
		t.Fatalf("setup: %+v", loc)
	}
	b := slices.Clone(fs.get("/wal/" + segName(3)))
	clear(b[:segHeaderSize+frameHeaderSize])
	fs.set("/wal/"+segName(3), b)
	delete(fs.names, "/wal/"+relName(2))
	delete(fs.names, "/wal/"+relName(3))
	got, _ := examine(t, fs)
	for _, seq := range []uint64{old.Seq, loc.Seq + 1} {
		if r, ok := got[seq]; !ok || !r.Doubtful || r.State != StateUnknown || !strings.Contains(r.Why, "old data") {
			t.Errorf("record %d: %v %+v", seq, ok, r)
		}
	}
	if got[1].Doubtful || got[1].State != StateLive {
		t.Errorf("%+v", got[1])
	}
}

// After a relocation whose sync failed, a release is noted with the old copy
// only. If those marks are damaged the new copy must not pass for live.
func TestSalvageFailedRelocation(t *testing.T) {
	fs := newSimFS()
	l := mustOpen(t, fs, 1024, 1<<20)
	mustAppend(t, l, fill(100, 'a'))
	mustAppend(t, l, fill(100, 'b'))
	mustAppend(t, l, fill(500, 'c'))
	mustAppend(t, l, fill(300, 'd')) // segment 2
	fs.onSync = func(string) error { return syscall.EIO }
	if err := l.Relocate(bg, 1, 2); !errors.Is(err, ErrSyncFailed) {
		t.Fatal(err)
	}
	fs.heal()
	noErr(t, l.Release(1))
	fs.processCrash()

	check := func(name string, fs *simFS, one, two State) {
		t.Helper()
		got, _ := examine(t, fs)
		if got[1].State != one || got[2].State != two || got[4].State != StateLive {
			t.Errorf("%s: %+v", name, got)
		}
	}
	check("intact", fs.clone(), StateReleased, StateLive)
	rel := "/wal/" + relName(1)
	marks := fs.clone()
	b := slices.Clone(marks.get(rel))
	b[relFirstMark] ^= 1
	marks.set(rel, b)
	check("damaged mark", marks, StateUnknown, StateUnknown)
	delete(marks.names, seg1)
	check("damaged mark, segment missing", marks, StateUnknown, StateUnknown)
	delete(marks.names, rel)
	check("both files missing", marks, StateUnknown, StateUnknown)

	header := fs.clone()
	b = slices.Clone(header.get(rel))
	b[20] ^= 1
	header.set(rel, b)
	check("header damaged", header, StateUnknown, StateUnknown) // may be of another log
}

func TestSalvageMissingEnd(t *testing.T) {
	fs := newSimFS()
	l := mustOpen(t, fs, 512, 1<<20)
	mustAppend(t, l, fill(100, 'a'))
	mustAppend(t, l, fill(100, 'b'))
	mustAppend(t, l, fill(300, 'c')) // segment 2
	noErr(t, l.Relocate(bg, 1))      // segment 3
	noErr(t, l.Release(3))           // deletes segment 2
	noErr(t, l.Close())
	delete(fs.names, "/wal/"+segName(3))
	delete(fs.names, "/wal/"+relName(3))

	s := mustSalvage(t, fs.clone())
	if r := s.Report(); !r.SyncedLoss || len(r.Missing) == 0 {
		t.Errorf("hint: %+v", r)
	}
	// Without the hint, the mark for the relocated record shows it.
	delete(fs.names, "/wal/synced")
	delete(fs.names, "/wal/"+relName(2))
	s = mustSalvage(t, fs)
	if r := s.Report(); len(r.Missing) != 1 || r.Missing[0] != (SeqRange{3, math.MaxUint64}) {
		t.Errorf("mark: %+v", r)
	}
	if got := salvaged(t, s); got[1].State != StateUnknown || got[2].State != StateLive {
		t.Errorf("%+v", got)
	}
}

// brokenFS fails to read some blocks.
type brokenFS struct {
	fsys
	path string
	from int64
	to   int64
}

type brokenFile struct {
	file
	b *brokenFS
}

func (b *brokenFS) OpenFile(path string, flag int) (file, error) {
	f, err := b.fsys.OpenFile(path, flag)
	if err == nil && path == b.path {
		if b.to == 0 {
			return nil, syscall.EIO
		}
		f = brokenFile{f, b}
	}
	return f, err
}

func (f brokenFile) ReadAt(p []byte, off int64) (int, error) {
	if off < f.b.to && off+int64(len(p)) > f.b.from {
		return 0, syscall.EIO
	}
	return f.file.ReadAt(p, off)
}

func TestSalvageUnreadable(t *testing.T) {
	fs := newSimFS()
	l := mustOpen(t, fs, 64<<10, 1<<20)
	for range 200 { // 100 marks in each half, filling 6 KiB
		mustAppend(t, l, fill(200, 'a'))
	}
	for i := range 90 {
		noErr(t, l.Release(uint64(2*i+1)))
	}
	noErr(t, l.Relocate(bg, 200)) // does nothing: it is in the active segment
	noErr(t, l.Close())

	s := mustSalvage(t, &brokenFS{fs, seg1, 8192, 12288})
	got, rep := salvaged(t, s), s.Report()
	if n := len(got); n < 180 || n > 186 || !slices.ContainsFunc(rep.Damage, func(d Damage) bool {
		return d.Path == seg1 && d.Offset == 8192 && d.Length == 4096 && strings.Contains(d.Reason, "cannot be read")
	}) {
		t.Errorf("found %d: %+v", n, rep.Damage)
	}
	if b, err := s.Read(got[200]); err != nil || !bytes.Equal(b, fill(200, 'a')) {
		t.Error(err)
	}
	noErr(t, s.Close())
	// An unreadable end of the marks must not look like unused space.
	for _, broken := range []*brokenFS{{fs, "/wal/" + relName(1), 0, 4096}, {fs, "/wal/" + relName(1), 2048, 4096}, {fs, "/wal/" + relName(1), 0, 0}} {
		got, _ := examine(t, broken)
		if len(got) != 200 || slices.ContainsFunc(slices.Collect(maps.Values(got)), func(r SalvagedRecord) bool { return r.State == StateLive }) {
			t.Errorf("%d to %d: live records", broken.from, broken.to)
		}
	}
	if got, r := examine(t, &brokenFS{fs, seg1, 0, 0}); len(got) != 0 || !r.SyncedLoss || len(r.Damage) != 1 {
		t.Errorf("%+v", r)
	}
}

func TestSalvageOddFiles(t *testing.T) {
	base := newSimFS()
	l := mustOpen(t, base, 512, 1<<20)
	mustAppend(t, l, fill(300, 'a'))
	mustAppend(t, l, fill(300, 'b'))
	noErr(t, l.Close())
	other := newSimFS()
	l = mustOpen(t, other, 512, 1<<20)
	mustAppend(t, l, fill(300, 'z'))
	noErr(t, l.Close())
	seg2 := "/wal/" + segName(2)
	for name, c := range map[string]struct {
		path string
		b    []byte
		want []uint64
	}{
		"segment of another log":  {seg1, other.get(seg1), []uint64{2}},
		"marks of another log":    {"/wal/" + relName(1), other.get("/wal/" + relName(1)), []uint64{1, 2}},
		"hint of another log":     {"/wal/synced", other.get("/wal/synced"), []uint64{1, 2}},
		"segment under two names": {seg2, base.get(seg1), []uint64{1}},
		"length of all memory":    {seg2, append(slices.Clone(base.get(seg2)[:56]), append(fill(4, 0xff), base.get(seg2)[60:]...)...), []uint64{1, 2}},
		"empty segment":           {seg2, nil, []uint64{1}},
	} {
		fs := base.clone()
		fs.set(c.path, slices.Clone(c.b))
		s := mustSalvage(t, fs)
		if got := slices.Sorted(maps.Keys(salvaged(t, s))); !slices.Equal(got, c.want) || len(s.Report().Damage) == 0 {
			t.Errorf("%s: %v, %+v", name, got, s.Report())
		}
		if strings.Contains(name, "another log") && !strings.Contains(fmt.Sprint(s.Report().Damage), "another log") {
			t.Errorf("%s: %+v", name, s.Report().Damage)
		}
	}
}

func TestSalvageFileChanges(t *testing.T) {
	fs := newSimFS()
	l := mustOpen(t, fs, 4096, 1<<20)
	loc := mustAppend(t, l, fill(100, 'a'))
	mustAppend(t, l, nil)
	noErr(t, l.Close())
	s := mustSalvage(t, fs)
	r := salvaged(t, s)[1]
	b := fs.get(seg1)
	b[loc.Offset] ^= 1
	fs.set(seg1, b)
	if _, err := s.Read(r); !errors.Is(err, ErrCorrupt) {
		t.Errorf("payload: %v", err)
	}
	b[loc.Offset-1] ^= 1
	fs.set(seg1, b)
	if got := salvaged(t, s); len(got) != 1 || got[2].Seq != 2 || len(s.Report().Damaged) != 1 || !s.Report().SyncedLoss {
		t.Errorf("header: %v, %+v", got, s.Report())
	}
	r.Length = 1 << 40
	if _, err := s.Read(r); err == nil {
		t.Error("read beyond the file")
	}
}

func TestSalvageLock(t *testing.T) {
	missing := filepath.Join(t.TempDir(), "no")
	if _, err := OpenSalvage(missing, SalvageOptions{}); !errors.Is(err, fs.ErrNotExist) {
		t.Fatal(err)
	}
	if _, err := os.Lstat(missing); err == nil {
		t.Fatal("directory was created")
	}
	dir := t.TempDir()
	if _, err := OpenSalvage(dir, SalvageOptions{}); !errors.Is(err, fs.ErrNotExist) {
		t.Fatal(err)
	}
	l, err := Open(dir, Options{})
	noErr(t, err)
	if _, err := OpenSalvage(dir, SalvageOptions{}); !errors.Is(err, ErrLocked) {
		t.Fatal(err)
	}
	noErr(t, l.Close())
	s, err := OpenSalvage(dir, SalvageOptions{})
	noErr(t, err)
	if _, err := Open(dir, Options{}); !errors.Is(err, ErrLocked) || s.Report().Unlocked {
		t.Fatal(err)
	}
	noErr(t, s.Close())
	noErr(t, os.Remove(filepath.Join(dir, "lock")))
	s, err = OpenSalvage(dir, SalvageOptions{})
	noErr(t, err)
	defer s.Close()
	if !s.Report().Unlocked {
		t.Fatal("missing lock file not reported")
	}
	if _, err := os.Lstat(filepath.Join(dir, "lock")); err == nil {
		t.Fatal("lock file was created")
	}
}

func TestSalvageRewrite(t *testing.T) {
	base := t.TempDir()
	dir := filepath.Join(base, "wal")
	o := Options{SegmentSize: 4096}
	l, err := Open(dir, o)
	noErr(t, err)
	for i := range 30 {
		mustAppend(t, l, fill(1000, byte(i)))
	}
	oldID := l.ID()
	noErr(t, l.Relocate(bg, 2)) // the oldest record is now last on disk
	noErr(t, l.Release(5, 6))
	noErr(t, l.Close())
	path := filepath.Join(dir, segName(4))
	b, err := os.ReadFile(path)
	noErr(t, err)
	b[500] ^= 1
	noErr(t, os.WriteFile(path, b, 0o600))
	if _, err := Open(dir, o); !errors.Is(err, ErrCorrupt) {
		t.Fatal(err)
	}
	snapshot := func() (out []string) {
		noErr(t, filepath.Walk(dir, func(p string, st os.FileInfo, err error) error {
			noErr(t, err)
			var b []byte
			if !st.IsDir() {
				b, err = os.ReadFile(p)
				noErr(t, err)
			}
			out = append(out, fmt.Sprintf("%s %v %v %d %x", p, st.Mode(), st.ModTime(), st.Size(), crc32.ChecksumIEEE(b)))
			return nil
		}))
		return out
	}
	before := snapshot()

	s, err := OpenSalvage(dir, SalvageOptions{})
	noErr(t, err)
	defer s.Close()
	target := filepath.Join(base, "sub", "new")
	all := func(SalvagedRecord) bool { return true }
	nothingLeft := func(what string) {
		t.Helper()
		for _, p := range []string{target, target + ".partial"} {
			if _, err := os.Lstat(p); err == nil {
				t.Errorf("%s: %s exists", what, p)
			}
		}
	}
	ctx, cancel := context.WithCancel(bg)
	if _, err := s.Rewrite(ctx, target, func(r SalvagedRecord) bool { cancel(); return true }, nil); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	nothingLeft("cancelled")
	if _, err := s.Rewrite(bg, filepath.Join(dir, "new"), all, nil); err == nil {
		t.Error("wrote into the damaged log")
	}
	if _, err := s.Rewrite(bg, dir, all, nil); !errors.Is(err, fs.ErrExist) {
		t.Error(err)
	}
	noErr(t, os.MkdirAll(target+".partial", 0o700))
	if _, err := s.Rewrite(bg, target, all, nil); !errors.Is(err, fs.ErrExist) {
		t.Error(err)
	}
	noErr(t, os.Remove(target+".partial"))

	var kept []SalvagedRecord
	places := map[uint64]Location{}
	lost, err := s.Rewrite(bg, target, func(r SalvagedRecord) bool {
		if r.State != StateLive {
			t.Errorf("offered %+v", r)
		}
		if r.Seq == 7 {
			return false
		}
		kept = append(kept, r)
		return true
	}, func(r SalvagedRecord, loc Location) { places[r.Seq] = loc })
	noErr(t, err)
	if lost != 0 {
		t.Errorf("%d lost", lost)
	}
	if !slices.Equal(before, snapshot()) {
		t.Error("damaged log changed")
	}
	if len(kept) != 26 || s.Report().Live != 27 || s.Report().Released != 2 { // one is damaged
		t.Errorf("kept %d, %+v", len(kept), s.Report())
	}

	l, err = Open(target, Options{})
	noErr(t, err)
	defer l.Close()
	live := l.Live()
	if l.ID() == oldID || len(live) != len(kept) {
		t.Fatalf("ID %x, %d records", l.ID(), len(live))
	}
	for i, r := range live {
		b, err := l.Read(r.Location)
		if err != nil || !bytes.Equal(b, fill(1000, byte(kept[i].Seq-1))) || r.Header != kept[i].Header || places[kept[i].Seq] != r.Location {
			t.Errorf("record %d, once %d: %v", r.Seq, kept[i].Seq, err)
		}
	}
	if _, err := os.Lstat(target + ".partial"); err == nil {
		t.Error("partial directory left")
	}
}

// syncFailFS fails the nth sync.
type syncFailFS struct {
	fsys
	left int
}

type syncFailFile struct {
	file
	f *syncFailFS
}

func (f *syncFailFS) OpenFile(path string, flag int) (file, error) {
	fl, err := f.fsys.OpenFile(path, flag)
	return syncFailFile{fl, f}, err
}

func (f syncFailFile) Sync() error {
	if f.f.left--; f.f.left == 0 {
		return syscall.EIO
	}
	return f.file.Sync()
}

func TestSalvageRewriteFails(t *testing.T) {
	fs := newSimFS()
	l := mustOpen(t, fs, 4096, 1<<20)
	mustAppend(t, l, []byte("a"))
	noErr(t, l.Close())
	s := mustSalvage(t, fs)
	base := t.TempDir()
	for n := 1; n < 50; n++ {
		target := filepath.Join(base, fmt.Sprint(n))
		f := &syncFailFS{osFS{}, n}
		_, err := s.rewrite(bg, f, target, func(SalvagedRecord) bool { return true }, nil)
		_, partial := os.Lstat(target + ".partial")
		_, done := os.Lstat(target)
		if partial == nil || (err == nil) != (done == nil) {
			t.Fatalf("sync %d: %v, partial there: %v, target there: %v", n, err, partial == nil, done == nil)
		}
		if err == nil {
			if f.left <= 0 && n < 4 {
				t.Fatalf("sync %d failed unnoticed", n)
			}
			if f.left > 0 {
				return
			}
		}
	}
	t.Fatal("never succeeds")
}

func forgeFrame(logID, lsn uint64, payload string) []byte {
	b := make([]byte, frameHeaderSize)
	h := frameHeader{lsn: lsn, seq: lsn, length: uint32(len(payload)), payloadCRC: crc32.Checksum([]byte(payload), castagnoli), logID: logID}
	h.encode(b)
	return append(b, payload...)
}

// Copies of real frames have a lower LSN than the record they are in. These do
// not, and only the other rules keep them out.
func TestSalvageForgedFrames(t *testing.T) {
	for name, c := range map[string]struct {
		id, lsn uint64 // id is added to that of the log
		seq     uint64 // if not lsn
		payload bool   // damage the payload of the record, not its header
		last    bool   // the record is the last one in its segment
	}{
		"another log":        {id: 2, lsn: 3},
		"same LSN":           {lsn: 2},
		"too far ahead":      {lsn: 5},
		"impossible Seq":     {lsn: 3, seq: 4},
		"length is known":    {lsn: 3, payload: true},
		"beyond the segment": {lsn: 3, last: true},
	} {
		fs := newSimFS()
		l := mustOpen(t, fs, 1024, 1<<20)
		mustAppend(t, l, []byte("one"))
		size := 0
		if c.last {
			size = 500
		}
		// The ID is only known now.
		forged := forgeFrame(l.logID+c.id, c.lsn, "forged")
		if h, _ := decodeFrameHeader(forged); c.seq > 0 {
			h.seq = c.seq
			h.encode(forged)
		}
		loc := mustAppend(t, l, slices.Concat(fill(100, 0), forged, fill(100+size, 0)))
		if next := mustAppend(t, l, fill(100, '3')); (next.Segment == 2) != c.last {
			t.Fatal("setup")
		}
		noErr(t, l.Close())
		b := fs.get(seg1)
		if c.payload {
			b[loc.Offset] ^= 1
		} else {
			b[loc.Offset-frameHeaderSize] ^= 1
		}
		fs.set(seg1, b)
		s := mustSalvage(t, fs)
		got := salvaged(t, s)
		if seqs := slices.Sorted(maps.Keys(got)); !slices.Equal(seqs, []uint64{1, 3}) {
			t.Errorf("%s: found %v", name, seqs)
		} else if b, err := s.Read(got[3]); err != nil || !bytes.Equal(b, fill(100, '3')) {
			t.Errorf("%s: %q, %v", name, b, err)
		}
	}
}

// What is found without the segment's own header is only doubtful if the end of
// the segment before is not known either.
func TestSalvageAnchors(t *testing.T) {
	wreck := func(fs *simFS, id uint64) { // both headers and the first record
		b := fs.get("/wal/" + segName(id))
		clear(b[:segHeaderSize+frameHeaderSize])
		fs.set("/wal/"+segName(id), b)
		delete(fs.names, "/wal/"+relName(id))
	}
	for name, c := range map[string]struct {
		wreck    []uint64
		damage   func(fs *simFS)
		record   uint64 // second one of a wrecked segment
		doubtful bool
	}{
		"segment before is intact": {[]uint64{4}, func(*simFS) {}, 8, false},
		"its end is damaged": {[]uint64{4}, func(fs *simFS) {
			b := fs.get("/wal/" + segName(3))
			b[len(b)-1] ^= 1
			fs.set("/wal/"+segName(3), b)
		}, 8, true},
		"deleted earlier": {[]uint64{3}, func(fs *simFS) { delete(fs.names, "/wal/"+relName(2)) }, 6, true},
		"no headers at all": {[]uint64{3, 4, 5}, func(fs *simFS) {
			for _, n := range []string{segName(1), relName(1), relName(2)} {
				delete(fs.names, "/wal/"+n)
			}
		}, 6, true},
	} {
		fs := newSimFS()
		l := mustOpen(t, fs, 512, 1<<20)
		for i := range 10 { // two per segment
			mustAppend(t, l, fill(100, 'a'))
			if i == 7 {
				noErr(t, l.Release(3, 4)) // deletes segment 2
			}
		}
		noErr(t, l.Close())
		for _, id := range c.wreck {
			wreck(fs, id)
		}
		c.damage(fs)
		got, _ := examine(t, fs)
		if r, ok := got[c.record]; !ok || r.Doubtful != c.doubtful || r.State != StateUnknown {
			t.Errorf("%s: %v %+v", name, ok, r)
		}
	}
}

// Whatever shows that marks were lost must keep records from passing for live.
func TestSalvageLostMarks(t *testing.T) {
	base := newSimFS()
	l := mustOpen(t, base, 64<<10, 1<<20)
	for range 400 {
		mustAppend(t, l, nil)
	}
	for i := range 199 { // more than fit into the initial size
		noErr(t, l.Release(uint64(2*i+1)))
	}
	noErr(t, l.Close())
	rel := "/wal/" + relName(1)
	for name, damage := range map[string]func(b []byte) []byte{
		"hole":                 func(b []byte) []byte { clear(b[1024:2048]); return b },
		"hole in a small file": func(b []byte) []byte { clear(b[1024:2048]); return b[:4096] },
		"zeros at the end":     func(b []byte) []byte { clear(b[4096:]); return b },
		"too short":            func(b []byte) []byte { return b[:2048] },
		"cut within a mark":    func(b []byte) []byte { return b[:5000] },
		"flipped bit":          func(b []byte) []byte { b[1000] ^= 1; return b },
		"misplaced marks":      func(b []byte) []byte { copy(b[1024:1536], b[2048:]); return b },
		"dead mark":            func(b []byte) []byte { b[segHeaderSize] ^= 1; return b },
	} {
		fs := base.clone()
		fs.set(rel, damage(fs.get(rel)))
		got, rep := examine(t, fs)
		if len(got) != 400 || rep.Live != 0 || rep.Unknown < 201 || len(rep.Damage) != 1 {
			t.Errorf("%s: %+v", name, rep)
		}
	}
	if _, rep := examine(t, base); rep.Live != 201 || rep.Unknown != 0 {
		t.Errorf("intact: %+v", rep)
	}
}

// How much a damaged end may have held is estimated from its size.
func TestSalvageDamagedEnd(t *testing.T) {
	fs := newSimFS()
	l := mustOpen(t, fs, 4096, 1<<20)
	loc := mustAppend(t, l, nil)
	for range 3 {
		mustAppend(t, l, fill(100, 'a'))
	}
	noErr(t, l.Close())
	delete(fs.names, "/wal/synced")
	b := fs.get(seg1)
	clear(b[loc.Offset:])
	fs.set(seg1, b)
	// 540 bytes have room for 7 records, the last of them torn.
	if _, rep := examine(t, fs); !slices.Equal(rep.Missing, []SeqRange{{2, 8}}) || rep.Live != 1 {
		t.Errorf("%+v", rep)
	}
}

// A file that was cut off does not tell how long it was. The next number known
// from elsewhere is the limit.
func TestSalvageCutSegment(t *testing.T) {
	base := newSimFS()
	l := mustOpen(t, base, 1024, 1<<20)
	for range 15 { // five per segment
		mustAppend(t, l, fill(100, 'a'))
	}
	noErr(t, l.Close())
	wal1, wal2 := base.get(seg1), base.get("/wal/"+segName(2))
	clear(wal2[:segHeaderSize+180]) // with its first record
	for name, c := range map[string]struct {
		size int
		want SeqRange
	}{
		"in a record":      {segHeaderSize + 300, SeqRange{3, 6}},
		"between records":  {segHeaderSize + 180, SeqRange{2, 6}},
		"nothing cut":      {len(wal1), SeqRange{6, 6}},
		"only header left": {segHeaderSize, SeqRange{1, 6}},
	} {
		fs := base.clone()
		fs.set(seg1, slices.Clone(wal1[:c.size]))
		fs.set("/wal/"+segName(2), slices.Clone(wal2))
		delete(fs.names, "/wal/"+relName(2))
		got, rep := examine(t, fs)
		if name == "in a record" { // its header is there
			if len(rep.Damaged) != 1 || rep.Damaged[0].Seq != 2 {
				t.Errorf("%s: %+v", name, rep)
			}
		}
		if !slices.Equal(rep.Missing, []SeqRange{c.want}) || !rep.SyncedLoss || got[7].Seq != 7 {
			t.Errorf("%s: %+v", name, rep)
		}
		// The same without any later header.
		delete(fs.names, "/wal/"+segName(3))
		delete(fs.names, "/wal/"+relName(3))
		delete(fs.names, "/wal/synced")
		if _, rep := examine(t, fs); !slices.Equal(rep.Missing, []SeqRange{c.want}) {
			t.Errorf("%s, no later header: %+v", name, rep)
		}
		fs.set("/wal/"+segName(2), nil)
		if _, rep := examine(t, fs); len(rep.Missing) != 1 || rep.Missing[0] != (SeqRange{c.want.First, math.MaxUint64}) {
			t.Errorf("%s, nothing later: %+v", name, rep)
		}
	}
}

// A dead segment is never the newest one.
func TestSalvageDeadSegmentIsLast(t *testing.T) {
	fs := newSimFS()
	l := mustOpen(t, fs, 512, 1<<20)
	for range 3 {
		mustAppend(t, l, fill(300, 'a'))
	}
	noErr(t, l.Release(2))
	noErr(t, l.Close())
	for _, n := range []string{segName(3), relName(3), "synced"} {
		delete(fs.names, "/wal/"+n)
	}
	if _, rep := examine(t, fs); len(rep.Missing) != 1 || rep.Missing[0].Last != math.MaxUint64 {
		t.Errorf("%+v", rep)
	}
}

// A power loss can bring back a deleted segment without its marks.
func TestSalvageResurrectedSegment(t *testing.T) {
	fs := newSimFS()
	l := mustOpen(t, fs, 512, 1<<20)
	mustAppend(t, l, fill(100, 'a'))
	mustAppend(t, l, fill(100, 'b'))
	mustAppend(t, l, fill(300, 'c')) // segment 2
	content := fs.get("/wal/" + segName(2))
	mustAppend(t, l, fill(300, 'd')) // segment 3
	noErr(t, l.Release(3))
	noErr(t, l.Relocate(bg, 1)) // segment 4
	noErr(t, l.Release(4))
	noErr(t, l.Close())
	if fs.names["/wal/"+relName(2)] != nil {
		t.Fatal("setup")
	}
	for _, b := range [][]byte{content, content[:200], content[:100]} {
		fs.set("/wal/"+segName(2), slices.Clone(b))
		got, rep := examine(t, fs)
		if _, found := got[3]; found != (len(b) == len(content)) || got[3].State != StateUnknown || got[1].State != StateLive || got[2].State != StateLive {
			t.Errorf("%d bytes: %+v", len(b), got)
		}
		if len(rep.Missing) != 0 {
			t.Errorf("%d bytes: nothing of value is missing: %+v", len(b), rep.Missing)
		}
	}
}

// hugeFS makes files look large without storing them.
type hugeFS struct {
	fsys
	size int64
}

type hugeFile struct {
	file
	size int64
}

func (h hugeFS) OpenFile(path string, flag int) (file, error) {
	f, err := h.fsys.OpenFile(path, flag)
	if err != nil {
		return nil, err
	}
	return hugeFile{f, h.size}, nil
}

func (h hugeFile) Size() (int64, error) { return h.size, nil }

func (h hugeFile) ReadAt(p []byte, off int64) (int, error) {
	if n, err := h.file.ReadAt(p, off); err != nil && err != io.EOF {
		return n, err
	} else {
		clear(p[n:])
	}
	return len(p), nil
}

// Damaged sizes, counts and names must not decide how much memory is used.
func TestSalvageMemory(t *testing.T) {
	measure := func(name string, budget uint64, fn func()) {
		t.Helper()
		var before, after runtime.MemStats
		runtime.ReadMemStats(&before)
		fn()
		runtime.ReadMemStats(&after)
		if n := after.TotalAlloc - before.TotalAlloc; n > budget {
			t.Errorf("%s: allocated %d MiB", name, n>>20)
		}
	}
	base := newSimFS()
	l := mustOpen(t, base, 4096, 1<<20)
	mustAppend(t, l, []byte("a"))
	mustAppend(t, l, []byte("b"))
	noErr(t, l.Release(1))
	noErr(t, l.Close())
	high := func(ext string) string { return "/wal/fffffffffffffff0" + ext }

	for _, gaps := range []uint32{1 << 20, 1 << 23, 1 << 24, 1 << 29, 1<<32 - 1} {
		for _, ext := range []string{".wal", ".rel"} {
			fs := base.clone()
			b := fs.get(strings.TrimSuffix(seg1, ".wal") + ext)
			le.PutUint32(b[56:], gaps)
			fs.set(high(ext), b)
			// With the name and size out of the way, only the fixed limit is left.
			for _, size := range []int64{0, 208 << 20} {
				if size > 0 && gaps != 1<<23 {
					continue // slow, and only this one fits into the size
				}
				measure(fmt.Sprintf("%d gaps in %s, size %d", gaps, ext, size), 32<<20, func() {
					var f fsys = fs
					if size > 0 {
						f = hugeFS{fs, size}
					}
					if got, _ := examine(t, f); len(got) != 2 {
						t.Errorf("%d gaps in %s: found %d", gaps, ext, len(got))
					}
				})
			}
		}
	}

	// Every other record is damaged, as is every mark.
	fs := base.clone()
	n := 2*salvageMaxList + 10
	b := fs.get(seg1)[:segHeaderSize]
	for i := range n {
		b = append(b, forgeFrame(l.ID(), uint64(i+1), "")...)
		b[len(b)-frameHeaderSize] ^= byte(1 - i%2)
	}
	fs.set(seg1, b)
	measure("scattered damage", 160<<20, func() {
		s := mustSalvage(t, fs)
		defer s.Close()
		if r := s.Report(); r.Live != n/2 || !r.Truncated || len(r.Damage) != salvageMaxList || len(r.Missing) != salvageMaxList {
			t.Errorf("%d live, %d damaged, %d missing", r.Live, len(r.Damage), len(r.Missing))
		}
	})
	limited := func(fs *simFS) (*Salvage, error) {
		return OpenSalvage("/wal", SalvageOptions{fs: readOnlyFS{fs, t}, MaxItems: 1000})
	}
	b = b[:segHeaderSize]
	for i := range 2000 { // intact ones do not count
		b = append(b, forgeFrame(l.ID(), uint64(i+1), "")...)
	}
	intact := base.clone()
	intact.set(seg1, b)
	s, err := limited(intact)
	noErr(t, err)
	if got := salvaged(t, s); len(got) != 2000 {
		t.Errorf("found %d", len(got))
	}
	noErr(t, s.Close())
	if _, err := limited(fs); !errors.Is(err, ErrSalvageLimit) || errors.Is(err, ErrCorrupt) || !strings.Contains(err.Error(), "more than 1000") {
		t.Errorf("records: %v", err)
	}
	one := base.clone() // damaged place
	one.set(rel(1), append(one.get(rel(1))[:relFirstMark], fill(3000*relSlotSize, 1)...))
	s, err = limited(one)
	noErr(t, err)
	noErr(t, s.Close())
	for name, mark := range map[string]func(i int) []byte{
		"good marks": func(i int) []byte { return relEntry{relReleased, uint64(2*i + 1), 1}.encode(1) },
		"bad marks": func(i int) []byte {
			if i%2 == 0 {
				return fill(relSlotSize, 1)
			}
			return relEntry{relReleased, uint64(i/2 + 1), 1}.encode(1)
		},
	} {
		fs := base.clone()
		b := fs.get("/wal/" + relName(1))[:relFirstMark]
		for i := range 3000 {
			b = append(b, mark(i)...)
		}
		fs.set("/wal/"+relName(1), b)
		if _, err := limited(fs); !errors.Is(err, ErrSalvageLimit) {
			t.Errorf("%s: %v", name, err)
		}
		s, err := OpenSalvage("/wal", SalvageOptions{fs: fs, MaxItems: 3100})
		if err != nil {
			t.Fatalf("%s, higher limit: %v", name, err)
		}
		noErr(t, s.Close())
	}
}

// The .rel file also says where a segment starts, which matters if the segment
// before is gone.
func TestSalvageAnchorInMarks(t *testing.T) {
	fs := newSimFS()
	l := mustOpen(t, fs, 1024, 1<<20)
	mustAppend(t, l, fill(800, 'x'))
	old := mustAppend(t, l, fill(300, 'o')) // segment 2, soon deleted
	copied := fs.get("/wal/" + segName(2))
	mustAppend(t, l, fill(400, 'x'))
	loc := mustAppend(t, l, copied[segHeaderSize:]) // starts segment 3
	mustAppend(t, l, []byte("real"))
	noErr(t, l.Release(old.Seq, old.Seq+1))
	noErr(t, l.Close())
	if loc.Segment != 3 || fs.names["/wal/"+segName(2)] != nil {
		t.Fatal("setup")
	}
	delete(fs.names, "/wal/"+relName(2))
	b := fs.get("/wal/" + segName(3))
	clear(b[:segHeaderSize+frameHeaderSize])
	fs.set("/wal/"+segName(3), b)
	got, _ := examine(t, fs)
	if seqs := slices.Sorted(maps.Keys(got)); !slices.Equal(seqs, []uint64{1, loc.Seq + 1}) || got[loc.Seq+1].State != StateLive {
		t.Errorf("%+v", got)
	}
}
