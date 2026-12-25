package wal

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"maps"
	"math"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"syscall"
	"testing"
	"time"
)

// plainLog has n records of the given size, all durable.
func plainLog(t testing.TB, seg int64, n, size int) (*simFS, *Log) {
	t.Helper()
	fs := newSimFS()
	l := mustOpen(t, fs, seg, 1<<30)
	for i := range n {
		mustAppend(t, l, fill(size, byte(i)))
	}
	return fs, l
}

func flip(fs *simFS, path string, at int) {
	b := fs.get(path)
	b[at] ^= 1
	fs.set(path, b)
}

func wal(id uint64) string { return "/wal/" + segName(id) }
func rel(id uint64) string { return "/wal/" + relName(id) }

func seqs(got map[uint64]SalvagedRecord) (out []uint64) {
	for q := range got {
		out = append(out, q)
	}
	slices.Sort(out)
	return out
}

// A mark for a Seq above everything found: the records before it existed.
func TestSalvageMarksProveLoss(t *testing.T) {
	fs, l := plainLog(t, 64<<10, 5, 100)
	noErr(t, l.Sync(bg))
	for range 5 {
		mustAppend(t, l, fill(100, 'b'))
	}
	noErr(t, l.Release(9))
	l.background.Wait()
	fs.processCrash()
	fs.set(seg1, fs.get(seg1)[:segHeaderSize+5*180])
	_, rep := examine(t, fs)
	if !slices.Equal(rep.Missing, []SeqRange{{6, 8}}) || rep.SyncedLoss {
		t.Errorf("%+v", rep)
	}
}

// The only copy of a relocated record is gone, and so is its first segment. The
// mark there still has its Seq.
func TestSalvageMovedRecordGone(t *testing.T) {
	fs, l := plainLog(t, 1024, 5, 100)
	mustAppend(t, l, fill(100, 's')) // segment 2
	noErr(t, l.Relocate(bg, 2))
	noErr(t, l.Release(1, 3, 4, 5)) // deletes segment 1
	noErr(t, l.Sync(bg))
	l.background.Wait()
	if fs.names[seg1] != nil {
		t.Fatal("setup")
	}
	damaged := fs.clone()
	delete(damaged.names, "/wal/synced")
	b := damaged.get(wal(2))
	clear(b[segHeaderSize+180:][:180])
	damaged.set(wal(2), b)
	if got, rep := examine(t, damaged); !slices.Equal(seqs(got), []uint64{6}) || !slices.Equal(rep.Missing, []SeqRange{{2, 2}, {7, 9}}) || !rep.SyncedLoss {
		t.Errorf("%v %+v", seqs(got), rep)
	}

	// Once it was released with its segment, there is nothing to report.
	fs, l = plainLog(t, 1024, 5, 100)
	mustAppend(t, l, fill(100, 's')) // segment 2
	noErr(t, l.Relocate(bg, 2))
	mustAppend(t, l, fill(800, 't')) // segment 3
	noErr(t, l.Release(1, 3, 4, 5))
	noErr(t, l.Release(2, 6))
	noErr(t, l.Close())
	if fs.names[wal(2)] != nil || fs.names[rel(1)] == nil {
		t.Fatal("setup")
	}
	if _, rep := examine(t, fs); len(rep.Missing)+len(rep.Damage) != 0 {
		t.Errorf("%+v", rep)
	}
	// Not even if the mark for it is gone, as long as that for the segment is not.
	b = fs.get(rel(2))
	clear(b[relFirstMark:])
	fs.set(rel(2), b)
	if _, rep := examine(t, fs); len(rep.Missing) != 0 {
		t.Errorf("%+v", rep)
	}
}

// The files of a segment contradict each other: it is gone, or shorter than it
// was, and its marks are damaged or do not say that it was dead. A release that
// was only noted there may be lost.
func TestSalvageStaleMarks(t *testing.T) {
	fs := newSimFS()
	l := mustOpen(t, fs, 1024, 1<<30)
	r := mustAppend(t, l, fill(300, 'r'))
	mustAppend(t, l, fill(300, 'x'))
	mustAppend(t, l, fill(400, 's')) // segment 2
	fs.onSync = func(string) error { return syscall.EIO }
	if l.Relocate(bg, r.Seq) == nil {
		t.Fatal("setup")
	}
	fs.heal()
	old := fs.get(rel(1))
	noErr(t, l.Release(1, 2)) // deletes segment 1
	fs.processCrash()
	if got, _ := examine(t, fs.clone()); fs.names[seg1] != nil || got[1].State != StateReleased {
		t.Fatalf("setup: %+v", got)
	}
	fs.set(rel(1), old)
	if got, _ := examine(t, fs); got[1].State != StateUnknown || got[1].Why == "" {
		t.Errorf("older marks: %+v", got[1])
	}

	fs = newSimFS()
	l = mustOpen(t, fs, 1024, 1<<30)
	mustAppend(t, l, fill(300, 'x'))
	r = mustAppend(t, l, fill(300, 'r'))
	mustAppend(t, l, fill(800, 's')) // segment 2
	mustAppend(t, l, fill(300, 't')) // segment 3
	fs.onSync = func(string) error { return syscall.EIO }
	if l.Relocate(bg, r.Seq) == nil {
		t.Fatal("setup")
	}
	fs.heal()
	noErr(t, l.Release(r.Seq))
	fs.processCrash()
	flip(fs, rel(1), relFirstMark)
	fs.set(seg1, fs.get(seg1)[:segHeaderSize+380]) // just before the released one
	flip(fs, wal(2), 20)
	flip(fs, rel(2), 20)
	if got, _ := examine(t, fs); got[r.Seq].State != StateUnknown {
		t.Errorf("cut segment: %+v", got[r.Seq])
	}
}

// One block of a file is written to the wrong place in it. That destroys what
// was there, but nothing else.
func TestSalvageMisplacedBlock(t *testing.T) {
	const block = 512
	for _, size := range []int{0, 20, 100, 500} {
		base, l := plainLog(t, 64<<10, 10<<10/(80+size), size)
		noErr(t, l.Close())
		orig := base.get(seg1)
		frames := trueFrames(map[string][]byte{seg1: orig})
		for to := 0; to+block <= len(orig); to += block {
			for from := 0; from+block <= len(orig); from += block {
				b := slices.Clone(orig)
				copy(b[to:to+block], orig[from:])
				fs := base.clone()
				fs.set(seg1, b)
				got, rep := examine(t, fs)
				for _, f := range frames {
					_, ok := got[f.seq]
					if !ok && bytes.Equal(b[f.off:f.end], orig[f.off:f.end]) {
						t.Errorf("size %d, block %d over %d: record %d hidden", size, from/block, to/block, f.seq)
					}
					if !ok && !slices.ContainsFunc(rep.Missing, func(r SeqRange) bool { return r.First <= f.seq && f.seq <= r.Last }) &&
						!slices.ContainsFunc(rep.Damaged, func(r SalvagedRecord) bool { return r.Seq == f.seq }) {
						t.Errorf("size %d, block %d over %d: loss of %d not reported", size, from/block, to/block, f.seq)
					}
				}
				for _, d := range rep.Damage { // what is found twice is not damage
					if from != to && d.Path == seg1 && (d.Offset+d.Length < int64(to) || d.Offset > int64(to+block)) {
						t.Errorf("size %d, block %d over %d: damage at %d+%d", size, from/block, to/block, d.Offset, d.Length)
					}
				}
				if t.Failed() {
					return
				}
			}
		}
	}
}

// Records 3 and 4 follow after a copy of 4, and 3 is preceded by a copy of only
// its header.
func TestSalvageLateRecords(t *testing.T) {
	fs, l := plainLog(t, 64<<10, 10, 200)
	noErr(t, l.Close())
	at := func(seq int) int { return segHeaderSize + (seq-1)*280 }
	orig := fs.get(seg1)
	bad := slices.Clone(orig[at(3):at(4)])
	bad[100] ^= 1
	fs.set(seg1, slices.Concat(orig[:at(2)], fill(280, 0), orig[at(4):at(5)], bad, orig[at(3):]))
	got, rep := examine(t, fs)
	if !slices.Equal(seqs(got), []uint64{1, 3, 4, 5, 6, 7, 8, 9, 10}) || !slices.Equal(rep.Missing, []SeqRange{{2, 2}}) || len(rep.Damaged) != 0 {
		t.Errorf("%v %+v", seqs(got), rep)
	}
	if !slices.Equal(rep.Damage, []Damage{{seg1, int64(at(2)), 280, "invalid record"}, {seg1, int64(at(4)), 280, "damaged record payload"}}) {
		t.Errorf("%+v", rep.Damage)
	}
}

// Without any header the first record is still the first one, and what is lower
// than its LSN is neither missing nor accepted from within a payload.
func TestSalvageNoHeaders(t *testing.T) {
	fs, l := plainLog(t, 1024, 3, 100)
	noErr(t, l.Close())
	l = mustOpen(t, fs, 1024, 1<<20) // LSNs jump
	old := mustAppend(t, l, fill(300, 'o'))
	stored := fs.get(wal(old.Segment))[segHeaderSize:]
	mustAppend(t, l, fill(500, 'x'))
	first := mustAppend(t, l, fill(100, 'a')) // segment 3
	mustAppend(t, l, fill(100, 'b'))
	c := mustAppend(t, l, stored)
	last := mustAppend(t, l, []byte("last"))
	noErr(t, l.Release(old.Seq, old.Seq+1))
	noErr(t, l.Close())
	if first.Segment != old.Segment+1 || last.Segment != first.Segment || fs.names[wal(old.Segment)] != nil {
		t.Fatal("setup")
	}
	delete(fs.names, rel(first.Segment))
	b := fs.get(wal(first.Segment))
	clear(b[:segHeaderSize])
	fs.set(wal(first.Segment), b)
	b = slices.Clone(b)
	if got, rep := examine(t, fs); len(got) != 7 || got[first.Seq].Doubtful || len(rep.Missing) != 0 {
		t.Errorf("%v %+v", seqs(got), rep)
	}
	delete(fs.names, rel(old.Segment))   // nor is the end of the one before known
	clear(b[:first.Offset+first.Length]) // now the first one is gone
	b[c.Offset-1] ^= 1                   // and this one is searched
	fs.set(wal(first.Segment), b)
	if got, _ := examine(t, fs); !slices.Equal(seqs(got), []uint64{1, 2, 3, first.Seq + 1, last.Seq}) {
		t.Errorf("%v", seqs(got))
	}
}

// readCounter adds up the bytes read.
type readCounter struct {
	fsys
	n *int64
}

type readCounterFile struct {
	file
	n *int64
}

func (c readCounter) OpenFile(path string, flag int) (file, error) {
	f, err := c.fsys.OpenFile(path, flag)
	if err != nil {
		return nil, err
	}
	return readCounterFile{f, c.n}, nil
}

func (f readCounterFile) ReadAt(b []byte, off int64) (int, error) {
	*f.n += int64(len(b))
	return f.file.ReadAt(b, off)
}

// Every header is good and claims the rest of the file as its payload.
func TestSalvageOverlappingPayloads(t *testing.T) {
	base, l := plainLog(t, 64<<20, 1, 0)
	noErr(t, l.Close())
	b := append(base.get(seg1)[:segHeaderSize], fill(80, 1)...) // first one destroyed
	n := 4 << 20 / 80
	for i := range n {
		h := frameHeader{lsn: uint64(i + 2), seq: uint64(i + 2), length: uint32((n - i - 1) * 80), payloadCRC: 1, logID: l.logID}
		f := make([]byte, 80)
		h.encode(f)
		b = append(b, f...)
	}
	base.set(seg1, b)
	read := int64(0)
	_, rep := examine(t, readCounter{base, &read})
	if len(rep.Damaged) != n-1 { // the last one has no payload, and the wrong checksum
		if len(rep.Damaged) != n {
			t.Errorf("%d damaged", len(rep.Damaged))
		}
	}
	if !slices.ContainsFunc(rep.Damage, func(d Damage) bool { return strings.Contains(d.Reason, "too many") }) {
		t.Errorf("%+v", rep.Damage)
	}
	if limit := 20 * int64(len(b)); read > limit {
		t.Errorf("read %d bytes of a file of %d", read, len(b))
	}
}

func smallLog(t *testing.T, dir string) uint64 {
	t.Helper()
	l, err := Open(dir, Options{SegmentSize: 4096})
	noErr(t, err)
	for i := range 5 {
		mustAppend(t, l, fill(1000, byte(i)))
	}
	noErr(t, l.Close())
	return l.ID()
}

func TestSalvageSpecialFiles(t *testing.T) {
	for _, name := range []string{segName(9), relName(1), "synced", "lock"} {
		for kind, create := range map[string]func(p string) error{
			"pipe":   func(p string) error { return syscall.Mkfifo(p, 0o600) },
			"dir":    func(p string) error { return os.Mkdir(p, 0o700) },
			"loop":   func(p string) error { return os.Symlink(name, p) },
			"device": func(p string) error { return os.Symlink("/dev/zero", p) },
		} {
			dir := filepath.Join(t.TempDir(), "wal")
			smallLog(t, dir)
			p := filepath.Join(dir, name)
			if err := os.Remove(p); err != nil && !errors.Is(err, fs.ErrNotExist) {
				t.Fatal(err)
			}
			noErr(t, create(p))
			done := make(chan error, 1)
			go func() {
				s, err := OpenSalvage(dir)
				if err == nil {
					if r := s.Report(); r.Live+r.Unknown != 5 || len(r.Damage) == 0 {
						err = fmt.Errorf("%+v", r)
					}
					s.Close()
				} else if name == "lock" {
					err = nil // nobody can tell whether the log is in use
				}
				done <- err
			}()
			select {
			case err := <-done:
				if err != nil {
					t.Errorf("%s is a %s: %v", name, kind, err)
				}
			case <-time.After(20 * time.Second):
				t.Fatalf("%s is a %s: hangs", name, kind)
			}
		}
	}
}

// The header knows better than the name which segment a file belongs to.
func TestSalvageRenamed(t *testing.T) {
	base, l := plainLog(t, 512, 8, 100) // two per segment
	noErr(t, l.Release(3))
	noErr(t, l.Close())
	copyTo := func(fs *simFS, from, to string) { fs.set(to, base.get(from)) }
	for name, c := range map[string]struct {
		change func(fs *simFS)
		want   []uint64
		state3 State
		reason string
	}{
		"both files": {func(fs *simFS) {
			copyTo(fs, wal(2), wal(9))
			copyTo(fs, rel(2), rel(9))
			delete(fs.names, wal(2))
			delete(fs.names, rel(2))
		}, []uint64{1, 2, 3, 4, 5, 6, 7, 8}, StateReleased, "wrong name"},
		"swapped": {func(fs *simFS) {
			copyTo(fs, wal(2), wal(3))
			copyTo(fs, wal(3), wal(2))
			copyTo(fs, rel(2), rel(3))
			copyTo(fs, rel(3), rel(2))
		}, []uint64{1, 2, 3, 4, 5, 6, 7, 8}, StateReleased, "wrong name"},
		"over another one": {func(fs *simFS) {
			copyTo(fs, wal(2), wal(3))
			delete(fs.names, wal(2))
		}, []uint64{1, 2, 3, 4, 7, 8}, StateReleased, "wrong name"},
		"marks copied over others": {func(fs *simFS) { copyTo(fs, rel(1), rel(2)) },
			[]uint64{1, 2, 3, 4, 5, 6, 7, 8}, StateUnknown, "invalid header"},
		"three names, one place": {func(fs *simFS) {
			copyTo(fs, wal(3), wal(2)) // stays, as segment 3 is there
			copyTo(fs, wal(2), wal(7))
			copyTo(fs, wal(2), wal(8))
		}, []uint64{1, 2, 5, 6, 7, 8}, 0, "invalid segment header"},
	} {
		fs := base.clone()
		c.change(fs)
		got, rep := examine(t, fs)
		if name == "three names, one place" {
			// That of segment 2 is found; one of its copies and that of 3 are not used.
			if !slices.Equal(seqs(got), []uint64{1, 2, 3, 4, 5, 6, 7, 8}) || !strings.Contains(fmt.Sprint(rep.Damage), "ignored, one more file of segment 3") {
				t.Errorf("%s: %v %+v", name, seqs(got), rep.Damage)
			}
			continue
		}
		if !slices.Equal(seqs(got), c.want) || got[3].State != c.state3 {
			t.Errorf("%s: %v, %+v", name, seqs(got), got[3])
		}
		if !strings.Contains(fmt.Sprint(rep.Damage), c.reason) {
			t.Errorf("%s: %+v", name, rep.Damage)
		}
	}
}

// The first block of a segment is replaced by one with a stored copy of an older
// segment. Its header must not make the file pass for that one.
func TestSalvageStrayHeader(t *testing.T) {
	fs, l := plainLog(t, 1024, 6, 100)
	loc := mustAppend(t, l, fs.get(seg1)[:600])
	last := mustAppend(t, l, []byte("last"))
	noErr(t, l.Release(1, 2, 3, 4, 5)) // deletes segment 1
	noErr(t, l.Close())
	if fs.names[seg1] != nil || loc.Segment != 2 || last.Segment != 2 {
		t.Fatal("setup")
	}
	b := fs.get(wal(2))
	copy(b[:600], b[loc.Offset:])
	fs.set(wal(2), b)
	got, rep := examine(t, fs)
	if !slices.Equal(seqs(got), []uint64{last.Seq}) || got[last.Seq].State != StateLive {
		t.Errorf("%+v %+v", got, rep)
	}
}

// Files of another log must neither hide this one nor add their marks to it.
func TestSalvageOtherLog(t *testing.T) {
	a, l := plainLog(t, 512, 8, 100)
	noErr(t, l.Close())
	b, l := plainLog(t, 512, 8, 100)
	noErr(t, l.Relocate(bg, 1))
	noErr(t, l.Release(2, 3, 4))
	l.background.Wait()
	marks := b.get(rel(2))
	copy(marks[segHeaderSize:], relEntry{kind: relDead}.encode(2))
	copy(marks[relFirstMark:], relEntry{relReleased, 3, 2}.encode(2))
	copy(marks[relFirstMark+relSlotSize:], relEntry{relMoved, 1000, 1}.encode(2))
	for _, header := range []string{"intact", "damaged"} {
		fs := a.clone()
		fs.set(rel(2), slices.Clone(marks))
		if header == "damaged" {
			flip(fs, rel(2), 20)
		}
		got, rep := examine(t, fs)
		if len(got) != 8 || rep.Released != 0 || got[3].State != StateUnknown || got[3].Why != "release marks are damaged" ||
			rep.Live != 6 || len(rep.Missing) != 0 || rep.SyncedLoss {
			t.Errorf("%s header: %+v %+v", header, got[3], rep)
		}
		// Were the segment dead, this would be no loss.
		seg := fs.get(wal(2))
		clear(seg[segHeaderSize:][:180])
		fs.set(wal(2), seg)
		if _, rep := examine(t, fs); !slices.Equal(rep.Missing, []SeqRange{{3, 3}}) || !rep.SyncedLoss {
			t.Errorf("%s header: %+v", header, rep)
		}
	}

	// Without any intact header, the hint does not outweigh the frames.
	one, l := plainLog(t, 4096, 8, 100)
	noErr(t, l.Close())
	fs := one.clone()
	fs.set("/wal/synced", a.get("/wal/synced"))
	flip(fs, wal(1), 20)
	flip(fs, rel(1), 20)
	if got, rep := examine(t, fs); len(got) != 8 || rep.ID != l.ID() {
		t.Errorf("foreign hint: %+v", rep)
	}
	// But frames of another log in a payload do not outweigh the hint.
	fs = newSimFS()
	l = mustOpen(t, fs, 4096, 1<<20)
	mustAppend(t, l, one.get(wal(1)))
	mustAppend(t, l, []byte("x"))
	noErr(t, l.Close())
	c := fs.get(wal(1))
	clear(c[:segHeaderSize+frameHeaderSize])
	fs.set(wal(1), c)
	delete(fs.names, rel(1))
	if got, rep := examine(t, fs); rep.ID != l.ID() || !slices.Equal(seqs(got), []uint64{2}) {
		t.Errorf("foreign frames in a payload: %v %+v", seqs(got), rep)
	}
}

// Each header alone tells how far the segment before was durable, and which
// segments were deleted on purpose.
func TestSalvageHeaderEvidence(t *testing.T) {
	base, l := plainLog(t, 512, 7, 100)
	noErr(t, l.Release(1, 2, 3, 4)) // deletes 1 and 2
	mustAppend(t, l, fill(300, 'x'))
	mustAppend(t, l, fill(300, 'x')) // segment 6 explains that
	l.background.Wait()
	noErr(t, l.Close())
	l = mustOpen(t, base, 512, 1<<20) // removes their marks
	noErr(t, l.Close())
	delete(base.names, "/wal/synced")
	if base.names[rel(1)] != nil || base.names[rel(2)] != nil {
		t.Fatalf("setup: %v", slices.Sorted(maps.Keys(base.names)))
	}
	for id := uint64(4); id <= 9; id++ { // only segment 3 and the newest are left
		if base.names[wal(id+1)] != nil {
			delete(base.names, wal(id))
			delete(base.names, rel(id))
			continue
		}
		last := base.get(wal(id))
		h, _, _ := decodeSegHeader(last, segMagic)
		base.set(wal(id), last[:h.size()]) // its records would tell as well
		for _, broken := range []string{wal(id), rel(id)} {
			fs := base.clone()
			flip(fs, broken, 20)
			_, rep := examine(t, fs)
			if !rep.SyncedLoss || len(rep.Missing) == 0 || rep.Missing[0].First != 7 {
				t.Errorf("without %s: %+v", broken, rep)
			}
			if slices.ContainsFunc(rep.Damage, func(d Damage) bool { return d.Path == wal(1) || d.Path == wal(2) }) {
				t.Errorf("without %s: %+v", broken, rep.Damage)
			}
		}
		break
	}

	// A good checksum over nonsense is damage as well.
	base, l = plainLog(t, 512, 4, 100)
	noErr(t, l.Close())
	for name, change := range map[string]func(h *segHeader){
		"low":   func(h *segHeader) { h.low = 9 },
		"first": func(h *segHeader) { h.first = h.prevLast },
		"huge":  func(h *segHeader) { h.first = math.MaxUint64 },
	} {
		fs := base.clone()
		b := fs.get(wal(2))
		h, _, _ := decodeSegHeader(b, segMagic)
		change(&h)
		copy(b, h.encode(segMagic))
		fs.set(wal(2), b)
		if got, rep := examine(t, fs); len(got) != 4 || !slices.Contains(rep.Damage, Damage{wal(2), 0, segHeaderSize, "invalid segment header"}) {
			t.Errorf("%s: %v %+v", name, seqs(got), rep.Damage)
		}
	}
}

func TestSalvageLossDetails(t *testing.T) {
	// Damage to what had not been synced is no loss of synced data.
	fs, l := plainLog(t, 4096, 2, 100)
	noErr(t, l.Sync(bg))
	mustAppend(t, l, fill(100, 'c'))
	mustAppend(t, l, fill(100, 'd'))
	l.background.Wait()
	fs.processCrash()
	flip(fs, seg1, segHeaderSize+2*180+90)
	if _, rep := examine(t, fs); len(rep.Damaged) != 1 || rep.SyncedLoss {
		t.Errorf("%+v", rep)
	}
	// The loss of a released record is none at all.
	fs, l = plainLog(t, 4096, 4, 100)
	noErr(t, l.Release(2))
	noErr(t, l.Close())
	b := fs.get(seg1)
	clear(b[segHeaderSize+180:][:2*180])
	fs.set(seg1, b)
	if _, rep := examine(t, fs); !slices.Equal(rep.Missing, []SeqRange{{3, 3}}) {
		t.Errorf("%+v", rep)
	}
	// Nothing says whether there were segments before the first one left.
	fs, l = plainLog(t, 512, 6, 100)
	noErr(t, l.Close())
	for _, p := range []string{wal(1), rel(1), wal(2), rel(2), rel(3), "/wal/synced"} {
		delete(fs.names, p)
	}
	b = fs.get(wal(3))
	clear(b[:segHeaderSize])
	fs.set(wal(3), b)
	if _, rep := examine(t, fs); !slices.Equal(rep.Missing, []SeqRange{{1, 4}}) {
		t.Errorf("%+v", rep)
	}
	// Sizes that no log has.
	fs, l = plainLog(t, 4096, 3, 100)
	noErr(t, l.Close())
	for _, p := range []string{seg1, rel(1)} {
		h := &hugeOne{fs, p}
		if got, rep := examine(t, h); len(got) != 3 || !slices.ContainsFunc(rep.Damage, func(d Damage) bool {
			return d.Path == p && d.Offset == salvageMaxFile && strings.Contains(d.Reason, "too large")
		}) {
			t.Errorf("%s: %+v", p, rep)
		}
	}
	// Numbers that no log has.
	broken := fs.clone()
	broken.set("/wal/synced", encodeSynced(l.logID, math.MaxUint64))
	if _, rep := examine(t, broken); !slices.Equal(rep.Damage, []Damage{{"/wal/synced", 0, syncedSize, "invalid contents"}}) || len(rep.Missing) != 0 {
		t.Errorf("%+v", rep)
	}
	for _, e := range []relEntry{{relReleased, 1, math.MaxUint64}, {relReleased, 1, 0}, {relReleased, 0, 3}, {relMoved, math.MaxUint64, 1}} {
		broken := fs.clone()
		b := broken.get(rel(1))
		copy(b[relFirstMark:], e.encode(1))
		broken.set(rel(1), b)
		if _, rep := examine(t, broken); !slices.Equal(rep.Damage, []Damage{{rel(1), relFirstMark, relSlotSize, "damaged release mark"}}) || rep.Unknown != 3 || len(rep.Missing) != 0 {
			t.Errorf("%+v: %+v", e, rep)
		}
	}
	// A record can be marked twice, but not in the same way.
	twice := fs.clone()
	b = twice.get(rel(1))
	copy(b[relFirstMark:], relEntry{relMoved, 2, 1}.encode(1))
	copy(b[relFirstMark+relSlotSize:], relEntry{relReleased, 2, 1}.encode(1))
	twice.set(rel(1), b)
	if _, rep := examine(t, twice); rep.Released != 1 || rep.Live != 2 {
		t.Errorf("%+v", rep)
	}
	// Gaps take memory as well.
	h := segHeader{logID: l.logID, id: 1000, first: 100, prevLast: 99, low: 1}
	for i := range uint64(400) {
		h.absent = append(h.absent, idRange{first: 2 + 2*i, count: 1})
	}
	broken = fs.clone()
	broken.set(wal(h.id), h.encode(segMagic))
	examine(t, broken)
	defer func(n int) { salvageMaxItems = n }(salvageMaxItems)
	salvageMaxItems = 1000
	if _, err := openSalvage("/wal", broken); err == nil || !strings.Contains(err.Error(), "more than 1000") {
		t.Error(err)
	}

	s := &Salvage{maxPayload: 100 << 20}
	if n := s.segmentSize(); n != 100<<20+segHeaderSize+frameHeaderSize {
		t.Error(n)
	}
	s.maxPayload = maxSegmentSize
	if n := s.segmentSize(); n != maxSegmentSize {
		t.Error(n)
	}
}

// hugeOne makes one file look too large. What it would hold is not even read.
type hugeOne struct {
	fsys
	path string
}

type hugeOneFile struct{ hugeFile }

func (h *hugeOne) OpenFile(path string, flag int) (file, error) {
	f, err := h.fsys.OpenFile(path, flag)
	if err == nil && path == h.path {
		f = hugeOneFile{hugeFile{f, 8 << 30}}
	}
	return f, err
}

func (h hugeOneFile) ReadAt(p []byte, off int64) (int, error) {
	if off+int64(len(p)) > salvageMaxFile {
		return 0, errDead
	}
	return h.hugeFile.ReadAt(p, off)
}

// flakyFS fails to read a part of a file from the nth time on.
type flakyFS struct {
	fsys
	path     string
	from, to int64
	left     int
}

type flakyFile struct {
	file
	f *flakyFS
}

func (f *flakyFS) OpenFile(path string, flag int) (file, error) {
	fl, err := f.fsys.OpenFile(path, flag)
	if err != nil || path != f.path {
		return fl, err
	}
	return flakyFile{fl, f}, nil
}

func (f flakyFile) ReadAt(b []byte, off int64) (int, error) {
	if off < f.f.to && off+int64(len(b)) > f.f.from {
		if f.f.left--; f.f.left < 0 {
			return 0, syscall.EIO
		}
	}
	return f.file.ReadAt(b, off)
}

// What fails later costs only the records that are there, and is reported.
func TestSalvageFlaky(t *testing.T) {
	fs, l := plainLog(t, 64<<10, 60, 700)
	noErr(t, l.Close())
	base := t.TempDir()
	complete := false
	for left := 0; !complete; left++ {
		if left > 100 {
			t.Fatal("never complete")
		}
		s, err := openSalvage("/wal", readOnlyFS{&flakyFS{fs, seg1, 4096, 8192, left}, t})
		noErr(t, err)
		target := filepath.Join(base, fmt.Sprint(left))
		copied := map[uint64]bool{}
		noErr(t, s.rewrite(bg, osFS{}, target, func(SalvagedRecord) bool { return true },
			func(r SalvagedRecord, _ Location) { copied[r.Seq] = true }))
		rep := s.Report()
		for seq := uint64(1); seq <= 60; seq++ {
			lost := 0
			for _, r := range rep.Damaged {
				if r.Seq == seq {
					lost++
				}
			}
			if slices.ContainsFunc(rep.Missing, func(r SeqRange) bool { return r.First <= seq && seq <= r.Last }) {
				lost++
			}
			if lost > 1 || copied[seq] == (lost == 1) {
				t.Errorf("%d reads: record %d copied: %v, reported %d times", left, seq, copied[seq], lost)
			}
		}
		if len(copied) < 52 {
			t.Errorf("%d reads: %d records", left, len(copied))
		}
		if len(copied) < 60 && !rep.SyncedLoss {
			t.Errorf("%d reads: loss of synced data not reported", left)
		}
		complete = len(copied) == 60
		noErr(t, s.Close())
	}
}

// The header of a relocated copy turns into that of something else.
func TestSalvageCopyChanges(t *testing.T) {
	base, l := plainLog(t, 1024, 5, 100)
	loc := mustAppend(t, l, fill(100, 's'))
	noErr(t, l.Relocate(bg, 2))
	noErr(t, l.Close())
	frames := trueFrames(map[string][]byte{wal(2): base.get(wal(2))})
	f := frames[len(frames)-1]
	if f.seq != 2 {
		t.Fatal("setup")
	}
	for name, change := range map[string]func(b []byte){
		"another record": func(b []byte) { copy(b[f.off:f.end], b[loc.Offset-frameHeaderSize:]) },
		"garbage":        func(b []byte) { clear(b[f.off:f.end]) },
	} {
		fs := base.clone()
		s := mustSalvage(t, fs)
		b := fs.get(wal(2))
		change(b)
		fs.set(wal(2), b)
		_, err := s.file(s.segs[0]) // forget what was read of the other
		noErr(t, err)
		got := salvaged(t, s) // the older copy will do
		if r := got[2]; len(got) != 6 || r.Segment != 1 {
			t.Errorf("%s: %+v", name, r)
		} else if b, err := s.Read(r); err != nil || !bytes.Equal(b, fill(100, 1)) {
			t.Errorf("%s: %v", name, err)
		}
		fs.set(seg1, nil)
		_, err = s.file(s.segs[1])
		noErr(t, err)
		got = salvaged(t, s)
		if d := s.Report().Damaged; len(got) != 1 || len(d) != 5 || d[1].Seq != 2 {
			t.Errorf("%s: %v %+v", name, seqs(got), d)
		}
	}
}

// The older copy turns bad, and of the newer one there was only the header.
func TestSalvageLastCopyChanges(t *testing.T) {
	fs, l := plainLog(t, 1024, 5, 100)
	mustAppend(t, l, fill(100, 's'))
	noErr(t, l.Relocate(bg, 2))
	noErr(t, l.Close())
	b := fs.get(wal(2))
	flip(fs, wal(2), len(b)-1)
	s := mustSalvage(t, fs)
	if r := salvaged(t, s)[2]; r.Segment != 1 || len(s.Report().Damaged) != 0 {
		t.Fatalf("%+v", r)
	}
	b = fs.get(seg1)
	clear(b[segHeaderSize+180:][:180])
	fs.set(seg1, b)
	for range 2 {
		if got := salvaged(t, s); len(got) != 5 || len(s.Report().Damaged) != 1 || s.Report().Damaged[0].Seq != 2 {
			t.Errorf("%v %+v", seqs(got), s.Report())
		}
	}
}

func TestRewriteThroughLinks(t *testing.T) {
	base := t.TempDir()
	dir := filepath.Join(base, "wal")
	smallLog(t, dir)
	link, sub, dangling := filepath.Join(base, "link"), filepath.Join(base, "sub"), filepath.Join(base, "dangling")
	noErr(t, os.Symlink(dir, link))
	noErr(t, os.Mkdir(filepath.Join(dir, "sub"), 0o700))
	noErr(t, os.Symlink(filepath.Join(dir, "sub"), sub))
	noErr(t, os.Symlink(filepath.Join(dir, "later"), dangling))
	list := func() (out []string) {
		noErr(t, filepath.Walk(dir, func(p string, _ os.FileInfo, err error) error { out = append(out, p); return err }))
		return out
	}
	before := list()
	for _, c := range [][2]string{
		{dir, filepath.Join(dir, "new")}, {dir, filepath.Join(link, "new")}, {link, filepath.Join(dir, "new")},
		{dir, filepath.Join(link, "a", "b", "new")}, {dir, filepath.Join(sub, "new")}, {dir, filepath.Join(sub, "a", "new")},
		{dir, filepath.Join(dangling, "new")},
	} {
		s, err := OpenSalvage(c[0])
		noErr(t, err)
		if err := s.Rewrite(bg, c[1], func(SalvagedRecord) bool { return true }, nil); err == nil {
			t.Errorf("%s written while salvaging %s", c[1], c[0])
		}
		noErr(t, s.Close())
		if after := list(); !slices.Equal(before, after) {
			t.Fatalf("%v: damaged log has %v", c, after)
		}
	}
	noErr(t, os.Symlink(base, filepath.Join(dir, "sub", "out")))
	s, err := OpenSalvage(dir)
	noErr(t, err)
	defer s.Close()
	noErr(t, s.Rewrite(bg, filepath.Join(dir, "sub", "out", "new"), func(SalvagedRecord) bool { return true }, nil))
}

// recordFS notes, and may fail, what happens to directories.
type recordFS struct {
	fsys
	ops        []string
	noExchange bool
	failAt     int  // 1 for the first one
	die        bool // from then on everything fails
	before     func(op string)
}

func (r *recordFS) op(format string, a ...any) error {
	op := fmt.Sprintf(format, a...)
	if r.before != nil {
		r.before(op)
	}
	r.ops = append(r.ops, op)
	if n := len(r.ops); r.failAt > 0 && (n == r.failAt || n > r.failAt && r.die) {
		return syscall.EIO
	}
	return nil
}

func (r *recordFS) Rename(a, b string) error {
	if err := r.op("rename %s %s", filepath.Base(a), filepath.Base(b)); err != nil {
		return err
	}
	return r.fsys.Rename(a, b)
}

func (r *recordFS) Exchange(a, b string) error {
	if r.noExchange {
		return errors.ErrUnsupported
	}
	if err := r.op("exchange %s %s", filepath.Base(a), filepath.Base(b)); err != nil {
		return err
	}
	return r.fsys.Exchange(a, b)
}

func (r *recordFS) SyncDir(dir string) error {
	if err := r.op("sync %s", filepath.Base(dir)); err != nil {
		return err
	}
	return r.fsys.SyncDir(dir)
}

func (r *recordFS) Remove(p string) error {
	if err := r.op("remove %s", filepath.Base(p)); err != nil {
		return err
	}
	return r.fsys.Remove(p)
}

func (r *recordFS) OpenFile(p string, flag int) (file, error) {
	if flag&os.O_EXCL != 0 {
		if err := r.op("create %s", filepath.Base(p)); err != nil {
			return nil, err
		}
	}
	return r.fsys.OpenFile(p, flag)
}

func (r *recordFS) Lock(p string, create bool) (io.Closer, error) { return r.fsys.Lock(p, create) }

// A new log is durable before it gets its name, and so is the name in the end.
func TestRewriteOrder(t *testing.T) {
	base := t.TempDir()
	dir := filepath.Join(base, "wal")
	smallLog(t, dir)
	s, err := OpenSalvage(dir)
	noErr(t, err)
	defer s.Close()
	parent := filepath.Join(base, "parent")
	r := &recordFS{fsys: osFS{}}
	noErr(t, s.rewrite(bg, r, filepath.Join(parent, "new"), func(SalvagedRecord) bool { return true }, nil))
	if n := len(r.ops); n < 3 || !slices.Equal(r.ops[n-3:], []string{"sync new.partial", "rename new.partial new", "sync parent"}) {
		t.Error(r.ops)
	}
	// Open does the first of these as well, so look at it alone.
	total := len(r.ops)
	for n := total - 2; n <= total; n++ {
		r := &recordFS{fsys: osFS{}, failAt: n}
		target := filepath.Join(parent, fmt.Sprint(n))
		err := s.rewrite(bg, r, target, func(SalvagedRecord) bool { return true }, nil)
		if _, e := os.Lstat(target); err == nil || (e == nil) != (n == total) {
			t.Errorf("%s failed: %v, target: %v", r.ops[n-1], err, e)
		}
		if err := s.Replace(filepath.Join(base, "aside")); err == nil {
			t.Fatal("replaced by a log that is not durable")
		}
	}
}

func TestSalvageReplace(t *testing.T) {
	all := func(SalvagedRecord) bool { return true }
	type state struct {
		base, dir, from, aside string
		oldID, newID           uint64
		s                      *Salvage
	}
	setup := func() (x state) {
		x.base = t.TempDir()
		x.dir, x.from, x.aside = filepath.Join(x.base, "wal"), filepath.Join(x.base, "new"), filepath.Join(x.base, "damaged")
		x.oldID = smallLog(t, x.dir)
		p := filepath.Join(x.dir, segName(1))
		b, err := os.ReadFile(p)
		noErr(t, err)
		b[200] ^= 1
		noErr(t, os.WriteFile(p, b, 0o600))
		x.s, err = OpenSalvage(x.dir)
		noErr(t, err)
		if err := x.s.Replace(x.aside); err == nil {
			t.Fatal("replaced by nothing")
		}
		noErr(t, x.s.Rewrite(bg, x.from, all, nil))
		b, err = os.ReadFile(filepath.Join(x.from, "synced"))
		noErr(t, err)
		x.newID, _, _, _ = decodeSynced(b)
		return x
	}
	// where returns the names under which a log exists.
	where := func(x state, id uint64) (out []string) {
		for _, d := range []string{x.dir, x.from, x.aside} {
			if b, err := os.ReadFile(filepath.Join(d, "synced")); err == nil {
				if got, _, _, _ := decodeSynced(b); got == id {
					out = append(out, filepath.Base(d))
				}
			}
		}
		return out
	}

	for _, noExchange := range []bool{false, true} {
		x := setup()
		r := &recordFS{fsys: osFS{}, noExchange: noExchange}
		r.before = func(op string) {
			if l, err := Open(x.dir, Options{}); err == nil {
				l.Close()
				t.Errorf("before %s: the log can be opened", op)
			} else if !errors.Is(err, ErrLocked) && !strings.Contains(err.Error(), "was interrupted") {
				t.Errorf("before %s: %v", op, err)
			}
		}
		noErr(t, x.s.replace(r, x.aside))
		parent := "sync " + filepath.Base(x.base)
		want := []string{"exchange wal new", parent, "rename new damaged", parent}
		if noExchange {
			want = []string{"create wal.replacing", parent, "rename wal damaged", "rename new wal", parent, "remove wal.replacing", parent}
		}
		if !slices.Equal(r.ops, want) {
			t.Errorf("%q", r.ops)
		}
		if a, b := where(x, x.oldID), where(x, x.newID); !slices.Equal(a, []string{"damaged"}) || !slices.Equal(b, []string{"wal"}) {
			t.Errorf("damaged log at %v, new one at %v", a, b)
		}
		if names, _ := os.ReadDir(x.base); len(names) != 2 {
			t.Errorf("%v", names)
		}
		if len(salvaged(t, x.s)) != 0 || x.s.Replace(x.aside+"2") == nil {
			t.Error("still usable")
		}
		noErr(t, x.s.Close())
		l, err := Open(x.dir, Options{})
		noErr(t, err)
		if l.ID() != x.newID || len(l.Live()) != 4 {
			t.Errorf("%d records", len(l.Live()))
		}
		noErr(t, l.Close())

		for n := range r.ops {
			for _, die := range []bool{false, true} {
				x := setup()
				r := &recordFS{fsys: osFS{}, noExchange: noExchange, failAt: n + 1, die: die}
				err := x.s.replace(r, x.aside)
				noErr(t, x.s.Close())
				what := fmt.Sprintf("%s fails, for good: %v", r.ops[n], die)
				a, b := where(x, x.oldID), where(x, x.newID)
				if err == nil || len(a) != 1 || len(b) != 1 {
					t.Fatalf("%s: %v; damaged log at %v, new one at %v", what, err, a, b)
				}
				if r.ops[n] == "rename new wal" && !die && a[0] != "wal" {
					t.Errorf("%s: not undone", what)
				}
				if strings.Contains(err.Error(), "nothing was replaced") != (a[0] == "wal") {
					t.Errorf("%s: %v, but the damaged log is at %s", what, err, a[0])
				}
				l, err := Open(x.dir, Options{})
				switch {
				case err == nil:
					if l.ID() != x.newID {
						t.Errorf("%s: a third log", what)
					}
					noErr(t, l.Close())
				case errors.Is(err, ErrCorrupt):
					if a[0] != "wal" {
						t.Errorf("%s: %v", what, err)
					}
				default:
					marker := x.dir + replacingSuffix
					if !strings.Contains(err.Error(), marker) || !die && a[0] == "wal" {
						t.Fatalf("%s: %v", what, err)
					}
					if _, err := OpenSalvage(x.dir); err == nil || !strings.Contains(err.Error(), marker) {
						t.Errorf("%s: %v", what, err)
					}
					// Do as it says.
					if _, err := os.Lstat(x.dir); err != nil {
						noErr(t, os.Rename(x.from, x.dir))
					}
					noErr(t, os.Remove(marker))
					l, err := Open(x.dir, Options{})
					if a[0] == "wal" {
						if !errors.Is(err, ErrCorrupt) {
							t.Errorf("%s: %v", what, err)
						}
						break
					}
					noErr(t, err)
					if l.ID() != x.newID {
						t.Errorf("%s: wrong log", what)
					}
					noErr(t, l.Close())
				}
			}
		}
	}

	x := setup()
	defer x.s.Close()
	for _, aside := range []string{x.dir, x.from, filepath.Join(x.dir, "a"), filepath.Join(x.base, "sub", "a")} {
		if err := x.s.Replace(aside); err == nil {
			t.Fatalf("renamed to %s", aside)
		}
	}
	l, err := Open(x.from, Options{})
	noErr(t, err)
	if err := x.s.Replace(x.aside); !errors.Is(err, ErrLocked) {
		t.Errorf("new log in use: %v", err)
	}
	noErr(t, l.Close())
	if a := where(x, x.oldID); !slices.Equal(a, []string{"wal"}) {
		t.Error(a)
	}
	link := filepath.Join(x.base, "link")
	noErr(t, x.s.Close())
	noErr(t, os.Symlink(x.dir, link))
	s, err := OpenSalvage(link)
	noErr(t, err)
	defer s.Close()
	noErr(t, s.Rewrite(bg, filepath.Join(x.base, "new2"), all, nil))
	if err := s.Replace(x.aside); err == nil {
		t.Error("replaced a link")
	}
}

// A lock on a directory that has just been moved away is worthless.
func TestLockReplaced(t *testing.T) {
	p := filepath.Join(t.TempDir(), "lock")
	f, err := os.Create(p)
	noErr(t, err)
	defer f.Close()
	noErr(t, stillAt(f, p))
	noErr(t, os.Rename(p, p+"2"))
	if err := stillAt(f, p); !errors.Is(err, fs.ErrNotExist) {
		t.Error(err)
	}
	noErr(t, os.WriteFile(p, nil, 0o600))
	if err := stillAt(f, p); !errors.Is(err, ErrLocked) {
		t.Error(err)
	}
}

// replacingFS is caught by a replacement just as the lock is taken.
type replacingFS struct{ *simFS }

func (r replacingFS) Lock(p string, create bool) (io.Closer, error) {
	c, err := r.simFS.Lock(p, create)
	r.set("/wal"+replacingSuffix, []byte("halfway"))
	return c, err
}

func TestOpenDuringReplace(t *testing.T) {
	fs := newSimFS()
	if _, err := Open("/wal", Options{fs: replacingFS{fs}}); err == nil || !strings.Contains(err.Error(), "halfway") {
		t.Error(err)
	}
	if len(fs.files()) != 1 || fs.locked {
		t.Errorf("%d files, locked: %v", len(fs.files()), fs.locked)
	}
}
