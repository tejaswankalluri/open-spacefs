package wal

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"hash/crc32"
	"maps"
	"math/rand/v2"
	"path/filepath"
	"slices"
	"strings"
	"syscall"
	"testing"
)

// A second reader, written from doc.go alone and sharing no code with the first,
// judges what salvage makes of randomly damaged logs.
type oracleFrame struct {
	path          string
	off, end      int
	lsn, seq, syn uint64
}

var oracleTab = crc32.MakeTable(crc32.Castagnoli)

func oracleU64(b []byte, o int) uint64 { return binary.LittleEndian.Uint64(b[o:]) }
func oracleU32(b []byte, o int) uint32 { return binary.LittleEndian.Uint32(b[o:]) }

func oracleHead(b []byte, magic string, id uint64) (size int, first, prev uint64, logID uint64, ok bool) {
	if len(b) < 64 || string(b[:8]) != magic {
		return
	}
	size = 64 + 24*int(oracleU32(b, 56))
	if len(b) < size || crc32.Checksum(b[12:size], oracleTab) != oracleU32(b, 8) || oracleU64(b, 24) != id {
		return
	}
	return size, oracleU64(b, 32), oracleU64(b, 40), oracleU64(b, 16), true
}

func oracleWalk(path string, b []byte) (out []oracleFrame) {
	id, _ := parseID(filepath.Base(path))
	off, _, _, _, ok := oracleHead(b, "OSPWAL01", id)
	if !ok {
		panic("bad truth " + path)
	}
	for off < len(b) {
		n := int(oracleU32(b, off+32))
		out = append(out, oracleFrame{path, off, off + 80 + n, oracleU64(b, off+8), oracleU64(b, off+16), oracleU64(b, off+24)})
		off += 80 + n
	}
	return
}

type oracleMark struct {
	kind         uint32
	first, count uint64
}

func oracleMarks(b []byte, id uint64) (out []oracleMark) {
	for off := 64; off+32 <= len(b); off += 32 {
		if crc32.Checksum(b[off+4:off+32], oracleTab) == oracleU32(b, off) && oracleU64(b, off+24) == id && oracleU32(b, off+4) != 0 {
			out = append(out, oracleMark{oracleU32(b, off+4), oracleU64(b, off+8), oracleU64(b, off+16)})
		}
	}
	return
}

type oracleRec struct {
	payload  []byte
	hdr      Header
	released bool
}

type oracleLog struct {
	fs      *simFS
	recs    map[uint64]*oracleRec
	files   map[string][]byte
	history []map[string][]byte // older versions of the directory
	frames  []oracleFrame
	logID   uint64
}

func oracleBuild(t testing.TB, rng *rand.Rand) *oracleLog {
	fs := newSimFS()
	seg := int64([]int{512, 1024, 2048, 8192}[rng.IntN(4)])
	l := mustOpen(t, fs, seg, 1<<30)
	x := &oracleLog{fs: fs, recs: map[uint64]*oracleRec{}, logID: l.logID}
	reopen := func() {
		l.Close()
		fs.heal()
		l = mustOpen(t, fs, seg, 1<<30)
	}
	add := func() {
		n := rng.IntN(200)
		if rng.IntN(5) == 0 {
			n = 0
		}
		p := make([]byte, n)
		for i := range p {
			p[i] = byte(rng.Uint32())
		}
		if rng.IntN(3) == 0 { // back up the whole directory, now or as it was
			src := fs.files()
			if len(x.history) > 0 && rng.IntN(3) == 0 {
				src = x.history[rng.IntN(len(x.history))]
			}
			names := slices.Sorted(maps.Keys(src))
			var all []byte
			if rng.IntN(2) == 0 {
				for _, n := range names {
					if strings.HasSuffix(n, ".wal") {
						all = append(all, src[n]...)
					}
				}
			} else if id := l.nextSegID - 1; id > 0 {
				all = src["/wal/"+segName(id)] // exactly the one being written
			}
			if m := int(l.MaxPayload()); len(all) > m {
				all = all[len(all)-m:]
			}
			p = slices.Clone(all)
		}
		r := &oracleRec{payload: p, hdr: Header{Type: uint16(rng.Uint32()), Offset: int64(rng.Uint64())}}
		r.hdr.File[rng.IntN(16)] = byte(rng.Uint32())
		loc, err := l.Append(bg, r.hdr, p)
		if err != nil {
			reopen()
			return
		}
		x.recs[loc.Seq] = r
	}
	pick := func() (seqs []uint64) {
		live := l.Live()
		for range 1 + rng.IntN(6) {
			if len(live) > 0 {
				i := rng.IntN(len(live))
				if rng.IntN(2) == 0 {
					i = min(i, rng.IntN(len(live)))
				}
				seqs = append(seqs, live[i].Seq)
			}
		}
		return
	}
	release := func() {
		s := pick()
		if l.Release(s...) == nil {
			for _, q := range s {
				x.recs[q].released = true
			}
		}
	}
	add()
	for range 10 + rng.IntN(70) {
		switch p := rng.IntN(100); {
		case p < 58:
			add()
		case p < 74:
			release()
		case p < 84:
			_ = l.Relocate(bg, pick()...)
		case p < 88:
			_, _ = l.Compact(bg, rng.Float64())
		case p < 92: // relocation whose sync fails, then releases
			l.background.Wait()
			fs.onSync = func(string) error { return syscall.EIO }
			_ = l.Relocate(bg, pick()...)
			fs.heal()
			release()
			if rng.IntN(3) == 0 {
				goto done
			}
			reopen()
		case p < 96:
			x.history = append(x.history, fs.files())
		default:
			reopen()
		}
	}
done:
	if rng.IntN(2) == 0 {
		_ = l.Sync(bg)
	}
	l.background.Wait()
	fs.processCrash()
	x.files = fs.files()
	for _, n := range slices.Sorted(maps.Keys(x.files)) {
		if strings.HasSuffix(n, ".wal") {
			x.frames = append(x.frames, oracleWalk(n, x.files[n])...)
		}
	}
	return x
}

func oracleDamage(x *oracleLog, rng *rand.Rand, other *oracleLog) (fs *simFS, what []string) {
	fs = x.fs.clone()
	names := slices.DeleteFunc(slices.Sorted(maps.Keys(x.files)), func(s string) bool { return strings.HasSuffix(s, "lock") })
	note := func(f string, a ...any) { what = append(what, fmt.Sprintf(f, a...)) }
	for range 1 + rng.IntN(4) {
		p := names[rng.IntN(len(names))]
		if fs.names[p] == nil {
			continue
		}
		b := fs.get(p)
		if len(b) == 0 {
			continue
		}
		at := rng.IntN(len(b))
		if fr := x.frames[rng.IntN(len(x.frames))]; rng.IntN(3) == 0 { // a header field of a frame
			p = fr.path
			if fs.names[p] == nil {
				continue
			}
			b = fs.get(p)
			if fr.off+80 > len(b) {
				continue
			}
			at = fr.off + rng.IntN(80)
			if rng.IntN(3) == 0 {
				at = fr.off
			}
		} else if rng.IntN(4) == 0 {
			at = rng.IntN(min(len(b), 128))
		}
		bl := []int{16, 64, 256, 512}[rng.IntN(4)]
		switch k := rng.IntN(12); k {
		case 0, 1, 2:
			b[at] ^= 1 << rng.IntN(8)
			note("flip %s@%d", p, at)
		case 3:
			n := min(len(b)-at/bl*bl, bl*(1+rng.IntN(3)))
			clear(b[at/bl*bl:][:n])
			note("zero %s@%d+%d", p, at/bl*bl, n)
		case 4:
			i, j := at/bl*bl, rng.IntN(len(b))/bl*bl
			if i+bl <= len(b) && j+bl <= len(b) && i != j {
				t := slices.Clone(b[i : i+bl])
				copy(b[i:i+bl], b[j:j+bl])
				copy(b[j:j+bl], t)
				note("swap %s %d %d %d", p, i, j, bl)
			}
		case 5:
			if len(x.history) > 0 {
				if old := x.history[rng.IntN(len(x.history))][p]; len(old) > 0 {
					i := min(at/bl*bl, len(old))
					copy(b[i:], old[i:min(len(old), i+bl)])
					note("stale block %s %d %d", p, i, bl)
				}
			}
		case 6:
			b = b[:at]
			note("cut %s@%d", p, at)
		case 7:
			if fr := x.frames[rng.IntN(len(x.frames))]; true {
				p = fr.path
				if fs.names[p] == nil || fr.off > len(fs.get(p)) {
					continue
				}
				b = fs.get(p)[:fr.off]
				note("cut before frame %s@%d", p, fr.off)
			}
		case 8:
			delete(fs.names, p)
			note("delete %s", p)
			continue
		case 9:
			b = append(b, make([]byte, rng.IntN(600))...)
			note("grow %s", p)
		case 10:
			if strings.HasSuffix(p, "synced") {
				continue
			}
			q := "/wal/" + segName(1+rng.Uint64N(12))
			if strings.HasSuffix(p, ".rel") {
				q = strings.TrimSuffix(q, ".wal") + ".rel"
			}
			if rng.IntN(2) == 0 {
				delete(fs.names, p)
			}
			note("dup/rename %s to %s", p, q)
			p = q
		case 11:
			if o := other.files[p]; o != nil {
				b = slices.Clone(o)
				note("other log's %s", p)
			}
		}
		fs.set(p, b)
	}
	return fs, what
}

func TestSalvageOracle(t *testing.T) {
	for i := range 2 * *modelRuns {
		if t.Failed() && !*modelKeep {
			return
		}
		seed := uint64(*modelFirst + i)
		rng := rand.New(rand.NewPCG(seed, 77))
		x := oracleBuild(t, rng)
		other := oracleBuild(t, rng)
		fs, what := oracleDamage(x, rng, other)
		oracleCheck(t, x, fs, fmt.Sprintf("seed %d %v", seed, what))
	}
}

func oracleCheck(t *testing.T, x *oracleLog, fs *simFS, what string) {
	now := fs.files()
	fail := func(format string, a ...any) {
		t.Helper()
		t.Errorf("%s: %s", what, fmt.Sprintf(format, a...))
	}
	s, err := OpenSalvage("/wal", SalvageOptions{fs: readOnlyFS{fs, t}})
	if err != nil {
		if len(now) > 1 { // the lock file
			fail("%v", err)
		}
		return
	}
	defer s.Close()
	got, rep := salvaged(t, s), s.Report()
	if s.id != x.logID {
		if s.id != 0 && !strings.Contains(what, "other log") {
			fail("took it for log %x", s.id)
		}
		return // nothing to identify it, or as many files of the other one
	}
	if strings.HasSuffix(what, "[]") && len(rep.Damage)+len(rep.Missing)+len(rep.Damaged) > 0 {
		fail("false alarm: %+v", rep)
	}

	// Whether anything intact says which segment a file is, and where it starts.
	headers := func(path string) (wal, rel bool) {
		id, _ := parseID(filepath.Base(path))
		_, _, _, a, okA := oracleHead(now[path], "OSPWAL01", id)
		_, _, _, b, okB := oracleHead(now[strings.TrimSuffix(path, ".wal")+".rel"], "OSPREL01", id)
		return okA && a == x.logID, okB && b == x.logID
	}
	moved := strings.Contains(what, "swap") || strings.Contains(what, "stale")
	renamed := strings.Contains(what, "rename")
	newest := map[uint64]oracleFrame{}
	for _, f := range x.frames {
		newest[f.seq] = f
		b := now[f.path]
		if _, ok := got[f.seq]; ok || len(b) < f.end || !bytes.Equal(b[f.off:f.end], x.files[f.path][f.off:f.end]) {
			continue
		}
		// A misplaced block hides others if there is no header. If the contents of
		// two files are mixed under one name, only those of one can be found.
		if wal, rel := headers(f.path); !(moved && (!wal && !rel || renamed && !wal)) {
			fail("missed intact record %d at %s:%d", f.seq, f.path, f.off)
		}
	}

	// Marks that are gone without any trace, which no reader could notice.
	vanished := false
	marked := map[uint64]bool{}
	movedMark := map[uint64]bool{} // still there
	topMark := uint64(0)
	for p, was := range x.files {
		if !strings.HasSuffix(p, ".rel") {
			continue
		}
		id, _ := parseID(filepath.Base(p))
		a, b := oracleMarks(was, id), oracleMarks(now[p], id)
		for _, m := range a {
			for q := range m.count {
				marked[m.first+q] = marked[m.first+q] || m.kind == 1
			}
		}
		if len(b) < len(a) && slices.Equal(a[:len(b)], b) && len(now[p]) >= 4096 && len(now[p])%32 == 0 {
			trace := false
			for off := 64; off+32 <= len(now[p]); off += 32 {
				slot := now[p][off : off+32]
				trace = trace || len(bytes.TrimRight(slot, "\x00")) > 0 && len(oracleMarks(append(make([]byte, 64), slot...), id)) == 0
			}
			vanished = vanished || !trace
		}
		if _, _, _, id, ok := oracleHead(now[p], "OSPREL01", id); ok && id == x.logID {
			for _, m := range b {
				if m.kind == 1 {
					topMark = max(topMark, m.first+m.count-1)
				}
				for q := range m.count {
					movedMark[m.first+q] = movedMark[m.first+q] || m.kind == 2
				}
			}
		}
	}
	vanished = vanished || renamed && strings.Contains(what, ".rel") // not looked into

	for seq, r := range got {
		want := x.recs[seq]
		if want == nil {
			fail("false record %d", seq)
			continue
		}
		if b, err := s.Read(r); err != nil || !bytes.Equal(b, want.payload) || r.Header != want.hdr {
			fail("record %d differs: %v", seq, err)
		}
		if marked[seq] && r.State == StateLive && !vanished {
			fail("released record %d is live", seq)
		}
		if !want.released && r.State == StateReleased && !(moved && strings.Contains(what, "other log")) { // marks do not name their log
			fail("live record %d is released", seq)
		}
	}

	// What an intact part of a file still says about the highest LSN.
	var top, syn uint64
	if b := now["/wal/synced"]; len(b) >= 32 && string(b[:8]) == "OSPSYN01" && crc32.Checksum(b[12:32], oracleTab) == oracleU32(b, 8) && oracleU64(b, 16) == x.logID {
		syn = oracleU64(b, 24)
	}
	for _, f := range x.frames {
		if b := now[f.path]; len(b) >= f.off+80 && bytes.Equal(b[f.off:f.off+80], x.files[f.path][f.off:f.off+80]) {
			top, syn = max(top, f.lsn), max(syn, f.syn)
		}
	}
	for p, b := range now {
		id, _ := parseID(filepath.Base(p))
		for _, magic := range []string{"OSPWAL01", "OSPREL01"} {
			if _, _, prev, log, ok := oracleHead(b, magic, id); ok && log == x.logID {
				top, syn = max(top, prev), max(syn, prev)
			}
		}
	}
	for seq, want := range x.recs {
		if _, ok := got[seq]; ok || want.released {
			continue
		}
		lsn := newest[seq].lsn
		named := slices.ContainsFunc(rep.Damaged, func(r SalvagedRecord) bool { return r.Seq == seq }) ||
			slices.ContainsFunc(rep.Missing, func(r SeqRange) bool { return r.First <= lsn && lsn <= r.Last || r.First <= seq && seq <= r.Last })
		switch {
		case !named && (lsn <= max(top, syn) || lsn == seq && seq <= topMark):
			fail("loss of %d, LSN %d, not reported: %+v", seq, lsn, rep.Missing)
		case !named && movedMark[seq] && rep.Unaccounted == 0:
			fail("relocated record %d is gone without a word", seq)
		case named && lsn <= syn && !rep.SyncedLoss:
			fail("%d, LSN %d, was synced", seq, lsn)
		}
	}
	if !maps.EqualFunc(now, fs.files(), bytes.Equal) {
		fail("files changed")
	}
}
