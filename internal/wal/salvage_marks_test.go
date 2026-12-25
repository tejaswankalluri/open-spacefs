package wal

import (
	"math/rand/v2"
	"runtime"
	"testing"
)

// Records released one by one, in any order, must not use up the item limit. One
// in a hundred is still live.
func TestSalvageMarkOrder(t *testing.T) {
	const n = 20_000
	for name, c := range map[string]struct {
		seg    int64
		window int
	}{
		"many segments":          {64 << 10, n},
		"many segments, pairs":   {64 << 10, 2},
		"one segment":            {64 << 20, n},
		"one segment, in groups": {64 << 20, 1000},
	} {
		rng := rand.New(rand.NewPCG(1, 2))
		fs := newSimFS()
		l := mustOpen(t, fs, c.seg, 1<<30)
		live := map[uint64]bool{}
		var done []uint64
		for i := range n {
			seq := mustAppend(t, l, []byte{1}).Seq
			if i%100 == 0 {
				live[seq] = true
			} else {
				done = append(done, seq)
			}
			if (i+1)%c.window == 0 {
				rng.Shuffle(len(done), func(i, j int) { done[i], done[j] = done[j], done[i] })
				for _, seq := range done {
					noErr(t, l.Release(seq))
				}
				done = done[:0]
			}
		}
		noErr(t, l.Close())
		s, err := OpenSalvage("/wal", SalvageOptions{fs: readOnlyFS{fs, t}, MaxItems: 500})
		if err != nil {
			t.Errorf("%s: %v", name, err)
			continue
		}
		got, rep := salvaged(t, s), s.Report()
		if rep.Live != len(live) || rep.Released != n-len(live) || rep.Unknown != 0 || len(rep.Damage) != 0 {
			t.Errorf("%s: %d live, %d released, %d unknown, damage %v", name, rep.Live, rep.Released, rep.Unknown, rep.Damage)
		}
		for seq, r := range got {
			if live[seq] != (r.State == StateLive) {
				t.Fatalf("%s: %d is %v", name, seq, r.State)
			}
		}
		noErr(t, s.Close())
	}
}

// relWith is a log of one record with the given marks in its only .rel file.
func relWith(t *testing.T, marks []relEntry) *simFS {
	t.Helper()
	fs, l := plainLog(t, 64<<10, 1, 1)
	noErr(t, l.Close())
	b := fs.get(rel(1))[:relFirstMark]
	for _, m := range marks {
		b = append(b, m.encode(1)...)
	}
	fs.set(rel(1), b)
	return fs
}

// The marks of one segment are merged while they are read, not only afterwards.
func TestSalvageMarkMemory(t *testing.T) {
	const n = 500_000
	rng := rand.New(rand.NewPCG(3, 4))
	marks := make([]relEntry, n)
	for i := range marks {
		marks[i] = relEntry{relReleased, uint64(i + 2), 1}
	}
	for i := 0; i < n; i += 1000 {
		rng.Shuffle(1000, func(a, b int) { marks[i+a], marks[i+b] = marks[i+b], marks[i+a] })
	}
	fs := relWith(t, marks)
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	s, err := OpenSalvage("/wal", SalvageOptions{fs: fs, MaxItems: 1000})
	runtime.ReadMemStats(&after)
	noErr(t, err)
	defer s.Close()
	if own := s.segs[0].own; len(own) != 1 || own[0].count != n {
		t.Errorf("%d ranges", len(own))
	}
	if n := after.TotalAlloc - before.TotalAlloc; n > 16<<20 {
		t.Errorf("allocated %d MiB", n>>20)
	}
}

// A mark that is there twice is noticed wherever the two are, although the first
// may have been merged with others long before the second is read.
func TestSalvageMarkTwice(t *testing.T) {
	const n = 3 * markBatch
	base := make([]relEntry, n)
	for i := range base {
		base[i] = relEntry{relReleased, uint64(i + 2), 1}
	}
	open := func(marks []relEntry) *Salvage {
		t.Helper()
		s, err := OpenSalvage("/wal", SalvageOptions{fs: relWith(t, marks)})
		noErr(t, err)
		return s
	}
	s := open(base)
	if !s.segs[0].marksOK {
		t.Error("false alarm")
	}
	noErr(t, s.Close())
	for _, c := range []struct {
		at int // what is overwritten
		by relEntry
	}{
		{1, base[0]}, {5, base[9]}, {n - 1, base[0]}, {n - 1, base[7]}, {n - 1, base[n-2]}, {0, base[n-1]},
		{markBatch, base[markBatch-1]}, {markBatch - 1, base[markBatch-2]},
		{n - 1, relEntry{relReleased, 10, 20}},   // a range inside a merged one
		{n - 1, relEntry{relReleased, n - 5, 5}}, // and one that reaches beyond
	} {
		marks := append([]relEntry(nil), base...)
		marks[c.at] = c.by
		s := open(marks)
		if d := s.Report().Damage; s.segs[0].marksOK || d[0].Reason != "a release mark was overwritten" {
			t.Errorf("mark %d overwritten by %+v: %+v", c.at, c.by, s.Report().Damage)
		}
		// Nothing but the overwritten one is forgotten.
		last := c.by.first + c.by.count - 1
		for _, seq := range []uint64{2, uint64(c.at), uint64(c.at + 3), c.by.first, last, last + 1, n} {
			own := s.segs[0].own
			if want := seq >= 2 && seq < n+2 && seq != uint64(c.at+2) || seq >= c.by.first && seq <= last; own.contains(seq) != want {
				t.Errorf("mark %d overwritten by %+v: mark of %d there: %v", c.at, c.by, seq, !want)
			}
		}
		noErr(t, s.Close())
	}
	// Released and moved ones do not count as the same.
	marks := append([]relEntry(nil), base...)
	marks[n-1] = relEntry{relMoved, 2, 1}
	s = open(marks)
	if !s.segs[0].marksOK {
		t.Errorf("%+v", s.Report().Damage)
	}
	noErr(t, s.Close())
}
