package pack

import (
	"bytes"
	"errors"
	"math/rand/v2"
	"slices"
	"testing"
)

func TestPlanMergesByGapAndSize(t *testing.T) {
	at := func(off, n int64) Ref { return Ref{Pack: testID, Off: off, StoredLen: n, Len: n} }
	for name, tc := range map[string]struct {
		refs        []Ref
		gap, size   int64
		wantOffLens [][2]int64
	}{
		"nothing":            {nil, 0, 1, nil},
		"adjacent":           {[]Ref{at(100, 10), at(110, 10)}, 0, 20, [][2]int64{{100, 20}}},
		"size limit":         {[]Ref{at(100, 10), at(110, 10)}, 0, 19, [][2]int64{{100, 10}, {110, 10}}},
		"gap allowed":        {[]Ref{at(100, 10), at(115, 10)}, 5, 100, [][2]int64{{100, 25}}},
		"gap too wide":       {[]Ref{at(100, 10), at(116, 10)}, 5, 100, [][2]int64{{100, 10}, {116, 10}}},
		"unsorted repeats":   {[]Ref{at(110, 10), at(100, 10), at(110, 10)}, 0, 20, [][2]int64{{100, 20}}},
		"oversized repeated": {[]Ref{at(100, 50), at(100, 50)}, 0, 20, [][2]int64{{100, 50}}},
		"overlap, contained": {[]Ref{at(100, 50), at(110, 10)}, 0, 90, [][2]int64{{100, 50}}},
		"overlap, partial":   {[]Ref{at(100, 50), at(110, 60)}, 0, 90, [][2]int64{{100, 70}}},
		"caller order":       {[]Ref{at(500, 10), at(100, 10)}, 0, 20, [][2]int64{{500, 10}, {100, 10}}},
		"empty apart":        {[]Ref{at(100, 10), at(112, 0), at(114, 10)}, 2, 90, [][2]int64{{100, 10}, {112, 0}, {114, 10}}},
	} {
		t.Run(name, func(t *testing.T) {
			got, err := Plan(tc.refs, tc.gap, tc.size)
			if err != nil {
				t.Fatal(err)
			}
			var offLens [][2]int64
			for _, r := range got {
				offLens = append(offLens, [2]int64{r.Off, r.Len})
			}
			if !slices.Equal(offLens, tc.wantOffLens) {
				t.Fatalf("got %v, want %v", offLens, tc.wantOffLens)
			}
		})
	}
	for _, bad := range [][2]int64{{-1, 1}, {0, 0}, {0, -1}} {
		if _, err := Plan(nil, bad[0], bad[1]); !errors.Is(err, ErrInvalid) {
			t.Fatalf("limits %v: %v", bad, err)
		}
	}
}

// fewestReads tries every way to split the sorted distinct chunks of one pack
// into runs and returns the smallest count that obeys the limits.
func fewestReads(chunks []Ref, maxGap, maxRange int64) int {
	best := len(chunks)
	for cuts := range 1 << max(len(chunks)-1, 0) {
		n, start, ok := 1, 0, true
		for i := 1; i < len(chunks) && ok; i++ {
			if cuts>>(i-1)&1 == 1 {
				n, start = n+1, i
				continue
			}
			prevEnd := chunks[i-1].Off + chunks[i-1].Len
			ok = chunks[i].Off-prevEnd <= maxGap &&
				chunks[i].Off+chunks[i].Len-chunks[start].Off <= maxRange
		}
		if ok {
			best = min(best, n)
		}
	}
	return best
}

func TestPlanAgainstBruteForce(t *testing.T) {
	r := rand.New(rand.NewPCG(3, 4))
	for round := range 3000 {
		objects := map[ID][]byte{}
		var all []Ref
		for range 1 + r.IntN(3) {
			b := newSmallBuilder(t)
			for range 1 + r.IntN(12) {
				if _, err := b.Add(randBytes(r, r.IntN(40))); err != nil {
					t.Fatal(err)
				}
			}
			obj, err := b.Seal()
			if err != nil {
				t.Fatal(err)
			}
			objects[b.ID()] = obj
			all = append(all, b.Refs()...)
		}
		wanted := make([]Ref, r.IntN(20))
		for i := range wanted {
			wanted[i] = all[r.IntN(len(all))]
		}
		maxGap, maxRange := int64(r.IntN(60)), int64(1+r.IntN(200))

		ranges, err := Plan(wanted, maxGap, maxRange)
		if err != nil {
			t.Fatal(err)
		}
		reads := map[ID]int{}
		seen := make([]bool, len(wanted))
		lastFirst := -1
		for _, rg := range ranges {
			if f := rg.first(); f <= lastFirst {
				t.Fatalf("round %d: ranges out of caller order", round)
			} else {
				lastFirst = f
			}
			if rg.Len > 0 {
				reads[rg.Pack]++
			}
			src := memReader(objects[rg.Pack])
			data, err := rg.Read(t.Context(), src)
			if err != nil {
				t.Fatal(err)
			}
			if (rg.Len == 0) != (len(src.reads) == 0) {
				t.Fatalf("round %d: range of %d bytes made %d reads", round, rg.Len, len(src.reads))
			}
			distinct := map[int64]bool{}
			end := rg.Off
			for i, w := range rg.Wants {
				if seen[w.Index] || w.Ref != wanted[w.Index] || w.Ref.Pack != rg.Pack {
					t.Fatalf("round %d: bad want %+v", round, w)
				}
				seen[w.Index] = true
				got, err := rg.Chunk(i, data)
				if err != nil {
					t.Fatal(err)
				}
				if cap(got) != len(got) {
					t.Fatalf("round %d: append to one chunk could overwrite the next", round)
				}
				if !bytes.Equal(got, objects[rg.Pack][w.Ref.Off:w.Ref.Off+w.Ref.Len]) {
					t.Fatalf("round %d: wrong bytes", round)
				}
				if rg.Len > 0 && w.Ref.Off-end > maxGap {
					t.Fatalf("round %d: gap %d > %d", round, w.Ref.Off-end, maxGap)
				}
				end = max(end, w.Ref.Off+w.Ref.Len)
				distinct[w.Ref.Off] = true
			}
			if rg.Len > maxRange && len(distinct) > 1 {
				t.Fatalf("round %d: range %d > %d", round, rg.Len, maxRange)
			}
			if rg.Len > 0 && end != rg.Off+rg.Len {
				t.Fatalf("round %d: range reads past its last chunk", round)
			}
		}
		if i := slices.Index(seen, false); i >= 0 {
			t.Fatalf("round %d: ref %d not covered", round, i)
		}
		for id := range objects {
			var chunks []Ref
			for _, w := range wanted {
				if w.Pack == id && w.Len > 0 && !slices.Contains(chunks, w) {
					chunks = append(chunks, w)
				}
			}
			slices.SortFunc(chunks, func(a, b Ref) int { return int(a.Off - b.Off) })
			if want := fewestReads(chunks, maxGap, maxRange); reads[id] != want {
				t.Fatalf("round %d: %d reads, brute force needs %d", round, reads[id], want)
			}
		}
	}
}

// newSmallBuilder avoids a 16 MiB buffer per test round.
func newSmallBuilder(t testing.TB) *Builder {
	b := newBuilder(t, KindData)
	b.buf = make([]byte, 0, 4096)
	return b
}

func TestRangeIsolatesDamage(t *testing.T) {
	obj, refs := buildPack(t, []byte("good one"), []byte("damaged"), []byte("good two"))
	obj[refs[1].Off] ^= 1
	ranges, err := Plan(refs, 0, 1<<20)
	if err != nil || len(ranges) != 1 {
		t.Fatal(ranges, err)
	}
	data, err := ranges[0].Read(t.Context(), memReader(obj))
	if err != nil {
		t.Fatal(err)
	}
	for i := range refs {
		if _, err := ranges[0].Chunk(i, data); (i == 1) != errors.Is(err, ErrCorrupt) {
			t.Fatalf("chunk %d: %v", i, err)
		}
	}
	if _, err := ranges[0].Chunk(0, data[1:]); !errors.Is(err, ErrInvalid) {
		t.Fatalf("short data: %v", err)
	}
}

// FuzzPlan feeds refs that no valid pack would contain, such as overlapping
// ones: they must still be covered without a panic.
func FuzzPlan(f *testing.F) {
	f.Add([]byte{0, 0, 10, 0, 5, 10, 1, 3, 0}, uint16(4), uint16(100))
	f.Fuzz(func(t *testing.T, raw []byte, gap, size uint16) {
		raw = raw[:min(len(raw), 300)] // longer inputs only add hashing time
		var refs []Ref
		for ; len(raw) >= 3; raw = raw[3:] {
			refs = append(refs, Ref{
				Pack: ID{1 + raw[0]%3}, Off: HeaderSize + int64(raw[1])*7,
				StoredLen: int64(raw[2]) * 5, Len: int64(raw[2]) * 5,
			})
		}
		ranges, err := Plan(refs, int64(gap), int64(size)+1)
		if err != nil {
			t.Fatal(err)
		}
		covered := 0
		for _, rg := range ranges {
			data := make([]byte, rg.Len)
			for i, w := range rg.Wants {
				covered++
				if w.Ref.Len > 0 && (w.Ref.Off < rg.Off || w.Ref.Off+w.Ref.Len > rg.Off+rg.Len) {
					t.Fatalf("%+v outside its range", w)
				}
				if _, err := rg.Chunk(i, data); !errors.Is(err, ErrCorrupt) {
					t.Fatalf("hash not checked: %v", err)
				}
			}
		}
		if covered != len(refs) {
			t.Fatalf("covered %d of %d", covered, len(refs))
		}
	})
}
