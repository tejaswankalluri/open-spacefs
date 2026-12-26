package main

import (
	"math"
	"os"
	"path/filepath"
	"testing"
)

const sampleOld = `== ./internal/pack/
BenchmarkBuild-8           100  1000 ns/op  200 B/op  2 allocs/op
BenchmarkBuild-8           100  1100 ns/op  200 B/op  2 allocs/op
BenchmarkEncode-8          100  5000 ns/op  227.69 MB/s  106.4 bytes/file  5242319 B/op  44 allocs/op
BenchmarkFast-8            100    100 ns/op    0 B/op  0 allocs/op
BenchmarkGone-8            100   3000 ns/op  100 B/op  1 allocs/op
`

const sampleNew = `== ./internal/pack/
BenchmarkBuild-8           100  1050 ns/op  200 B/op  3 allocs/op
BenchmarkBuild-8           100  1150 ns/op  200 B/op  3 allocs/op
BenchmarkEncode-8          100  5200 ns/op  230.00 MB/s  106.4 bytes/file  5242319 B/op  44 allocs/op
BenchmarkFast-8            100    105 ns/op    0 B/op  0 allocs/op
BenchmarkFresh-8           100   2000 ns/op  100 B/op  1 allocs/op
`

func writeSample(t *testing.T, name, text string) string {
	t.Helper()
	p := filepath.Join(t.TempDir(), name)
	if err := os.WriteFile(p, []byte(text), 0o600); err != nil {
		t.Fatal(err)
	}
	return p
}

func TestParseAndCompare(t *testing.T) {
	oldB, err := parse(writeSample(t, "old.txt", sampleOld))
	if err != nil {
		t.Fatal(err)
	}
	newB, err := parse(writeSample(t, "new.txt", sampleNew))
	if err != nil {
		t.Fatal(err)
	}
	vs := compare(oldB, newB)
	byMetric := map[string]verdict{}
	notes := map[string]string{}
	for _, v := range vs {
		if v.note != "" {
			notes[v.key] = v.note
			continue
		}
		byMetric[v.key+"/"+v.metric] = v
	}
	// Build: ns/op 1050 -> 1100 median is +4.8% (within margin), allocs 2 -> 3 regresses.
	if v := byMetric["BenchmarkBuild/ns/op"]; v.regressed || v.old != 1050 || v.new != 1100 {
		t.Errorf("build ns/op: %+v", v)
	}
	if v := byMetric["BenchmarkBuild/allocs/op"]; !v.regressed {
		t.Errorf("build allocs: %+v, want regressed", v)
	}
	// Encode: custom metrics around B/op do not disturb the parsing; +4% time passes.
	if v := byMetric["BenchmarkEncode/ns/op"]; v.regressed {
		t.Errorf("encode ns/op: %+v, want pass", v)
	}
	if v := byMetric["BenchmarkEncode/B/op"]; v.regressed || v.old != 5242319 {
		t.Errorf("encode B/op: %+v", v)
	}
	// Fast: +5% of a tiny time passes; identical zero allocations pass.
	if v := byMetric["BenchmarkFast/ns/op"]; v.regressed {
		t.Errorf("fast ns/op: %+v, want pass", v)
	}
	if notes["BenchmarkGone"] != "removed benchmark" || notes["BenchmarkFresh"] != "new benchmark" {
		t.Errorf("notes: %v", notes)
	}
	_, _, regressed := format(vs)
	if regressed != 1 {
		t.Errorf("regressed = %d, want 1", regressed)
	}
}

func TestTimeMargin(t *testing.T) {
	old := map[string]*bench{"BenchmarkSlow": {ns: []float64{1000}}}
	slow := map[string]*bench{"BenchmarkSlow": {ns: []float64{1150}}}
	vs := compare(old, slow)
	if len(vs) != 1 || !vs[0].regressed {
		t.Errorf("+15%% ns/op: %+v, want one regression", vs)
	}
	ok := map[string]*bench{"BenchmarkSlow": {ns: []float64{1090}}}
	if vs := compare(old, ok); len(vs) != 1 || vs[0].regressed {
		t.Errorf("+9%% ns/op: %+v, want pass", vs)
	}
	// Median +15% but half the samples are below the old median: noise, not a regression.
	straddle := map[string]*bench{"BenchmarkSlow": {ns: []float64{900, 900, 900, 1300, 1300, 1300}}}
	if vs := compare(old, straddle); len(vs) != 1 || vs[0].regressed {
		t.Errorf("straddling samples: %+v, want pass", vs)
	}
}

func TestAllocJitterPasses(t *testing.T) {
	// A few bytes (or one alloc in a hundred thousand) more between runs is jitter,
	// from map growth and even-count medians landing on a half. Seen on CI: B/op
	// 1054744 -> 1054748 and allocs/op 126892 -> 126893, code unchanged.
	old := map[string]*bench{"BenchmarkBig": {bytes: []float64{1054744, 1054745}, allocs: []float64{126892, 126893}}}
	newB := map[string]*bench{"BenchmarkBig": {bytes: []float64{1054748, 1054749}, allocs: []float64{126893, 126894}}}
	for _, v := range compare(old, newB) {
		if v.regressed {
			t.Errorf("jitter regressed: %+v", v)
		}
	}
	// Near-zero byte counts: a median moving 2 -> 3 bytes is quantization noise.
	smallOld := map[string]*bench{"BenchmarkTiny": {bytes: []float64{2, 2, 3}}}
	smallNew := map[string]*bench{"BenchmarkTiny": {bytes: []float64{3, 3, 3}}}
	for _, v := range compare(smallOld, smallNew) {
		if v.regressed {
			t.Errorf("tiny B/op regressed: %+v", v)
		}
	}
	// But a real step up still fails.
	big := map[string]*bench{"BenchmarkBig": {bytes: []float64{1200000}, allocs: []float64{130000}}}
	for _, want := range []string{"B/op", "allocs/op"} {
		found := false
		for _, v := range compare(old, big) {
			if v.metric == want && v.regressed {
				found = true
			}
		}
		if !found {
			t.Errorf("%s step-up was not a regression", want)
		}
	}
}

func TestParseLineShapes(t *testing.T) {
	for line, wantName := range map[string]string{
		"BenchmarkBuild/15x1048576/hash-8  100  12157981 ns/op  1293.69 MB/s  0 B/op  0 allocs/op":       "BenchmarkBuild/15x1048576/hash",
		"BenchmarkCatchUp/450ms_GET,_scaled_1:25-8  2  671516186 ns/op  18637700 B/op  127941 allocs/op": "BenchmarkCatchUp/450ms_GET,_scaled_1:25",
		"BenchmarkResolve-8  37  29994828 ns/op  2999 ns/file  22144097 B/op  171274 allocs/op":          "BenchmarkResolve",
	} {
		name, s, ok := parseLine(line)
		if !ok || name != wantName {
			t.Errorf("%q: %q %v %v, want %q", line, name, s, ok, wantName)
		}
	}
	if _, _, ok := parseLine("ok  \tgithub.com/x/internal/pack\t16.601s"); ok {
		t.Error("non-benchmark line parsed")
	}
	if got := median([]float64{3, 1, 2}); got != 2 {
		t.Errorf("median odd: %v", got)
	}
	if got := median([]float64{4, 1, 3, 2}); got != 2.5 {
		t.Errorf("median even: %v", got)
	}
	if !math.IsNaN(median(nil)) {
		t.Error("median of nothing is not NaN")
	}
}
