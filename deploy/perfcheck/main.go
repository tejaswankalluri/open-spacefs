// Command perfcheck compares two runs of the curated benchmarks and fails if the
// new one is slower or allocates more than the old one, per benchmark:
//
//   - allocs/op and B/op are near-deterministic counts: the median must not grow
//     by more than 1%. (An any-increase rule false-fires on bytes: map growth
//     varies by a few bytes between runs, and an even sample count makes the
//     median land on a half byte.) B/op also needs an absolute step of more than
//     64 bytes, so a median moving from 2 to 3 bytes is not a regression.
//   - ns/op is noisy, especially on shared CI runners: the median must grow by
//     more than 10% to fail.
//
// Usage:
//
//	perfcheck OLD NEW
//
// OLD and NEW are files of `go test -bench` output, each made of several runs
// (the workflow interleaves six single runs per side, so machine drift hits
// both alike). Lines starting with "== " name the package
// whose results follow, as the perf workflow writes them; they keep benchmarks
// of different packages apart.
//
// The verdict goes to stdout, and to $GITHUB_STEP_SUMMARY as a markdown table
// when that variable is set. Exit status is 1 when something regressed.
package main

import (
	"fmt"
	"math"
	"os"
	"sort"
	"strconv"
	"strings"
)

type sample struct {
	ns, bytes, allocs float64
	hasBytes          bool
	hasAllocs         bool
}

type bench struct {
	ns, bytes, allocs []float64
}

// parse reads one benchmark output file into per-benchmark samples.
func parse(path string) (map[string]*bench, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	out := map[string]*bench{}
	pkg := ""
	for _, line := range strings.Split(string(data), "\n") {
		if strings.HasPrefix(line, "== ") {
			pkg = strings.TrimSpace(line[3:])
			continue
		}
		name, s, ok := parseLine(line)
		if !ok {
			continue
		}
		key := name
		if pkg != "" {
			key = pkg + "\x00" + name
		}
		b := out[key]
		if b == nil {
			b = &bench{}
			out[key] = b
		}
		b.ns = append(b.ns, s.ns)
		if s.hasBytes {
			b.bytes = append(b.bytes, s.bytes)
		}
		if s.hasAllocs {
			b.allocs = append(b.allocs, s.allocs)
		}
	}
	return out, nil
}

// parseLine reads one benchmark result line, ignoring extra custom metrics
// some benchmarks print between ns/op and B/op.
func parseLine(line string) (string, sample, bool) {
	f := strings.Fields(line)
	if len(f) < 4 || !strings.HasPrefix(f[0], "Benchmark") {
		return "", sample{}, false
	}
	var s sample
	for i, tok := range f {
		if i == 0 {
			continue
		}
		v, err := strconv.ParseFloat(f[i-1], 64) // the value stands before its unit: "1000 ns/op"
		if err != nil {
			continue
		}
		switch tok {
		case "ns/op":
			s.ns = v
		case "B/op":
			s.bytes, s.hasBytes = v, true
		case "allocs/op":
			s.allocs, s.hasAllocs = v, true
		}
	}
	if s.ns == 0 && !s.hasBytes && !s.hasAllocs {
		return "", sample{}, false
	}
	return trimCPU(f[0]), s, true
}

// trimCPU drops the -<procs> suffix the testing package adds ("BenchmarkX-8",
// "BenchmarkX/sub-8").
func trimCPU(name string) string {
	i := strings.LastIndex(name, "-")
	if i < 0 {
		return name
	}
	for _, r := range name[i+1:] {
		if r < '0' || r > '9' {
			return name
		}
	}
	return name[:i]
}

func median(xs []float64) float64 {
	if len(xs) == 0 {
		return math.NaN()
	}
	s := append([]float64(nil), xs...)
	sort.Float64s(s)
	n := len(s)
	if n%2 == 1 {
		return s[n/2]
	}
	return (s[n/2-1] + s[n/2]) / 2
}

type verdict struct {
	key, metric string
	old, new    float64
	regressed   bool
	note        string
}

// compare returns one verdict per benchmark and metric that is present on both
// sides, plus a note verdict for benchmarks that only exist on one side.
func compare(old, new map[string]*bench) []verdict {
	keys := map[string]bool{}
	for k := range old {
		keys[k] = true
	}
	for k := range new {
		keys[k] = true
	}
	sorted := make([]string, 0, len(keys))
	for k := range keys {
		sorted = append(sorted, k)
	}
	sort.Strings(sorted)

	var out []verdict
	for _, k := range sorted {
		o, n := old[k], new[k]
		name := k
		if _, rest, ok := strings.Cut(k, "\x00"); ok {
			name = rest
		}
		switch {
		case o == nil:
			out = append(out, verdict{key: name, note: "new benchmark"})
			continue
		case n == nil:
			out = append(out, verdict{key: name, note: "removed benchmark"})
			continue
		}
		// ns/op gets a 10% margin plus sample separation (the clock is noisy);
		// the allocation metrics get a 1% margin for run-to-run count jitter.
		out = append(out, metricVerdict(name, "ns/op", o.ns, n.ns, 0.10, 0, true)...)
		out = append(out, metricVerdict(name, "B/op", o.bytes, n.bytes, 0.01, 64, false)...)
		out = append(out, metricVerdict(name, "allocs/op", o.allocs, n.allocs, 0.01, 0, false)...)
	}
	return out
}

// metricVerdict judges one metric: regressed when the median grows past the
// relative margin and by more than floor in absolute terms. With separate, the
// new samples must also sit above the old median (the clock is noisy).
func metricVerdict(name, metric string, ov, nv []float64, margin, floor float64, separate bool) []verdict {
	if len(ov) == 0 || len(nv) == 0 {
		return nil
	}
	o, n := median(ov), median(nv)
	regressed := n > o*(1+margin) && n-o > floor
	if o == 0 {
		regressed = n > floor
	}
	if separate && regressed {
		// The clock is noisy: a median up by the margin is only a regression when
		// the new samples also sit above the old median, not straddling it.
		mn := nv[0]
		for _, v := range nv {
			mn = math.Min(mn, v)
		}
		regressed = regressed && mn > o
	}
	return []verdict{{key: name, metric: metric, old: o, new: n, regressed: regressed}}
}

func delta(v verdict) string {
	if v.old == 0 {
		if v.new == 0 {
			return "0%"
		}
		return "new"
	}
	return fmt.Sprintf("%+.1f%%", 100*(v.new-v.old)/v.old)
}

func format(vs []verdict) (plain, markdown string, regressed int) {
	var p, m strings.Builder
	p.WriteString(fmt.Sprintf("%-48s %-10s %14s %14s %10s\n", "Benchmark", "Metric", "Old", "New", "Change"))
	m.WriteString("| Benchmark | Metric | Old | New | Change |\n|---|---|---:|---:|---:|\n")
	for _, v := range vs {
		if v.note != "" {
			p.WriteString(fmt.Sprintf("%-48s %s\n", v.key, v.note))
			m.WriteString(fmt.Sprintf("| %s | | | | %s |\n", v.key, v.note))
			continue
		}
		if v.regressed {
			regressed++
		}
		// Only rows that moved enough to matter, or regressed, are listed.
		changed := v.old == 0 && v.new > 0 || v.old != 0 && math.Abs(v.new-v.old)/v.old > 0.01
		if !changed && !v.regressed {
			continue
		}
		mark := ""
		if v.regressed {
			mark = " REGRESSED"
		}
		p.WriteString(fmt.Sprintf("%-48s %-10s %14.0f %14.0f %10s%s\n", v.key, v.metric, v.old, v.new, delta(v), mark))
		m.WriteString(fmt.Sprintf("| %s | %s | %.0f | %.0f | %s%s |\n", v.key, v.metric, v.old, v.new, delta(v), mark))
	}
	return p.String(), m.String(), regressed
}

func main() {
	if len(os.Args) != 3 {
		fmt.Fprintf(os.Stderr, "usage: perfcheck OLD NEW\n")
		os.Exit(2)
	}
	oldB, err := parse(os.Args[1])
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(2)
	}
	newB, err := parse(os.Args[2])
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(2)
	}
	vs := compare(oldB, newB)
	plain, markdown, regressed := format(vs)
	fmt.Print(plain)
	if path := os.Getenv("GITHUB_STEP_SUMMARY"); path != "" {
		var b strings.Builder
		b.WriteString("## Benchmarks: base vs head\n\n")
		if regressed > 0 {
			fmt.Fprintf(&b, "**%d regression(s).** Allocations and bytes must not grow by more than 1%%; time must not grow by more than 10%%.\n\n", regressed)
		} else {
			b.WriteString("No regressions.\n\n")
		}
		b.WriteString(markdown)
		if f, err := os.OpenFile(path, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0o644); err == nil {
			_, _ = f.WriteString(b.String())
			_ = f.Close()
		}
	}
	if regressed > 0 {
		fmt.Printf("\n%d regression(s)\n", regressed)
		os.Exit(1)
	}
}
