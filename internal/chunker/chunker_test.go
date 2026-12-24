package chunker

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"io"
	"math/rand"
	"sync"
	"testing"

	chunkers "github.com/PlakarKorp/go-cdc-chunkers"
	_ "github.com/PlakarKorp/go-cdc-chunkers/chunkers/fastcdc"
)

var errTestSentinel = errors.New("test sentinel")

func shaKey(b []byte) string {
	s := sha256.Sum256(b)
	return hex.EncodeToString(s[:])
}

// patternBytes builds a dedup-friendly corpus: 1 MiB blocks from one seeded
// base with a few mutated blocks (mirrors the ADR-019 eval corpus).
func patternBytes(t *testing.T, blocks int, mutate map[int]int64) []byte {
	t.Helper()
	rng := rand.New(rand.NewSource(42))
	base := make([]byte, 1<<20)
	if _, err := rng.Read(base); err != nil {
		t.Fatal(err)
	}
	out := make([]byte, 0, blocks<<20)
	for i := 0; i < blocks; i++ {
		if seed, ok := mutate[i]; ok {
			mr := rand.New(rand.NewSource(seed))
			tmp := make([]byte, 1<<20)
			if _, err := mr.Read(tmp); err != nil {
				t.Fatal(err)
			}
			out = append(out, tmp...)
		} else {
			out = append(out, base...)
		}
	}
	return out
}

func mustNew(t *testing.T, opts Options) *Chunker {
	t.Helper()
	c, err := New(opts)
	if err != nil {
		t.Fatalf("New(%+v): %v", opts, err)
	}
	return c
}

// byteWeightedReuse reports the fraction of edited's bytes carried by chunks
// identical (by sha256) to base — the M5 resync metric.
func byteWeightedReuse(base, edited []Chunk) float64 {
	avail := map[string]int64{}
	for _, c := range base {
		avail[shaKey(c.Data)] += int64(len(c.Data))
	}
	var shared, total int64
	for _, c := range edited {
		total += int64(len(c.Data))
		k := shaKey(c.Data)
		if avail[k] > 0 {
			use := int64(len(c.Data))
			if use > avail[k] {
				use = avail[k]
			}
			shared += use
			avail[k] -= use
		}
	}
	if total == 0 {
		return 1
	}
	return float64(shared) / float64(total)
}

func TestDefaultOptionsValid(t *testing.T) {
	if err := DefaultOptions().Validate(); err != nil {
		t.Fatalf("DefaultOptions invalid: %v", err)
	}
}

func TestValidateRejects(t *testing.T) {
	good := DefaultOptions()
	cases := map[string]func(*Options){
		"zero":        func(o *Options) { *o = Options{} },
		"min>=target": func(o *Options) { o.MinSize = o.TargetSize },
		"max<=target": func(o *Options) { o.MaxSize = o.TargetSize },
		"targetpow2":  func(o *Options) { o.TargetSize = 3 << 20 },
		"minTooSmall": func(o *Options) { o.MinSize = 32 },
		"maxTooBig":   func(o *Options) { o.MaxSize = 2 << 30 },
	}
	for name, mut := range cases {
		o := good
		mut(&o)
		if _, err := New(o); err == nil {
			t.Errorf("%s: New accepted invalid options %+v", name, o)
		}
	}
}

func TestEmptyAndTiny(t *testing.T) {
	c := mustNew(t, DefaultOptions())
	for _, data := range [][]byte{nil, {}, []byte("hello-open-spacefs")} {
		ch, err := c.Split(data)
		if err != nil {
			t.Fatalf("Split(%d bytes): %v", len(data), err)
		}
		if len(data) == 0 && len(ch) != 0 {
			t.Fatalf("empty input produced %d chunks", len(ch))
		}
		if len(data) > 0 {
			if len(ch) != 1 || !bytes.Equal(ch[0].Data, data) {
				t.Fatalf("tiny input: got %d chunks, want 1 identical", len(ch))
			}
			if ch[0].Offset != 0 {
				t.Fatalf("tiny chunk offset = %d, want 0", ch[0].Offset)
			}
		}
	}
}

func TestSplitReassemblyAndGeometry(t *testing.T) {
	data := patternBytes(t, 24, map[int]int64{5: 99, 17: 100})
	c := mustNew(t, DefaultOptions())
	ch, err := c.Split(data)
	if err != nil {
		t.Fatalf("Split: %v", err)
	}
	if len(ch) == 0 {
		t.Fatal("no chunks produced")
	}
	var off int64
	h := sha256.New()
	for i, ck := range ch {
		if ck.Index != i {
			t.Fatalf("chunk %d has Index %d", i, ck.Index)
		}
		if ck.Offset != off {
			t.Fatalf("chunk %d offset %d, want %d (non-contiguous)", i, ck.Offset, off)
		}
		if i != len(ch)-1 && (len(ck.Data) < DefaultMinSize || len(ck.Data) > DefaultMaxSize) {
			t.Fatalf("non-tail chunk %d len %d outside [%d,%d]",
				i, len(ck.Data), DefaultMinSize, DefaultMaxSize)
		}
		if len(ck.Data) <= 0 || len(ck.Data) > DefaultMaxSize {
			t.Fatalf("chunk %d len %d invalid", i, len(ck.Data))
		}
		h.Write(ck.Data)
		off += int64(len(ck.Data))
	}
	if off != int64(len(data)) {
		t.Fatalf("reassembled %d bytes, input %d", off, len(data))
	}
	if got, want := hex.EncodeToString(h.Sum(nil)), shaKey(data); got != want {
		t.Fatal("reassembled bytes differ from input")
	}
}

func TestDeterministic(t *testing.T) {
	data := patternBytes(t, 24, map[int]int64{5: 99})
	c := mustNew(t, DefaultOptions())
	a, err := c.Split(data)
	if err != nil {
		t.Fatal(err)
	}
	b, err := c.Split(data)
	if err != nil {
		t.Fatal(err)
	}
	if len(a) != len(b) {
		t.Fatalf("chunk counts differ: %d vs %d", len(a), len(b))
	}
	for i := range a {
		if a[i].Offset != b[i].Offset || len(a[i].Data) != len(b[i].Data) ||
			shaKey(a[i].Data) != shaKey(b[i].Data) {
			t.Fatalf("chunk %d differs between identical splits", i)
		}
	}
}

// TestPooledMatchesPlain verifies the pooled-buffer wrapper cuts identical
// boundaries to a directly-constructed (self-buffered) plakar chunker.
func TestPooledMatchesPlain(t *testing.T) {
	data := patternBytes(t, 24, map[int]int64{5: 99, 17: 100})
	c := mustNew(t, DefaultOptions())
	got, err := c.Split(data)
	if err != nil {
		t.Fatal(err)
	}
	o := DefaultOptions()
	ref, err := chunkers.NewChunker(Algorithm, bytes.NewReader(data), &chunkers.ChunkerOpts{
		MinSize: o.MinSize, NormalSize: o.TargetSize, MaxSize: o.MaxSize,
	})
	if err != nil {
		t.Fatal(err)
	}
	var want []Chunk
	var off int64
	for {
		raw, err := ref.Next()
		if len(raw) > 0 {
			want = append(want, Chunk{Index: len(want), Offset: off, Data: append([]byte(nil), raw...)})
			off += int64(len(raw))
		}
		if err == io.EOF {
			break
		}
		if err != nil {
			t.Fatal(err)
		}
	}
	if len(got) != len(want) {
		t.Fatalf("pooled=%d chunks vs plain=%d", len(got), len(want))
	}
	for i := range got {
		if got[i].Offset != want[i].Offset || shaKey(got[i].Data) != shaKey(want[i].Data) {
			t.Fatalf("chunk %d differs pooled vs plain", i)
		}
	}
}

// TestCopiesAreOwned mutates returned data and re-splits: pool-buffer reuse
// across calls must never alias previously returned chunks.
func TestCopiesAreOwned(t *testing.T) {
	data := patternBytes(t, 8, nil)
	c := mustNew(t, DefaultOptions())
	a, err := c.Split(data)
	if err != nil {
		t.Fatal(err)
	}
	for _, ck := range a {
		for i := range ck.Data {
			ck.Data[i] ^= 0xff
		}
	}
	b, err := c.Split(data)
	if err != nil {
		t.Fatal(err)
	}
	if len(a) != len(b) {
		t.Fatalf("counts differ after mutation: %d vs %d", len(a), len(b))
	}
	for i := range b {
		if shaKey(b[i].Data) != shaKey(data[b[i].Offset:b[i].Offset+int64(len(b[i].Data))]) {
			t.Fatalf("chunk %d not byte-equal to source after prior mutation", i)
		}
	}
}

func TestConcurrentSharedChunker(t *testing.T) {
	data := patternBytes(t, 8, nil)
	c := mustNew(t, DefaultOptions())
	const workers = 8
	res := make([][]Chunk, workers)
	errs := make([]error, workers)
	var wg sync.WaitGroup
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			res[w], errs[w] = c.Split(data)
		}(w)
	}
	wg.Wait()
	for w := 0; w < workers; w++ {
		if errs[w] != nil {
			t.Fatalf("worker %d: %v", w, errs[w])
		}
		if len(res[w]) != len(res[0]) {
			t.Fatalf("worker %d got %d chunks, want %d", w, len(res[w]), len(res[0]))
		}
		for i := range res[w] {
			if shaKey(res[w][i].Data) != shaKey(res[0][i].Data) {
				t.Fatalf("worker %d chunk %d differs", w, i)
			}
		}
	}
}

func TestSplitReaderMatchesSplit(t *testing.T) {
	data := patternBytes(t, 16, map[int]int64{3: 7})
	c := mustNew(t, DefaultOptions())
	a, err := c.Split(data)
	if err != nil {
		t.Fatal(err)
	}
	b, err := c.SplitReader(bytes.NewReader(data))
	if err != nil {
		t.Fatal(err)
	}
	if len(a) != len(b) {
		t.Fatalf("Split=%d vs SplitReader=%d chunks", len(a), len(b))
	}
	for i := range a {
		if a[i].Offset != b[i].Offset || shaKey(a[i].Data) != shaKey(b[i].Data) {
			t.Fatalf("chunk %d differs Split vs SplitReader", i)
		}
	}
}

// TestResyncReuse90 is the M5 exit-bar metric at honest scale: a 1-byte
// prepend or mid-insert over 64 MiB must reuse >= 90% of bytes by chunk key
// (fixed 4 MiB blocks score ~0% / ~47% on the same edits).
func TestResyncReuse90(t *testing.T) {
	if testing.Short() {
		t.Skip("resync needs full scale; run without -short")
	}
	data := patternBytes(t, 64, map[int]int64{5: 99, 17: 100, 40: 101})
	c := mustNew(t, DefaultOptions())
	base, err := c.Split(data)
	if err != nil {
		t.Fatal(err)
	}
	pre := append([]byte("X"), data...)
	mid := append(append(append([]byte(nil), data[:len(data)/2]...), 'Y'), data[len(data)/2:]...)
	for name, edited := range map[string][]byte{"prepend": pre, "mid-insert": mid} {
		ch, err := c.Split(edited)
		if err != nil {
			t.Fatal(err)
		}
		if r := byteWeightedReuse(base, ch); r < 0.90 {
			t.Errorf("%s reuse = %.3f, want >= 0.90 (base=%d edited=%d chunks)",
				name, r, len(base), len(ch))
		} else {
			t.Logf("%s reuse = %.1f%% (%d -> %d chunks)", name, r*100, len(base), len(ch))
		}
	}
	dup, err := c.Split(append([]byte(nil), data...))
	if err != nil {
		t.Fatal(err)
	}
	if r := byteWeightedReuse(base, dup); r != 1 {
		t.Errorf("duplicate reuse = %.4f, want 1.0", r)
	}
}

func TestSplitFuncMatchesSplit(t *testing.T) {
	data := patternBytes(t, 16, map[int]int64{3: 7})
	c := mustNew(t, DefaultOptions())
	want, err := c.Split(data)
	if err != nil {
		t.Fatal(err)
	}
	var got []Chunk
	if err := c.SplitFunc(bytes.NewReader(data), func(off int64, b []byte) error {
		got = append(got, Chunk{Index: len(got), Offset: off, Data: append([]byte(nil), b...)})
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if len(got) != len(want) {
		t.Fatalf("SplitFunc=%d chunks vs Split=%d", len(got), len(want))
	}
	for i := range got {
		if got[i].Offset != want[i].Offset || shaKey(got[i].Data) != shaKey(want[i].Data) {
			t.Fatalf("chunk %d differs SplitFunc vs Split", i)
		}
	}
}

func TestSplitFuncEmptyAndError(t *testing.T) {
	c := mustNew(t, DefaultOptions())
	calls := 0
	if err := c.SplitFunc(bytes.NewReader(nil), func(off int64, b []byte) error {
		calls++
		return nil
	}); err != nil {
		t.Fatalf("empty SplitFunc: %v", err)
	}
	if calls != 0 {
		t.Fatalf("empty input: fn called %d times", calls)
	}
	sentinel := errTestSentinel
	if err := c.SplitFunc(bytes.NewReader([]byte("0123456789abcdef")),
		func(off int64, b []byte) error { return sentinel }); err != sentinel {
		t.Fatalf("fn error not propagated: %v", err)
	}
}
