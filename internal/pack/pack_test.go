package pack

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"math"
	"math/rand/v2"
	"os"
	"strings"
	"testing"
)

var testID = ID{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16}

func newBuilder(t testing.TB, kind Kind) *Builder {
	t.Helper()
	b, err := NewBuilder(kind)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

// buildPack seals chunks into a pack named testID and returns a copy.
func buildPack(t testing.TB, chunks ...[]byte) ([]byte, []Ref) {
	t.Helper()
	b := newBuilder(t, KindData)
	b.id = testID
	refs := make([]Ref, len(chunks))
	for i, c := range chunks {
		var err error
		if refs[i], err = b.Add(c); err != nil {
			t.Fatal(err)
		}
	}
	obj, err := b.Seal()
	if err != nil {
		t.Fatal(err)
	}
	return bytes.Clone(obj), refs
}

func randBytes(r *rand.Rand, n int) []byte {
	p := make([]byte, n)
	for i := range p {
		p[i] = byte(r.Uint32())
	}
	return p
}

// countingReader records the reads made through it.
type countingReader struct {
	ReaderAt
	reads []int
}

func (c *countingReader) ReadAt(ctx context.Context, p []byte, off int64) (int, error) {
	c.reads = append(c.reads, len(p))
	return c.ReaderAt.ReadAt(ctx, p, off)
}

func memReader(b []byte) *countingReader {
	return &countingReader{ReaderAt: WithoutContext(bytes.NewReader(b))}
}

func isFormatError(err error) bool {
	return errors.Is(err, ErrCorrupt) || errors.Is(err, ErrUnsupported)
}

func TestRoundTrip(t *testing.T) {
	r := rand.New(rand.NewPCG(1, 2))
	many := make([][]byte, 300)
	for i := range many {
		many[i] = randBytes(r, 1+r.IntN(500))
	}
	for name, chunks := range map[string][][]byte{
		"single":      {[]byte("one chunk")},
		"only empty":  {{}},
		"empty first": {{}, []byte("a"), []byte("b")},
		"empty last":  {[]byte("a"), {}},
		"max chunk":   {randBytes(r, MaxChunkLen)},
		"many":        many,
	} {
		t.Run(name, func(t *testing.T) {
			for _, kind := range []Kind{KindData, KindMeta} {
				b := newBuilder(t, kind)
				var refs []Ref
				for _, c := range chunks {
					ref, err := b.Add(c)
					if err != nil {
						t.Fatal(err)
					}
					refs = append(refs, ref)
				}
				predicted := b.Size()
				obj, err := b.Seal()
				if err != nil {
					t.Fatal(err)
				}
				if len(obj) != predicted || b.Size() != predicted {
					t.Fatalf("sealed %d bytes, Size said %d then %d", len(obj), predicted, b.Size())
				}
				if _, err := Verify(b.ID(), obj); err != nil {
					t.Fatal(err)
				}
				src := memReader(obj)
				x, err := Open(t.Context(), src, b.ID(), int64(len(obj)), 0)
				if err != nil {
					t.Fatal(err)
				}
				if x.Kind() != kind || x.ID() != b.ID() || x.Size() != int64(len(obj)) || x.Count() != len(chunks) {
					t.Fatalf("index %v %v %d %d", x.Kind(), x.ID(), x.Size(), x.Count())
				}
				for i, c := range chunks {
					if got, ok := x.Find(Sum(c)); !ok || got != refs[i] || x.Refs()[i] != refs[i] {
						t.Fatalf("chunk %d: found %v %v, want %v", i, got, ok, refs[i])
					}
					got, err := ReadChunk(t.Context(), src, refs[i])
					if err != nil || !bytes.Equal(got, c) {
						t.Fatalf("chunk %d: %v", i, err)
					}
				}
				if _, ok := x.Find(Hash{1}); ok {
					t.Fatal("found a chunk that is not there")
				}
			}
		})
	}
}

func TestGoldenV1(t *testing.T) {
	text, err := os.ReadFile("testdata/golden_v1.hex")
	if err != nil {
		t.Fatal(err)
	}
	want, err := hex.DecodeString(strings.Join(strings.Fields(string(text)), ""))
	if err != nil {
		t.Fatal(err)
	}
	chunks := [][]byte{[]byte("hello"), {}, []byte("open-spacefs pack v1")}
	got, _ := buildPack(t, chunks...)
	if !bytes.Equal(got, want) {
		t.Fatalf("v1 layout changed; existing packs would be unreadable\ngot  %x\nwant %x", got, want)
	}
	x, err := Verify(testID, want)
	if err != nil {
		t.Fatal(err)
	}
	for i, ref := range x.Refs() {
		if !bytes.Equal(want[ref.Off:ref.Off+ref.Len], chunks[i]) {
			t.Fatalf("chunk %d differs", i)
		}
	}
}

func TestBuilderDedup(t *testing.T) {
	b := newBuilder(t, KindData)
	first, _ := b.Add([]byte("same"))
	size := b.Size()
	again, err := b.Add([]byte("same"))
	if err != nil || again != first || b.Count() != 1 || b.Size() != size {
		t.Fatalf("dedup: %v %v count %d size %d", err, again, b.Count(), b.Size())
	}
	if _, err := b.AddHashed(Sum([]byte("same")), []byte("other length")); !errors.Is(err, ErrInvalid) {
		t.Fatalf("one hash for two lengths: %v", err)
	}
	// A repeated chunk is accepted by a pack that is otherwise full.
	big := make([]byte, MaxChunkLen)
	for i := byte(0); ; i++ {
		big[0] = i
		if _, err := b.Add(big); errors.Is(err, ErrFull) {
			break
		} else if err != nil {
			t.Fatal(err)
		}
	}
	big[0] = 0
	if _, err := b.Add(big); err != nil {
		t.Fatalf("repeat in a full pack: %v", err)
	}
}

func TestBuilderFullBySize(t *testing.T) {
	b := newBuilder(t, KindData)
	big := make([]byte, MaxChunkLen)
	if !b.Fits(MaxChunkLen) || b.Fits(MaxChunkLen+1) || b.Fits(-1) {
		t.Fatal("limits of an empty pack")
	}
	if _, err := b.Add(make([]byte, MaxChunkLen+1)); !errors.Is(err, ErrInvalid) {
		t.Fatalf("oversized chunk: %v", err)
	}
	for i := range 3 {
		big[0] = byte(i)
		if _, err := b.Add(big); err != nil {
			t.Fatal(err)
		}
	}
	room := TargetSize - b.Size() - entrySize
	if !b.Fits(room) || b.Fits(room+1) {
		t.Fatal("Fits is not exact")
	}
	size := b.Size()
	if _, err := b.Add(big[:room+1]); !errors.Is(err, ErrFull) {
		t.Fatalf("got %v", err)
	}
	if b.Size() != size || b.Count() != 3 {
		t.Fatal("ErrFull changed the builder")
	}
	if _, err := b.Add(big[:room]); err != nil {
		t.Fatal(err)
	}
	obj, err := b.Seal()
	if err != nil || len(obj) != TargetSize {
		t.Fatalf("sealed %d bytes, %v", len(obj), err)
	}
	if cap(b.buf) != TargetSize {
		t.Fatalf("buffer grew to %d", cap(b.buf))
	}
	if _, err := Verify(b.ID(), obj); err != nil {
		t.Fatal(err)
	}
}

func TestBuilderFullByCountAndTwoReadOpen(t *testing.T) {
	b := newBuilder(t, KindData)
	for i := range MaxChunks {
		if _, err := b.Add(binary.LittleEndian.AppendUint32(nil, uint32(i))); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := b.Add([]byte("one more")); !errors.Is(err, ErrFull) {
		t.Fatalf("got %v", err)
	}
	obj, err := b.Seal()
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct{ guess, reads int }{
		{0, 2},
		{1, 2},
		{maxFooterSize + trailerSize - 1, 2},
		{maxFooterSize + trailerSize, 1},
		{math.MaxInt, 1},
	} {
		src := memReader(obj)
		x, err := Open(t.Context(), src, b.ID(), int64(len(obj)), tc.guess)
		if err != nil || x.Count() != MaxChunks {
			t.Fatalf("guess %d: %v", tc.guess, err)
		}
		if len(src.reads) != tc.reads {
			t.Fatalf("guess %d: reads %v, want %d", tc.guess, src.reads, tc.reads)
		}
	}
}

func TestBuilderSealAndReset(t *testing.T) {
	if _, err := NewBuilder(Kind(9)); !errors.Is(err, ErrInvalid) {
		t.Fatalf("unknown kind: %v", err)
	}
	b := newBuilder(t, KindData)
	if _, err := b.Seal(); !errors.Is(err, ErrEmpty) {
		t.Fatalf("empty: %v", err)
	}
	if _, err := b.Add([]byte("first")); err != nil {
		t.Fatal(err)
	}
	one, _ := b.Seal()
	two, err := b.Seal()
	if err != nil || &one[0] != &two[0] || len(one) != len(two) {
		t.Fatal("second Seal differs")
	}
	if _, err := b.Add([]byte("late")); !errors.Is(err, ErrSealed) || b.Fits(1) {
		t.Fatalf("add after seal: %v", err)
	}
	oldID, oldBuf := b.ID(), &b.buf[:1][0]
	b.Reset()
	if b.ID() == oldID || b.Count() != 0 || b.Size() != overhead {
		t.Fatal("Reset left state behind")
	}
	ref, err := b.Add([]byte("first")) // must not dedup against the old pack
	if err != nil || ref.Pack != b.ID() || ref.Off != HeaderSize {
		t.Fatalf("after reset: %v %v", ref, err)
	}
	obj, _ := b.Seal()
	if &obj[0] != oldBuf {
		t.Fatal("buffer was not reused")
	}
	if _, err := Verify(b.ID(), obj); err != nil {
		t.Fatal(err)
	}
}

func smallPack(t testing.TB) ([]byte, []Ref) {
	return buildPack(t, []byte("alpha"), nil, []byte("beta beta"), []byte("c"))
}

func TestTruncationAlwaysDetected(t *testing.T) {
	obj, _ := smallPack(t)
	for n := range len(obj) {
		if _, err := Verify(testID, obj[:n]); !errors.Is(err, ErrCorrupt) {
			t.Fatalf("cut to %d: %v", n, err)
		}
		for _, guess := range []int{0, 1} {
			// The listing knows the short size.
			if _, err := Open(t.Context(), memReader(obj[:n]), testID, int64(n), guess); !errors.Is(err, ErrCorrupt) {
				t.Fatalf("cut to %d, guess %d: %v", n, guess, err)
			}
			// The listing still claims the full size.
			if _, err := Open(t.Context(), memReader(obj[:n]), testID, int64(len(obj)), guess); !errors.Is(err, ErrCorrupt) {
				t.Fatalf("cut to %d with a stale size, guess %d: %v", n, guess, err)
			}
		}
		// Bytes lost at the front.
		if _, err := Verify(testID, obj[n+1:]); !errors.Is(err, ErrCorrupt) {
			t.Fatalf("lost first %d: %v", n+1, err)
		}
	}
	if _, err := Verify(testID, append(bytes.Clone(obj), 0)); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("extra byte: %v", err)
	}
}

func TestBitFlipsAlwaysDetected(t *testing.T) {
	obj, refs := smallPack(t)
	for bit := range len(obj) * 8 {
		bad := bytes.Clone(obj)
		bad[bit/8] ^= 1 << (bit % 8)
		if _, err := Verify(testID, bad); !isFormatError(err) {
			t.Fatalf("Verify missed bit %d: %v", bit, err)
		}
		// The way the read path sees it: open, then read every chunk.
		err := func() error {
			src := memReader(bad)
			if _, err := Open(t.Context(), src, testID, int64(len(bad)), 0); err != nil {
				return err
			}
			for _, ref := range refs {
				if _, err := ReadChunk(t.Context(), src, ref); err != nil {
					return err
				}
			}
			return nil
		}()
		if !isFormatError(err) {
			t.Fatalf("read path missed bit %d: %v", bit, err)
		}
	}
}

// TestHostileFooter re-seals each edit, so only the structural checks stand
// between the edit and the caller.
func TestHostileFooter(t *testing.T) {
	obj, _ := smallPack(t)
	le := binary.LittleEndian
	const footerLen = footerBaseSize + 4*entrySize
	foot := len(obj) - trailerSize - footerLen
	entry := func(i int) int { return foot + footerBaseSize + i*entrySize }
	trailer := len(obj) - trailerSize

	for name, tc := range map[string]struct {
		edit func(b []byte)
		want error
	}{
		"count zero":            {func(b []byte) { le.PutUint32(b[foot+4:], 0) }, ErrCorrupt},
		"count short":           {func(b []byte) { le.PutUint32(b[foot+4:], 3) }, ErrCorrupt},
		"count huge":            {func(b []byte) { le.PutUint32(b[foot+4:], math.MaxUint32) }, ErrCorrupt},
		"count wraps to 4":      {func(b []byte) { le.PutUint32(b[foot+4:], 1<<28+4) }, ErrCorrupt},
		"unknown kind":          {func(b []byte) { b[foot] = 3 }, ErrUnsupported},
		"kind unlike header":    {func(b []byte) { b[foot] = byte(KindMeta) }, ErrCorrupt},
		"reserved footer":       {func(b []byte) { b[foot+2] = 1 }, ErrCorrupt},
		"other pack id":         {func(b []byte) { b[foot+8]++ }, ErrCorrupt},
		"unknown flag":          {func(b []byte) { le.PutUint32(b[entry(1)+44:], 1<<31) }, ErrUnsupported},
		"offset in header":      {func(b []byte) { le.PutUint64(b[entry(0)+32:], 0) }, ErrCorrupt},
		"overlap":               {func(b []byte) { le.PutUint64(b[entry(2)+32:], HeaderSize) }, ErrCorrupt},
		"gap":                   {func(b []byte) { b[entry(3)+32]++ }, ErrCorrupt},
		"offset max":            {func(b []byte) { le.PutUint64(b[entry(3)+32:], math.MaxUint64) }, ErrCorrupt},
		"length max":            {func(b []byte) { le.PutUint32(b[entry(3)+40:], math.MaxUint32) }, ErrCorrupt},
		"length over limit":     {func(b []byte) { le.PutUint32(b[entry(3)+40:], MaxChunkLen+1) }, ErrCorrupt},
		"last runs into footer": {func(b []byte) { b[entry(3)+40]++ }, ErrCorrupt},
		"last ends early":       {func(b []byte) { b[entry(3)+40]-- }, ErrCorrupt},
		"repeated hash":         {func(b []byte) { copy(b[entry(3):entry(3)+32], b[entry(0):]) }, ErrCorrupt},
		"footer length zero":    {func(b []byte) { le.PutUint32(b[trailer+32:], 0) }, ErrCorrupt},
		"footer length max":     {func(b []byte) { le.PutUint32(b[trailer+32:], math.MaxUint32) }, ErrCorrupt},
		"footer length partial": {func(b []byte) { le.PutUint32(b[trailer+32:], footerLen-1) }, ErrCorrupt},
		"footer over object":    {func(b []byte) { le.PutUint32(b[trailer+32:], footerLen+entrySize) }, ErrCorrupt},
		"reserved trailer":      {func(b []byte) { b[trailer+38] = 1 }, ErrCorrupt},
		"trailer version":       {func(b []byte) { b[trailer+36] = 2 }, ErrUnsupported},
		"header version":        {func(b []byte) { b[8] = 2 }, ErrCorrupt},
		"reserved header":       {func(b []byte) { b[15] = 1 }, ErrCorrupt},
	} {
		t.Run(name, func(t *testing.T) {
			bad := bytes.Clone(obj)
			tc.edit(bad)
			putChecksum(bad[foot:])
			if _, err := Verify(testID, bad); !errors.Is(err, tc.want) {
				t.Fatalf("got %v, want %v", err, tc.want)
			}
		})
	}
}

func TestOpenRejectsAbsurdSizesWithoutReading(t *testing.T) {
	for _, size := range []int64{math.MinInt64, -1, 0, minPackSize - 1, MaxPackSize + 1, math.MaxInt64} {
		src := memReader(nil)
		if _, err := Open(t.Context(), src, testID, size, 0); !errors.Is(err, ErrCorrupt) || len(src.reads) != 0 {
			t.Fatalf("size %d: %v after reads %v", size, err, src.reads)
		}
	}
}

// errReader fails after delivering n bytes.
type errReader struct {
	n   int
	err error
}

func (e errReader) ReadAt(context.Context, []byte, int64) (int, error) { return e.n, e.err }

func TestIOErrorsAreNotCorruption(t *testing.T) {
	boom := errors.New("connection reset")
	ref := Ref{Hash: Sum(nil), Pack: testID, Off: HeaderSize, Len: 100}
	for _, tc := range []struct {
		src  errReader
		want error
	}{
		{errReader{10, boom}, boom},
		{errReader{10, io.ErrUnexpectedEOF}, io.ErrUnexpectedEOF},
		{errReader{10, nil}, io.ErrUnexpectedEOF},
	} {
		_, openErr := Open(t.Context(), tc.src, testID, 1000, 0)
		_, readErr := ReadChunk(t.Context(), tc.src, ref)
		for _, err := range []error{openErr, readErr} {
			if !errors.Is(err, tc.want) || isFormatError(err) {
				t.Fatalf("source %+v: got %v", tc.src, err)
			}
		}
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := Open(ctx, memReader(make([]byte, 1000)), testID, 1000, 0); !errors.Is(err, context.Canceled) {
		t.Fatalf("cancelled: %v", err)
	}
}

func TestRefValidate(t *testing.T) {
	good := Ref{Pack: testID, Off: HeaderSize, Len: 1}
	if err := good.Validate(); err != nil {
		t.Fatal(err)
	}
	for _, r := range []Ref{
		{Off: HeaderSize, Len: 1},
		{Pack: testID, Off: HeaderSize - 1, Len: 1},
		{Pack: testID, Off: -1, Len: 1},
		{Pack: testID, Off: HeaderSize, Len: -1},
		{Pack: testID, Off: HeaderSize, Len: MaxChunkLen + 1},
		{Pack: testID, Off: MaxPackSize, Len: 1},
		{Pack: testID, Off: math.MaxInt64, Len: MaxChunkLen},
		{Pack: testID, Off: HeaderSize, Len: math.MaxInt64},
	} {
		src := memReader(nil)
		if _, err := ReadChunk(t.Context(), src, r); !errors.Is(err, ErrInvalid) || len(src.reads) != 0 {
			t.Fatalf("%+v: %v", r, err)
		}
		if _, err := Plan([]Ref{good, r}, 0, 1); !errors.Is(err, ErrInvalid) {
			t.Fatalf("Plan accepted %+v: %v", r, err)
		}
	}
}

func TestTextForms(t *testing.T) {
	want := Ref{Hash: Sum([]byte("x")), Pack: NewID(), Off: 16, Len: 1}
	js, err := json.Marshal(want)
	if err != nil {
		t.Fatal(err)
	}
	var got Ref
	if err := json.Unmarshal(js, &got); err != nil || got != want {
		t.Fatalf("%s: %+v %v", js, got, err)
	}
	if k := Key("photos", testID); k != "spaces/photos/v3/packs/0102030405060708090a0b0c0d0e0f10" {
		t.Fatal(k)
	}
	id := testID.String()
	for _, s := range []string{"", id[1:], id + "00", strings.ToUpper(id), "zz" + id[2:], strings.Repeat("0", 32)} {
		if _, err := ParseID(s); !errors.Is(err, ErrInvalid) {
			t.Fatalf("ParseID(%q): %v", s, err)
		}
	}
	if _, err := ParseHash(id); !errors.Is(err, ErrInvalid) {
		t.Fatalf("short hash: %v", err)
	}
	if a, b := NewID(), NewID(); a == b {
		t.Fatal("ids repeat")
	}
}

func FuzzParseTail(f *testing.F) {
	obj, _ := smallPack(f)
	f.Add(obj, uint16(0))
	f.Add(obj[30:], uint16(30))
	f.Add(obj[len(obj)-trailerSize:], uint16(len(obj)-trailerSize))
	f.Add([]byte{}, uint16(5000))
	f.Fuzz(func(t *testing.T, tail []byte, before uint16) {
		size := int64(before) + int64(len(tail))
		checkParse(t, size, tail)
	})
}

// FuzzResealedFooter fixes up the trailer around fuzzed footer bytes, so the
// fuzzer reaches the structural checks behind the checksum.
func FuzzResealedFooter(f *testing.F) {
	obj, _ := smallPack(f)
	foot := len(obj) - trailerSize - footerBaseSize - 4*entrySize
	f.Add(obj[foot:len(obj)-trailerSize], uint32(foot))
	f.Fuzz(func(t *testing.T, footer []byte, before uint32) {
		tail := bytes.Clone(footer)
		if len(tail) >= footerBaseSize {
			copy(tail[8:], testID[:])
		}
		tail = append(tail, obj[len(obj)-trailerSize:]...)
		binary.LittleEndian.PutUint32(tail[len(footer)+checksumSize:], uint32(len(footer)))
		putChecksum(tail)
		checkParse(t, int64(before)+int64(len(tail)), tail)
	})
}

// checkParse requires a typed error or an index that satisfies every
// documented invariant and re-encodes to the same bytes.
func checkParse(t *testing.T, size int64, tail []byte) {
	x, err := ParseTail(testID, size, tail)
	if err != nil {
		var short *ShortTailError
		if errors.As(err, &short) {
			if short.Need <= int64(len(tail)) || short.Need > size || short.Need > maxFooterSize+trailerSize {
				t.Fatalf("need %d with tail %d, size %d", short.Need, len(tail), size)
			}
		} else if !isFormatError(err) {
			t.Fatalf("untyped error %v", err)
		}
		return
	}
	next := int64(HeaderSize)
	for _, r := range x.Refs() {
		if err := r.Validate(); err != nil {
			t.Fatal(err)
		}
		if got, ok := x.Find(r.Hash); !ok || got != r || r.Off != next {
			t.Fatalf("ref %+v, next %d", r, next)
		}
		next += r.Len
	}
	again := appendTail(nil, x.Kind(), x.ID(), x.Refs())
	if next+int64(len(again)) != size || !bytes.HasSuffix(tail, again) {
		t.Fatal("accepted a non-canonical encoding")
	}
}
