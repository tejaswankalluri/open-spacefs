package pack

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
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

// TestPermanentLimits spells the limits out as numbers. They are part of the
// format: existing packs and other builds depend on them.
func TestPermanentLimits(t *testing.T) {
	for name, tc := range map[string]struct{ got, want int }{
		"pack target":         {TargetSize, 16_777_216},
		"logical chunk":       {MaxChunkLen, 4_194_304},
		"stored chunk":        {MaxStoredLen, 4_259_840},
		"chunks per pack":     {MaxChunks, 16_384},
		"largest object read": {MaxPackSize, 67_108_864},
		"footer, any version": {maxFrameFooter, 4_194_304},
		"trailer":             {trailerSize, 48},
	} {
		if tc.got != tc.want {
			t.Errorf("%s: %d, want %d", name, tc.got, tc.want)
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
	for _, other := range []string{"diff", "other length"} {
		if _, err := b.AddHashed(Sum([]byte("same")), []byte(other)); !errors.Is(err, ErrInvalid) {
			t.Fatalf("one hash for two contents: %v", err)
		}
	}
	// A wrong hash must not make a later, correct Add return the bad chunk.
	if _, err := b.AddHashed(Sum([]byte("right")), []byte("wrong")); err != nil {
		t.Fatal(err)
	}
	if _, err := b.Add([]byte("right")); !errors.Is(err, ErrInvalid) {
		t.Fatalf("got the wrongly named chunk: %v", err)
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
	const fullTail = footerBaseSize + MaxChunks*entrySize + trailerSize
	for _, tc := range []struct{ guess, reads int }{
		{0, 2},
		{1, 2},
		{fullTail - 1, 2},
		{fullTail, 1},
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
		if _, err := Verify(testID, bad); !errors.Is(err, ErrCorrupt) {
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
		if !errors.Is(err, ErrCorrupt) {
			t.Fatalf("read path missed bit %d: %v", bit, err)
		}
	}
}

// sealTail builds a tail with a valid checksum around any footer bytes.
func sealTail(footer []byte) []byte {
	tail := bytes.Clone(footer)
	tail = append(tail, make([]byte, checksumSize)...)
	tail = binary.LittleEndian.AppendUint32(tail, uint32(len(footer)))
	tail = binary.LittleEndian.AppendUint16(tail, version)
	tail = append(tail, 0, 0)
	tail = append(tail, trailerMagic...)
	putChecksum(tail)
	return tail
}

// TestHostileFooter edits a footer and re-seals it, then parses the tail alone,
// so only the structural checks stand between the edit and the caller.
func TestHostileFooter(t *testing.T) {
	obj, _ := smallPack(t)
	le := binary.LittleEndian
	const footerLen = footerBaseSize + 4*entrySize
	foot := len(obj) - trailerSize - footerLen
	entry := func(i int) int { return footerBaseSize + i*entrySize }
	const trailer = footerLen

	setLens := func(b []byte, i int, n uint32) {
		le.PutUint32(b[entry(i)+36:], n)
		le.PutUint32(b[entry(i)+40:], n)
	}
	for name, tc := range map[string]struct {
		edit func(b []byte)
		want error
	}{
		"unedited":              {func(b []byte) {}, nil},
		"count zero":            {func(b []byte) { le.PutUint32(b[4:], 0) }, ErrCorrupt},
		"count short":           {func(b []byte) { le.PutUint32(b[4:], 3) }, ErrCorrupt},
		"count huge":            {func(b []byte) { le.PutUint32(b[4:], math.MaxUint32) }, ErrCorrupt},
		"count wraps to 4":      {func(b []byte) { le.PutUint32(b[4:], 1<<28+4) }, ErrCorrupt},
		"unknown kind":          {func(b []byte) { b[0] = 3 }, ErrUnsupported},
		"reserved footer 1":     {func(b []byte) { b[1] = 1 }, ErrUnsupported},
		"reserved footer 2":     {func(b []byte) { b[2] = 1 }, ErrUnsupported},
		"reserved footer 3":     {func(b []byte) { b[3] = 1 }, ErrUnsupported},
		"other pack id":         {func(b []byte) { b[8]++ }, ErrCorrupt},
		"unknown codec":         {func(b []byte) { b[entry(1)+44] = 1 }, ErrUnsupported},
		"unknown cipher":        {func(b []byte) { b[entry(1)+45] = 1 }, ErrUnsupported},
		"reserved entry low":    {func(b []byte) { b[entry(1)+46] = 1 }, ErrUnsupported},
		"reserved entry high":   {func(b []byte) { b[entry(1)+47] = 0x80 }, ErrUnsupported},
		"offset in header":      {func(b []byte) { le.PutUint32(b[entry(0)+32:], 0) }, ErrCorrupt},
		"overlap":               {func(b []byte) { le.PutUint32(b[entry(2)+32:], HeaderSize) }, ErrCorrupt},
		"gap":                   {func(b []byte) { b[entry(3)+32]++ }, ErrCorrupt},
		"offset max":            {func(b []byte) { le.PutUint32(b[entry(3)+32:], math.MaxUint32) }, ErrCorrupt},
		"lengths max":           {func(b []byte) { setLens(b, 3, math.MaxUint32) }, ErrUnsupported},
		"logical over limit":    {func(b []byte) { le.PutUint32(b[entry(3)+40:], MaxChunkLen+1) }, ErrUnsupported},
		"stored over limit":     {func(b []byte) { le.PutUint32(b[entry(3)+36:], MaxStoredLen+1) }, ErrUnsupported},
		"stored at limit":       {func(b []byte) { le.PutUint32(b[entry(3)+36:], MaxStoredLen) }, ErrCorrupt},
		"logical differs":       {func(b []byte) { b[entry(3)+40]++ }, ErrCorrupt},
		"last runs into footer": {func(b []byte) { setLens(b, 3, 2) }, ErrCorrupt},
		"last ends early":       {func(b []byte) { setLens(b, 3, 0) }, ErrCorrupt},
		"repeated hash":         {func(b []byte) { copy(b[entry(3):entry(3)+32], b[entry(0):]) }, ErrCorrupt},
		"footer length zero":    {func(b []byte) { le.PutUint32(b[trailer+32:], 0) }, ErrCorrupt},
		"footer length max":     {func(b []byte) { le.PutUint32(b[trailer+32:], math.MaxUint32) }, ErrCorrupt},
		"footer over object":    {func(b []byte) { le.PutUint32(b[trailer+32:], uint32(len(obj)-trailerSize+1)) }, ErrCorrupt},
		"reserved trailer":      {func(b []byte) { b[trailer+38] = 1 }, ErrUnsupported},
		"version 0":             {func(b []byte) { b[trailer+36] = 0 }, ErrUnsupported},
		"version 2":             {func(b []byte) { b[trailer+36] = 2 }, ErrUnsupported},
	} {
		t.Run(name, func(t *testing.T) {
			tail := bytes.Clone(obj[foot:])
			tc.edit(tail)
			putChecksum(tail)
			if _, err := ParseTail(testID, int64(len(obj)), tail); !errors.Is(err, tc.want) {
				t.Fatalf("got %v, want %v", err, tc.want)
			}
			if tc.want == nil {
				return
			}
			// The same edit without a matching checksum is damage.
			tail[len(tail)-trailerSize] ^= 1
			if _, err := ParseTail(testID, int64(len(obj)), tail); !errors.Is(err, ErrCorrupt) {
				t.Fatalf("with a bad checksum: %v", err)
			}
		})
	}
}

// TestHostileFooterShapes covers footers whose length is itself the problem.
func TestHostileFooterShapes(t *testing.T) {
	obj, refs := smallPack(t)
	good := obj[len(obj)-trailerSize-footerBaseSize-len(refs)*entrySize : len(obj)-trailerSize]
	chunkEnd := len(obj) - trailerSize - len(good)

	footerOf := func(refs []Ref) []byte {
		tail := appendTail(nil, KindData, testID, refs)
		return tail[:len(tail)-trailerSize]
	}
	empties := func(n int) []Ref {
		refs := make([]Ref, n)
		for i := range refs {
			refs[i] = Ref{Hash: Hash{1, byte(i), byte(i >> 8)}, Pack: testID, Off: HeaderSize}
		}
		return refs
	}
	long := func(n int64) []Ref {
		return []Ref{{Hash: Hash{1}, Pack: testID, Off: HeaderSize, StoredLen: n, Len: n}}
	}
	for name, tc := range map[string]struct {
		footer   []byte
		chunkEnd int
		want     error
	}{
		"stray byte after entries": {append(bytes.Clone(good), 0), chunkEnd, ErrCorrupt},
		"stray half entry":         {append(bytes.Clone(good), make([]byte, entrySize/2)...), chunkEnd, ErrCorrupt},
		"one byte":                 {good[:1], chunkEnd, ErrCorrupt},
		"no entries":               {footerOf(nil), HeaderSize, ErrCorrupt},
		"most chunks":              {footerOf(empties(MaxChunks)), HeaderSize, nil},
		"too many chunks":          {footerOf(empties(MaxChunks + 1)), HeaderSize, ErrUnsupported},
		"longest chunk":            {footerOf(long(MaxChunkLen)), HeaderSize + MaxChunkLen, nil},
		"chunk too long":           {footerOf(long(MaxChunkLen + 1)), HeaderSize + MaxChunkLen + 1, ErrUnsupported},
	} {
		t.Run(name, func(t *testing.T) {
			tail := sealTail(tc.footer)
			if _, err := ParseTail(testID, int64(tc.chunkEnd+len(tail)), tail); !errors.Is(err, tc.want) {
				t.Fatalf("got %v, want %v", err, tc.want)
			}
		})
	}
	// A later version may lay out its footer in any way within the frame, which
	// requires at least one byte.
	for footer, want := range map[string]error{"nothing like version 1": ErrUnsupported, "": ErrCorrupt} {
		next := sealTail([]byte(footer))
		next[len(next)-trailerSize+36] = 2
		putChecksum(next)
		if _, err := ParseTail(testID, 1000, next); !errors.Is(err, want) {
			t.Fatalf("future version with footer %q: %v", footer, err)
		}
	}
}

func TestHeaderDamageIsCorrupt(t *testing.T) {
	obj, _ := smallPack(t)
	for name, edit := range map[string]func(b []byte){
		"version": func(b []byte) { b[8] = 2 }, "kind": func(b []byte) { b[10] = byte(KindMeta) },
		"reserved": func(b []byte) { b[15] = 1 },
	} {
		bad := bytes.Clone(obj)
		edit(bad)
		if _, err := Verify(testID, bad); !errors.Is(err, ErrCorrupt) {
			t.Fatalf("%s: %v", name, err)
		}
	}
}

func TestParseTailArguments(t *testing.T) {
	obj, refs := smallPack(t)
	size := int64(len(obj))
	anonymous := bytes.Clone(obj)
	foot := len(obj) - trailerSize - footerBaseSize - len(refs)*entrySize
	clear(anonymous[foot+8 : foot+24])
	putChecksum(anonymous[foot:])
	for name, tc := range map[string]struct {
		id   ID
		size int64
		tail []byte
		want error
	}{
		"zero id":              {ID{}, size, anonymous, ErrInvalid},
		"negative size":        {testID, -1, nil, ErrInvalid},
		"tail beyond object":   {testID, size, append([]byte{0}, obj...), ErrInvalid},
		"tail without trailer": {testID, size, obj[size-MinTail+1:], ErrInvalid},
		"no room for a footer": {testID, trailerSize, obj[size-trailerSize:], ErrCorrupt},
		"object too large":     {testID, MaxPackSize + 1, obj[size-trailerSize:], ErrUnsupported},
	} {
		if _, err := ParseTail(tc.id, tc.size, tc.tail); !errors.Is(err, tc.want) {
			t.Fatalf("%s: got %v, want %v", name, err, tc.want)
		}
	}
}

func TestShortTailNeedsOneRetry(t *testing.T) {
	obj, refs := smallPack(t)
	full := footerBaseSize + len(refs)*entrySize + trailerSize
	for n := MinTail; n < full; n++ {
		_, err := ParseTail(testID, int64(len(obj)), obj[len(obj)-n:])
		var short *ShortTailError
		if !errors.As(err, &short) || short.Need != int64(full) {
			t.Fatalf("tail of %d: %v", n, err)
		}
	}
	if _, err := ParseTail(testID, int64(len(obj)), obj[len(obj)-full:]); err != nil {
		t.Fatal(err)
	}
	// The frame bounds what a damaged length can make a caller read.
	trailer := bytes.Clone(obj[len(obj)-trailerSize:])
	for n, want := range map[uint32]bool{maxFrameFooter: true, maxFrameFooter + 1: false} {
		binary.LittleEndian.PutUint32(trailer[32:], n)
		_, err := ParseTail(testID, MaxPackSize, trailer)
		var short *ShortTailError
		if errors.As(err, &short) != want || errors.Is(err, ErrCorrupt) == want {
			t.Fatalf("footer length %d: %v", n, err)
		}
	}
}

func TestOpenRejectsBadArgumentsWithoutReading(t *testing.T) {
	for size, want := range map[int64]error{
		math.MinInt64: ErrInvalid, -1: ErrInvalid,
		0: ErrCorrupt, trailerSize: ErrCorrupt,
		MaxPackSize + 1: ErrUnsupported, math.MaxInt64: ErrUnsupported,
	} {
		src := memReader(nil)
		if _, err := Open(t.Context(), src, testID, size, 0); !errors.Is(err, want) || len(src.reads) != 0 {
			t.Fatalf("size %d: %v after reads %v", size, err, src.reads)
		}
	}
	src := memReader(nil)
	if _, err := Open(t.Context(), src, ID{}, 1000, 0); !errors.Is(err, ErrInvalid) || len(src.reads) != 0 {
		t.Fatalf("zero id: %v", err)
	}
}

func TestRefsReturnsCopies(t *testing.T) {
	b := newBuilder(t, KindData)
	want, err := b.Add([]byte("x"))
	if err != nil {
		t.Fatal(err)
	}
	b.Refs()[0] = Ref{}
	if b.Refs()[0] != want {
		t.Fatal("Builder.Refs exposes its table")
	}
	obj, _ := b.Seal()
	x, err := Verify(b.ID(), obj)
	if err != nil {
		t.Fatal(err)
	}
	x.Refs()[0] = Ref{}
	if x.Refs()[0] != want {
		t.Fatal("Index.Refs exposes its table")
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
	ref := Ref{Hash: Sum(nil), Pack: testID, Off: HeaderSize, StoredLen: 100, Len: 100}
	wrappedEOF := fmt.Errorf("read body: %w", io.EOF)
	for _, tc := range []struct {
		src  errReader
		want error
	}{
		{errReader{10, boom}, boom},
		{errReader{10, io.ErrUnexpectedEOF}, io.ErrUnexpectedEOF},
		{errReader{10, nil}, io.ErrUnexpectedEOF},
		{errReader{10, wrappedEOF}, wrappedEOF},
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
	good := Ref{Pack: testID, Off: HeaderSize, StoredLen: 1, Len: 1}
	if err := good.Validate(); err != nil {
		t.Fatal(err)
	}
	last := Ref{Pack: testID, Off: MaxPackSize - footerBaseSize - entrySize - trailerSize - 1, StoredLen: 1, Len: 1}
	if err := last.Validate(); err != nil {
		t.Fatal(err)
	}
	for name, tc := range map[string]struct {
		edit func(r *Ref)
		want error
	}{
		"no pack":           {func(r *Ref) { r.Pack = ID{} }, ErrInvalid},
		"offset in header":  {func(r *Ref) { r.Off = HeaderSize - 1 }, ErrInvalid},
		"negative offset":   {func(r *Ref) { r.Off = -1 }, ErrInvalid},
		"negative length":   {func(r *Ref) { r.Len = -1 }, ErrInvalid},
		"negative stored":   {func(r *Ref) { r.StoredLen = -1 }, ErrInvalid},
		"no stored length":  {func(r *Ref) { r.StoredLen = 0 }, ErrInvalid},
		"codec":             {func(r *Ref) { r.Codec = 1; r.Len = 9 }, ErrUnsupported},
		"cipher":            {func(r *Ref) { r.Cipher = 1; r.StoredLen = 17 }, ErrUnsupported},
		"length over limit": {func(r *Ref) { r.Len, r.StoredLen = MaxChunkLen+1, MaxChunkLen+1 }, ErrUnsupported},
		"stored over limit": {func(r *Ref) { r.StoredLen = MaxStoredLen + 1 }, ErrUnsupported},
		"lengths max":       {func(r *Ref) { r.Len, r.StoredLen = math.MaxInt64, math.MaxInt64 }, ErrUnsupported},
		"offset over limit": {func(r *Ref) { r.Off = last.Off + 1 }, ErrUnsupported},
		"offset max":        {func(r *Ref) { r.Off = math.MaxInt64 }, ErrUnsupported},
	} {
		r := good
		tc.edit(&r)
		src := memReader(nil)
		if _, err := ReadChunk(t.Context(), src, r); !errors.Is(err, tc.want) || len(src.reads) != 0 {
			t.Fatalf("%s: %v", name, err)
		}
		if _, err := Plan([]Ref{good, r}, 0, 1); !errors.Is(err, tc.want) {
			t.Fatalf("%s: Plan returned %v", name, err)
		}
	}
}

func TestTextForms(t *testing.T) {
	want := Ref{Hash: Sum([]byte("x")), Pack: NewID(), Off: 16, StoredLen: 3, Len: 4, Codec: 5, Cipher: 6}
	js, err := json.Marshal(want)
	if err != nil {
		t.Fatal(err)
	}
	var got Ref
	if err := json.Unmarshal(js, &got); err != nil || got != want {
		t.Fatalf("%s: %+v %v", js, got, err)
	}
	if js, err := json.Marshal(Ref{}); !errors.Is(err, ErrInvalid) {
		t.Fatalf("marshalled a zero id as %s: %v", js, err)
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
		tail = sealTail(tail)
		checkParse(t, int64(before)+int64(len(tail)), tail)
	})
}

// checkParse requires a typed error or an index that satisfies every
// documented invariant and re-encodes to the same bytes.
func checkParse(t *testing.T, size int64, tail []byte) {
	x, err := ParseTail(testID, size, tail)
	if errors.Is(err, ErrInvalid) && len(tail) < MinTail {
		return
	}
	if err != nil {
		var short *ShortTailError
		if errors.As(err, &short) {
			if short.Need <= int64(len(tail)) || short.Need > size || short.Need > maxFrameFooter+trailerSize {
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
		next += r.StoredLen
	}
	again := appendTail(nil, x.Kind(), x.ID(), x.Refs())
	if next+int64(len(again)) != size || !bytes.HasSuffix(tail, again) {
		t.Fatal("accepted a non-canonical encoding")
	}
}
