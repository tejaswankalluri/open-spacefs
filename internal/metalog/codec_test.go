package metalog

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"math/rand/v2"
	"os"
	"reflect"
	"runtime"
	"slices"
	"strings"
	"testing"

	"github.com/tejaswankalluri/open-spacefs/internal/pack"
)

func fill16(b byte) (id [16]byte) {
	for i := range id {
		id[i] = b
	}
	return id
}

func ptr[T any](v T) *T { return &v }

// goldenSegment is what testdata/golden_v1.py encodes.
func goldenSegment() *Segment {
	a, b := ID(fill16(0xa1)), ID(fill16(0xb2))
	data, meta, neu := pack.ID(fill16(0xd1)), pack.ID(fill16(0xe2)), pack.ID(fill16(0xd3))
	ref := func(p pack.ID, off, n int64, seed string) pack.Ref {
		return pack.Ref{Hash: pack.Sum([]byte(seed)), Pack: p, Off: off, StoredLen: n, Len: n}
	}
	return &Segment{
		Header: Header{Seq: 0x1122334455, Created: 1766620800000, Writer: fill16(0x77), Nonce: fill16(0x88), Prev: fill16(0x99)},
		Floors: []Floor{{b, 300}},
		Txns: []Txn{
			{TxnID{a, 7}, []Record{
				&PackAddRecord{data, 16777216, pack.KindData},
				&PackAddRecord{meta, 4096, pack.KindMeta},
				&PackAddRecord{neu, 5000, pack.KindData},
			}},
			{TxnID{b, 300}, []Record{
				&CreateRecord{Inode{Ino: 100, Parent: 1, Name: "docs", Type: TypeDir, Mode: 0o755, Mtime: -1}},
				&CreateRecord{Inode{
					Ino: 101, Parent: 100, Name: "café.txt", Type: TypeFile, Mode: 0o644, Mtime: 1766620800123456789, Ver: 0x1111,
					Content: NewContent(PackedChunk(ref(data, 16, 1<<20, "one")), InlineChunk([]byte("hello")), LegacyChunk(pack.Sum([]byte("legacy")), 4<<20)),
				}},
				&CreateRecord{Inode{Ino: 102, Parent: 1, Name: "empty (conflict h 2026-12-25)", Type: TypeFile, Ver: 0x2222, Origin: 55}},
				&CreateRecord{Inode{Ino: 103, Parent: 1, Name: "link", Type: TypeSymlink, Mode: 0o777, Mtime: 5, Target: "../x"}},
				&WriteRecord{102, Place{1, "empty (conflict h 2026-12-25)"}, 0x2222, 0x3333, 9, Content{
					Size: 70000000000, Pages: []Page{{ref(meta, 16, 1000, "p0"), 1 << 35}, {ref(meta, 1016, 900, "p1"), 70000000000 - 1<<35}},
					PagePacks: []pack.ID{data, neu},
				}},
				&AttrRecord{101, Place{100, "café.txt"}, ptr(uint32(0o600)), ptr(int64(12))},
				&AttrRecord{1, Place{}, ptr(uint32(0o700)), nil},
				&RenameRecord{103, Place{1, "link"}, 1, "new", 0},
				&RenameRecord{103, Place{1, "new"}, 100, "café.txt", 101},
				&RemoveRecord{103, Place{100, "café.txt"}},
				&AliasRecord{200, 100},
			}},
			{TxnID{b, 301}, []Record{
				&PackStateRecord{data, PackRetiring},
				&RemapRecord{data, ref(neu, 16, 1<<20, "one")},
			}},
			{ID: TxnID{a, 8}},
			{TxnID{b, 302}, []Record{
				&RelocateRecord{101, Place{100, "café.txt"}, 0x1111, NewContent(PackedChunk(ref(neu, 16, 1<<20, "one")), InlineChunk([]byte("hello")))},
				&PackStateRecord{data, PackDeleted},
				&ForgetPackRecord{data},
				&PackStateRecord{meta, PackBarred},
				&DropAliasRecord{200},
				&DropStreamRecord{ID(fill16(0xc3))},
				&DropStreamRecord{a},
			}},
		},
	}
}

func goldenBytes(t testing.TB) []byte {
	t.Helper()
	var digits strings.Builder
	for line := range strings.Lines(string(must[[]byte](t)(os.ReadFile("testdata/golden_v1.hex")))) {
		if !strings.HasPrefix(line, "#") {
			digits.WriteString(strings.TrimSpace(line))
		}
	}
	return must[[]byte](t)(hex.DecodeString(digits.String()))
}

// TestGoldenSegment pins format version 1 against bytes that another encoder
// made. If it fails, existing logs have become unreadable.
func TestGoldenSegment(t *testing.T) {
	want, seg := goldenBytes(t), goldenSegment()
	got := must[[]byte](t)(seg.Encode())
	if !bytes.Equal(got, want) {
		t.Fatalf("encoding changed\ngot  %x\nwant %x", got, want)
	}
	back := must[*Segment](t)(DecodeSegment(want, seg.Seq))
	if !reflect.DeepEqual(back, seg) {
		t.Fatalf("got  %+v\nwant %+v", back, seg)
	}
}

func TestPermanentLimits(t *testing.T) {
	for name, v := range map[string][2]int{
		"body": {MaxBody, 16_777_216}, "txns": {MaxTxns, 65_536}, "inline chunk": {MaxInlineChunk, 65_536},
		"inline bytes": {MaxInlineBytes, 1_048_576}, "inline chunks": {MaxInlineChunks, 16_384},
		"chunks": {MaxChunks, 32_768}, "pages": {MaxPages, 4096}, "legacy chunk": {MaxLegacyChunk, 67_108_864},
		"name": {MaxName, 255}, "target": {MaxTarget, 4096}, "header": {segHeaderSize, 80}, "object": {maxObject, 67_108_864},
	} {
		if v[0] != v[1] {
			t.Errorf("%s is %d, the format says %d", name, v[0], v[1])
		}
	}
}

func TestSegmentDamage(t *testing.T) {
	b := goldenBytes(t)
	for i := range len(b) * 8 {
		bad := bytes.Clone(b)
		bad[i/8] ^= 1 << (i % 8)
		if _, err := DecodeSegment(bad, goldenSegment().Seq); !errors.Is(err, ErrCorrupt) {
			t.Fatalf("bit %d of byte %d flipped: %v", i%8, i/8, err)
		}
	}
	for n := range len(b) {
		if _, err := DecodeSegment(b[:n], goldenSegment().Seq); !errors.Is(err, ErrCorrupt) {
			t.Fatalf("cut to %d bytes: %v", n, err)
		}
	}
	_, err := DecodeSegment(append(bytes.Clone(b), 0), goldenSegment().Seq)
	wantErr(t, err, ErrCorrupt)
	_, err = DecodeSegment(b, 5) // intact, but under the wrong key
	wantErr(t, err, ErrCorrupt)
}

// sealBody wraps any body in a valid frame.
func sealBody(body []byte) []byte {
	b := make([]byte, segHeaderSize, segFrame+len(body))
	copy(b, segMagic)
	b[8] = segVersion
	binary.LittleEndian.PutUint32(b[12:], uint32(len(body)))
	b[16] = 1
	b[32], b[48], b[64] = 1, 2, 3
	return reseal(append(append(b, body...), make([]byte, 32)...))
}

func reseal(b []byte) []byte {
	sum := sha256.Sum256(b[:len(b)-32])
	return append(b[:len(b)-32], sum[:]...)
}

// TestNewerSegment checks that an intact segment with anything unknown is
// refused as unsupported and never as damaged or, worse, partly read.
func TestNewerSegment(t *testing.T) {
	b := goldenBytes(t)
	seq := goldenSegment().Seq
	for name, off := range map[string]int{"version": 8, "codec": 10, "reserved": 11} {
		bad := bytes.Clone(b)
		bad[off]++
		reseal(bad)
		_, err := DecodeSegment(bad, seq)
		if !errors.Is(err, ErrUnsupported) || errors.Is(err, ErrCorrupt) {
			t.Errorf("%s: %v", name, err)
		}
		if h, err := DecodeHeader(bad); err != nil || h != goldenSegment().Header {
			t.Errorf("%s: header is not readable: %+v, %v", name, h, err)
		}
	}
	stream := slices.Repeat([]byte{9}, 16)
	txn := func(rec ...byte) []byte { // no floors, stream 0, n 1, one record
		return sealBody(append(append([]byte{0, 0}, stream...), append([]byte{1, 1}, rec...)...))
	}
	ino := []byte{5, 0, 0, 0, 0, 0, 0, 0}
	at := []byte{0, 1, 'a'} // in the top directory
	create := func(rest ...byte) []byte {
		return txn(slices.Concat([]byte{tagCreate, 0, 1, 'a'}, ino, rest)...)
	}
	mtime := make([]byte, 8)
	file := func(rest ...byte) []byte { return create(slices.Concat([]byte{1, 0}, mtime, ino, rest)...) }
	for name, b := range map[string][]byte{
		"record type 0":  txn(0, 0, 0),
		"record type 14": txn(14, 0, 0),
		"file type":      create(append([]byte{9, 0}, mtime...)...),
		"mode":           create(append([]byte{2, 0x80, 0x20}, mtime...)...),
		"origin flag":    file(2, 0, 0),
		"content form":   file(0, 2, 0),
		"chunk kind":     file(0, 0, 1, 9, 0, 0),
		"attribute":      txn(slices.Concat([]byte{tagAttr}, ino, at, []byte{4})...),
		"pack state":     txn(slices.Concat([]byte{tagPackState, 0}, stream, []byte{9})...),
		"pack kind":      txn(slices.Concat([]byte{tagPackAdd, 0}, stream, []byte{9, 9})...),
		"chunk codec":    file(slices.Concat([]byte{0, 0, 1, 1, 0}, stream, []byte{1, 0, 16, 1, 1}, make([]byte, 32))...),
	} {
		_, err := DecodeSegment(b, 1)
		if !errors.Is(err, ErrUnsupported) || errors.Is(err, ErrCorrupt) {
			t.Errorf("%s: %v", name, err)
		}
	}
	for name, b := range map[string][]byte{
		"long varint":     sealBody([]byte{0x80, 0}),
		"no body":         sealBody(nil),
		"id out of order": sealBody(append([]byte{0, 1}, stream...)),
		"id twice":        sealBody(slices.Concat([]byte{0, 0}, stream, []byte{1, 0, 1}, stream, []byte{1, 0})),
		"zero id":         sealBody(append([]byte{0, 0}, make([]byte, 18)...)),
		"empty chunk":     file(0, 0, 1, 2, 0, 0),
		"bad name":        txn(slices.Concat([]byte{tagCreate, 0, 1, '/'}, ino, []byte{2, 0}, mtime)...),
		"no attributes":   txn(slices.Concat([]byte{tagAttr}, ino, at, []byte{0})...),
		"cut record":      txn(tagRemove, 1, 2),
	} {
		if _, err := DecodeSegment(b, 1); !errors.Is(err, ErrCorrupt) {
			t.Errorf("%s: %v", name, err)
		}
	}
}

func TestLimitsOnEncode(t *testing.T) {
	st := NewID()
	enc := func(records ...Record) error {
		s := &Segment{Header: goldenSegment().Header, Txns: []Txn{{TxnID{st, 1}, records}}}
		_, err := s.Encode()
		return err
	}
	inline := func(n int) Record {
		return &CreateRecord{newFile(RootIno, "a", strings.Repeat("x", n)).Inode}
	}
	check(t, enc(inline(MaxInlineChunk)))
	if enc(inline(MaxInlineChunk+1)) == nil {
		t.Error("oversized inline chunk was accepted")
	}
	full := slices.Repeat([]Record{inline(MaxInlineChunk)}, MaxInlineBytes/MaxInlineChunk)
	check(t, enc(full...))
	wantErr(t, enc(append(full, inline(1))...), ErrTooLarge)

	// A chunk that is not packed must not pass as one, or the reverse.
	bad := InlineChunk([]byte("x"))
	bad.Off = 16
	if err := enc(&CreateRecord{Inode{Ino: 5, Parent: 1, Name: "a", Type: TypeFile, Ver: 1, Content: NewContent(bad)}}); err == nil {
		t.Error("inline chunk with an offset was accepted")
	}
	if err := enc(&CreateRecord{Inode{Ino: 5, Parent: 1, Name: "a", Type: TypeFile, Ver: 1, Content: NewContent(Chunk{Kind: ChunkPacked, Len: 1})}}); err == nil {
		t.Error("packed chunk without a pack was accepted")
	}
}

// TestHostileCounts checks that small segments cannot demand much memory.
func TestHostileCounts(t *testing.T) {
	stream := slices.Repeat([]byte{9}, 16)
	huge := []byte{0xff, 0xff, 0xff, 0xff, 0x0f}
	many := []byte{0x80, 0x80, 0x02} // 32768
	head := slices.Concat([]byte{0, 0}, stream, []byte{1})
	rec := slices.Concat([]byte{1, tagCreate, 0, 1, 'a', 5, 0, 0, 0, 0, 0, 0, 0, 1, 0}, make([]byte, 8), []byte{1, 0, 0, 0, 0, 0, 0, 0, 0, 0})
	for name, body := range map[string][]byte{
		"floors": huge, "records": slices.Concat(head, huge), "chunks": slices.Concat(head, rec, huge),
		"chunks within the limit": slices.Concat(head, rec, many),
	} {
		b := sealBody(body)
		var before, after runtime.MemStats
		runtime.ReadMemStats(&before)
		if _, err := DecodeSegment(b, 1); err == nil {
			t.Errorf("%s: accepted", name)
		}
		runtime.ReadMemStats(&after)
		if n := after.TotalAlloc - before.TotalAlloc; n > 1<<20 {
			t.Errorf("%s: %d bytes allocated", name, n)
		}
	}
}

func TestPages(t *testing.T) {
	r := rand.New(rand.NewPCG(1, 2))
	packs := make([]pack.ID, 700)
	for i := range packs {
		packs[i] = pack.NewID()
	}
	chunks := make([]Chunk, 2*MaxChunks+10)
	for i := range chunks {
		var h pack.Hash
		binary.LittleEndian.PutUint64(h[:], r.Uint64())
		chunks[i] = PackedChunk(pack.Ref{Hash: h, Pack: packs[i*len(packs)/len(chunks)], Off: 16, StoredLen: 1 << 20, Len: 1 << 20})
	}
	pages := must[[]EncodedPage](t)(SplitPages(chunks))
	if len(pages) != 3 {
		t.Fatalf("%d pages", len(pages))
	}
	var back []Chunk
	var stored []Page
	meta := pack.NewID()
	for _, e := range pages {
		n := int64(len(e.Data))
		if n > pack.MaxChunkLen {
			t.Fatalf("a page of %d bytes does not fit a chunk", n)
		}
		p := Page{pack.Ref{Hash: pack.Sum(e.Data), Pack: meta, Off: 16, StoredLen: n, Len: n}, e.Len}
		back = append(back, must[[]Chunk](t)(p.Decode(e.Data))...)
		stored = append(stored, p)
		for _, off := range []int64{-1, 1} {
			_, err := Page{p.Ref, p.Len + off}.Decode(e.Data)
			wantErr(t, err, ErrCorrupt)
		}
	}
	if stored[0].Len != MaxChunks<<20 || stored[2].Len != 10<<20 {
		t.Fatalf("pages cover %d and %d bytes", stored[0].Len, stored[2].Len)
	}
	if !reflect.DeepEqual(back, chunks) {
		t.Fatal("chunks differ")
	}
	c := NewPagedContent(chunks, stored)
	if c.Size != int64(len(chunks))<<20 || len(c.PagePacks) != len(packs) {
		t.Fatalf("size %d, %d packs", c.Size, len(c.PagePacks))
	}
	got := must[Content](t)(DecodeContent(must[[]byte](t)(AppendContent(nil, &c))))
	if !reflect.DeepEqual(got, c) {
		t.Fatal("content differs")
	}
	_, err := SplitPages([]Chunk{InlineChunk([]byte("x"))})
	wantErr(t, err, ErrInvalid)
	inline := must[[]byte](t)(AppendContent(nil, ptr(NewContent(InlineChunk([]byte("x"))))))
	_, err = Page{Len: 1}.Decode(inline)
	wantErr(t, err, ErrUnsupported)
	empty := must[[]byte](t)(AppendContent(nil, &Content{}))
	_, err = Page{}.Decode(empty)
	wantErr(t, err, ErrCorrupt)

	// The lengths must be those of a file: each page some of it, together all.
	lengths := func(size int64, lens ...int64) Content {
		c := Content{Size: size, PagePacks: c.PagePacks}
		for _, n := range lens {
			c.Pages = append(c.Pages, Page{stored[0].Ref, n})
		}
		return c
	}
	for name, c := range map[string]Content{
		"a page of nothing":      lengths(10, 10, 0),
		"nothing first":          lengths(10, 0, 10),
		"too short":              lengths(10, 4, 5),
		"too long":               lengths(10, 4, 7),
		"one page too long":      lengths(10, 11),
		"adds up after overflow": lengths(10, maxNumber, maxNumber, 12),
	} {
		_, err := AppendContent(nil, &c)
		wantErr(t, err, ErrInvalid)
		e := newEncoder() // as a faulty writer would
		e.byte(contentVersion)
		e.content(&c)
		if _, err := DecodeContent(e.buf[segHeaderSize:]); !errors.Is(err, ErrCorrupt) {
			t.Errorf("%s: %v", name, err)
		}
		e = newEncoder()
		e.byte(contentVersion)
		if len(c.Pages) == 3 { // a length over 63 bits
			c.Pages[0].Len = -1
			e.content(&c)
			_, err = DecodeContent(e.buf[segHeaderSize:])
			wantErr(t, err, ErrCorrupt)
		}
	}
	check(t, ptr(lengths(maxNumber, maxNumber-1, 1)).validate())
	direct := NewContent(chunks...)
	_, err = AppendContent(nil, &direct)
	wantErr(t, err, ErrTooLarge)
}

func FuzzDecodeSegment(f *testing.F) {
	b := goldenBytes(f)
	f.Add(b[segHeaderSize : len(b)-32])
	f.Add([]byte{0})
	f.Fuzz(func(t *testing.T, body []byte) {
		b := sealBody(body)
		s, err := DecodeSegment(b, 1)
		if err != nil {
			if errors.Is(err, ErrCorrupt) == errors.Is(err, ErrUnsupported) {
				t.Fatalf("error is neither or both: %v", err)
			}
			return
		}
		// There is one encoding of a segment.
		again, err := s.Encode()
		if err != nil || !bytes.Equal(again, b) {
			t.Fatalf("encodes to other bytes: %v\n%x\n%x", err, again, b)
		}
		// Applying anything must not panic.
		st := NewMemState()
		check(t, st.Init(t.Context(), s.Prev))
		_ = st.Apply(t.Context(), s)
		st.Digest()
	})
}

func FuzzDecodeFrame(f *testing.F) {
	f.Add(goldenBytes(f))
	f.Fuzz(func(t *testing.T, b []byte) {
		if s, err := DecodeSegment(b, 1); err == nil {
			if again, err := s.Encode(); err != nil || !bytes.Equal(again, b) {
				t.Fatal("encodes to other bytes")
			}
		}
	})
}

func FuzzDecodeContent(f *testing.F) {
	for _, r := range goldenSegment().Txns[1].Records {
		if c, ok := r.(*CreateRecord); ok {
			f.Add(must[[]byte](f)(AppendContent(nil, &c.Inode.Content)))
		}
	}
	f.Fuzz(func(t *testing.T, b []byte) {
		if c, err := DecodeContent(b); err == nil {
			if again, err := AppendContent(nil, &c); err != nil || !bytes.Equal(again, b) {
				t.Fatalf("encodes to other bytes: %v", err)
			}
		}
	})
}

// TestRollback: a transaction that did not fit leaves nothing in the tables of
// the encoder. What follows would otherwise go into the wrong folder or refer to
// the wrong pack.
func TestRollback(t *testing.T) {
	stream, other := NewID(), NewID()
	p, q := pack.NewID(), pack.NewID()
	file := func(ino, parent uint64, chunks ...Chunk) *CreateRecord {
		return &CreateRecord{Inode{Ino: ino, Parent: parent, Name: "f", Type: TypeFile, Ver: 1, Content: NewContent(chunks...)}}
	}
	ref := func(id pack.ID) Chunk { return PackedChunk(testRef(id, "x", 5)) }
	good := []Txn{
		{TxnID{stream, 1}, []Record{file(5, 40, ref(p))}},
		{TxnID{other, 2}, []Record{file(6, 50, ref(q)), file(7, 40, ref(p), ref(q))}},
	}
	tooBig := []Record{file(8, 50, ref(q))}
	for range MaxInlineBytes/MaxInlineChunk + 1 {
		tooBig = append(tooBig, file(9, 60, InlineChunk(make([]byte, MaxInlineChunk))))
	}
	e := newEncoder()
	check(t, e.floors(nil))
	check(t, e.txn(&good[0]))
	before := e.save()
	wantErr(t, e.txn(&Txn{TxnID{other, 1}, tooBig}), ErrTooLarge)
	if e.save() != before {
		t.Errorf("%+v is left, was %+v", e.save(), before)
	}
	check(t, e.txn(&good[1]))
	h := goldenSegment().Header
	got := must[*Segment](t)(DecodeSegment(must[[]byte](t)(e.seal(h)), h.Seq))
	if !reflect.DeepEqual(got.Txns, good) {
		t.Errorf("got  %+v\nwant %+v", got.Txns, good)
	}
}

// TestInlineLimitsOnDecode: a reader refuses more inline data than the format
// allows, whoever wrote it.
func TestInlineLimitsOnDecode(t *testing.T) {
	segment := func(size, chunks, records int) []byte {
		e := newEncoder()
		check(t, e.floors(nil))
		e.stream(fill16(9))
		e.uvarint(1)
		e.uvarint(uint64(records))
		c := Content{}
		for range chunks {
			c.Chunks = append(c.Chunks, InlineChunk(make([]byte, size)))
		}
		for range records {
			e.byte(tagWrite)
			(&WriteRecord{Ino: 5, At: Place{1, "a"}, Base: 1, Ver: 2, Content: c}).encode(e)
		}
		return sealBody(e.buf[segHeaderSize:])
	}
	for _, tc := range []struct {
		size, chunks, records int
		ok                    bool
	}{
		{MaxInlineChunk, 16, 1, true},
		{MaxInlineChunk, 17, 1, false},
		{1, MaxInlineChunks / 2, 2, true},
		{1, MaxInlineChunks/2 + 1, 2, false},
	} {
		_, err := DecodeSegment(segment(tc.size, tc.chunks, tc.records), 1)
		if tc.ok != (err == nil) || !tc.ok && !errors.Is(err, ErrUnsupported) {
			t.Errorf("%+v: %v", tc, err)
		}
	}
}
