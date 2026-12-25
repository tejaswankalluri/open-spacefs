package checkpoint

import (
	"bytes"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"reflect"
	"strings"
	"testing"

	"github.com/tejaswankalluri/open-spacefs/internal/metalog"
	"github.com/tejaswankalluri/open-spacefs/internal/pack"
	"github.com/tejaswankalluri/open-spacefs/internal/store"
)

func rep(b byte) (id [16]byte) {
	for i := range id {
		id[i] = b
	}
	return id
}

// golden returns the checkpoint that testdata/golden_v1.py has encoded.
func golden(t testing.TB) (body []byte, at metalog.Checkpoint) {
	t.Helper()
	text := string(must[[]byte](t)(os.ReadFile("testdata/golden_v1.hex")))
	first, rest, _ := strings.Cut(text, "\n")
	var hash string
	ref := pack.Ref{Pack: rep(0x5E)}
	must[int](t)(fmt.Sscanf(first, "top %d %d %s", &ref.Off, &ref.Len, &hash))
	ref.StoredLen = ref.Len
	ref.Hash = pack.Hash(must[[]byte](t)(hex.DecodeString(hash)))
	body = must[[]byte](t)(hex.DecodeString(strings.ReplaceAll(rest, "\n", "")))
	return body, metalog.Checkpoint{Seq: 42, Nonce: rep(0x99), Root: ref}
}

func packed(p byte, off, n int64, seed string) metalog.Chunk {
	return metalog.PackedChunk(pack.Ref{Pack: rep(p), Off: off, StoredLen: n, Len: n, Hash: pack.Sum([]byte(seed))})
}

// TestGolden reads a checkpoint that was encoded from the package doc by a script
// that shares no code with this package, and encodes each of its pages again.
func TestGolden(t *testing.T) {
	body, at := golden(t)
	b := store.NewMemory()
	check(t, b.Put(ctx, pack.Key(testSpace, at.Root.Pack), bytes.NewReader(body), int64(len(body))))
	r := must[*Reader](t)(newClient(b, testSpace, 0).open(ctx, rep(0x77), at))
	check(t, r.Verify(ctx))

	var long []metalog.Chunk
	for i := range 20 {
		long = append(long, packed(0xD1, int64(2000+100*i), 100, fmt.Sprintf("p%d", i)))
	}
	short := metalog.NewContent(packed(0xD1, 16, 1000, "one"), metalog.InlineChunk([]byte("hello")), metalog.LegacyChunk(pack.Sum([]byte("legacy")), 4194304))
	one, _ := packed(0xD1, 16, 1000, "one").Ref()
	want := []*metalog.Inode{
		{Ino: 1, Type: metalog.TypeDir, Mode: 0o755},
		{Ino: 102, Parent: 1, Name: "big", Type: metalog.TypeFile, Mode: 0o644, Mtime: 7, Ver: 0x2222, Content: metalog.NewContent(long...)},
		{Ino: 100, Parent: 1, Name: "docs", Type: metalog.TypeDir, Mode: 0o700, Mtime: -1},
		{Ino: 103, Parent: 1, Name: "link", Type: metalog.TypeSymlink, Mode: 0o777, Mtime: 5, Target: "../x"},
		{Ino: 101, Parent: 100, Name: "café.txt", Type: metalog.TypeFile, Mode: 0o600, Mtime: 1766620800123456789, Ver: 0x1111, Content: short},
		{Ino: 104, Parent: 100, Name: "copy", Type: metalog.TypeFile, Ver: 0x3333, Origin: 55, Content: metalog.NewContent()},
	}
	places := map[uint64]metalog.Place{}
	for _, n := range want {
		if n.Ino != 1 {
			places[n.Ino] = metalog.Place{Parent: n.Parent, Name: n.Name}
		}
	}
	if got := must[map[uint64]metalog.Place](t)(r.places(ctx, []uint64{100, 101, 102, 103, 104, 105, 55})); !reflect.DeepEqual(got, places) {
		t.Errorf("places are %v", got)
	}
	places[1] = metalog.Place{}
	got := map[uint64]*metalog.Inode{}
	for _, n := range must[[]*metalog.Inode](t)(r.inodes(ctx, places)) {
		got[n.Ino] = n
	}
	for _, n := range want {
		if g := got[n.Ino]; fmt.Sprintf("%+v", g) != fmt.Sprintf("%+v", n) {
			t.Errorf("inode is\n%+v, not\n%+v", g, n)
		}
	}
	g := must[*globals](t)(r.loadGlobals(ctx))
	if w := (&globals{
		aliases: map[uint64]uint64{200: 100}, copies: map[copyKey]uint64{{55, 0x3333}: 104},
		packs: map[pack.ID]metalog.PackInfo{
			rep(0xD1): {ID: rep(0xD1), Size: 16777216, Kind: pack.KindData, State: metalog.PackLive},
			rep(0xD0): {ID: rep(0xD0), Size: 5000, Kind: pack.KindData, State: metalog.PackRetiring},
			rep(0xD3): {ID: rep(0xD3), Size: 4096, Kind: pack.KindMeta, State: metalog.PackLive},
		},
		remaps: map[pack.ID]map[pack.Hash]pack.Ref{rep(0xD0): {one.Hash: one}},
		floors: map[metalog.ID]uint64{rep(0xA1): 7, rep(0xB2): 300},
		txns:   map[metalog.ID][]txnRun{rep(0xA1): {{7, 9, 41}}, rep(0xB2): {{1<<64 - 1, 1<<64 - 1, 42}}},
		inline: map[uint64]uint64{101: 5},
	}); !reflect.DeepEqual(g, w) {
		t.Errorf("globals are\n%+v, not\n%+v", g, w)
	}
	if want := []droppedPack{{rep(0x0F), 123456, 40, rep(0x5D)}}; !reflect.DeepEqual(r.top.dropped, want) || r.top.created != 1766620800000 || r.top.writer != rep(0x88) {
		t.Errorf("top page is %+v", r.top)
	}

	page := func(ref pack.Ref) []byte { return body[ref.Off : ref.Off+ref.Len] }
	same := func(what string, a, b []byte) {
		if !bytes.Equal(a, b) {
			t.Errorf("%s is encoded as\n%x, not\n%x", what, a, b)
		}
	}
	same("top page", encodeTop(r.top), page(at.Root))
	for id := tEntries; id <= lastTable; id++ {
		for run, maps := range r.top.tables[id].runs {
			if len(maps) > 0 {
				same(fmt.Sprintf("map %d/%d", id, run), encodeMap(id, run, r.tables[id].runs[run]), page(maps[0].ref))
			}
			for _, l := range r.tables[id].runs[run] {
				rows := must[[]row](t)(decodeLeaf(page(l.ref), id, run))
				same(fmt.Sprintf("leaf %d/%d", id, run), encodeLeaf(id, run, rows), page(l.ref))
			}
		}
		if id >= tAliases {
			rows := must[[]row](t)(r.c.scan(ctx, r.tables[id], "", ""))
			if !reflect.DeepEqual(rows, g.rows(id)) {
				t.Errorf("rows of table %d are encoded as %x, not %x", id, g.rows(id), rows)
			}
		}
	}
}

// refuse checks that a page is refused with the right error.
func refuse(t *testing.T, name string, want error, fn func() error) {
	t.Helper()
	if err := fn(); !errors.Is(err, want) {
		t.Errorf("%s: got %v, want %v", name, err, want)
	}
}

func TestPagesRefuse(t *testing.T) {
	good := encodeLeaf(tInos, 0, []row{{"a", []byte("1")}, {"ab", []byte("2")}})
	with := func(at int, b byte) []byte {
		c := bytes.Clone(good)
		c[at] = b
		return c
	}
	raw := func(b ...byte) []byte { return append(appendHeader(nil, kindLeaf, tInos, 0), b...) }
	for _, c := range []struct {
		name string
		page []byte
		want error
	}{
		{"good", good, nil},
		{"short", good[:15], ErrCorrupt},
		{"magic", with(0, 'X'), ErrCorrupt},
		{"version", with(8, 2), ErrUnsupported},
		{"reserved", with(15, 1), ErrUnsupported},
		{"kind", with(10, 2), ErrCorrupt},
		{"other table", with(11, byte(tAliases)), ErrCorrupt},
		{"other run", with(12, 1), ErrCorrupt},
		{"cut", good[:len(good)-1], ErrCorrupt},
		{"longer", append(bytes.Clone(good), 0), ErrCorrupt},
		{"empty", raw(0), ErrCorrupt},
		{"huge count", raw(0xFF, 0xFF, 0xFF, 0xFF, 0x0F), ErrCorrupt},
		{"long number", raw(0x81, 0x00, 0, 1, 'a', 1, 'x'), ErrCorrupt},
		{"same key twice", raw(2, 0, 1, 'a', 1, 'x', 1, 0, 1, 'x'), ErrCorrupt},
		{"wrong order", raw(2, 0, 1, 'b', 1, 'x', 0, 1, 'a', 1, 'x'), ErrCorrupt},
		{"prefix not used", raw(2, 0, 1, 'a', 1, 'x', 0, 2, 'a', 'b', 1, 'x'), ErrCorrupt},
		{"first key shares", raw(1, 1, 1, 'a', 1, 'x'), ErrCorrupt},
		{"no key", raw(1, 0, 0, 1, 'x'), ErrCorrupt},
		{"no value", raw(1, 0, 1, 'a', 0), ErrCorrupt},
		{"value too long", raw(1, 0, 1, 'a', 9, 'x'), ErrCorrupt},
	} {
		_, err := decodeLeaf(c.page, tInos, 0)
		if !errors.Is(err, c.want) {
			t.Errorf("%s: got %v, want %v", c.name, err, c.want)
		}
	}
	if _, err := decodeLeaf(encodeLeaf(tInos, 1, []row{{"a", nil}}), tInos, 1); err != nil {
		t.Errorf("a removed row in the second run: %v", err)
	}
	long := encodeLeaf(tInos, 0, []row{{strings.Repeat("k", MaxKey+1), []byte("1")}})
	refuse(t, "long key", ErrCorrupt, func() error { _, err := decodeLeaf(long, tInos, 0); return err })
	refuse(t, "large page", ErrUnsupported, func() error {
		_, err := decodeLeaf(append(bytes.Clone(good), make([]byte, MaxPage)...), tInos, 0)
		return err
	})
}

func TestEntriesRefuse(t *testing.T) {
	file := &entry{Inode: metalog.Inode{Ino: 5, Parent: 1, Name: "f", Type: metalog.TypeFile, Ver: 9}}
	file.setContent(0, must[[]byte](t)(metalog.AppendContent(nil, &metalog.Content{})))
	k := entryKey(file.place())
	good := file.encode()
	with := func(at int, b ...byte) []byte { c := bytes.Clone(good); copy(c[at:], b); return c }
	u := func(n uint64) []byte { return binary.LittleEndian.AppendUint64(nil, n) }
	dir := func(ino uint64) []byte {
		return (&entry{Inode: metalog.Inode{Ino: ino, Type: metalog.TypeDir}}).encode()
	}
	link := (&entry{Inode: metalog.Inode{Ino: 5, Type: metalog.TypeSymlink}}).encode()
	for _, c := range []struct {
		name string
		row  row
		want error
	}{
		{"good", row{k, good}, nil},
		{"short key", row{"abc", good}, ErrCorrupt},
		{"inode 0", row{k, with(0, u(0)...)}, ErrCorrupt},
		{"inode over 63 bits", row{k, with(0, u(1<<63)...)}, ErrCorrupt},
		{"top folder elsewhere", row{k, dir(1)}, ErrCorrupt},
		{"other inode at the top", row{inoKey(0), dir(2)}, ErrCorrupt},
		{"top folder", row{inoKey(0), dir(1)}, nil},
		{"no name", row{inoKey(1), good}, ErrCorrupt},
		{"dot", row{inoKey(1) + "..", good}, ErrCorrupt},
		{"slash", row{inoKey(1) + "a/b", good}, ErrCorrupt},
		{"long name", row{inoKey(1) + strings.Repeat("n", metalog.MaxName+1), good}, ErrCorrupt},
		{"type", row{k, with(8, 4)}, ErrUnsupported},
		{"mode", row{k, append(with(0, u(5)...)[:9], append([]byte{0x80, 0x80, 0x40}, good[10:]...)...)}, ErrUnsupported},
		{"flag", row{k, with(26, 4)}, ErrUnsupported},
		{"version 0", row{k, with(18, u(0)...)}, ErrCorrupt},
		{"cut", row{k, good[:20]}, ErrCorrupt},
		{"no content", row{k, good[:len(good)-3]}, ErrCorrupt},
		{"link without target", row{k, link}, ErrCorrupt},
		{"link with a zero", row{k, append(bytes.Clone(link), 'a', 0)}, ErrCorrupt},
		{"folder with more", row{k, append(dir(5), 0)}, ErrCorrupt},
	} {
		_, err := decodeEntry(c.row)
		if !errors.Is(err, c.want) {
			t.Errorf("%s: got %v, want %v", c.name, err, c.want)
		}
	}
	e := must[*entry](t)(decodeEntry(row{k, good}))
	e.enc = []byte{2, 0, 0}
	refuse(t, "newer content", ErrUnsupported, func() error { _, err := e.inode(nil); return err })
	e.enc, e.Content.Size = file.enc, 3
	refuse(t, "other size", ErrCorrupt, func() error { _, err := e.inode(nil); return err })
}

func TestGlobalRowsRefuse(t *testing.T) {
	id := string(bytes.Repeat([]byte{7}, 16))
	ref := pack.Ref{Pack: rep(1), Off: 16, StoredLen: 5, Len: 5, Hash: pack.Sum([]byte("x"))}
	remap := appendRef(append([]byte(nil), ref.Pack[:]...), ref)
	codec := bytes.Clone(remap)
	codec[16] = 1
	for _, c := range []struct {
		name  string
		table tableID
		row   row
		want  error
	}{
		{"alias", tAliases, row{inoKey(4), u64Val(5)}, nil},
		{"alias to 0", tAliases, row{inoKey(4), u64Val(0)}, ErrCorrupt},
		{"alias key", tAliases, row{"abc", u64Val(5)}, ErrCorrupt},
		{"copy", tCopies, row{pairKey(4, 5), u64Val(5)}, nil},
		{"copy key", tCopies, row{inoKey(4), u64Val(5)}, ErrCorrupt},
		{"pack", tPacks, row{id, []byte{9, 1, 1}}, nil},
		{"pack kind", tPacks, row{id, []byte{9, 3, 1}}, ErrUnsupported},
		{"pack state", tPacks, row{id, []byte{9, 1, 5}}, ErrUnsupported},
		{"pack size", tPacks, row{id, []byte{0, 1, 1}}, ErrCorrupt},
		{"pack cut", tPacks, row{id, []byte{9, 1}}, ErrCorrupt},
		{"pack id", tPacks, row{id[1:], []byte{9, 1, 1}}, ErrCorrupt},
		{"remap", tRemaps, row{id + string(ref.Hash[:]), remap}, nil},
		{"remap of another chunk", tRemaps, row{id + strings.Repeat("h", 32), remap}, ErrCorrupt},
		{"remap with a codec", tRemaps, row{id + string(ref.Hash[:]), codec}, ErrUnsupported},
		{"remap key", tRemaps, row{id, remap}, ErrCorrupt},
		{"floor", tStreams, row{id, []byte{1}}, nil},
		{"floor 0", tStreams, row{id, []byte{0}}, ErrCorrupt},
		{"txns", tTxns, row{id + inoKey(9), []byte{2, 1}}, nil},
		{"txns from below 0", tTxns, row{id + inoKey(9), []byte{10, 1}}, ErrCorrupt},
		{"txns in segment 0", tTxns, row{id + inoKey(9), []byte{2, 0}}, ErrCorrupt},
		{"too many txns", tTxns, row{id + inoKey(1<<62), append(binary.AppendUvarint(nil, metalog.MaxTxns), 1)}, ErrCorrupt},
		{"payload", tInline, row{inoKey(4), []byte{1}}, nil},
		{"payload 0", tInline, row{inoKey(4), []byte{0}}, ErrCorrupt},
	} {
		if err := newGlobals().add(c.table, c.row); !errors.Is(err, c.want) {
			t.Errorf("%s: got %v, want %v", c.name, err, c.want)
		}
	}
	g := newGlobals()
	check(t, g.add(tTxns, row{id + inoKey(9), []byte{2, 1}}))
	refuse(t, "runs that overlap", ErrCorrupt, func() error { return g.add(tTxns, row{id + inoKey(11), []byte{2, 1}}) })
}

// The decoders never fail in another way than with an error, and whatever they
// take has exactly one encoding.
func FuzzLeaf(f *testing.F) {
	f.Add(encodeLeaf(tInos, 1, []row{{"a", []byte("1")}, {"ab", nil}, {"b", []byte("xyz")}}))
	f.Fuzz(func(t *testing.T, b []byte) {
		rows, err := decodeLeaf(b, tInos, 1)
		if err != nil {
			wantFormatErr(t, err)
			return
		}
		if !bytes.Equal(encodeLeaf(tInos, 1, rows), b) {
			t.Fatal("two encodings")
		}
	})
}

func wantFormatErr(t *testing.T, err error) {
	t.Helper()
	if !errors.Is(err, ErrCorrupt) && !errors.Is(err, ErrUnsupported) {
		t.Fatalf("error of another kind: %v", err)
	}
}

func FuzzMapAndTop(f *testing.F) {
	body, at := golden(f)
	f.Add(body[at.Root.Off : at.Root.Off+at.Root.Len])
	top := must[*topPage](f)(decodeTop(body[at.Root.Off : at.Root.Off+at.Root.Len]))
	m := top.tables[tEntries].runs[0][0].ref
	f.Add(body[m.Off : m.Off+m.Len])
	f.Fuzz(func(t *testing.T, b []byte) {
		if x, err := decodeTop(b); err == nil {
			if !bytes.Equal(encodeTop(x), b) {
				t.Fatal("two encodings of a top page")
			}
		} else {
			wantFormatErr(t, err)
		}
		if x, err := decodeMap(b, tEntries, 0); err == nil {
			if !bytes.Equal(encodeMap(tEntries, 0, x), b) {
				t.Fatal("two encodings of a map page")
			}
		} else {
			wantFormatErr(t, err)
		}
	})
}

func FuzzRows(f *testing.F) {
	body, at := golden(f)
	b := store.NewMemory()
	check(f, b.Put(ctx, pack.Key(testSpace, at.Root.Pack), bytes.NewReader(body), int64(len(body))))
	r := must[*Reader](f)(newClient(b, testSpace, 0).open(ctx, rep(0x77), at))
	for id := tEntries; id <= lastTable; id++ {
		for _, x := range must[[]row](f)(r.c.scan(ctx, r.tables[id], "", "")) {
			f.Add(byte(id), x.key, x.val)
		}
	}
	f.Fuzz(func(t *testing.T, id byte, key string, val []byte) {
		x := row{key, val}
		switch id := tableID(id%byte(lastTable)) + 1; id {
		case tEntries:
			e, err := decodeEntry(x)
			if err != nil {
				wantFormatErr(t, err)
				return
			}
			if entryKey(e.place()) != key || !bytes.Equal(e.encode(), val) {
				t.Fatal("two encodings of an entry")
			}
			if _, err := e.inode(nil); err != nil {
				wantFormatErr(t, err)
			}
		case tContents:
		case tInos:
			if _, _, err := decodePlace(x); err != nil {
				wantFormatErr(t, err)
			}
		default:
			g := newGlobals()
			if err := g.add(id, x); err != nil {
				wantFormatErr(t, err)
				return
			}
			if got := g.rows(id); len(got) != 1 || got[0].key != key || !bytes.Equal(got[0].val, val) {
				t.Fatalf("two encodings of a row of table %d: %x", id, got)
			}
		}
	})
}
