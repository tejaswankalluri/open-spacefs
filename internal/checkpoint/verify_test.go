package checkpoint

import (
	"bytes"
	"context"
	"io"
	"slices"
	"testing"

	"github.com/tejaswankalluri/open-spacefs/internal/metalog"
	"github.com/tejaswankalluri/open-spacefs/internal/pack"
	"github.com/tejaswankalluri/open-spacefs/internal/store"
)

// lyingStore says that a Put went well, but stores something else, or nothing.
type lyingStore struct {
	store.Backend
	lie func([]byte) []byte
}

func (s lyingStore) Put(ctx context.Context, key string, r io.Reader, _ int64) error {
	b, err := io.ReadAll(r)
	if err != nil {
		return err
	}
	if b = s.lie(bytes.Clone(b)); b == nil {
		return nil
	}
	return s.Backend.Put(ctx, key, bytes.NewReader(b), int64(len(b)))
}

// TestStoreLies: ROOT never names pages that are not there.
func TestStoreLies(t *testing.T) {
	w := memWorld(t, 31)
	old := rootBytes(t, w.b)
	for name, lie := range map[string]func([]byte) []byte{
		"nothing stored":   func([]byte) []byte { return nil },
		"cut":              func(b []byte) []byte { return b[:len(b)-1] },
		"footer is wrong":  func(b []byte) []byte { b[len(b)-60] ^= 1; return b },
		"a page is wrong":  func(b []byte) []byte { b[100] ^= 1; return b },
		"longer than sent": func(b []byte) []byte { return append(b, 0) },
	} {
		if _, _, err := Write(ctx, Store{lyingStore{w.b, lie}, testSpace}, WriteOptions{}); err == nil || rootBytes(t, w.b) != old {
			t.Errorf("%s: got %v, or ROOT was changed", name, err)
		}
	}
}

// TestVerifyContradictions: checkpoints whose pages are all intact, but that say
// different things in different places, as a faulty writer could make them.
func TestVerifyContradictions(t *testing.T) {
	tiny(t)
	w := memWorld(t, 32)
	root := loadRoot(t, w.b)
	base := openReader(t, w.b)
	var es []*entry
	check(t, base.c.each(ctx, base.tables[tEntries], "", "", 5, func(rows []row) error {
		x, err := decodeEntries(rows)
		es = append(es, x...)
		return err
	}))
	pick := func(ok func(*entry) bool) *entry {
		t.Helper()
		i := slices.IndexFunc(es, ok)
		if i < 0 {
			t.Fatal("no such entry")
		}
		return es[i]
	}
	file := pick(func(e *entry) bool { return e.Type == metalog.TypeFile && e.extLen == 0 })
	long := pick(func(e *entry) bool { return e.extLen > 0 })
	inline := pick(func(e *entry) bool { return base.mustGlobals(t).inline[e.Ino] > 0 })
	used := map[uint64]bool{}
	for _, e := range es {
		used[e.Parent] = true
	}
	dir := pick(func(e *entry) bool { return e.Type == metalog.TypeDir && e.Ino != 1 && used[e.Ino] })

	// write changes rows of a table, and its digest and count with them if honest.
	type edit struct {
		table  tableID
		row    row
		honest bool
	}
	set := func(table tableID, key string, val []byte) edit { return edit{table, row{key, val}, true} }
	somePack := base.mustGlobals(t).rows(tPacks)[0]
	moved := *file
	moved.Name += "x"
	loop := *dir
	loop.Parent = dir.Ino
	gone := *file
	gone.Parent = 999
	for name, edits := range map[string][]edit{
		"no change":                      {},
		"only the digest":                {},
		"entry changed, digest not":      {{tEntries, row{entryKey(file.place()), func() []byte { e := *file; e.Mode ^= 1; return e.encode() }()}, false}},
		"entry lost, digest not":         {{tEntries, row{entryKey(file.place()), nil}, false}},
		"index lost, digest not":         {{tInos, row{inoKey(file.Ino), nil}, false}},
		"index points elsewhere":         {set(tInos, inoKey(file.Ino), placeRow(&moved).val)},
		"entry without index":            {set(tInos, inoKey(file.Ino), nil)},
		"index without entry":            {set(tInos, inoKey(12345), placeRow(file).val)},
		"content without a file":         {set(tContents, partKey(1, 12345, 0), []byte("x"))},
		"long content lost":              {set(tContents, long.partKeys()[0], nil)},
		"long content of another":        {set(tContents, long.partKeys()[0], []byte("abc"))},
		"payload not listed":             {set(tInline, inoKey(inline.Ino), nil)},
		"payload of nobody":              {set(tInline, inoKey(12345), []byte{1})},
		"copy of nobody":                 {set(tCopies, pairKey(5, 6), u64Val(12345))},
		"floor changed, digest not":      {{tStreams, row{string(bytes.Repeat([]byte{9}, 16)), []byte{4}}, false}},
		"pack changed, digest not":       {{tPacks, row{somePack.key, []byte{9, 1, 1}}, false}},
		"folder in itself":               {set(tEntries, entryKey(dir.place()), nil), set(tEntries, entryKey(loop.place()), loop.encode()), set(tInos, inoKey(dir.Ino), placeRow(&loop).val)},
		"folder does not exist":          {set(tEntries, entryKey(file.place()), nil), set(tEntries, entryKey(gone.place()), gone.encode()), set(tInos, inoKey(file.Ino), placeRow(&gone).val)},
		"two places for the same number": {set(tEntries, entryKey(moved.place()), moved.encode())},
	} {
		wr := &writer{c: newClient(w.b, testSpace, 0), root: root, base: base, stats: &Stats{}}
		var err error
		wr.f, err = newFold(ctx, wr.c, base, root.LogID)
		check(t, err)
		for _, e := range edits {
			tab := wr.f.tables[e.table]
			old := must[map[string][]byte](t)(wr.c.lookup(ctx, tab, []string{e.row.key}))[e.row.key]
			if e.honest {
				if old != nil {
					tab.rows--
					tab.sum.sub(hashRow(e.table, row{e.row.key, old}))
				}
				if len(e.row.val) > 0 {
					tab.rows++
					tab.sum.add(hashRow(e.table, e.row))
				}
				if e.table == tContents {
					tab.sum = sum{}
				}
			}
			check(t, wr.c.place(ctx, tab, []row{e.row}))
		}
		if name == "only the digest" {
			wr.f.tables[tInos].sum.add(sum{1})
		}
		at := must[*metalog.Checkpoint](t)(wr.store(ctx))
		r, err := newClient(w.b, testSpace, 0).open(ctx, root.LogID, *at)
		if err == nil {
			err = r.Verify(ctx)
		}
		if name == "no change" {
			check(t, err)
		} else {
			if err == nil {
				t.Errorf("%s: not noticed", name)
				continue
			}
			t.Run(name, func(t *testing.T) { wantErr(t, err, ErrCorrupt) })
		}
	}

	// The lists of packs are what the collector goes by.
	for name, change := range map[string]func(*topPage){
		"pack not listed":   func(p *topPage) { p.packs = p.packs[1:] },
		"too much in use":   func(p *topPage) { p.packs[0].Live--; p.packs[0].Size++ },
		"pack of nobody":    func(p *topPage) { p.packs = append(p.packs, usedPack{rep(0xFF), 5, 5}) },
		"another count":     func(p *topPage) { p.tables[tInos].runs[0][0].rows++ },
		"another first key": func(p *topPage) { p.tables[tInos].runs[0][0].first = "\x00" },
		"rows of a table":   func(p *topPage) { p.tables[tStreams].rows++ },
	} {
		top := *base.top
		top.packs = append([]usedPack{}, base.top.packs...)
		for id := range top.tables {
			for r := range top.tables[id].runs {
				top.tables[id].runs[r] = slices.Clone(top.tables[id].runs[r])
			}
		}
		if len(top.packs) == 0 { // put the pages in another pack than the top page
			top.packs = []usedPack{{base.at.Root.Pack, base.packSize, 0}}
			eachRef(&top, base.tables, func(r pack.Ref) { top.packs[0].Live += r.StoredLen })
		}
		at := storeTop(t, w.b, &top)
		_, err := newClient(w.b, testSpace, 0).open(ctx, root.LogID, at)
		check(t, err)
		change(&top)
		at = storeTop(t, w.b, &top)
		if _, err = newClient(w.b, testSpace, 0).open(ctx, root.LogID, at); err == nil {
			t.Errorf("%s: not noticed", name)
		} else {
			wantErr(t, err, ErrCorrupt)
		}
	}
}

func (r *Reader) mustGlobals(t testing.TB) *globals {
	t.Helper()
	return must[*globals](t)(r.loadGlobals(ctx))
}

// storeTop stores a top page in a pack of its own.
func storeTop(t testing.TB, b store.Backend, top *topPage) metalog.Checkpoint {
	t.Helper()
	p := must[*pack.Builder](t)(pack.NewBuilder(pack.KindMeta))
	ref := must[pack.Ref](t)(p.Add(encodeTop(top)))
	body := must[[]byte](t)(p.Seal())
	check(t, b.Put(ctx, pack.Key(testSpace, ref.Pack), bytes.NewReader(body), int64(len(body))))
	return metalog.Checkpoint{Seq: top.pos.Seq, Nonce: top.pos.Nonce, Root: ref}
}
