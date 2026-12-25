package nsdb

import (
	"bytes"
	"errors"
	"fmt"
	"math/rand/v2"
	"os"
	"slices"
	"testing"

	"github.com/tejaswankalluri/open-spacefs/internal/metalog"
)

// These tests change a page beside damage that hides rows. SQLite then writes the page
// without them, and nothing could tell any more that they were there. So the damage has
// to be noticed before.

// TestCreateBesideDamage: a bit flips in the key of a file, another machine creates
// files on both sides of it, and this one then creates the file again. Nobody may
// accept that and everybody would refuse it.
func TestCreateBesideDamage(t *testing.T) {
	t.Parallel()
	for i := range 20 {
		between, tree, bit := i%2 == 0, []string{"entries", "entries_ino"}[i/2%2], i/4
		mem, full := metalog.NewMemState(), openDB(t, t.TempDir())
		w := newWorld(t, 1, mem, full)
		a := w.actors[0]
		base := metalog.NewIno() &^ 0xffff
		create := func(i uint64, name string) *metalog.Create {
			return &metalog.Create{Inode: metalog.Inode{Ino: base + i, Parent: 1, Name: name, Type: metalog.TypeFile, Ver: metalog.NewVersion()}}
		}
		must[metalog.Result](t)(a.commit(create(1, "aa"), create(0x5540, "mm"), create(0xf000, "zz")))
		check(t, w.actors[1].l.CatchUp(ctx))
		key, again := []byte("mm"), create(0x9000, "mm")
		if tree == "entries_ino" {
			key, again = []byte{byte((base + 0x5540) >> 8), 0x40}, create(0x5540, "other")
		}
		page := treePages(t, full, tree)[0]
		check(t, full.Close())
		b := must[[]byte](t)(os.ReadFile(full.path()))
		p := b[(page-1)*pageSize : page*pageSize]
		if bytes.Count(p, key) != 1 {
			t.Fatalf("the key is there %d times", bytes.Count(p, key))
		}
		p[bytes.Index(p, key)+1] ^= 1 << bit
		x := openDB(t, putDB(t, b))
		if between {
			must[metalog.Result](t)(a.commit(create(0x553f, "ml~"), create(0x5541, "mm!"), create(0x7000, "q")))
		}
		l := must[*metalog.Log](t)(metalog.Open(ctx, metalog.Config{Backend: w.b, Space: testSpace, Host: "x", State: x}))
		err := l.CatchUp(ctx)
		if err == nil {
			_, err = l.Commit(ctx, metalog.Request{ID: metalog.TxnID{Stream: metalog.NewID(), N: 1}, Ops: []metalog.Op{again}})
		}
		if !errors.Is(err, ErrDamaged) {
			t.Errorf("%s, bit %d, files beside it %v: %v", tree, bit, between, err)
		}
		if err := a.l.CatchUp(ctx); err != nil {
			t.Errorf("%s, bit %d, files beside it %v: the log is broken: %v", tree, bit, between, err)
		}
	}
}

// countFlips calls fn with databases in which a page of the tree counts fewer rows.
func countFlips(good []byte, pages []int, fn func(page int, bad []byte)) {
	for _, page := range pages {
		at := (page-1)*pageSize + 4
		var bits []byte
		for bit := byte(1); bit != 0; bit <<= 1 {
			if good[at]&bit != 0 {
				bits = append(bits, bit)
			}
		}
		if !*full {
			bits = bits[rand.IntN(len(bits)):][:1]
		}
		for _, bit := range bits {
			bad := slices.Clone(good)
			bad[at] ^= bit
			fn(page, bad)
		}
	}
}

// TestSplitDamagedPage adds files until the pages that hide rows are split.
func TestSplitDamagedPage(t *testing.T) {
	t.Parallel()
	d, m := newMadeDB(t, t.TempDir())
	const n = 400
	name := func(i int) string { return fmt.Sprintf("file %06d", i) }
	recs := []metalog.Record{mkdir(10, 1, "d")}
	for i := range n {
		recs = append(recs, mkfile(uint64(1000+100*i), 10, name(100*i)))
	}
	check(t, d.Apply(ctx, m.segment([][]metalog.Record{recs})))
	pages := append(treePages(t, d, "entries"), treePages(t, d, "entries_ino")...)
	check(t, d.Close())
	good := must[[]byte](t)(os.ReadFile(d.path()))
	pos := m.pos
	for _, many := range []int{0, 1, 20} {
		var more []metalog.Record
		for i := range n * many {
			more = append(more, mkfile(uint64(1000+100*(i/many)+1+i%many), 10, name(100*(i/many)+1+i%many)))
		}
		countFlips(good, pages, func(page int, bad []byte) {
			x := openDB(t, putDB(t, bad))
			defer x.Close()
			m.pos = pos
			var err error
			if many > 0 {
				err = x.Apply(ctx, m.segment([][]metalog.Record{more}))
			}
			for i := 0; i < n && err == nil; i++ {
				err = x.View(ctx, func(v metalog.View) error {
					ino, err := v.Child(10, name(100*i))
					if err != nil {
						return err
					}
					in, err := v.Inode(uint64(1000 + 100*i))
					if err == nil && (ino == 0 || in == nil) {
						err = fmt.Errorf("%s does not exist", name(100*i))
					}
					return err
				})
			}
			if !errors.Is(err, ErrDamaged) {
				t.Errorf("page %d, %d files added in each gap: %v", page, many, err)
			}
		})
	}
}

// TestRemoveBesideDamage: while something is not loaded, dirs is all that knows of
// removed files. Others are removed whose rows come into the pages beside those that
// hide rows. None of the hidden files may come back.
func TestRemoveBesideDamage(t *testing.T) {
	t.Parallel()
	const n = 3000
	name := func(i int) string { return fmt.Sprintf("f%05d", i) }
	ino := func(i int) uint64 { return uint64(1_000_000 + 1000*i) }
	remove := func(i int) metalog.Record {
		return &metalog.RemoveRecord{Ino: ino(i), At: metalog.Place{Parent: 10, Name: name(i)}}
	}
	all, m := newMadeDB(t, t.TempDir())
	recs := []metalog.Record{mkdir(10, 1, "cold")}
	for i := range n {
		recs = append(recs, mkfile(ino(i), 10, name(i)))
	}
	check(t, all.Apply(ctx, m.segment([][]metalog.Record{recs})))
	p := newPartly(t, openDB(t, t.TempDir()), dump(t, all), noFolder)
	check(t, p.loadDir(ctx, 1))
	recs = nil
	for i := 0; i < n; i += 2 {
		recs = append(recs, remove(i))
	}
	check(t, p.Apply(ctx, m.segment([][]metalog.Record{recs})))
	pages := treePages(t, p.DB, "dirs")
	check(t, p.Close())
	good := must[[]byte](t)(os.ReadFile(p.path()))
	pos := m.pos
	try := func(page int, b []byte, want error) {
		x := openDB(t, putDB(t, b))
		defer x.Close()
		m.pos = pos
		recs, from := []metalog.Record(nil), 1+2*rand.IntN(n/4)
		for i := from; i < from+n/2; i += 2 {
			recs = append(recs, remove(i))
		}
		err := x.Apply(ctx, m.segment([][]metalog.Record{recs}))
		if err == nil {
			err = (&partly{DB: x, t: t, base: p.base}).loadDir(ctx, 10)
		}
		for i := 0; i < n && err == nil; i += 2 {
			if _, lerr := x.Lookup(ctx, 10, name(i)); !errors.Is(lerr, ErrNotExist) {
				err = fmt.Errorf("%s is back: %v", name(i), lerr)
			}
		}
		if !errors.Is(err, want) {
			t.Errorf("page %d: %v", page, err)
		}
	}
	try(0, good, nil)
	countFlips(good, pages, func(page int, bad []byte) { try(page, bad, ErrDamaged) })
}
