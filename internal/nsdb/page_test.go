package nsdb

import (
	"errors"
	"fmt"
	"math/rand/v2"
	"os"
	"slices"
	"testing"

	"github.com/tejaswankalluri/open-spacefs/internal/metalog"
)

// treePages returns the b-tree pages of a table or index, or of all with "".
func treePages(t *testing.T, d *DB, tree string) (pages []int) {
	t.Helper()
	for _, r := range query(t, must[*conn](t)(d.reader(ctx)), `SELECT pageno, name FROM dbstat WHERE pagetype != 'overflow' AND pageno > 1`) {
		if tree == "" || tree == r[1] {
			pages = append(pages, int(r[0].(int64)))
		}
	}
	return pages
}

// TestWholePage: every page that SQLite writes must pass, or else a healthy
// database would be given up, and none that counts fewer cells.
func TestWholePage(t *testing.T) {
	t.Parallel()
	h := newSaved(t, size(80, 30))
	d := openDB(t, t.TempDir())
	h.finish(t, d)
	made, m := newMadeDB(t, t.TempDir())
	for range size(6, 2) {
		check(t, made.Apply(ctx, m.segmentOf(1000, 500)))
	}
	kinds, doubled := map[byte]int{}, 0
	for _, d := range []*DB{d, made} {
		pages := treePages(t, d, "")
		check(t, d.Close())
		file := must[[]byte](t)(os.ReadFile(d.path()))
		for _, no := range pages {
			b := file[(no-1)*pageSize:][:pageSize]
			kinds[b[0]]++
			if !wholePage(b) {
				t.Errorf("page %d is refused", no)
				continue
			}
			if b[0] == pageIndexLeaf { // the same cell twice instead of two of one size
				for i := 8; i+4 <= 8+2*int(b[4]); i += 2 {
					one, two := int(b[i])<<8|int(b[i+1]), int(b[i+2])<<8|int(b[i+3])
					if cellSize(b, one, b[0]) != cellSize(b, two, b[0]) {
						continue
					}
					bad := slices.Clone(b)
					copy(bad[i+2:], b[i:i+2])
					if doubled++; wholePage(bad) {
						t.Errorf("page %d with a cell twice is accepted", no)
					}
					break
				}
			}
			for bit := range 16 {
				i, m := 3+bit/8, byte(1)<<(bit%8)
				if b[i]&m == 0 {
					continue
				}
				b[i] ^= m
				if wholePage(b) {
					t.Errorf("page %d with bit %d of the count cleared is accepted", no, bit)
				}
				b[i] ^= m
			}
		}
	}
	if kinds[pageIndexInner] == 0 || kinds[pageIndexLeaf] == 0 || kinds[pageTableLeaf] == 0 || doubled == 0 {
		t.Errorf("kinds of pages: %v, %d with a cell twice", kinds, doubled)
	}
	if wholePage(make([]byte, pageSize)) || wholePage(nil) {
		t.Error("no page at all is accepted")
	}
}

// TestHiddenCells: a flipped bit that hides rows must not make a taken name look
// free.
func TestHiddenCells(t *testing.T) {
	t.Parallel()
	const files = 300
	d, m := newMadeDB(t, t.TempDir())
	var recs []metalog.Record
	for i := range files {
		recs = append(recs, mkfile(uint64(100+7*i), 1, fmt.Sprintf("file-%04d", i)))
	}
	check(t, d.Apply(ctx, m.segment([][]metalog.Record{recs})))
	trees := map[string][]int{"entries": treePages(t, d, "entries"), "entries_ino": treePages(t, d, "entries_ino")}
	check(t, d.Close())
	good := must[[]byte](t)(os.ReadFile(d.path()))
	asked := map[string]int{}
	try := func(tree, what string, step int, bad []byte) {
		x := openDB(t, putDB(t, bad))
		defer x.Close()
		if x.MovedAside() != nil {
			return
		}
		for i := rand.IntN(step); i < files; i += step {
			err := x.View(ctx, func(v metalog.View) error {
				if tree == "entries" {
					if ino, err := v.Child(1, fmt.Sprintf("file-%04d", i)); err != nil || ino != 0 {
						return err
					}
				} else if n, err := v.Inode(uint64(100 + 7*i)); err != nil || n != nil {
					return err
				}
				return errors.New("it is said not to exist")
			})
			if err == nil {
				continue
			}
			if !errors.Is(err, ErrDamaged) {
				t.Fatalf("%s, %s: file %d: %v", tree, what, i, err)
			}
			asked[tree]++
			x.mu.Lock()
			x.broken = nil
			x.mu.Unlock()
		}
	}
	for tree, pages := range trees {
		if len(pages) < 3 {
			t.Fatalf("%s has %d pages", tree, len(pages))
		}
		for _, no := range pages {
			at := (no-1)*pageSize + 4
			for bit := range 8 {
				if good[at]&(1<<bit) == 0 {
					continue
				}
				bad := slices.Clone(good)
				bad[at] ^= 1 << bit
				try(tree, fmt.Sprintf("page %d, bit %d of the count", no, bit), size(3, 20), bad)
			}
		}
		// A key that is NULL is passed over in silence.
		no := pages[len(pages)-1]
		page := good[(no-1)*pageSize:][:pageSize]
		if page[0] != pageIndexLeaf {
			t.Fatalf("page %d is no leaf", no)
		}
		// Before the first and after the last is another page. The one in the middle
		// is where a search begins.
		for _, i := range []int{0, (int(page[4]) - 1) / 2, int(page[4]) - 1} {
			cell := int(page[8+2*i])<<8 | int(page[9+2*i])
			for _, kind := range []byte{0, 10, 11} {
				bad := slices.Clone(good)
				bad[(no-1)*pageSize+cell+2] = kind // after two sizes
				try(tree, fmt.Sprintf("page %d, cell %d, key of type %d", no, i, kind), size(1, 5), bad)
			}
		}
	}
	if asked["entries"] == 0 || asked["entries_ino"] == 0 {
		t.Errorf("rows that were missed: %v", asked)
	}
}

// TestHiddenTable: if all rows are hidden, there are no neighbours to look at.
func TestHiddenTable(t *testing.T) {
	d, m := newMadeDB(t, t.TempDir())
	copied := metalog.Inode{Ino: 3, Parent: 1, Name: "f", Type: metalog.TypeFile, Ver: 7, Origin: 8}
	check(t, d.Apply(ctx, m.segment([][]metalog.Record{{&metalog.AliasRecord{Ino: 9, To: 1}, &metalog.CreateRecord{Inode: copied}}})))
	pages := map[string]int{}
	asks := map[string]func(v metalog.View) error{
		"aliases": func(v metalog.View) error { return second(v.Alias(9)) },
		"copies":  func(v metalog.View) error { return second(v.CopyOf(8, 7)) },
	}
	for tree := range asks {
		pages[tree] = treePages(t, d, tree)[0]
	}
	check(t, d.Close())
	good := must[[]byte](t)(os.ReadFile(d.path()))
	for tree, ask := range asks {
		bad := slices.Clone(good)
		bad[(pages[tree]-1)*pageSize+4] = 0
		wantErr(t, openDB(t, putDB(t, bad)).View(ctx, ask), ErrDamaged)
	}
}
