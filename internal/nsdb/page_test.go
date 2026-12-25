package nsdb

import (
	"bytes"
	"database/sql/driver"
	"encoding/binary"
	"errors"
	"flag"
	"fmt"
	"math/rand/v2"
	"os"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/tejaswankalluri/open-spacefs/internal/metalog"
	"github.com/tejaswankalluri/open-spacefs/internal/pack"
)

var pagesFor = flag.Duration("pages", 0, "how long TestLayouts and TestMissesLive run at least")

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
	var notWhole [][]byte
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
			if b[0] == pageIndexLeaf && b[4] > 0 && len(notWhole) < 200 {
				kind := slices.Clone(b)
				kind[0] = 9
				key := slices.Clone(b) // the first column has another size
				at := (int(b[8])<<8 | int(b[9])) + 2
				key[at] = 4
				if b[at-2] < 0x80 && b[at-1] < 0x80 && b[at] < 12 && b[at] != 4 {
					notWhole = append(notWhole, kind, key)
				}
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
	for _, bad := range notWhole {
		if wholePage(bad) {
			t.Errorf("a page of type %d with a wrong key is accepted", bad[0])
		}
	}
	if len(notWhole) < 2 || wholePage(make([]byte, pageSize)) || wholePage(nil) {
		t.Error("no page at all is accepted")
	}
}

// TestHiddenCells: a flipped bit that hides rows must not make a taken name look
// free, nor anything else look absent. Leaves and inner pages are tried in every tree
// where a View searches.
func TestHiddenCells(t *testing.T) {
	t.Parallel()
	const n = 400
	d, m := newMadeDB(t, t.TempDir())
	old, live := pack.NewID(), pack.NewID()
	recs := []metalog.Record{addPack(old, pack.KindData), addPack(live, pack.KindData), setState(old, metalog.PackRetiring)}
	packs, streams := []pack.ID{}, []metalog.ID{}
	chunk := func(i int) pack.Ref { return testRef(live, fmt.Sprint(i), 0) }
	for i := range n {
		packs, streams = append(packs, pack.NewID()), append(streams, metalog.NewID())
		recs = append(recs, addPack(packs[i], pack.KindData), &metalog.RemapRecord{From: old, To: chunk(i)},
			&metalog.AliasRecord{Ino: uint64(100_000 + 7*i), To: 1},
			&metalog.CreateRecord{Inode: metalog.Inode{Ino: uint64(100 + 7*i), Parent: 1, Name: fmt.Sprintf("file-%04d", i), Type: metalog.TypeFile, Ver: 1, Origin: uint64(9000 + i)}})
	}
	check(t, d.Apply(ctx, m.segment([][]metalog.Record{recs})))
	s := m.wrap(nil)
	for _, id := range streams {
		s.Txns = append(s.Txns, metalog.Txn{ID: metalog.TxnID{Stream: id, N: 3}})
	}
	check(t, d.Apply(ctx, s))
	is := func(n uint64, err error) (bool, error) { return n != 0, err }
	trees := map[string]func(v metalog.View, i int) (bool, error){
		"entries":     func(v metalog.View, i int) (bool, error) { return is(v.Child(1, fmt.Sprintf("file-%04d", i))) },
		"entries_ino": func(v metalog.View, i int) (bool, error) { n, err := v.Inode(uint64(100 + 7*i)); return n != nil, err },
		"copies":      func(v metalog.View, i int) (bool, error) { return is(v.CopyOf(uint64(9000+i), 1)) },
		"aliases":     func(v metalog.View, i int) (bool, error) { return is(v.Alias(uint64(100_000 + 7*i))) },
		"remaps": func(v metalog.View, i int) (bool, error) {
			to, err := v.Remap(old, chunk(i).Hash)
			return to != nil, err
		},
		"sqlite_autoindex_packs_1":   func(v metalog.View, i int) (bool, error) { p, err := v.Pack(packs[i]); return p != nil, err },
		"sqlite_autoindex_streams_1": func(v metalog.View, i int) (bool, error) { return v.HasTxn(streams[i], 3) },
		"txns": func(v metalog.View, i int) (bool, error) {
			return is(v.TxnSeq(metalog.TxnID{Stream: streams[i], N: 3}))
		},
	}
	pages := map[string][]int{}
	for tree := range trees {
		pages[tree] = treePages(t, d, tree)
	}
	check(t, d.Close())
	good := must[[]byte](t)(os.ReadFile(d.path()))
	for tree, ask := range trees {
		noticed := 0
		try := func(what string, step int, bad []byte) {
			x := openDB(t, putDB(t, bad))
			defer x.Close()
			if x.MovedAside() != nil {
				return
			}
			for i := rand.IntN(step); i < n; i += step {
				var found bool
				err := x.View(ctx, func(v metalog.View) (err error) { found, err = ask(v, i); return err })
				if err == nil {
					if !found {
						t.Errorf("%s, %s: %d is said not to exist", tree, what, i)
					}
					continue
				}
				wantErr(t, err, ErrDamaged)
				noticed++
				x.mu.Lock()
				x.broken = nil
				x.mu.Unlock()
			}
		}
		inner, leaf := 0, 0
		for _, no := range pages[tree] {
			if good[(no-1)*pageSize] == pageIndexInner {
				inner = no
			} else {
				leaf = no
			}
			at := (no-1)*pageSize + 4
			for bit := range 8 {
				if good[at]&(1<<bit) == 0 || !*full && inner != no && rand.IntN(2) == 0 {
					continue
				}
				bad := slices.Clone(good)
				bad[at] ^= 1 << bit
				try(fmt.Sprintf("page %d, bit %d of the count", no, bit), size(15, 60), bad)
			}
		}
		if inner == 0 || leaf == 0 {
			t.Fatalf("%s has only %d pages, or some are not of an index", tree, len(pages[tree]))
		}
		// A key that is NULL is passed over in silence. Before the first and after the
		// last is another page. The one in the middle is where a search begins.
		page := good[(leaf-1)*pageSize:][:pageSize]
		for _, i := range []int{0, (int(page[4]) - 1) / 2, int(page[4]) - 1} {
			cell := int(page[8+2*i])<<8 | int(page[9+2*i])
			for _, kind := range []byte{0, 11} {
				bad := slices.Clone(good)
				bad[(leaf-1)*pageSize+cell+2] = kind // after two sizes
				try(fmt.Sprintf("page %d, cell %d, key of type %d", leaf, i, kind), size(1, 8), bad)
			}
		}
		if noticed == 0 {
			t.Errorf("%s: nothing was tested", tree)
		}
	}
}

// TestShortListing: a listing must not leave out files without an error.
func TestShortListing(t *testing.T) {
	t.Parallel()
	d, m := newMadeDB(t, t.TempDir())
	check(t, d.Apply(ctx, m.segmentOf(300, 300)))
	const middle, last = 1 << 61, 1<<63 - 1 // the entries of the second are at the end of the tree
	recs := []metalog.Record{mkdir(middle, 1, "middle"), mkdir(last, 1, "last")}
	for i := range 100 {
		recs = append(recs, mkfile(uint64(100+i), middle, fmt.Sprint("file ", i)), mkfile(uint64(1000+i), last, fmt.Sprint("file ", i)))
	}
	check(t, d.Apply(ctx, m.segment([][]metalog.Record{recs})))
	list := func(d *DB, limit int) (n int, err error) {
		for _, dir := range []uint64{m.flat, middle, last} {
			for after := ""; ; {
				es, err := d.ReadDir(ctx, dir, after, limit)
				if err != nil {
					return n, err
				}
				if n += len(es); len(es) < limit {
					break
				}
				after = es[limit-1].Name
			}
		}
		return n, nil
	}
	all := must[int](t)(list(d, 1000))
	pages := treePages(t, d, "entries")
	check(t, d.Close())
	good := must[[]byte](t)(os.ReadFile(d.path()))
	noticed := map[string]int{}
	try := func(what string, at, bit int) {
		bad := slices.Clone(good)
		bad[at] ^= 1 << bit
		x, limit := openDB(t, putDB(t, bad)), []int{20, 1000}[rand.IntN(2)]
		n, err := list(x, limit)
		if err != nil {
			wantErr(t, err, ErrDamaged)
			noticed[what]++
		} else if n != all {
			t.Errorf("%s: page %d, byte %d, bit %d, %d at once: %d of %d files", what, at/pageSize+1, at%pageSize, bit, limit, n, all)
		}
		check(t, x.Close())
	}
	for _, no := range pages {
		for bit := range 8 {
			if at := (no-1)*pageSize + 4; good[at]&(1<<bit) != 0 {
				try("count", at, bit)
			}
		}
	}
	// The key of the first and the last entry of a folder, and of some between.
	for i := range 6 {
		key, at := binary.BigEndian.AppendUint64(nil, []uint64{middle, last}[i%2]), -1
		key = fmt.Append(key, "file ", []int{0, 50, 99}[i/2])
		for _, no := range pages { // it is in entries_ino, too
			if in := bytes.Index(good[(no-1)*pageSize:no*pageSize], key); in >= 0 {
				at = (no-1)*pageSize + in
			}
		}
		if at < 0 {
			t.Fatal("no such entry")
		}
		for range size(4, 1) {
			try("key", at+rand.IntN(8), rand.IntN(8))
			try("key", at+8+rand.IntN(6), rand.IntN(8))
		}
	}
	if noticed["count"] == 0 || noticed["key"] == 0 {
		t.Error("nothing was tested")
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
		"entries": func(v metalog.View) error { return second(v.Child(1, "f")) },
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

// checkPages looks at every b-tree page as c sees it, also within a transaction.
func checkPages(t *testing.T, c *conn, what string, seen map[string]int) {
	t.Helper()
	for _, r := range query(t, c, `SELECT pageno, name, ncell FROM dbstat WHERE pagetype != 'overflow' AND pageno > 1`) {
		b := must[[]driver.Value](t)(c.row(sPage, 1, r[0]))[0].([]byte)
		seen[fmt.Sprint("type ", b[0])]++
		for what, is := range map[string]bool{"empty": b[3]|b[4] == 0, "with fragments": b[7] > 0, "with free blocks": b[1]|b[2] != 0} {
			if is {
				seen[what]++
			}
		}
		if !wholePage(b) {
			t.Fatalf("%s: page %v of %v with %v cells is refused; SQLite says %v", what, r[0], r[1], r[2], must[[]string](t)(c.texts(ctx, "PRAGMA integrity_check(5)")))
		}
	}
}

// TestLayouts writes what is far from what nsdb writes, in every way that SQLite
// has to arrange pages. None may be refused.
func TestLayouts(t *testing.T) {
	t.Parallel()
	seen := map[string]int{}
	missing := func() bool {
		return slices.ContainsFunc([]string{"type 2", "type 5", "type 10", "type 13", "with fragments", "with free blocks"}, func(what string) bool { return seen[what] == 0 })
	}
	for start := time.Now(); seen["rounds"] < 3 || seen["rounds"] < 50 && missing() || time.Since(start) < *pagesFor; seen["rounds"]++ {
		layouts(t, rand.Uint64(), seen)
	}
	t.Log(seen)
	if missing() {
		t.Error("some kinds of pages are missing")
	}
}

func layouts(t *testing.T, seed uint64, seen map[string]int) {
	r := rand.New(rand.NewPCG(seed, 0))
	d := openDB(t, t.TempDir())
	defer d.Close()
	c := <-d.writer
	defer func() { d.writer <- c }()
	check(t, c.run(`CREATE TABLE w (a INTEGER NOT NULL, b BLOB NOT NULL, c BLOB NOT NULL, PRIMARY KEY (a, b)) WITHOUT ROWID;
		CREATE UNIQUE INDEX w_c ON w (c); CREATE TABLE q (n INTEGER PRIMARY KEY, id BLOB NOT NULL, f REAL NOT NULL, s TEXT NOT NULL); CREATE INDEX q_id ON q (id, f, s)`))
	most := []int{3, 20, 255, 480, 1100, 5000, 30000}[r.IntN(7)]
	size := func() int { return []int{0, most, r.IntN(most + 1), r.IntN(most + 1)}[r.IntN(4)] }
	num := func() int64 {
		return []int64{0, 1, int64(r.IntN(200)), int64(r.IntN(1 << 20)), int64(r.Uint64()), int64(-r.IntN(9)), 1 << 40}[r.IntN(7)]
	}
	key := 0
	blob := func(n int) string {
		key++
		b := make([]byte, n, n+3)
		for i := range b[:min(n, 12)] {
			b[i] = byte(r.Uint32())
		}
		return fmt.Sprintf("x'%x'", append(b, byte(key), byte(key>>8), byte(key>>16)))
	}
	for step := range 12 {
		what := fmt.Sprintf("seed %d, step %d", seed, step)
		run := func(sql string, args ...any) {
			if err := c.run(fmt.Sprintf(sql, args...)); err != nil {
				t.Fatalf("%s: %v", what, err)
			}
		}
		within := r.IntN(2) == 0
		if within {
			run("BEGIN")
		}
		for range 1 + r.IntN(60) {
			switch r.IntN(8) {
			case 0, 1, 2:
				run(`INSERT OR REPLACE INTO w VALUES (%d, %s, %s)`, num(), blob(size()), blob(size()))
			case 3, 4:
				run(`INSERT OR REPLACE INTO q VALUES (%d, %s, %s, '%s')`, num(), blob(size()), []string{"1.5", "0.0", "3.0", "1e300"}[r.IntN(4)], strings.Repeat("é", size()/2))
			case 5:
				run(`UPDATE OR IGNORE w SET c = randomblob(9 + %d) WHERE a = %d`, r.IntN(40), num())
			case 6:
				run(`DELETE FROM w WHERE a = %d AND b > %s`, num(), blob(2))
			case 7:
				run(`DELETE FROM q WHERE n %% %d = 0`, 1+r.IntN(7))
			}
		}
		checkPages(t, c, what+", within", seen)
		if within {
			run("%s", []string{"COMMIT", "ROLLBACK"}[r.IntN(2)])
		}
		if r.IntN(6) == 0 {
			run("VACUUM")
		}
		x := must[*conn](t)(d.reader(ctx)) // what is in the WAL, or partly copied
		checkPages(t, x, what+", reading", seen)
		d.putReader(x)
		if r.IntN(3) == 0 {
			run("PRAGMA wal_checkpoint(PASSIVE)")
		}
	}
}

// TestSizes tries every size of a row around the limits where a part of it moves to
// other pages, and the smallest ones.
func TestSizes(t *testing.T) {
	t.Parallel()
	d := openDB(t, t.TempDir())
	c := <-d.writer
	defer func() { d.writer <- c }()
	check(t, c.run(`CREATE TABLE w (b BLOB PRIMARY KEY NOT NULL) WITHOUT ROWID; CREATE TABLE q (n INTEGER PRIMARY KEY, b BLOB NOT NULL)`))
	seen := map[string]int{}
	check(t, c.run("BEGIN"))
	for _, r := range [][2]int{{0, 5}, {480, 492}, {995, 1006}, {4050, 4095}, {4570, 4585}, {5080, 5100}, {8140, 8190}, {9160, 9190}} {
		for n := r[0]; n < r[1]; n++ {
			check(t, c.run(fmt.Sprintf(`DELETE FROM w; DELETE FROM q; INSERT INTO w VALUES (zeroblob(%d)); INSERT INTO q VALUES (5, zeroblob(%d))`, n, n)))
			for _, p := range query(t, c, `SELECT rootpage, name FROM sqlite_schema WHERE name IN ('w', 'q')`) {
				b := must[[]driver.Value](t)(c.row(sPage, 1, p[0]))[0].([]byte)
				if seen[fmt.Sprint(b[0])]++; !wholePage(b) {
					t.Errorf("%s: a row of %d bytes is refused", p[1], n)
				}
			}
		}
	}
	check(t, c.run("COMMIT"))
	if seen[fmt.Sprint(pageIndexLeaf)] == 0 || seen[fmt.Sprint(pageTableLeaf)] == 0 {
		t.Error(seen)
	}
}

// TestMissesLive asks for what does not exist while segments create and delete
// files, and the WAL is copied and starts anew. Nothing may look like damage.
func TestMissesLive(t *testing.T) {
	t.Parallel()
	d, m := newMadeDB(t, t.TempDir())
	setWAL(d, 20, 100)
	var stop atomic.Bool
	var asked atomic.Int64
	var wg sync.WaitGroup
	defer wg.Wait()
	defer stop.Store(true)
	for range 4 {
		r := rand.New(rand.NewPCG(rand.Uint64(), 0))
		wg.Go(func() {
			for !stop.Load() {
				if err := d.View(ctx, func(v metalog.View) error {
					for range 1 + r.IntN(40) {
						id := metalog.NewID()
						ino := []uint64{r.Uint64(), r.Uint64() >> 1, uint64(r.IntN(3000)), 0, 1<<64 - 1}[r.IntN(5)]
						_, e1 := v.Child(uint64(r.IntN(6)), strings.Repeat(string(rune('0'+r.IntN(80))), r.IntN(255)))
						_, e2 := v.Inode(ino)
						_, e3 := v.CopyOf(ino, r.Uint64())
						_, e4 := v.Alias(ino)
						_, e5 := v.Pack(pack.ID(id))
						_, e6 := v.TxnSeq(metalog.TxnID{Stream: id, N: r.Uint64()})
						_, e7 := v.ChildCount(uint64(r.IntN(6)))
						_, e8 := v.Remap(pack.ID(id), pack.Hash{})
						if err := errors.Join(e1, e2, e3, e4, e5, e6, e7, e8); err != nil {
							return err
						}
						asked.Add(8)
					}
					return nil
				}); err != nil {
					t.Error(err)
					return
				}
			}
		})
	}
	var files []metalog.Inode
	check(t, d.Apply(ctx, m.segment([][]metalog.Record{{mkdir(2, 1, "a"), mkdir(3, 1, "b")}})))
	r := rand.New(rand.NewPCG(rand.Uint64(), 0))
	next, segs := uint64(100), 0
	for start := time.Now(); (segs < 40 || time.Since(start) < *pagesFor) && !t.Failed(); segs++ {
		var recs []metalog.Record
		for range 1 + r.IntN(60) {
			if segs/10%2 == 0 || len(files) == 0 {
				next++
				n := metalog.Inode{Ino: next, Parent: uint64(1 + r.IntN(3)), Name: fmt.Sprintf("%x%s", next*0x9e3779b97f4a7c15, strings.Repeat("n", r.IntN(230))), Type: metalog.TypeFile, Ver: next}
				if next%3 == 0 {
					n.Origin = next%7 + 1
				}
				recs, files = append(recs, &metalog.CreateRecord{Inode: n}), append(files, n)
				if next%4 == 0 {
					recs = append(recs, &metalog.AliasRecord{Ino: next<<20 | 1<<60, To: 1})
				}
				continue
			}
			i := r.IntN(len(files))
			recs = append(recs, &metalog.RemoveRecord{Ino: files[i].Ino, At: metalog.Place{Parent: files[i].Parent, Name: files[i].Name}})
			files[i] = files[len(files)-1]
			files = files[:len(files)-1]
		}
		check(t, d.Apply(ctx, m.segment([][]metalog.Record{recs})))
	}
	check(t, d.Check(ctx))
	t.Logf("%d segments, %d questions", segs, asked.Load())
	if asked.Load() == 0 {
		t.Error("nothing was asked")
	}
}
