package nsdb

import (
	"bytes"
	"encoding/binary"
	"errors"
	"flag"
	"fmt"
	"math/rand/v2"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"syscall"
	"testing"
	"time"

	"modernc.org/sqlite"
	sqlite3 "modernc.org/sqlite/lib"

	"github.com/tejaswankalluri/open-spacefs/internal/metalog"
	"github.com/tejaswankalluri/open-spacefs/internal/pack"
)

var (
	flips = flag.Int("flips", size(60, 10), "damaged databases for TestBitFlips")
	full  = flag.Bool("full", false, "TestHeader, TestLostWAL and TestHiddenCells try everything and not only a sample")
)

// saveDB returns the bytes of a closed database with the whole history.
func saveDB(t *testing.T, h *saved) []byte {
	t.Helper()
	dir := t.TempDir()
	d := openDB(t, dir)
	h.finish(t, d)
	check(t, d.Close())
	if _, err := os.Stat(d.path() + "-wal"); err == nil {
		t.Error("the WAL is still there after Close")
	}
	return must[[]byte](t)(os.ReadFile(d.path()))
}

func putDB(t *testing.T, content []byte) string {
	t.Helper()
	dir := t.TempDir()
	check(t, os.Mkdir(filepath.Join(dir, "live"), 0o700))
	check(t, os.WriteFile(filepath.Join(dir, "live", dbFile), content, 0o600))
	check(t, createMark(filepath.Join(dir, "live")))
	return dir
}

func TestDamagedAtOpen(t *testing.T) {
	t.Parallel()
	h := newSaved(t, size(60, 10))
	good := saveDB(t, h)
	sql := func(stmt string) func(t *testing.T, dir string) {
		return func(t *testing.T, dir string) {
			c := must[*conn](t)(openConn(filepath.Join(dir, "live", dbFile)))
			check(t, c.run(stmt))
			check(t, c.close())
		}
	}
	file := func(name string, content []byte) func(t *testing.T, dir string) {
		return func(t *testing.T, dir string) {
			check(t, os.WriteFile(filepath.Join(dir, "live", name), content, 0o600))
		}
	}
	garbage := make([]byte, 50_000)
	for i := range garbage {
		garbage[i] = byte(rand.Uint32())
	}
	noPosition := func(t *testing.T, dir string) {
		sql(`UPDATE meta SET v = x'00112233445566' WHERE k = 1`)(t, dir)
	}
	for name, damage := range map[string]func(t *testing.T, dir string){
		"empty":                    file(dbFile, nil),
		"cut to header":            file(dbFile, good[:100]),
		"cut in page 1":            file(dbFile, good[:3000]),
		"half":                     file(dbFile, good[:len(good)/2]),
		"last page":                file(dbFile, good[:len(good)-4096]),
		"garbage":                  file(dbFile, garbage),
		"text":                     file(dbFile, []byte("hello")),
		"garbage after the header": file(dbFile, append(append([]byte(nil), good[:100]...), garbage...)),
		"other application":        sql(`PRAGMA application_id = 1`),
		"newer version":            sql(fmt.Sprintf(`PRAGMA user_version = %d`, schemaVersion+1)),
		"older version":            sql(`PRAGMA user_version = 0`),
		"table missing":            sql(`DROP TABLE copies`),
		"table added":              sql(`CREATE TABLE more (x)`),
		"not in WAL mode":          sql(`PRAGMA journal_mode = DELETE`),
		"bad position":             noPosition,
		"file missing":             func(t *testing.T, dir string) { check(t, os.Remove(filepath.Join(dir, "live", dbFile))) },
		"condemned":                file(condemnedFile, []byte("because")),
	} {
		t.Run(name, func(t *testing.T) {
			dir := putDB(t, good)
			damage(t, dir)
			before, berr := os.ReadFile(filepath.Join(dir, "live", dbFile))
			d := openDB(t, dir)
			a := d.MovedAside()
			if a == nil {
				t.Fatal("it was used")
			}
			wantErr(t, a.Reason, ErrDamaged)
			t.Log(a.Reason)
			after, aerr := os.ReadFile(filepath.Join(a.Path, dbFile))
			if string(before) != string(after) || (berr == nil) != (aerr == nil) {
				t.Error("the old file was changed")
			}
			if at := h.at(t, d); at != -1 {
				t.Errorf("the new database is at segment %d", at)
			}
			h.finish(t, d)
			check(t, d.Close())
			if d = openDB(t, dir); d.MovedAside() != nil || h.at(t, d) != len(h.segs) {
				t.Error("the new database did not last")
			}
			// A second one does not overwrite the first.
			check(t, d.Condemn(errors.New("test")))
			_, err := d.Lookup(ctx, metalog.RootIno, "x")
			wantErr(t, err, ErrDamaged)
			check(t, d.Close())
			d = openDB(t, dir)
			if b := d.MovedAside(); b == nil || b.Path == a.Path {
				t.Errorf("moved to %+v", b)
			}
		})
	}
}

// TestNotDamaged checks that a passing problem does not cost the database.
func TestNotDamaged(t *testing.T) {
	t.Parallel()
	h := newSaved(t, 20)
	dir := putDB(t, saveDB(t, h))
	path := filepath.Join(dir, "live", dbFile)
	if os.Geteuid() != 0 {
		check(t, os.Chmod(path, 0))
		if d, err := Open(dir); err == nil || errors.Is(err, ErrDamaged) {
			t.Errorf("opened %v, error %v", d, err)
		}
		check(t, os.Chmod(path, 0o600))
	}
	d := openDB(t, dir)
	if _, err := Open(dir); !errors.Is(err, ErrLocked) {
		t.Errorf("opened twice: %v", err)
	}
	if d.MovedAside() != nil || h.at(t, d) != len(h.segs) {
		t.Error("the database was given up")
	}
	// A crash while a database is created leaves "new" behind.
	other := t.TempDir()
	check(t, os.Mkdir(filepath.Join(other, "new"), 0o700))
	check(t, os.WriteFile(filepath.Join(other, "new", dbFile), []byte("half"), 0o600))
	if e := openDB(t, other); e.MovedAside() != nil {
		t.Error("something was moved")
	}
}

// TestBitFlips changes a few bytes anywhere. Reading everything must then give
// the right state or ErrDamaged, but never anything else.
func TestBitFlips(t *testing.T) {
	t.Parallel()
	h := newSaved(t, size(80, 20))
	good := saveDB(t, h)
	want := h.digests[len(h.segs)]
	places := map[pack.Ref]bool{}
	var hashes []pack.Hash
	for _, s := range h.segs {
		for _, x := range s.Txns {
			for _, r := range x.Records {
				var c metalog.Content
				switch r := r.(type) {
				case *metalog.CreateRecord:
					c = r.Inode.Content
				case *metalog.WriteRecord:
					c = r.Content
				case *metalog.RemapRecord:
					c = metalog.NewContent(metalog.PackedChunk(r.To))
				}
				for _, ch := range c.Chunks {
					if ref, ok := ch.Ref(); ok {
						places[ref] = true
						hashes = append(hashes, ref.Hash)
					}
				}
			}
		}
	}
	atOpen, atRead, byCheck, harmless := 0, 0, 0, 0
	for i := range *flips {
		bad := append([]byte(nil), good...)
		at := rand.IntN(len(bad))
		for i := range 1 + rand.IntN(3) {
			if at+i < len(bad) {
				bad[at+i] ^= byte(1 + rand.IntN(255))
			}
		}
		if i%2 == 0 { // as if it happened in memory
			sealPages(bad)
		}
		dir := putDB(t, bad)
		d := openDB(t, dir)
		if d.MovedAside() != nil {
			atOpen++
			d.Close()
			continue
		}
		found, err := d.FindChunks(ctx, hashes)
		for _, ref := range found {
			if !places[ref] {
				t.Fatalf("byte %d: a chunk is said to be at %+v", at, ref)
			}
		}
		if err == nil {
			err = readAll(t, d)
		}
		checked := false
		if err == nil {
			checked = true
			err = d.Check(ctx)
		}
		if err == nil {
			if digest(t, d) != want {
				t.Fatalf("byte %d: another state passes for good", at)
			}
			harmless++ // free space
			d.Close()
			continue
		}
		wantErr(t, err, ErrDamaged)
		if checked {
			byCheck++
		} else {
			atRead++
		}
		d.Close()
		if d = openDB(t, dir); d.MovedAside() == nil {
			t.Fatalf("byte %d: damage was forgotten", at)
		}
		d.Close()
	}
	t.Logf("found at open %d, by reads %d, only by Check %d; harmless %d", atOpen, atRead, byCheck, harmless)
}

// readAll walks the tree like a file system and reads every inode.
func readAll(t *testing.T, d *DB) error {
	dirs := []uint64{metalog.RootIno}
	for len(dirs) > 0 {
		es, err := d.ReadDir(ctx, dirs[0], "", 1<<20)
		if err != nil {
			return err
		}
		dirs = dirs[1:]
		for _, e := range es {
			if e.Type == metalog.TypeDir {
				dirs = append(dirs, e.Ino)
			}
			if _, err := d.Inode(ctx, e.Ino); errors.Is(err, ErrNotExist) {
				return d.Check(ctx) // a listed inode exists, so this must fail
			} else if err != nil {
				return err
			}
		}
	}
	return nil
}

// TestTamperedEntries changes values that SQLite has no opinion on.
func TestTamperedEntries(t *testing.T) {
	t.Parallel()
	stat := func(d *DB) error { return second(d.Stat(ctx, 3)) }
	lookup := func(d *DB) error { return second(d.Lookup(ctx, 2, "f")) }
	list := func(d *DB) error { return second(d.ReadDir(ctx, 2, "", 9)) }
	full := func(d *DB) error { return d.Check(ctx) }
	for name, c := range map[string]struct {
		sql  string
		read func(*DB) error
	}{
		"mtime":          {`UPDATE entries SET v = CAST(substr(v, 1, 3) || x'77' || substr(v, 5) AS BLOB) WHERE ino = 3`, stat},
		"mtime, lookup":  {`UPDATE entries SET v = CAST(substr(v, 1, 3) || x'77' || substr(v, 5) AS BLOB) WHERE ino = 3`, lookup},
		"mtime, list":    {`UPDATE entries SET v = CAST(substr(v, 1, 3) || x'77' || substr(v, 5) AS BLOB) WHERE ino = 3`, list},
		"name":           {`UPDATE entries SET name = CAST('g' AS BLOB) WHERE ino = 3`, stat},
		"number":         {`UPDATE entries SET ino = 4 WHERE ino = 3`, lookup},
		"text":           {`UPDATE entries SET v = 'text' WHERE ino = 3`, stat},
		"orphan content": {`INSERT INTO contents VALUES (9, x'0011223344')`, full},
		"orphan entry":   {`DELETE FROM entries WHERE ino = 2`, full},
		"lost folder":    {`DELETE FROM entries WHERE ino = 2; DELETE FROM dirs WHERE ino = 2`, full},
		"folder unknown": {`DELETE FROM dirs WHERE ino = 2`, full},
		"alias":          {`INSERT INTO aliases VALUES (9, 2, 5)`, full},
		"transaction":    {`UPDATE txns SET seq = 7`, full},
		"lost stream":    {`DELETE FROM streams`, full},
		"parent":         {`UPDATE entries SET parent = 1 WHERE ino = 3`, stat},
		"pack":           {`UPDATE packs SET v = x'0201020304050607'`, full},
		"floor":          {`UPDATE streams SET floor = floor + 1`, full},
		"folder state":   {`UPDATE dirs SET state = 0 WHERE ino = 2`, full},
		"folder changed": {`UPDATE dirs SET changed = 9 WHERE ino = 2`, full},
		"folder of none": {fmt.Sprintf(`INSERT INTO dirs VALUES (9, 1, 0, %d)`, newSum(tagDir).num(9).num(dirLoaded).num(0).of()), full},
		"unknown folder": {fmt.Sprintf(`INSERT INTO dirs VALUES (3, 0, 0, %d)`, newSum(tagDir).num(3).num(dirUnloaded).num(0).of()), full},
		"changes":        {`INSERT INTO patches VALUES (3, x'00')`, full},
		"copy of none":   {fmt.Sprintf(`INSERT INTO copies VALUES (9, 1, 8, %d)`, newSum(tagCopy).num(9).num(1).num(8).of()), full},
		"last check":     {`UPDATE meta SET v = x'00' WHERE k = 5`, full},
		"position":       {`UPDATE meta SET v = CAST(substr(v, 1, 16) || x'09' || substr(v, 18) AS BLOB) WHERE k = 1`, func(d *DB) error { return second(d.Position(ctx)) }},
	} {
		t.Run(name, func(t *testing.T) {
			dir := t.TempDir()
			d, m := newMadeDB(t, dir)
			check(t, d.Apply(ctx, m.segment([][]metalog.Record{{addPack(pack.NewID(), pack.KindData), mkdir(2, 1, "d"), mkfile(3, 2, "f")}})))
			check(t, d.Apply(ctx, m.segment([][]metalog.Record{{}})))
			check(t, c.read(d))
			raw(t, d, c.sql)
			wantErr(t, c.read(d), ErrDamaged)
			check(t, d.Close())
			if openDB(t, dir).MovedAside() == nil {
				t.Error("the damage was forgotten")
			}
		})
	}
}

// TestHeader changes bytes of the header, with -full all of them. Open must always
// end with a database that works, if need be a new one.
func TestHeader(t *testing.T) {
	t.Parallel()
	h := newSaved(t, 20)
	good := saveDB(t, h)
	aside := 0
	for i := range 100 {
		bits := []int{rand.IntN(8)}
		switch {
		case *full:
			bits = []int{0, 1, 2, 3, 4, 5, 6, 7}
		case i == 47: // the schema format, where SQLite does not say "damaged"
			bits = []int{0, 1, 2, 7}
		case i != 18 && i != 44 && i != 59 && rand.IntN(5) > 0:
			continue
		}
		for _, bit := range bits {
			bad := slices.Clone(good)
			bad[i] ^= 1 << bit
			dir := putDB(t, bad)
			d, err := Open(dir)
			if err != nil {
				t.Errorf("byte %d, bit %d: %v", i, bit, err)
				continue
			}
			if err := d.Check(ctx); err != nil {
				wantErr(t, err, ErrDamaged)
				check(t, d.Close())
				if d, err = Open(dir); err != nil || d.MovedAside() == nil {
					t.Fatalf("byte %d, bit %d: not given up after Check: %v", i, bit, err)
				}
			}
			if d.MovedAside() != nil {
				aside++
			} else if h.at(t, d) != len(h.segs) {
				t.Errorf("byte %d, bit %d: wrong state", i, bit)
			}
			check(t, d.Close())
		}
	}
	if aside < size(7, 5) || *full && aside < 200 {
		t.Errorf("only %d were given up", aside)
	}
}

// TestHiddenRows damages keys, so that a lookup does not find the row. A view must
// not say then that there is no such thing.
func TestHiddenRows(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	d, m := newMadeDB(t, dir)
	const files = 1500 // several levels of pages
	recs := []metalog.Record{mkdir(2, 1, "d"), mkdir(3, 1, "one"), mkfile(4, 3, "only child")}
	for i := range files {
		recs = append(recs, &metalog.CreateRecord{Inode: metalog.Inode{
			Ino: uint64(1_000_000 + 7*i), Parent: 2, Name: fmt.Sprintf("needle %05d", i), Type: metalog.TypeFile, Ver: uint64(1 + i), Origin: uint64(2_000_000 + 7*i),
		}})
	}
	var txns [][]metalog.Record
	txns = append(txns, recs)
	var packs []pack.ID
	for i := range 40 {
		packs = append(packs, pack.NewID())
		txns = append(txns, []metalog.Record{addPack(packs[i], pack.KindData), &metalog.AliasRecord{Ino: uint64(3_000_000 + 7*i), To: 2}})
	}
	s := m.segment(txns)
	other := metalog.NewID()
	for i := range 40 { // runs of one, each with a gap after it
		s.Txns = append(s.Txns, metalog.Txn{ID: metalog.TxnID{Stream: other, N: uint64(4_000_000 + 7*i)}})
	}
	var streams []metalog.ID
	for range 40 {
		streams = append(streams, metalog.NewID())
		s.Floors = append(s.Floors, metalog.Floor{Stream: streams[len(streams)-1], N: 5})
	}
	check(t, d.Apply(ctx, s))
	check(t, d.Close())
	good := must[[]byte](t)(os.ReadFile(d.path()))

	be := func(n uint64, size int) []byte { return binary.BigEndian.AppendUint64(nil, n)[8-size:] }
	i := 1 + rand.IntN(files-2)
	k := rand.IntN(40)
	type probe struct {
		key []byte
		ask func(v metalog.View) (bool, error)
	}
	is := func(n uint64, err error) (bool, error) { return n != 0, err }
	var streamN byte // the number of a small stream, as it is in the key of txns
	check(t, func() error {
		x := openDB(t, putDB(t, good))
		defer x.Close()
		return x.read(ctx, func(v *view) error {
			s, err := v.stream(other)
			streamN = byte(s.n)
			return err
		})
	}())
	probes := map[string]probe{
		"any transaction": {be(uint64(order(uint64(4_000_000+7*39))), 8), func(v metalog.View) (bool, error) { return v.HasTxn(other, 4_000_000+7*39) }},
		"alias":           {be(uint64(3_000_000+7*k), 3), func(v metalog.View) (bool, error) { return is(v.Alias(uint64(3_000_000 + 7*k))) }},
		"stream of a transaction": {append([]byte{streamN}, be(uint64(order(uint64(4_000_000+7*k))), 8)...), func(v metalog.View) (bool, error) {
			return is(v.TxnSeq(metalog.TxnID{Stream: other, N: uint64(4_000_000 + 7*k)}))
		}},
		"name":  {fmt.Appendf(nil, "needle %05d", i), func(v metalog.View) (bool, error) { return is(v.Child(2, fmt.Sprintf("needle %05d", i))) }},
		"inode": {be(uint64(1_000_000+7*i), 3), func(v metalog.View) (bool, error) { n, err := v.Inode(uint64(1_000_000 + 7*i)); return n != nil, err }},
		"name of an inode": {fmt.Appendf(nil, "needle %05d", i), func(v metalog.View) (bool, error) {
			n, err := v.Inode(uint64(1_000_000 + 7*i))
			return n != nil, err
		}},
		"only child": {append([]byte{3}, "only child"...), func(v metalog.View) (bool, error) { n, err := v.ChildCount(3); return n == 1, err }},
		"copy":       {be(uint64(2_000_000+7*i), 3), func(v metalog.View) (bool, error) { return is(v.CopyOf(uint64(2_000_000+7*i), uint64(1+i))) }},
		"pack":       {packs[k][:], func(v metalog.View) (bool, error) { p, err := v.Pack(packs[k]); return p != nil, err }},
		"stream":     {streams[k][:], func(v metalog.View) (bool, error) { return is(v.Floor(streams[k])) }},
		"transaction": {be(uint64(order(uint64(4_000_000+7*k))), 8), func(v metalog.View) (bool, error) {
			return is(v.TxnSeq(metalog.TxnID{Stream: other, N: uint64(4_000_000 + 7*k)}))
		}},
	}
	for name, p := range probes {
		found, damage := 0, 0
		for at := 0; ; at++ {
			next := bytes.Index(good[at:], p.key)
			if next < 0 {
				break
			}
			at += next
			for range size(6, 1) {
				bad := slices.Clone(good)
				b := rand.IntN(len(p.key))
				if name == "stream of a transaction" || name == "only child" {
					b = 0 // the part that hides it
				}
				bad[at+b] ^= 1 << rand.IntN(8)
				d := openDB(t, putDB(t, bad))
				if d.MovedAside() != nil {
					t.Fatal(d.MovedAside().Reason)
				}
				ok := false
				err := d.View(ctx, func(v metalog.View) (err error) { ok, err = p.ask(v); return err })
				switch {
				case errors.Is(err, ErrDamaged):
					damage++
				case err != nil:
					t.Fatal(err)
				case ok:
					found++
				default:
					t.Errorf("%s: byte %d is damaged, and the answer is no", name, at)
				}
				check(t, d.Close())
			}
		}
		if damage == 0 {
			t.Errorf("%s: %d found, never damaged: nothing was tested", name, found)
		}
		t.Logf("%s: %d times still found, %d damaged", name, found, damage)
	}
}

// TestPassingErrors: what goes wrong for a moment must not cost the database.
func TestPassingErrors(t *testing.T) {
	h := newSaved(t, 30)
	dir := t.TempDir()
	d := openDB(t, dir)
	check(t, d.Init(ctx, h.logID))
	healthy := func(what string, err error) {
		t.Helper()
		if err == nil || errors.Is(err, ErrDamaged) {
			t.Fatalf("%s: %v", what, err)
		}
		if h.at(t, d) != 0 {
			t.Fatalf("%s: wrong state", what)
		}
		if _, err := os.Stat(filepath.Join(d.live(), condemnedFile)); err == nil {
			t.Fatalf("%s: condemned", what)
		}
	}
	code := func(err error) int {
		var e *sqlite.Error
		if !errors.As(err, &e) {
			return 0
		}
		return e.Code() & 0xff
	}

	// Another writer, as a backup program could be.
	other := must[*conn](t)(openConn(d.path()))
	check(t, other.run("BEGIN IMMEDIATE"))
	c := <-d.writer
	check(t, c.run("PRAGMA busy_timeout = 20"))
	d.writer <- c
	err := d.Apply(ctx, h.segs[0])
	healthy("busy", err)
	if code(err) != sqlite3.SQLITE_BUSY {
		t.Errorf("not busy, but %v", err)
	}
	check(t, other.run("ROLLBACK"))
	check(t, other.close())

	// Writes beyond a size fail with an I/O error.
	var old syscall.Rlimit
	check(t, syscall.Getrlimit(syscall.RLIMIT_FSIZE, &old))
	low := old
	low.Cur = 1
	check(t, syscall.Setrlimit(syscall.RLIMIT_FSIZE, &low))
	err = d.Apply(ctx, h.segs[0])
	check(t, syscall.Setrlimit(syscall.RLIMIT_FSIZE, &old))
	healthy("write error", err)
	if code(err) != sqlite3.SQLITE_IOERR && code(err) != sqlite3.SQLITE_FULL {
		t.Errorf("no I/O error, but %v", err)
	}

	// The file cannot be opened.
	check(t, os.Rename(d.live(), d.live()+"-hidden"))
	for _, c := range d.idle {
		check(t, c.close())
	}
	d.idle = nil
	_, err = d.Lookup(ctx, 1, "x")
	check(t, os.Rename(d.live()+"-hidden", d.live()))
	healthy("cannot open", err)
	if code(err) != sqlite3.SQLITE_CANTOPEN {
		t.Errorf("could open: %v", err)
	}
	h.finish(t, d)
}

// TestSegmentOrDisk: the first refusal of a segment costs the database, and the
// second one is the fault of the log.
func TestSegmentOrDisk(t *testing.T) {
	file := metalog.Inode{Ino: 5, Parent: 1, Name: "c", Type: metalog.TypeFile, Ver: 1, Origin: 9}
	for name, breaks := range map[string]string{
		"does not fit": fmt.Sprintf(`INSERT INTO copies VALUES (9, 1, 7, %d)`, newSum(tagCopy).num(9).num(1).num(7).of()),
		// What no check of metalog looks at.
		"constraint": fmt.Sprintf(`INSERT INTO copies VALUES (77, 1, 5, %d)`, newSum(tagCopy).num(77).num(1).num(5).of()),
	} {
		t.Run(name, func(t *testing.T) {
			dir := t.TempDir()
			logID := metalog.NewID()
			d := openDB(t, dir)
			check(t, d.Init(ctx, logID))
			m := newMaker(must[metalog.Position](t)(d.Position(ctx)))
			first := m.segment([][]metalog.Record{{mkdir(2, 1, "d")}})
			bad := m.segment([][]metalog.Record{{&metalog.CreateRecord{Inode: file}}})
			after := m.segment(nil)
			suspect := func() (p metalog.Position) {
				check(t, d.read(ctx, func(v *view) (err error) { p, err = v.metaPosition(metaSuspect); return err }))
				return p
			}
			is := func(err, want error, not ...error) {
				t.Helper()
				wantErr(t, err, want)
				for _, e := range not {
					if errors.Is(err, e) {
						t.Fatalf("%v is also %v", err, e)
					}
				}
			}

			check(t, d.Apply(ctx, first))
			raw(t, d, breaks)
			is(d.Apply(ctx, bad), ErrDamaged, ErrBadSegment, metalog.ErrDiverged)
			is(d.Apply(ctx, after), ErrDamaged)
			check(t, d.Close())
			d = openDB(t, dir)
			if a := d.MovedAside(); a == nil || !strings.HasPrefix(a.Reason.Error(), ErrDamaged.Error()) {
				t.Fatalf("moved aside: %+v", a)
			}
			check(t, d.Init(ctx, logID))
			check(t, d.Apply(ctx, first))
			if p := suspect(); p.Seq != 2 || p.Nonce != bad.Nonce {
				t.Fatalf("suspect is %+v", p)
			}
			raw(t, d, breaks) // the same again, so it is the segment
			for range 2 {
				is(d.Apply(ctx, bad), ErrBadSegment, ErrDamaged)
				is(d.Apply(ctx, bad), metalog.ErrDiverged)
			}
			check(t, d.Close())
			if d = openDB(t, dir); d.MovedAside() != nil {
				t.Fatal("given up again")
			}
			// These say that something else is wrong.
			gap := *after
			is(d.Apply(ctx, &gap), metalog.ErrGap, ErrDamaged, ErrBadSegment)
			fork := *bad
			fork.Prev = metalog.NewID()
			is(d.Apply(ctx, &fork), metalog.ErrForked, ErrDamaged, ErrBadSegment)

			raw(t, d, `DELETE FROM copies`) // it was not the segment after all
			check(t, d.Apply(ctx, bad))
			if p := suspect(); p != (metalog.Position{}) {
				t.Errorf("suspect is still %+v", p)
			}
			check(t, d.Apply(ctx, after))
			check(t, d.Check(ctx))
		})
	}
}

// TestAsides: only the newest two are kept, and an error does not loop.
func TestAsides(t *testing.T) {
	dir := t.TempDir()
	var paths []string
	for i := range 6 {
		if i == 3 { // the clock was wrong
			last := filepath.Join(dir, asidePrefix+"20991231T000000-007")
			check(t, os.Rename(paths[len(paths)-1], last))
			paths[len(paths)-1] = last
		}
		d := openDB(t, dir)
		if a := d.MovedAside(); a != nil {
			paths = append(paths, a.Path)
		}
		check(t, d.Condemn(errors.New("test")))
		check(t, d.Close())
	}
	left := must[[]string](t)(filepath.Glob(filepath.Join(dir, asidePrefix+"*")))
	if want := paths[len(paths)-2:]; !slices.Equal(left, want) {
		t.Errorf("left %q, want %q", left, want)
	}

	// Numbers are compared as numbers, and any other names are the oldest.
	for _, c := range []struct{ have, left []string }{
		{[]string{"20991231T235959-999", "20991231T235959-1000"}, []string{"20991231T235959-1000", "20991231T235959-1001"}},
		{[]string{"20991231T235959-2", "20991231T235959-10", "20991231T235959"}, []string{"20991231T235959-10", "20991231T235959-011"}},
		{[]string{"zzz", "", "20991231T235959-007"}, []string{"20991231T235959-007", "20991231T235959-008"}},
		// The number is above all that fit, so the next one is taken.
		{[]string{"20991231T235959-9999999999999999999", "20991231T235959--9223372036854775808"}, []string{"20991231T235959-9999999999999999999", "20991231T235959--9223372036854775807"}},
		{[]string{"20991231T235959-007", "20991231T235959-7x"}, []string{"20991231T235959-007", "20991231T235959-008"}},
	} {
		dir := t.TempDir()
		for _, name := range c.have {
			check(t, os.MkdirAll(filepath.Join(dir, asidePrefix+name, "live"), 0o700))
		}
		d := openDB(t, dir)
		check(t, d.Condemn(errors.New("test")))
		check(t, d.Close())
		check(t, must[*DB](t)(Open(dir)).Close())
		var left []string
		for _, path := range must[[]string](t)(filepath.Glob(filepath.Join(dir, asidePrefix+"*"))) {
			left = append(left, strings.TrimPrefix(filepath.Base(path), asidePrefix))
		}
		slices.Sort(left)
		slices.Sort(c.left)
		if !slices.Equal(left, c.left) {
			t.Errorf("of %q, %q are left, want %q", c.have, left, c.left)
		}
	}

	file := filepath.Join(t.TempDir(), "file")
	check(t, os.WriteFile(file, nil, 0o600))
	wantErr(t, (&DB{dir: file}).moveAside(ErrDamaged), syscall.ENOTDIR)
}

// TestCondemnDuringClose: damage that a call finds while Close waits for it.
func TestCondemnDuringClose(t *testing.T) {
	dir := t.TempDir()
	d := openDB(t, dir)
	in, done, closed := make(chan struct{}), make(chan error), make(chan error, 1)
	go func() {
		done <- d.View(ctx, func(metalog.View) error {
			close(in)
			for { // until Close was called
				if err := d.enter(ctx); errors.Is(err, ErrClosed) {
					break
				}
				d.leave()
			}
			time.Sleep(20 * time.Millisecond)
			select {
			case <-closed:
				t.Error("Close did not wait")
			default:
			}
			return damaged("test")
		})
	}()
	<-in
	go func() { closed <- d.Close() }()
	wantErr(t, <-done, ErrDamaged)
	check(t, <-closed)
	wantErr(t, d.Condemn(errors.New("late")), ErrClosed)
	if openDB(t, dir).MovedAside() == nil {
		t.Error("the damage was forgotten")
	}
}

// TestStaleValues puts intact values where they do not belong.
func TestStaleValues(t *testing.T) {
	setup := func(t *testing.T) (*DB, func(...metalog.Record)) {
		d, m := newMadeDB(t, t.TempDir())
		return d, func(recs ...metalog.Record) {
			t.Helper()
			check(t, d.Apply(ctx, m.segment([][]metalog.Record{recs})))
		}
	}
	t.Run("content of an older version", func(t *testing.T) {
		d, apply := setup(t)
		p := pack.NewID()
		long := func(name string) metalog.Content {
			var chunks []metalog.Chunk
			for i := range 100 {
				chunks = append(chunks, metalog.PackedChunk(testRef(p, fmt.Sprint(name, i), int64(10*i))))
			}
			return metalog.NewContent(chunks...)
		}
		apply(addPack(p, pack.KindData), mkfile(2, 1, "f", long("a").Chunks...))
		raw(t, d, `CREATE TABLE old AS SELECT * FROM contents`)
		apply(&metalog.WriteRecord{Ino: 2, At: metalog.Place{Parent: 1, Name: "f"}, Base: 1, Ver: 2, Content: long("b")})
		must[*metalog.Inode](t)(d.Inode(ctx, 2))
		raw(t, d, `UPDATE contents SET v = (SELECT v FROM old)`)
		wantErr(t, second(d.Inode(ctx, 2)), ErrDamaged)
	})
	t.Run("remap", func(t *testing.T) {
		d, apply := setup(t)
		p, q := pack.NewID(), pack.NewID()
		a := testRef(q, "a", 0)
		apply(addPack(p, pack.KindData), addPack(q, pack.KindData))
		apply(setState(p, metalog.PackRetiring), &metalog.RemapRecord{From: p, To: a})
		get := func() error {
			return d.View(ctx, func(v metalog.View) error { return second(v.Remap(p, a.Hash)) })
		}
		check(t, get())
		raw(t, d, `UPDATE remaps SET v = CAST(x'77' || substr(v, 2) AS BLOB)`)
		wantErr(t, get(), ErrDamaged)
	})
	t.Run("index and table", func(t *testing.T) { // a constraint outside of Apply
		d, apply := setup(t)
		apply(mkdir(2, 1, "d"))
		wantErr(t, d.update(ctx, func(t *tx) error { return t.exec(sEntryAdd, int64(1), []byte("e"), int64(2), []byte{}) }), ErrDamaged)
	})
	t.Run("changes to an inode that is not loaded", func(t *testing.T) {
		d, m := newMadeDB(t, t.TempDir())
		check(t, d.Apply(ctx, m.segment([][]metalog.Record{{mkfile(2, 1, "f")}})))
		newPartly(t, d, dump(t, d), noFolder)
		mode := uint32(7)
		check(t, d.Apply(ctx, m.segment([][]metalog.Record{{&metalog.AttrRecord{Ino: 2, At: metalog.Place{Parent: 1, Name: "f"}, Mode: &mode}}})))
		check(t, d.Check(ctx))
		raw(t, d, `UPDATE patches SET v = CAST(substr(v, 1, 2) || x'06' || substr(v, 4) AS BLOB)`)
		wantErr(t, second(d.Fill(ctx, 1, Part{Folders: []uint64{1}})), ErrDamaged)
	})
	t.Run("entry in a file", func(t *testing.T) {
		d, apply := setup(t)
		apply(mkfile(2, 1, "f"))
		r := row{Entry: Entry{Ino: 9, Parent: 2, Name: "x", Type: metalog.TypeSymlink}, data: []byte("y")}
		raw(t, d, fmt.Sprintf(`INSERT INTO entries VALUES (2, CAST('x' AS BLOB), 9, x'%x')`, r.encode()))
		wantErr(t, d.Check(ctx), ErrDamaged)
	})
	t.Run("transaction in two segments", func(t *testing.T) {
		d, m := newMadeDB(t, t.TempDir())
		s := m.segment([][]metalog.Record{{}, {}, {}})
		check(t, d.Apply(ctx, s))
		id := s.Txns[0].ID
		r := run{first: id.N + 1, last: id.N + 9, seq: 2}
		raw(t, d, fmt.Sprintf(`INSERT INTO txns SELECT n, %d, %d, 2, %d FROM streams`, order(r.last), order(r.first), runSum(id.Stream, r)))
		wantErr(t, d.Check(ctx), ErrDamaged)
	})
	t.Run("number of free pages", func(t *testing.T) { // only SQLite knows it
		b := saveDB(t, newSaved(t, 5))
		b[39]++
		sealPages(b)
		wantErr(t, openDB(t, putDB(t, b)).Check(ctx), ErrDamaged)
	})
	t.Run("mark", func(t *testing.T) {
		d, apply := setup(t)
		setWAL(d, 1, 1000)
		apply(mkdir(2, 1, "d"))
		good := must[[]byte](t)(os.ReadFile(filepath.Join(d.live(), markFile)))
		for i := range good {
			bad := slices.Clone(good)
			bad[i] ^= 1 << rand.IntN(8)
			dir := t.TempDir()
			check(t, os.WriteFile(filepath.Join(dir, markFile), bad, 0o600))
			if _, err := readMark(dir); !errors.Is(err, ErrDamaged) {
				t.Errorf("byte %d: %v", i, err)
			}
		}
	})
	t.Run("not the segment that failed before", func(t *testing.T) {
		dir := t.TempDir()
		d, m := newMadeDB(t, dir)
		for range 2 { // each time another one, so it is the database again
			bad := m.segment([][]metalog.Record{{mkdir(5, 99, "x")}})
			m.pos.Seq, m.pos.Nonce = bad.Seq-1, bad.Prev
			err := d.Apply(ctx, bad)
			wantErr(t, err, ErrDamaged)
			if errors.Is(err, ErrBadSegment) {
				t.Error(err)
			}
			check(t, d.Close())
			d = openDB(t, dir)
			check(t, d.Init(ctx, m.pos.LogID))
			m = newMaker(must[metalog.Position](t)(d.Position(ctx)))
		}
	})
}
