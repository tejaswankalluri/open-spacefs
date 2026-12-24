package nsdb

import (
	"errors"
	"flag"
	"math/rand/v2"
	"os"
	"path/filepath"
	"testing"

	"github.com/tejaswankalluri/open-spacefs/internal/metalog"
	"github.com/tejaswankalluri/open-spacefs/internal/pack"
)

var flips = flag.Int("flips", size(150, 10), "damaged databases for TestBitFlips")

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
	return dir
}

func TestDamagedAtOpen(t *testing.T) {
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
		"newer version":            sql(`PRAGMA user_version = 2`),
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
	for range *flips {
		bad := append([]byte(nil), good...)
		at := rand.IntN(len(bad))
		for i := range 1 + rand.IntN(3) {
			if at+i < len(bad) {
				bad[at+i] ^= byte(1 + rand.IntN(255))
			}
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
		"folder unknown": {`DELETE FROM dirs WHERE ino = 2`, full},
		"alias":          {`INSERT INTO aliases VALUES (9, 2, 5)`, full},
		"transaction":    {`UPDATE txns SET seq = 7`, full},
		"lost stream":    {`DELETE FROM streams`, full},
		"position":       {`UPDATE meta SET v = CAST(substr(v, 1, 16) || x'09' || substr(v, 18) AS BLOB)`, func(d *DB) error { return second(d.Position(ctx)) }},
	} {
		t.Run(name, func(t *testing.T) {
			dir := t.TempDir()
			d, m := newMadeDB(t, dir)
			check(t, d.Apply(ctx, m.segment([][]metalog.Record{{mkdir(2, 1, "d"), mkfile(3, 2, "f")}})))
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
