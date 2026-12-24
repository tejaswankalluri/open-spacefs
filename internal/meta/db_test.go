package meta

import (
	"database/sql"
	"errors"
	"fmt"
	"path/filepath"
	"strings"
	"sync"
	"testing"
)

func openTestDB(t *testing.T) *DB {
	t.Helper()
	d, err := Open(filepath.Join(t.TempDir(), "meta.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { d.Close() })
	return d
}

func sample(uuid, path string) FileRow {
	return FileRow{
		FileUUID: uuid,
		Space:    "projects",
		Path:     path,
		Size:     12345678,
		Mtime:    1779000000,
		MVersion: 4,
	}
}

func TestMigrationsIdempotent(t *testing.T) {
	dir := t.TempDir()
	p := filepath.Join(dir, "meta.db")
	d1, err := Open(p)
	if err != nil {
		t.Fatal(err)
	}
	d1.Close()
	d2, err := Open(p) // reopen must not re-apply or fail
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	defer d2.Close()
	var n int
	if err := d2.sql.QueryRow(`SELECT COUNT(*) FROM schema_migrations`).Scan(&n); err != nil {
		t.Fatal(err)
	}
	if n != len(migrations) {
		t.Errorf("recorded migrations = %d, want %d", n, len(migrations))
	}
}

func TestFileCRUD(t *testing.T) {
	db := openTestDB(t)
	ctx := t.Context()
	_ = ctx

	f := sample("uuid-a", "renders/shot.mov")
	if err := db.UpsertFile(f); err != nil {
		t.Fatal(err)
	}

	got, err := db.GetFileByPath("projects", f.Path)
	if err != nil {
		t.Fatal(err)
	}
	if got != f {
		t.Errorf("got %+v want %+v", got, f)
	}
	byUUID, err := db.GetFile("projects", f.FileUUID)
	if err != nil || byUUID != f {
		t.Errorf("by uuid = %+v err=%v", byUUID, err)
	}

	if _, err := db.GetFileByPath("other-space", f.Path); !errors.Is(err, ErrNotFound) {
		t.Errorf("cross-space lookup: %v", err)
	}

	// Update via same (space,path), new UUID and size.
	f2 := f
	f2.FileUUID = "uuid-b"
	f2.Size = 42
	f2.MVersion = 5
	if err := db.UpsertFile(f2); err != nil {
		t.Fatal(err)
	}
	rows, err := db.ListFiles("projects")
	if err != nil {
		t.Fatal(err)
	}
	if len(rows) != 1 || rows[0] != f2 {
		t.Errorf("after update rows = %+v", rows)
	}

	if err := db.DeleteFile("projects", f.Path); err != nil {
		t.Fatal(err)
	}
	if _, err := db.GetFileByPath("projects", f.Path); !errors.Is(err, ErrNotFound) {
		t.Errorf("post-delete: %v", err)
	}
	if err := db.DeleteFile("projects", f.Path); err != nil { // idempotent
		t.Errorf("second delete: %v", err)
	}
}

func TestListFilesFiltersBySpace(t *testing.T) {
	db := openTestDB(t)
	a := sample("u1", "a.txt")
	a.Space = "spaceA"
	b := sample("u2", "b.txt")
	b.Space = "spaceB"
	for _, f := range []FileRow{a, b} {
		if err := db.UpsertFile(f); err != nil {
			t.Fatal(err)
		}
	}
	listA, _ := db.ListFiles("spaceA")
	listB, _ := db.ListFiles("spaceB")
	if len(listA) != 1 || listA[0].Path != "a.txt" {
		t.Errorf("listA = %+v", listA)
	}
	if len(listB) != 1 || listB[0].Path != "b.txt" {
		t.Errorf("listB = %+v", listB)
	}
	if empty, err := db.ListFiles("ghost"); err != nil || len(empty) != 0 {
		t.Errorf("empty space: %+v %v", empty, err)
	}
}

func TestKvRoundTrip(t *testing.T) {
	db := openTestDB(t)
	if _, err := db.KvGet("missing"); !errors.Is(err, ErrNotFound) {
		t.Errorf("missing key: %v", err)
	}
	if err := db.KvPut("k", []byte("v1")); err != nil {
		t.Fatal(err)
	}
	v, err := db.KvGet("k")
	if err != nil || string(v) != "v1" {
		t.Fatalf("get = %q %v", v, err)
	}
	if err := db.KvPut("k", []byte("v2")); err != nil {
		t.Fatal(err)
	}
	if v, _ = db.KvGet("k"); string(v) != "v2" {
		t.Errorf("overwrite failed: %q", v)
	}
}

func TestConcurrentUpserts(t *testing.T) {
	db := openTestDB(t)
	var wg sync.WaitGroup
	errs := make(chan error, 32)
	for i := 0; i < 16; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			f := sample(string(rune('a'+i)), filepath.Join("dir", string(rune('a'+i))+".bin"))
			if err := db.UpsertFile(f); err != nil {
				errs <- err
			}
		}(i)
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Error(err)
	}
	rows, _ := db.ListFiles("projects")
	if len(rows) != 16 {
		t.Errorf("rows = %d, want 16", len(rows))
	}
}

func TestSameUUIDAcrossSpaces(t *testing.T) {
	db := openTestDB(t)
	a := sample("shared-uuid", "a.txt")
	a.Space = "spaceA"
	b := sample("shared-uuid", "b.txt")
	b.Space = "spaceB"
	if err := db.UpsertFile(a); err != nil {
		t.Fatal(err)
	}
	if err := db.UpsertFile(b); err != nil {
		t.Fatalf("same uuid in another space must be allowed: %v", err)
	}
	if got, _ := db.GetFile("spaceA", "shared-uuid"); got.Path != "a.txt" {
		t.Errorf("spaceA row mutated: %+v", got)
	}
}

func TestUpsertMovesRowOnPathChange(t *testing.T) {
	db := openTestDB(t)
	f := sample("mv-uuid", "old/name.bin")
	if err := db.UpsertFile(f); err != nil {
		t.Fatal(err)
	}
	f2 := f
	f2.Path = "new/name.bin"
	if err := db.UpsertFile(f2); err != nil {
		t.Fatal(err)
	}
	if _, err := db.GetFileByPath("projects", "old/name.bin"); !errors.Is(err, ErrNotFound) {
		t.Errorf("old path still present: %v", err)
	}
	got, err := db.GetFileByPath("projects", "new/name.bin")
	if err != nil || got.FileUUID != "mv-uuid" {
		t.Errorf("moved row: %+v %v", got, err)
	}
	rows, _ := db.ListFiles("projects")
	if len(rows) != 1 {
		t.Errorf("expected 1 row after move, got %d", len(rows))
	}
}

func TestMigrationV7BackfillsChunkOffsets(t *testing.T) {
	// Hand-build a v6-shaped database (no off / file_hash columns), seed
	// fixed-geometry rows, then Open (which applies v7) and verify the
	// backfill plus new-column defaults.
	dir := t.TempDir()
	p := filepath.Join(dir, "meta.db")

	sdb, err := sql.Open("sqlite", fmt.Sprintf("file:%s", p))
	if err != nil {
		t.Fatal(err)
	}
	v6 := []string{
		`CREATE TABLE files(space TEXT NOT NULL, file_uuid TEXT NOT NULL, path TEXT NOT NULL, size INTEGER NOT NULL, mtime INTEGER NOT NULL, mversion INTEGER NOT NULL DEFAULT 1, PRIMARY KEY(space, file_uuid), UNIQUE(space, path))`,
		`CREATE TABLE kv(key TEXT PRIMARY KEY, value BLOB NOT NULL)`,
		`CREATE TABLE blocks_cached(space TEXT NOT NULL, file_uuid TEXT NOT NULL, idx INTEGER NOT NULL, len INTEGER NOT NULL, last_access INTEGER NOT NULL DEFAULT (unixepoch()), mversion INTEGER NOT NULL, block_size INTEGER NOT NULL DEFAULT 0, PRIMARY KEY(file_uuid, idx))`,
		`CREATE TABLE journal(id INTEGER PRIMARY KEY AUTOINCREMENT, space TEXT NOT NULL, file_uuid TEXT NOT NULL, op TEXT NOT NULL, payload BLOB NOT NULL, created_at INTEGER NOT NULL DEFAULT (unixepoch()))`,
		`CREATE TABLE schema_migrations(version INTEGER PRIMARY KEY, applied_at INTEGER NOT NULL DEFAULT (unixepoch()))`,
		`INSERT INTO schema_migrations(version) VALUES (1),(2),(3),(4),(5),(6)`,
		`INSERT INTO files(file_uuid, space, path, size, mtime, mversion) VALUES ('u1','sp','a.bin',8192,1,3)`,
		`INSERT INTO blocks_cached(space, file_uuid, idx, len, mversion, block_size) VALUES ('sp','u1',0,4096,3,4096),('sp','u1',1,4096,3,4096),('sp','u1',2,100,3,4096)`,
	}
	for _, q := range v6 {
		if _, err := sdb.Exec(q); err != nil {
			sdb.Close()
			t.Fatalf("v6 setup %q: %v", q, err)
		}
	}
	sdb.Close()

	db, err := Open(p)
	if err != nil {
		t.Fatalf("open v6 db (applies v7): %v", err)
	}
	defer db.Close()

	rows, err := db.SQL().Query(`SELECT idx, off, len FROM blocks_cached WHERE file_uuid='u1' ORDER BY idx`)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	wantOff := map[int64]int64{0: 0, 1: 4096, 2: 8192}
	n := 0
	for rows.Next() {
		var idx, off, ln int64
		if err := rows.Scan(&idx, &off, &ln); err != nil {
			t.Fatal(err)
		}
		if off != wantOff[idx] {
			t.Errorf("idx %d off = %d, want %d (idx*block_size backfill)", idx, off, wantOff[idx])
		}
		n++
	}
	if n != 3 {
		t.Errorf("migrated rows = %d, want 3", n)
	}
	// Pre-existing file rows gain the file_hash column defaulting to empty.
	f, err := db.GetFile("sp", "u1")
	if err != nil {
		t.Fatal(err)
	}
	if f.FileHash != "" {
		t.Errorf("migrated file_hash = %q, want empty", f.FileHash)
	}
	if f.Size != 8192 || f.MVersion != 3 {
		t.Errorf("migrated file row damaged: %+v", f)
	}
}

func TestFileHashRoundTrip(t *testing.T) {
	db := openTestDB(t)
	f := sample("uuid-h", "h.bin")
	f.FileHash = "blake3-" + strings.Repeat("cd", 32)
	if err := db.UpsertFile(f); err != nil {
		t.Fatal(err)
	}
	got, err := db.GetFile("projects", "uuid-h")
	if err != nil {
		t.Fatal(err)
	}
	if got.FileHash != f.FileHash {
		t.Errorf("file_hash = %q, want %q", got.FileHash, f.FileHash)
	}
	// Overwrite via the other conflict path keeps the hash in sync.
	f.FileHash = ""
	if err := db.UpsertFile(f); err != nil {
		t.Fatal(err)
	}
	got, err = db.GetFileByPath("projects", "h.bin")
	if err != nil {
		t.Fatal(err)
	}
	if got.FileHash != "" {
		t.Errorf("file_hash after clear = %q", got.FileHash)
	}
}

func TestMarkBlockCachedStoresOffset(t *testing.T) {
	db := openTestDB(t)
	// Variable (CDC-style) offsets, not idx*size.
	offs := []int64{0, 3909098, 8425800}
	for i, off := range offs {
		if err := db.MarkBlockCached("sp", "u9", int64(i), off, 1<<20, 1000+int64(i), 7); err != nil {
			t.Fatal(err)
		}
	}
	blocks, err := db.EvictableBlocks(10, map[string]bool{})
	if err != nil {
		t.Fatal(err)
	}
	if len(blocks) != 3 {
		t.Fatalf("rows = %d, want 3", len(blocks))
	}
	seen := map[int64]int64{}
	for _, b := range blocks {
		seen[b.Idx] = b.Off
	}
	for i, off := range offs {
		if seen[int64(i)] != off {
			t.Errorf("idx %d off = %d, want %d", i, seen[int64(i)], off)
		}
	}
}
