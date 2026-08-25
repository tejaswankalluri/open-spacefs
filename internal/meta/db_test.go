package meta

import (
	"errors"
	"path/filepath"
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
