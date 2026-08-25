package meta

import (
	"fmt"
	"path/filepath"
	"testing"
)

func TestJournalAppendListClear(t *testing.T) {
	db := openTestDB(t)

	for i := 0; i < 3; i++ {
		payload := fmt.Sprintf(`{"idx":%d}`, i)
		if err := db.JournalAppend("sp", "u1", "stage_block", []byte(payload)); err != nil {
			t.Fatal(err)
		}
	}
	if err := db.JournalAppend("sp", "u1", "manifest_commit", []byte(`{"version":2}`)); err != nil {
		t.Fatal(err)
	}
	if err := db.JournalAppend("other", "u1", "stage_block", []byte(`{}`)); err != nil {
		t.Fatal(err)
	}

	n, err := db.JournalCount("sp")
	if err != nil || n != 4 {
		t.Fatalf("count = %d, %v; want 4", n, err)
	}

	entries, err := db.JournalList("sp")
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 4 {
		t.Fatalf("listed %d entries, want 4", len(entries))
	}
	if entries[0].Op != "stage_block" || string(entries[0].Payload) != `{"idx":0}` {
		t.Errorf("first entry = %+v", entries[0])
	}
	if entries[3].Op != "manifest_commit" {
		t.Errorf("last entry op = %s", entries[3].Op)
	}
	for i := 1; i < len(entries); i++ {
		if entries[i].ID <= entries[i-1].ID {
			t.Error("entries not ordered by id")
		}
	}

	if err := db.JournalClear("sp", "u1"); err != nil {
		t.Fatal(err)
	}
	n, _ = db.JournalCount("sp")
	if n != 0 {
		t.Errorf("count after clear = %d, want 0", n)
	}
	n, _ = db.JournalCount("other")
	if n != 1 {
		t.Errorf("clear leaked across spaces: %d remain", n)
	}
}

func TestJournalDeleteIDs(t *testing.T) {
	db := openTestDB(t)
	var ids []int64
	for i := 0; i < 5; i++ {
		if err := db.JournalAppend("sp", "u", "stage_block", []byte(`{}`)); err != nil {
			t.Fatal(err)
		}
	}
	entries, err := db.JournalList("sp")
	if err != nil {
		t.Fatal(err)
	}
	ids = []int64{entries[0].ID, entries[2].ID, entries[4].ID}
	if err := db.JournalDeleteIDs(ids); err != nil {
		t.Fatal(err)
	}
	left, err := db.JournalList("sp")
	if err != nil {
		t.Fatal(err)
	}
	if len(left) != 2 || left[0].ID != entries[1].ID || left[1].ID != entries[3].ID {
		t.Errorf("after delete: %+v", left)
	}
	// Deleting an empty id set is a no-op, not a SQL error.
	if err := db.JournalDeleteIDs(nil); err != nil {
		t.Fatal(err)
	}
}

func TestJournalSurvivesReopen(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "meta.db")
	db, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	if err := db.JournalAppend("sp", "u1", "stage_block", []byte(`{"idx":7}`)); err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}

	db2, err := Open(path)
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	defer db2.Close()
	entries, err := db2.JournalList("sp")
	if err != nil || len(entries) != 1 {
		t.Fatalf("entries after reopen = %d, %v; want 1", len(entries), err)
	}
	if string(entries[0].Payload) != `{"idx":7}` {
		t.Errorf("payload mutated: %s", entries[0].Payload)
	}
}
