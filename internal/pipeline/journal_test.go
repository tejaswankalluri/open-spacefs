package pipeline

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/tejaswankalluri/open-spacefs/internal/meta"
	"github.com/tejaswankalluri/open-spacefs/internal/store"
	"github.com/tejaswankalluri/open-spacefs/proto"
)

func openJournalDB(t *testing.T) *meta.DB {
	t.Helper()
	db, err := meta.Open(filepath.Join(t.TempDir(), "meta.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	return db
}

func waitJournalCount(t *testing.T, db *meta.DB, space string, want int64) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		n, err := db.JournalCount(space)
		if err == nil && n == want {
			return
		}
		time.Sleep(2 * time.Millisecond)
	}
	n, _ := db.JournalCount(space)
	t.Fatalf("journal count = %d, want %d", n, want)
}

func TestGroupJournalBatchesAndFlushes(t *testing.T) {
	db := openJournalDB(t)
	gj := NewGroupJournal(db, 10*time.Millisecond, groupMaxBytes)
	defer gj.Close()

	for i := 0; i < 5; i++ {
		if err := gj.StageBlock("sp", "u1", int64(i), fmt.Sprintf("k%d", i)); err != nil {
			t.Fatal(err)
		}
	}
	waitJournalCount(t, db, "sp", 5)

	// Forced flush makes an entry visible immediately, without waiting for
	// the interval (the fsync seam contract).
	if err := gj.StageBlock("sp", "u1", 99, "late"); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if err := gj.Flush(ctx); err != nil {
		t.Fatal(err)
	}
	entries, err := db.JournalList("sp")
	if err != nil || len(entries) != 6 {
		t.Fatalf("after flush: %d entries, %v", len(entries), err)
	}
	last := entries[5]
	if last.Op != OpStageBlock || string(last.Payload) != `{"idx":99,"key":"late"}` {
		t.Errorf("flushed entry = %+v (%s)", last, last.Payload)
	}

	// Close drains whatever remains.
	if err := gj.ManifestCommitted("sp", "u1", 3); err != nil {
		t.Fatal(err)
	}
	gj.Close()
	gj.Close() // idempotent
	waitJournalCount(t, db, "sp", 7)
	entries, _ = db.JournalList("sp")
	if entries[6].Op != OpManifestCommitted || string(entries[6].Payload) != `{"version":3}` {
		t.Errorf("commit entry = %+v", entries[6])
	}
}

func TestGroupJournalSizeThresholdFlushesEarly(t *testing.T) {
	db := openJournalDB(t)
	gj := NewGroupJournal(db, time.Hour, 64<<10) // interval never fires in-test
	defer gj.Close()

	big := bytes.Repeat([]byte{7}, 40<<10)
	if err := gj.StageBlock("sp", "u1", 0, hex.EncodeToString(big[:32])); err != nil {
		t.Fatal(err)
	}
	if err := gj.StageBlock("sp", "u1", 1, hex.EncodeToString(big)); err != nil {
		t.Fatal(err)
	}
	// Second entry crosses the 64 KiB byte threshold → synchronous drain.
	waitJournalCount(t, db, "sp", 2)
}

func TestRecoverSweepsOrphansKeepsReferenced(t *testing.T) {
	mem := store.NewMemory()
	db := openJournalDB(t)

	blockA := blockPayload(t, 1, int(cbs))
	blockB := blockPayload(t, 2, int(cbs))
	orphan := blockPayload(t, 3, int(cbs))
	putObj := func(name string, data []byte) string {
		sum := sha256.Sum256(data)
		key := hex.EncodeToString(sum[:])
		if err := mem.Put(context.Background(), proto.BlockKey("sp", key), bytes.NewReader(data), int64(len(data))); err != nil {
			t.Fatal(err)
		}
		_ = name
		return key
	}
	keyA := putObj("a", blockA)
	keyB := putObj("b", blockB)
	putObj("orphan", orphan)

	man := &proto.Manifest{
		Version:   1,
		FileUUID:  "rec1",
		Space:     "sp",
		Path:      testPath,
		Size:      2 * cbs,
		BlockSize: cbs,
		MtimeUnix: time.Now().Unix(),
		Blocks: []proto.Block{
			{Idx: 0, Key: keyA, Len: cbs},
			{Idx: 1, Key: keyB, Len: cbs},
		},
	}
	var buf bytes.Buffer
	if err := man.Encode(&buf); err != nil {
		t.Fatal(err)
	}
	if err := mem.Put(context.Background(), proto.ManifestKey("sp", "rec1"),
		bytes.NewReader(buf.Bytes()), int64(buf.Len())); err != nil {
		t.Fatal(err)
	}

	staging := t.TempDir()
	staleSpill := filepath.Join(staging, "spaces", "sp", "deadbeef.staging")
	if err := os.MkdirAll(filepath.Dir(staleSpill), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := writeFile(staleSpill, []byte("leftover")); err != nil {
		t.Fatal(err)
	}

	stats, err := Recover(context.Background(), mem, db, "sp", staging, RecoverOpts{MinAge: -1})
	if err != nil {
		t.Fatal(err)
	}
	if got, err := os.ReadFile(filepath.Join(stats.KeptIn, "deadbeef.incomplete")); err != nil || string(got) != "leftover" {
		t.Errorf("staged file: %q, %v", got, err)
	}
	if stats.OrphansDeleted != 1 {
		t.Errorf("orphans deleted = %d, want 1", stats.OrphansDeleted)
	}
	for _, k := range []string{keyA, keyB} {
		if _, err := mem.Stat(context.Background(), proto.BlockKey("sp", k)); err != nil {
			t.Errorf("referenced block %s… deleted", k[:8])
		}
	}
	if _, err := mem.Stat(context.Background(), proto.BlockKey("sp", func() string {
		sum := sha256.Sum256(orphan)
		return hex.EncodeToString(sum[:])
	}())); !store.IsNotFound(err) {
		t.Error("orphan block survived the sweep")
	}
}

func TestRecoverClassifiesInterruptedWrites(t *testing.T) {
	db := openJournalDB(t)
	gj := NewGroupJournal(db, time.Millisecond, groupMaxBytes)

	// File u1: interrupted — staged blocks, no later manifest_commit.
	for i := 0; i < 2; i++ {
		if err := gj.StageBlock("sp", "u1", int64(i), "x"); err != nil {
			t.Fatal(err)
		}
	}
	gj.Flush(context.Background())
	// File u2: completed — commit entry is newer than its stage entry.
	if err := gj.StageBlock("sp", "u2", 0, "y"); err != nil {
		t.Fatal(err)
	}
	gj.Flush(context.Background())
	time.Sleep(1100 * time.Millisecond) // created_at has 1s resolution
	if err := gj.ManifestCommitted("sp", "u2", 5); err != nil {
		t.Fatal(err)
	}
	gj.Flush(context.Background())
	gj.Close()

	mem := store.NewMemory()
	staging := t.TempDir()
	stats, err := Recover(context.Background(), mem, db, "sp", staging, RecoverOpts{})
	if err != nil {
		t.Fatal(err)
	}
	if stats.JournalEntries != 4 {
		t.Errorf("entries = %d, want 4 (2×u1 stage, u2 stage+commit)", stats.JournalEntries)
	}
	if stats.InterruptedWrites != 1 {
		t.Errorf("interrupted = %d, want 1 (u1 only)", stats.InterruptedWrites)
	}
	if n, _ := db.JournalCount("sp"); n != 0 {
		t.Errorf("journal not cleared: %d remain", n)
	}
}

func TestRecoverRespectsOrphanBound(t *testing.T) {
	mem := store.NewMemory()
	db := openJournalDB(t)
	// No manifests at all: every block is an orphan.
	for i := 0; i < 5; i++ {
		data := blockPayload(t, byte(i+50), 1024)
		sum := sha256.Sum256(data)
		key := hex.EncodeToString(sum[:])
		if err := mem.Put(context.Background(), proto.BlockKey("sp", key), bytes.NewReader(data), int64(len(data))); err != nil {
			t.Fatal(err)
		}
	}
	stats, err := Recover(context.Background(), mem, db, "sp", t.TempDir(),
		RecoverOpts{MaxOrphanDeletes: 2, MinAge: -1})
	if err != nil {
		t.Fatal(err)
	}
	if stats.OrphansDeleted != 2 {
		t.Errorf("deleted = %d, want bound 2", stats.OrphansDeleted)
	}
	objs, _ := mem.List(context.Background(), "spaces/sp/blocks/")
	if len(objs) != 3 {
		t.Errorf("remaining = %d, want 3 deferred to next sweep", len(objs))
	}
}

func TestFlusherJournalsThroughGroupJournal(t *testing.T) {
	mem := store.NewMemory()
	db := openJournalDB(t)
	gj := NewGroupJournal(db, time.Millisecond, groupMaxBytes)
	defer gj.Close()

	f, err := NewFlusher(mem, 1, gj)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()

	st := newTestStaging(t, 4<<20)
	s, err := st.Open("sp", "journaled", testPath, cbs, 0)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.WriteAt(blockPayload(t, 12, int(cbs)), 0); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := f.FlushAll(ctx, s); err != nil {
		t.Fatal(err)
	}
	waitJournalCount(t, db, "sp", 1)
	entries, _ := db.JournalList("sp")
	if entries[0].FileUUID != "journaled" || entries[0].Op != OpStageBlock {
		t.Errorf("entry = %+v", entries[0])
	}
	var p stageBlockPayload
	if err := json.Unmarshal(entries[0].Payload, &p); err != nil {
		t.Fatal(err)
	}
	if p.Idx != 0 || len(p.Key) != 64 {
		t.Errorf("payload = %+v", p)
	}
}

// --- tiny helpers ---

func writeFile(path string, data []byte) error {
	f, err := os.Create(path)
	if err != nil {
		return err
	}
	defer f.Close()
	_, err = f.Write(data)
	return err
}

func TestRecoverRemovesGhostRows(t *testing.T) {
	mem := store.NewMemory()
	db := openJournalDB(t)

	// A committed file (manifest exists) and a ghost (meta row only — its
	// create never committed before the crash).
	good := blockPayload(t, 21, 1024)
	sum := sha256.Sum256(good)
	gkey := hex.EncodeToString(sum[:])
	if err := mem.Put(context.Background(), proto.BlockKey("sp", gkey),
		bytes.NewReader(good), int64(len(good))); err != nil {
		t.Fatal(err)
	}
	man := &proto.Manifest{
		Version: 1, FileUUID: "real", Space: "sp", Path: "real.txt",
		Size: int64(len(good)), BlockSize: cbs, MtimeUnix: time.Now().Unix(),
		Blocks: []proto.Block{{Idx: 0, Key: gkey, Len: int64(len(good))}},
	}
	var buf bytes.Buffer
	if err := man.Encode(&buf); err != nil {
		t.Fatal(err)
	}
	if err := mem.Put(context.Background(), proto.ManifestKey("sp", "real"),
		bytes.NewReader(buf.Bytes()), int64(buf.Len())); err != nil {
		t.Fatal(err)
	}
	for _, row := range []meta.FileRow{
		{FileUUID: "real", Space: "sp", Path: "real.txt", Size: int64(len(good)), Mtime: 1, MVersion: 1},
		{FileUUID: "ghost-uuid", Space: "sp", Path: "ghost.txt", Size: 5, Mtime: 1, MVersion: 0},
	} {
		if err := db.UpsertFile(row); err != nil {
			t.Fatal(err)
		}
	}

	stats, err := Recover(context.Background(), mem, db, "sp", t.TempDir(), RecoverOpts{})
	if err != nil {
		t.Fatal(err)
	}
	if stats.GhostRowsRemoved != 1 {
		t.Fatalf("ghost rows removed = %d, want 1", stats.GhostRowsRemoved)
	}
	if _, err := db.GetFileByPath("sp", "real.txt"); err != nil {
		t.Error("committed row was removed")
	}
	if _, err := db.GetFileByPath("sp", "ghost.txt"); err == nil {
		t.Error("ghost row survived reconciliation")
	}
}
