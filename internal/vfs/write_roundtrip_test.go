package vfs_test

import (
	"bytes"
	"context"
	"path/filepath"
	"testing"
	"time"

	"github.com/tejaswankalluri/open-spacefs/internal/cache"
	"github.com/tejaswankalluri/open-spacefs/internal/fscore"
	"github.com/tejaswankalluri/open-spacefs/internal/meta"
	"github.com/tejaswankalluri/open-spacefs/internal/pipeline"
	"github.com/tejaswankalluri/open-spacefs/internal/store"
	"github.com/tejaswankalluri/open-spacefs/internal/vfs/writes"
)

// Exercises the shared write registry the same way the FUSE adapter does
// (Create → WriteAt → Flush → remount LoadSpace), without requiring /dev/fuse.
func TestWritesRegistryRoundTrip(t *testing.T) {
	st := store.NewMemory()
	t.Cleanup(func() { st.Close() })
	mdb, err := meta.Open(filepath.Join(t.TempDir(), "meta.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { mdb.Close() })
	blockCache, err := cache.Open(cache.Options{
		Dir: filepath.Join(t.TempDir(), "cache"), BudgetBytes: 16 << 20, MaxReadahead: 2,
	}, mdb)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { blockCache.Close() })

	tree, err := fscore.Build(nil)
	if err != nil {
		t.Fatal(err)
	}
	staging, err := pipeline.NewStaging(pipeline.Options{
		Dir: filepath.Join(t.TempDir(), "staging"), RamPoolBytes: 8 << 20,
	})
	if err != nil {
		t.Fatal(err)
	}
	flusher, err := pipeline.NewFlusher(st, 2, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(flusher.Close)
	gc := pipeline.NewGC(st, 0, nil)
	t.Cleanup(gc.Close)
	committer, err := pipeline.NewCommitter(st, flusher, gc)
	if err != nil {
		t.Fatal(err)
	}

	host := &memHost{tree: tree, store: st}
	reg := writes.New("s", host, writes.Deps{
		DB: mdb, Staging: staging, Flusher: flusher, Committer: committer,
		GC: gc, BlockSize: 512 << 10,
		CommitIdle: 50 * time.Millisecond, SweepEvery: 10 * time.Millisecond,
	})
	t.Cleanup(func() { reg.Stop(writes.StopOptions{Dir: t.TempDir(), Patience: time.Minute}) })

	payload := bytes.Repeat([]byte("fuse-rw-"), 200)
	ent, err := reg.Create("/linux.bin")
	if err != nil || ent == nil {
		t.Fatalf("create: %v ent=%v", err, ent)
	}
	if _, err := reg.WriteAt(ent, payload, 0); err != nil {
		t.Fatal(err)
	}
	if err := reg.Flush(context.Background(), ent); err != nil {
		t.Fatal(err)
	}

	n, err := tree.Resolve("/linux.bin")
	if err != nil || n.File == nil {
		t.Fatalf("resolve: %v", err)
	}
	if n.AbsPath() != "/linux.bin" {
		t.Fatalf("AbsPath = %q", n.AbsPath())
	}
	if n.File.Size != int64(len(payload)) {
		t.Fatalf("size = %d want %d", n.File.Size, len(payload))
	}

	// Simulate remount: rebuild tree from storage.
	tree2, err := fscore.LoadSpace(context.Background(), st, mdb, "s")
	if err != nil {
		t.Fatal(err)
	}
	n2, err := tree2.Resolve("/linux.bin")
	if err != nil || n2.File == nil {
		t.Fatalf("remount resolve: %v", err)
	}
	r, err := fscore.OpenReader(context.Background(), st, n2.File)
	if err != nil {
		t.Fatal(err)
	}
	got := make([]byte, len(payload))
	if nread, rerr := r.ReadAt(got, 0); nread != len(payload) || (rerr != nil && rerr.Error() != "EOF") {
		t.Fatalf("readback n=%d err=%v", nread, rerr)
	}
	if !bytes.Equal(got, payload) {
		t.Fatal("content mismatch after remount")
	}
}

type memHost struct {
	tree  *fscore.Tree
	store store.Backend
}

func (h *memHost) Tree() *fscore.Tree   { return h.tree }
func (h *memHost) Store() store.Backend { return h.store }
func (h *memHost) Clean(p string) string {
	if p == "" || p == "." {
		return "/"
	}
	if p[0] != '/' {
		p = "/" + p
	}
	return filepath.ToSlash(filepath.Clean(p))
}
func (h *memHost) InvalidateReaders(string)                              {}
func (h *memHost) CommittedReader(*fscore.FileEntry) *cache.CachedReader { return nil }
