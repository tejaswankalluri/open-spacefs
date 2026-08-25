package fscore

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"testing"
	"time"

	"github.com/jacobsa/fuse/fuseops"

	"github.com/tejaswankalluri/open-spacefs/internal/meta"
	"github.com/tejaswankalluri/open-spacefs/internal/store"
	"github.com/tejaswankalluri/open-spacefs/proto"
)

func seedManifest(t *testing.T, b store.Backend, m *proto.Manifest, data map[string][]byte) {
	t.Helper()
	for i, blk := range m.Blocks {
		chunk := data[blk.Key]
		if int64(len(chunk)) != blk.Len {
			t.Fatalf("block %d size mismatch", i)
		}
	}
	var buf bytes.Buffer
	if err := m.Encode(&buf); err != nil {
		t.Fatal(err)
	}
	if err := b.Put(t.Context(), proto.ManifestKey(m.Space, m.FileUUID), &buf, int64(buf.Len())); err != nil {
		t.Fatal(err)
	}
}

func mkManifest(space, uuid, path string, payload []byte, bs int64) (*proto.Manifest, map[string][]byte) {
	m := &proto.Manifest{
		Version:   2,
		FileUUID:  uuid,
		Space:     space,
		Path:      path,
		Size:      int64(len(payload)),
		BlockSize: bs,
		MtimeUnix: time.Now().Unix(),
	}
	blocks := map[string][]byte{}
	for i := int64(0); i*bs < int64(len(payload)); i++ {
		start, end := i*bs, min((i+1)*bs, int64(len(payload)))
		chunk := payload[start:end]
		sum := sha256.Sum256(chunk)
		key := hex.EncodeToString(sum[:])
		m.Blocks = append(m.Blocks, proto.Block{Idx: i, Key: key, Len: end - start})
		blocks[key] = chunk
	}
	return m, blocks
}

func TestLoadSpaceBuildsTree(t *testing.T) {
	b := store.NewMemory()
	defer b.Close()
	db, err := meta.Open(t.TempDir() + "/meta.db")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	bs := int64(512 << 10)
	p1 := bytes.Repeat([]byte{1}, int(bs)+11)
	m1, d1 := mkManifest("demo", "file-one", "videos/big.mov", p1, bs)
	seedManifest(t, b, m1, d1)

	m0, d0 := mkManifest("demo", "file-zero", "readme.md", []byte("hello"), bs)
	seedManifest(t, b, m0, d0)

	tree, err := LoadSpace(t.Context(), b, db, "demo")
	if err != nil {
		t.Fatal(err)
	}

	n, err := tree.Lookup(fuseops.RootInodeID, "videos")
	if err != nil || !n.IsDir {
		t.Fatalf("videos dir: %v", err)
	}
	f, err := tree.Lookup(n.Inode, "big.mov")
	if err != nil || f.File == nil || f.File.Size != int64(len(p1)) {
		t.Fatalf("big.mov lookup: %+v %v", f, err)
	}
	if _, err := tree.Lookup(fuseops.RootInodeID, "readme.md"); err != nil {
		t.Errorf("readme: %v", err)
	}

	// Rows persisted for later reloads.
	rows, _ := db.ListFiles("demo")
	if len(rows) != 2 {
		t.Errorf("rows = %d", len(rows))
	}

	// Idempotent re-run.
	tree2, err := LoadSpace(t.Context(), b, db, "demo")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tree2.Lookup(fuseops.RootInodeID, "readme.md"); err != nil {
		t.Errorf("reload lost files: %v", err)
	}
}

func TestLoadSpaceEmpty(t *testing.T) {
	b := store.NewMemory()
	defer b.Close()
	db, _ := meta.Open(t.TempDir() + "/meta.db")
	defer db.Close()

	tree, err := LoadSpace(t.Context(), b, db, "nothing-here")
	if err != nil {
		t.Fatal(err)
	}
	kids, _ := tree.ReadDir(fuseops.RootInodeID)
	if len(kids) != 0 {
		t.Errorf("expected empty tree, got %d", len(kids))
	}
}

func TestLoadSpaceNewestManifestWinsPath(t *testing.T) {
	b := store.NewMemory()
	defer b.Close()
	db, err := meta.Open(t.TempDir() + "/meta.db")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	bs := int64(512 << 10)
	oldData := []byte("old-payload")
	newData := []byte("new-payload-bytes")

	mOld, dOld := mkManifest("sp", "old-id", "data.bin", oldData, bs)
	mOld.MtimeUnix = 1000
	seedManifest(t, b, mOld, dOld)
	mNew, dNew := mkManifest("sp", "new-id", "data.bin", newData, bs)
	mNew.MtimeUnix = 2000
	seedManifest(t, b, mNew, dNew)

	tree, err := LoadSpace(t.Context(), b, db, "sp")
	if err != nil {
		t.Fatal(err)
	}
	n, err := tree.Resolve("/data.bin")
	if err != nil {
		t.Fatal(err)
	}
	if n.File.UUID != "new-id" || n.File.Size != int64(len(newData)) {
		t.Fatalf("expected newest manifest to win, got %+v", n.File)
	}
	if _, err := tree.Lookup(fuseops.RootInodeID, "data.bin"); err != nil {
		t.Fatal(err)
	}
}
