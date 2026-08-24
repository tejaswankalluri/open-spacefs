package fscore

import (
	"bytes"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"io"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/jacobsa/fuse/fuseops"

	"github.com/tejaswankalluri/open-spacefs/internal/meta"
	"github.com/tejaswankalluri/open-spacefs/internal/store"
	"github.com/tejaswankalluri/open-spacefs/proto"
)

func row(path string, size int64, mtime int64) meta.FileRow {
	return meta.FileRow{
		FileUUID: "u-" + path,
		Space:    "s",
		Path:     path,
		Size:     size,
		Mtime:    mtime,
		MVersion: 2,
	}
}

func TestBuildImplicitDirs(t *testing.T) {
	tree, err := Build([]meta.FileRow{
		row("a.txt", 1, 100),
		row("d/deep/file.bin", 2, 200),
		row("d/mid.mov", 3, 300),
	})
	if err != nil {
		t.Fatal(err)
	}
	root := tree.Root()
	if root.Inode != fuseops.RootInodeID || !root.IsDir {
		t.Fatalf("root = %+v", root)
	}
	for _, name := range []string{"a.txt", "d"} {
		if _, err := tree.Lookup(fuseops.RootInodeID, name); err != nil {
			t.Errorf("root lookup %s: %v", name, err)
		}
	}
	d, _ := tree.Lookup(fuseops.RootInodeID, "d")
	if !d.IsDir {
		t.Fatal("d should be dir")
	}
	if _, err := tree.Lookup(d.Inode, "deep"); err != nil {
		t.Errorf("deep lookup: %v", err)
	}
	if d.Mtime.Unix() != 300 { // max child mtime propagated
		t.Errorf("dir mtime = %v", d.Mtime)
	}
	if len(tree.nodes) != 6 { // root + a + d + deep + file + mid
		t.Errorf("node count = %d", len(tree.nodes))
	}
}

func TestLookupErrors(t *testing.T) {
	tree, _ := Build([]meta.FileRow{row("f", 1, 0)})
	f, _ := tree.Lookup(fuseops.RootInodeID, "f")
	if _, err := tree.Lookup(fuseops.RootInodeID, "nope"); err == nil {
		t.Error("missing child")
	}
	if _, err := tree.Lookup(f.Inode, "child-of-file"); err == nil {
		t.Error("lookup under file should fail")
	}
	if _, err := tree.Get(9999); err == nil {
		t.Error("bad inode")
	}
}

func TestAttributes(t *testing.T) {
	mtime := time.Unix(1779000000, 0)
	rows := []meta.FileRow{row("big.bin", 1<<30, mtime.Unix())}
	tree, _ := Build(rows)
	n, _ := tree.Get(2)

	attr := tree.Attributes(n)
	if attr.Size != 1<<30 || attr.Mode != 0o644 || attr.Nlink != 1 {
		t.Errorf("file attrs = %+v", attr)
	}
	if !attr.Mtime.Equal(mtime) {
		t.Errorf("mtime = %v", attr.Mtime)
	}
	if attr.Uid != uint32(os.Getuid()) {
		t.Errorf("uid = %d", attr.Uid)
	}

	dn := tree.Root()
	dattr := tree.Attributes(dn)
	if dattr.Mode&os.ModeDir == 0 || dattr.Nlink != 2 || dattr.Size != 4096 {
		t.Errorf("dir attrs = %+v", dattr)
	}
}

func TestReadDirSorted(t *testing.T) {
	tree, _ := Build([]meta.FileRow{
		row("z.txt", 1, 0), row("a.txt", 1, 0), row("m/d", 1, 0),
	})
	kids, err := tree.ReadDir(fuseops.RootInodeID)
	if err != nil {
		t.Fatal(err)
	}
	want := []string{"a.txt", "m", "z.txt"}
	for i, k := range kids {
		if k.Name != want[i] {
			t.Fatalf("kids = %v", kids)
		}
	}
}

func TestAddFileConflicts(t *testing.T) {
	tree, _ := Build([]meta.FileRow{row("x", 1, 0)})
	if err := tree.AddFile(row("x/y", 1, 0)); err == nil {
		t.Error("file-as-dir conflict expected")
	}
	tree2, _ := Build([]meta.FileRow{row("p/q/f", 1, 0)})
	if err := tree2.AddFile(row("p/q", 5, 9)); err == nil {
		t.Error("dir-as-file conflict expected")
	}
}

func TestReAddStableInode(t *testing.T) {
	tree, _ := Build([]meta.FileRow{row("f", 1, 0)})
	first, _ := tree.Lookup(fuseops.RootInodeID, "f")
	tree.AddFile(row("f", 999, 42))
	second, _ := tree.Lookup(fuseops.RootInodeID, "f")
	if first.Inode != second.Inode || second.File.Size != 999 {
		t.Errorf("re-add changed inode or lost update: %d vs %d %+v",
			first.Inode, second.Inode, second.File)
	}
}

func TestConcurrentLookups(t *testing.T) {
	tree, _ := Build(nil)
	var wg sync.WaitGroup
	for i := 0; i < 32; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			tree.AddFile(row(fmt.Sprintf("d%d/f%d", i%4, i), int64(i), int64(i)))
			tree.ReadDir(fuseops.RootInodeID)
			tree.Lookup(fuseops.RootInodeID, fmt.Sprintf("d%d", i%4))
		}(i)
	}
	wg.Wait()
	if got := len(tree.nodes); got < 5 {
		t.Errorf("nodes = %d, dirs missing?", got)
	}
}

// --- reader tests ---

func seedBlocks(t *testing.T, b store.Backend, space string, data []byte, bs int64) *proto.Manifest {
	t.Helper()
	m := &proto.Manifest{
		Version:   1,
		FileUUID:  "reader-test",
		Space:     space,
		Path:      "r.bin",
		Size:      int64(len(data)),
		BlockSize: bs,
		MtimeUnix: time.Now().Unix(),
	}
	for i := int64(0); i*bs < int64(len(data)); i++ {
		start, end := i*bs, min((i+1)*bs, int64(len(data)))
		chunk := data[start:end]
		sum := sha256.Sum256(chunk)
		key := hex.EncodeToString(sum[:])
		m.Blocks = append(m.Blocks, proto.Block{Idx: i, Key: key, Len: end - start})
		if err := b.Put(t.Context(), proto.BlockKey(space, key),
			bytes.NewReader(chunk), int64(len(chunk))); err != nil {
			t.Fatal(err)
		}
	}
	var buf bytes.Buffer
	if err := m.Encode(&buf); err != nil {
		t.Fatal(err)
	}
	if err := b.Put(t.Context(), proto.ManifestKey(space, m.FileUUID),
		&buf, int64(buf.Len())); err != nil {
		t.Fatal(err)
	}
	return m
}

const testBS = int64(512 << 10) // proto minimum

func TestFileReaderReadAt(t *testing.T) {
	b := store.NewMemory()
	defer b.Close()

	payload := make([]byte, int64(2)*testBS+77777)
	rand.Read(payload)
	man := seedBlocks(t, b, "sp", payload, testBS)
	fe := &FileEntry{UUID: man.FileUUID, Space: "sp", Size: man.Size}

	r, err := OpenReader(t.Context(), b, fe)
	if err != nil {
		t.Fatal(err)
	}
	if r.Size() != int64(len(payload)) {
		t.Fatalf("size = %d", r.Size())
	}

	cases := []struct {
		off  int64
		want []byte
	}{
		{0, payload[:100]},
		{testBS - 10, payload[testBS-10 : testBS+50]}, // spans boundary
		{2 * testBS, payload[2*testBS:]},              // short final block
	}
	for i, c := range cases {
		got := make([]byte, len(c.want))
		n, err := r.ReadAt(got, c.off)
		if err != nil || !bytes.Equal(got, c.want) {
			t.Errorf("case %d off=%d: n=%d err=%v match=%v", i, c.off, n, err,
				bytes.Equal(got, c.want))
		}
	}

	// EOF semantics
	buf := make([]byte, 16)
	if n, err := r.ReadAt(buf, int64(len(payload))); n != 0 || err != io.EOF {
		t.Errorf("at EOF: n=%d err=%v", n, err)
	}
	short := make([]byte, 64)
	n, err := r.ReadAt(short, int64(len(payload))-10)
	if n != 10 || err != io.EOF {
		t.Errorf("straddling EOF: n=%d err=%v", n, err)
	}
	if _, err := r.ReadAt(buf, -1); err == nil {
		t.Error("negative offset accepted")
	}
}

func TestFetchManifestMissing(t *testing.T) {
	b := store.NewMemory()
	defer b.Close()
	if _, err := FetchManifest(t.Context(), b, "sp", "ghost"); err == nil {
		t.Fatal("expected error for missing manifest")
	}
}

func min(a, b int64) int64 {
	if a < b {
		return a
	}
	return b
}
