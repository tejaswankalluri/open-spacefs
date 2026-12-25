package fscore

import (
	"strings"
	"testing"

	"github.com/tejaswankalluri/open-spacefs/internal/meta"
)

func treeWith(t *testing.T, paths ...string) *Tree {
	t.Helper()
	var rows []meta.FileRow
	for i, p := range paths {
		rows = append(rows, meta.FileRow{
			FileUUID: uuidFor(i), Space: "s", Path: p,
			Size: 10, Mtime: 100 + int64(i), MVersion: 1,
		})
	}
	tr, err := Build(rows)
	if err != nil {
		t.Fatal(err)
	}
	return tr
}

func uuidFor(i int) string {
	return "uuid-" + string(rune('a'+i)) + "-0000"
}

func TestAddDirCreatesAndReusesNodes(t *testing.T) {
	tr := NewTree()
	if err := tr.AddDir("/a/b/c"); err != nil {
		t.Fatal(err)
	}
	n, err := tr.Resolve("a/b/c")
	if err != nil || !n.IsDir || len(n.Children) != 0 {
		t.Fatalf("resolve a/b/c = %+v %v", n, err)
	}
	// Idempotent.
	if err := tr.AddDir("a/b/c"); err != nil {
		t.Fatalf("re-add: %v", err)
	}
	// Dir-over-file conflict.
	if err := tr.AddFile(meta.FileRow{FileUUID: "f1", Space: "s", Path: "a/f.txt", Size: 1, Mtime: 1}); err != nil {
		t.Fatal(err)
	}
	if err := tr.AddDir("/a/f.txt"); err == nil || !strings.Contains(err.Error(), "is a file") {
		t.Errorf("AddDir over file = %v", err)
	}
}

func TestRemovePrunesEmptyParents(t *testing.T) {
	tr := treeWith(t, "deep/nested/leaf.bin")
	if err := tr.Remove("deep/nested/leaf.bin"); err != nil {
		t.Fatal(err)
	}
	if _, err := tr.Resolve("deep"); err == nil {
		t.Error("empty parents were not pruned to root")
	}
	// Sibling keeps the shared prefix alive.
	tr2 := treeWith(t, "deep/nested/leaf.bin", "deep/other.txt")
	if err := tr2.Remove("deep/nested/leaf.bin"); err != nil {
		t.Fatal(err)
	}
	if _, err := tr2.Resolve("deep/other.txt"); err != nil {
		t.Errorf("sibling lost: %v", err)
	}
	if _, err := tr2.Resolve("deep/nested"); err == nil {
		t.Error("emptied nested dir should be pruned")
	}
}

func TestRemoveErrors(t *testing.T) {
	tr := treeWith(t, "dir/f.txt", "dir/g.txt")
	if err := tr.Remove("ghost.txt"); err != ErrNotFound {
		t.Errorf("missing leaf = %v", err)
	}
	if err := tr.Remove("dir"); err == nil || !strings.Contains(err.Error(), "non-empty") {
		t.Errorf("non-empty dir = %v", err)
	}
	if err := tr.Remove("/"); err == nil {
		t.Error("root removal should fail")
	}
	// Removed inode must vanish from the inode table.
	n, _ := tr.Resolve("dir/f.txt")
	id := n.Inode
	if err := tr.Remove("dir/f.txt"); err != nil {
		t.Fatal(err)
	}
	if _, err := tr.Get(id); err == nil {
		t.Error("inode survived Remove in the node table")
	}
}

func TestRemovedPathResolvesToNotFound(t *testing.T) {
	tr := treeWith(t, "x/y.txt")
	if err := tr.Remove("/x/y.txt"); err != nil {
		t.Fatal(err)
	}
	if _, err := tr.Resolve("x/y.txt"); err != ErrNotFound {
		t.Errorf("resolve after remove = %v", err)
	}
	if _, err := tr.Lookup(tr.Root().Inode, "x"); err == nil {
		t.Error("pruned dir still lookup-able")
	}
}

func TestMoveKeepsTheInode(t *testing.T) {
	tree, err := Build([]meta.FileRow{
		{Space: "s", FileUUID: "u1", Path: "d/a", Size: 1},
		{Space: "s", FileUUID: "u2", Path: "b", Size: 2},
	})
	if err != nil {
		t.Fatal(err)
	}
	a, _ := tree.Resolve("/d/a")
	b, _ := tree.Resolve("/b")
	for _, to := range []string{"b", "x/y/z"} { // over another file, and into new folders
		from, _ := tree.Get(a.Inode)
		if err := tree.Move(from.AbsPath(), meta.FileRow{Space: "s", FileUUID: "u1", Path: to, Size: 3}); err != nil {
			t.Fatal(err)
		}
		n, err := tree.Get(a.Inode)
		if err != nil || n.AbsPath() != "/"+to || n.File.UUID != "u1" || n.File.Size != 3 {
			t.Errorf("%s: %+v, %v", to, n, err)
		}
		if there, err := tree.Resolve(to); err != nil || there != n {
			t.Errorf("%s: another node, %v", to, err)
		}
	}
	for _, gone := range []string{"/d", "/b"} {
		if _, err := tree.Resolve(gone); err == nil {
			t.Errorf("%s is still there", gone)
		}
	}
	if _, err := tree.Get(b.Inode); err == nil {
		t.Error("the replaced file is still there")
	}
}
