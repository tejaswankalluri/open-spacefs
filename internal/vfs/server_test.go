package vfs

import (
	"fmt"
	"testing"

	"github.com/jacobsa/fuse/fuseops"
	"github.com/jacobsa/fuse/fuseutil"

	"github.com/tejaswankalluri/open-spacefs/internal/fscore"
	"github.com/tejaswankalluri/open-spacefs/internal/meta"
)

func buildTestTree(t *testing.T) *fscore.Tree {
	t.Helper()
	tree, err := fscore.Build([]meta.FileRow{
		{FileUUID: "u1", Space: "s", Path: "top.txt", Size: 1, Mtime: 100, MVersion: 1},
		{FileUUID: "u2", Space: "s", Path: "d/nested.mov", Size: 2, Mtime: 200, MVersion: 1},
	})
	if err != nil {
		t.Fatal(err)
	}
	return tree
}

func TestBuildDirentsShape(t *testing.T) {
	tree := buildTestTree(t)
	root := tree.Root()
	kids, _ := tree.ReadDir(fuseops.RootInodeID)

	got := buildDirents(root, kids)
	if len(got) != 4 {
		t.Fatalf("dirents = %d, want 4 (. .. d top.txt)", len(got))
	}
	if got[0].Name != "." || got[0].Offset != 1 || got[0].Inode != root.Inode {
		t.Errorf("[0] = %+v", got[0])
	}
	if got[1].Name != ".." || got[1].Offset != 2 || got[1].Inode != root.Inode {
		t.Errorf("[1] = %+v (root's parent is itself)", got[1])
	}
	if got[2].Name != "d" || got[2].Type != fuseutil.DT_Directory || got[2].Offset != 3 {
		t.Errorf("[2] = %+v", got[2])
	}
	if got[3].Name != "top.txt" || got[3].Type != fuseutil.DT_File || got[3].Offset != 4 {
		t.Errorf("[3] = %+v", got[3])
	}
}

func TestBuildDirentsParentOfNested(t *testing.T) {
	tree := buildTestTree(t)
	dn, _ := tree.Lookup(fuseops.RootInodeID, "d")
	kids, _ := tree.ReadDir(dn.Inode)

	got := buildDirents(dn, kids)
	if got[1].Name != ".." || got[1].Inode != rootInode() {
		t.Errorf(".. should point at root: %+v", got[1])
	}
	if got[2].Name != "nested.mov" || got[2].Type != fuseutil.DT_File {
		t.Errorf("[2] = %+v", got[2])
	}
}

// offsets must be strictly increasing so kernel cursor resumes correctly.
func TestDirentOffsetsMonotonic(t *testing.T) {
	tree, err := fscore.Build(nil)
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 50; i++ {
		tree.AddFile(meta.FileRow{
			FileUUID: string(rune('a' + i%26)), Space: "s",
			Path: fmtSprintf("f%02d", i), Size: 1, Mtime: 1, MVersion: 1,
		})
	}
	kids, _ := tree.ReadDir(fuseops.RootInodeID)
	got := buildDirents(tree.Root(), kids)
	var prev fuseops.DirOffset
	for _, de := range got {
		if de.Offset <= prev {
			t.Fatalf("offsets not increasing: %v after %v", de.Offset, prev)
		}
		_ = de.Offset
		prev = de.Offset
	}
	if fuseops.DirOffset(len(got)) != prev {
		t.Errorf("last offset = %d, entries = %d (cursor semantics)", prev, len(got))
	}
}

func rootInode() fuseops.InodeID { return fuseops.RootInodeID }

func fmtSprintf(f string, i int) string { return fmt.Sprintf(f, i) }
