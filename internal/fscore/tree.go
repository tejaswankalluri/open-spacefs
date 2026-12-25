// Package fscore holds the platform-agnostic filesystem core: an inode tree
// built from the metadata layer, attribute policy, and manifest-backed file
// readers. It knows nothing about FUSE; internal/vfs adapts it to jacobsa/fuse.
package fscore

import (
	"fmt"
	"os"
	"path"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/jacobsa/fuse/fuseops"

	"github.com/tejaswankalluri/open-spacefs/internal/meta"
)

// ErrNotFound mirrors ENOENT for lookups.
var ErrNotFound = fmt.Errorf("fscore: not found")

// FileEntry is the fscore view of one file in a space.
type FileEntry struct {
	UUID    string
	Space   string
	Size    int64
	Mtime   time.Time
	Version int64
}

// Node is a file or (implicit) directory in the tree.
type Node struct {
	Inode    fuseops.InodeID
	Name     string
	Parent   *Node
	IsDir    bool
	File     *FileEntry       // non-nil iff !IsDir
	Children map[string]*Node // non-nil iff IsDir
	Mtime    time.Time        // dirs: max child mtime, updated on build
}

// AbsPath returns the cleaned absolute path ("/a/b.txt") for this node.
func (n *Node) AbsPath() string {
	if n == nil || n.Parent == nil {
		return "/"
	}
	var segs []string
	for cur := n; cur != nil && cur.Parent != nil; cur = cur.Parent {
		segs = append(segs, cur.Name)
	}
	// segs are leaf→root; reverse.
	for i, j := 0, len(segs)-1; i < j; i, j = i+1, j-1 {
		segs[i], segs[j] = segs[j], segs[i]
	}
	return "/" + strings.Join(segs, "/")
}

// Tree is a read-oriented inode tree. Safe for concurrent use.
type Tree struct {
	mu     sync.RWMutex
	nodes  map[fuseops.InodeID]*Node
	nextID fuseops.InodeID
}

// NewTree returns a tree containing only the root directory.
func NewTree() *Tree {
	root := &Node{
		Inode:    fuseops.RootInodeID,
		Name:     "",
		IsDir:    true,
		Children: map[string]*Node{},
	}
	return &Tree{
		nodes:  map[fuseops.InodeID]*Node{root.Inode: root},
		nextID: fuseops.RootInodeID + 1,
	}
}

// Root returns the root node.
func (t *Tree) Root() *Node {
	return t.nodes[fuseops.RootInodeID]
}

// AddFile inserts row into the tree, creating implicit directories along the
// path. Re-adding the same path updates the existing leaf in place (stable inode).
func (t *Tree) AddFile(row meta.FileRow) error {
	segs := strings.Split(row.Path, "/")
	if len(segs) == 0 || segs[0] == "" {
		return fmt.Errorf("fscore: invalid path %q", row.Path)
	}

	t.mu.Lock()
	defer t.mu.Unlock()

	cur := t.Root()
	for i, seg := range segs {
		last := i == len(segs)-1
		child, ok := cur.Children[seg]
		switch {
		case !ok:
			if last {
				child = &Node{
					Inode:  t.nextID,
					Name:   seg,
					Parent: cur,
					File: &FileEntry{
						UUID:    row.FileUUID,
						Space:   row.Space,
						Size:    row.Size,
						Mtime:   time.Unix(row.Mtime, 0),
						Version: row.MVersion,
					},
				}
				t.nextID++
			} else {
				child = &Node{
					Inode:    t.nextID,
					Name:     seg,
					Parent:   cur,
					IsDir:    true,
					Children: map[string]*Node{},
				}
				t.nextID++
			}
			cur.Children[seg] = child
			t.nodes[child.Inode] = child
		case last && child.IsDir:
			return fmt.Errorf("fscore: %q is a directory and a file", row.Path)
		case last:
			// Replace the node wholesale rather than mutating child.File:
			// readers resolve nodes and dereference fields outside the tree
			// lock, so in-place edits race their reads. The inode is kept so
			// open handles stay stable; stale references simply keep serving
			// the previous committed snapshot.
			replacement := &Node{
				Inode:  child.Inode,
				Name:   child.Name,
				Parent: cur,
				File: &FileEntry{
					UUID:    row.FileUUID,
					Space:   row.Space,
					Size:    row.Size,
					Mtime:   time.Unix(row.Mtime, 0),
					Version: row.MVersion,
				},
			}
			cur.Children[seg] = replacement
			t.nodes[replacement.Inode] = replacement
			child = replacement
		case !child.IsDir:
			return fmt.Errorf("fscore: %q is a file but %q needs a directory",
				strings.Join(segs[:i+1], "/"), row.Path)
		}
		cur = child
	}
	t.bumpMtimes(cur.Parent)
	return nil
}

// bumpMtimes propagates child mtimes upward so directories reflect changes.
func (t *Tree) bumpMtimes(start *Node) {
	for n := start; n != nil && n.IsDir; n = n.Parent {
		var latest time.Time
		for _, c := range n.Children {
			m := c.Mtime
			if !c.IsDir && c.File != nil {
				m = c.File.Mtime
			}
			if m.After(latest) {
				latest = m
			}
		}
		n.Mtime = latest
	}
}

// Build constructs a tree from all rows of one space.
func Build(rows []meta.FileRow) (*Tree, error) {
	t := NewTree()
	for _, r := range rows {
		if err := t.AddFile(r); err != nil {
			return nil, err
		}
	}
	return t, nil
}

// AddDir creates an in-memory directory node, creating parents as needed.
// Directories are otherwise implicit (built from file paths); a directory
// created this way is not persisted and vanishes on remount unless files land
// inside it. Re-adding an existing dir is a no-op; a file at that path errors.
func (t *Tree) AddDir(path string) error {
	segs := splitPath(path)
	if len(segs) == 0 {
		return fmt.Errorf("fscore: invalid dir path %q", path)
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	cur := t.Root()
	for _, seg := range segs {
		child, ok := cur.Children[seg]
		switch {
		case !ok:
			child = &Node{
				Inode:    t.nextID,
				Name:     seg,
				Parent:   cur,
				IsDir:    true,
				Children: map[string]*Node{},
			}
			t.nextID++
			cur.Children[seg] = child
			t.nodes[child.Inode] = child
		case !child.IsDir:
			return fmt.Errorf("fscore: %q is a file", path)
		}
		cur = child
	}
	return nil
}

// Move gives the file at old the path and the state of row. It keeps its inode number,
// since programs may have it open.
func (t *Tree) Move(old string, row meta.FileRow) error {
	n, err := t.Resolve(old)
	if err != nil {
		return err
	}
	if err := t.AddFile(row); err != nil {
		return err
	}
	t.mu.Lock()
	parent := t.Root()
	segs := splitPath(row.Path)
	for _, seg := range segs[:len(segs)-1] {
		parent = parent.Children[seg]
	}
	moved := *parent.Children[segs[len(segs)-1]]
	delete(t.nodes, moved.Inode)
	moved.Inode = n.Inode
	parent.Children[moved.Name], t.nodes[n.Inode] = &moved, &moved
	t.mu.Unlock()
	return t.Remove(old)
}

// Remove deletes the leaf at path — a file or an EMPTY directory — pruning
// directories that become empty up to the root. ErrNotFound when absent.
func (t *Tree) Remove(path string) error {
	segs := splitPath(path)
	if len(segs) == 0 {
		return fmt.Errorf("fscore: cannot remove root")
	}
	t.mu.Lock()
	defer t.mu.Unlock()

	parent := t.Root()
	for _, seg := range segs[:len(segs)-1] {
		child, ok := parent.Children[seg]
		if !ok || !child.IsDir {
			return ErrNotFound
		}
		parent = child
	}
	name := segs[len(segs)-1]
	victim, ok := parent.Children[name]
	if !ok {
		return ErrNotFound
	}
	if victim.IsDir && len(victim.Children) > 0 {
		return fmt.Errorf("fscore: %q is a non-empty directory", path)
	}
	delete(parent.Children, name)
	t.dropNode(victim)
	// Prune directories that just became empty, up to (not including) root.
	survivor := parent
	for p := parent; p != t.Root() && len(p.Children) == 0; p = p.Parent {
		delete(p.Parent.Children, p.Name)
		t.dropNode(p)
		survivor = p.Parent
	}
	t.bumpMtimes(survivor)
	return nil
}

// dropNode unlinks a subtree from the inode table.
func (t *Tree) dropNode(n *Node) {
	if t.nodes[n.Inode] == n { // not if Move has given it to another
		delete(t.nodes, n.Inode)
	}
	for _, c := range n.Children {
		t.dropNode(c)
	}
}

// splitPath normalizes and splits a slash path into segments.
func splitPath(p string) []string {
	p = strings.TrimPrefix(path.Clean("/"+p), "/")
	if p == "" || p == "." {
		return nil
	}
	return strings.Split(p, "/")
}

// Lookup resolves name within parent.
func (t *Tree) Lookup(parent fuseops.InodeID, name string) (*Node, error) {
	t.mu.RLock()
	defer t.mu.RUnlock()
	p, ok := t.nodes[parent]
	if !ok || !p.IsDir {
		return nil, ErrNotFound
	}
	c, ok := p.Children[name]
	if !ok {
		return nil, ErrNotFound
	}
	return c, nil
}

// Get fetches a node by inode.
func (t *Tree) Get(id fuseops.InodeID) (*Node, error) {
	t.mu.RLock()
	defer t.mu.RUnlock()
	n, ok := t.nodes[id]
	if !ok {
		return nil, ErrNotFound
	}
	return n, nil
}

// ReadDir returns children of dir sorted by name ("." / ".." are added by vfs).
func (t *Tree) ReadDir(dir fuseops.InodeID) ([]*Node, error) {
	t.mu.RLock()
	defer t.mu.RUnlock()
	n, ok := t.nodes[dir]
	if !ok || !n.IsDir {
		return nil, ErrNotFound
	}
	out := make([]*Node, 0, len(n.Children))
	for _, c := range n.Children {
		out = append(out, c)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
	return out, nil
}

// Attributes computes POSIX-ish attributes for a node.
func (t *Tree) Attributes(n *Node) fuseops.InodeAttributes {
	uid, gid := os.Getuid(), os.Getgid()
	if n.IsDir {
		return fuseops.InodeAttributes{
			Nlink:  2,
			Mode:   os.ModeDir | 0o755,
			Size:   4096,
			Mtime:  n.Mtime,
			Atime:  n.Mtime,
			Ctime:  n.Mtime,
			Crtime: n.Mtime,
			Uid:    uint32(uid),
			Gid:    uint32(gid),
		}
	}
	size := int64(0)
	var mtime time.Time
	if n.File != nil {
		size = n.File.Size
		mtime = n.File.Mtime
	}
	return fuseops.InodeAttributes{
		Nlink:  1,
		Mode:   0o644,
		Size:   uint64(size),
		Mtime:  mtime,
		Atime:  mtime,
		Ctime:  mtime,
		Crtime: mtime,
		Uid:    uint32(uid),
		Gid:    uint32(gid),
	}
}

// Resolve walks an absolute slash path from the root.
func (t *Tree) Resolve(p string) (*Node, error) {
	p = strings.TrimPrefix(path.Clean("/"+p), "/")
	if p == "" {
		return t.Root(), nil
	}
	t.mu.RLock()
	defer t.mu.RUnlock()
	cur := t.Root()
	for _, seg := range strings.Split(p, "/") {
		child, ok := cur.Children[seg]
		if !ok {
			return nil, ErrNotFound
		}
		cur = child
	}
	return cur, nil
}
