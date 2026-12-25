package importer

import (
	"crypto/sha256"
	"fmt"
	"slices"
	"strings"

	"github.com/tejaswankalluri/open-spacefs/internal/metalog"
	"github.com/tejaswankalluri/open-spacefs/internal/pack"
)

const (
	fileMode   = 0o644 // what the old client shows for every file and folder
	folderMode = 0o755
)

type action uint8

const (
	actRemove action = iota
	actMkdir
	actCreate
	actWrite
	actAttr
)

// change is one step from the new drive as it is to the tree it should have.
type change struct {
	act    action
	dir    int32    // actMkdir: the folder; actCreate, actWrite: where the file is
	file   *oldFile // actCreate, actWrite
	ino    uint64   // of what exists
	ver    uint64   // its content
	mode   uint32   // actAttr
	mtime  int64    // actAttr
	reason string
}

// comparison is the difference between the new drive and a tree.
type comparison struct {
	changes  []change // in the order in which they can be made
	dirs     []uint64 // inode of each folder of the tree, 0 if it is not there
	problems []Problem
	// leftovers are the files among the problems, by the index there.
	leftovers map[int]uint64
}

// compare finds what has to change in s to make it equal to t. Nothing has to
// change if and only if s is complete and right. With keep, things that are only
// in s are reported as problems and stay.
//
// This one function decides what an import writes, whether it is finished, and
// what Verify says.
func (s *state) compare(t *tree, keep bool) (*comparison, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.broken != nil {
		return nil, s.broken
	}
	c := &comparison{dirs: make([]uint64, len(t.folders)), leftovers: map[int]uint64{}}
	for _, n := range s.nodes {
		n.seen = false
	}
	root := s.nodes[metalog.RootIno]
	root.seen = true
	if g := s.nodes[s.guard]; g != nil {
		g.seen = true
	}

	// find returns the inode at a place of the tree, or nil if there is none of
	// this type.
	blocked := map[int32]bool{} // folders that cannot be made
	find := func(dir int32, name, path string, typ metalog.FileType, f *oldFile) (uint64, *node, bool) {
		inTheWay := func(detail string) {
			p := Problem{Kind: InTheWay, Path: path, Detail: detail}
			if f != nil {
				p.Key, p.etag = f.key, f.etag
			}
			c.problems = append(c.problems, p)
		}
		parent := uint64(metalog.RootIno)
		if dir >= 0 {
			if blocked[dir] {
				inTheWay("its folder could not be made")
				return 0, nil, false
			}
			if parent = c.dirs[dir]; parent == 0 {
				return 0, nil, true
			}
		}
		ino := s.nodes[parent].kids[name]
		n := s.nodes[ino]
		if n == nil {
			return 0, nil, true
		}
		if n.typ != typ {
			if keep {
				inTheWay("")
				return 0, nil, false
			}
			return 0, nil, true
		}
		n.seen = true
		return ino, n, true
	}
	var made []change // after all removals, which free names
	attr := func(ino uint64, n *node, mode uint32, mtime int64) {
		if n.mode != mode || n.mtime != mtime {
			made = append(made, change{
				act: actAttr, ino: ino, ver: n.ver, mode: mode, mtime: mtime,
				reason: fmt.Sprintf("mode %o and time %d, not %o and %d", n.mode, n.mtime, mode, mtime),
			})
		}
	}

	if t.mtime != noTime {
		attr(metalog.RootIno, root, folderMode, t.mtime)
	}
	for i, d := range t.folders {
		ino, n, ok := find(d.parent, d.name, d.path, metalog.TypeDir, nil)
		switch {
		case !ok:
			blocked[int32(i)] = true
		case n == nil:
			made = append(made, change{act: actMkdir, dir: int32(i), reason: "missing"})
		default:
			c.dirs[i] = ino
			attr(ino, n, folderMode, d.mtime)
		}
	}
	for i, f := range t.files {
		ino, n, ok := find(t.in[i], baseName(f.path), f.path, metalog.TypeFile, f)
		switch {
		case !ok:
		case n == nil:
			made = append(made, change{act: actCreate, dir: t.in[i], file: f, reason: "missing"})
		default:
			same, err := n.holds(f)
			if err != nil {
				return nil, err
			}
			if !same {
				made = append(made, change{act: actWrite, dir: t.in[i], file: f, ino: ino, ver: n.ver, reason: "other content"})
				if n.mode != fileMode {
					attr(ino, n, fileMode, f.mtime)
				}
			} else {
				attr(ino, n, fileMode, f.mtime)
			}
		}
	}

	// The rest is in the new drive only.
	var drop func(ino uint64, n *node)
	drop = func(ino uint64, n *node) {
		empty := len(n.kids) == 0
		for _, kid := range n.kids {
			drop(kid, s.nodes[kid])
		}
		n.seen = true
		if !keep {
			c.changes = append(c.changes, change{act: actRemove, ino: ino, ver: n.ver, reason: "only in the new drive"})
		} else if empty {
			if n.typ == metalog.TypeFile {
				c.leftovers[len(c.problems)] = ino
			}
			c.problems = append(c.problems, Problem{Kind: Leftover, Path: s.path(ino), etag: fmt.Sprint(n.ver)})
		}
	}
	var extra []uint64
	for ino, n := range s.nodes {
		if !n.seen && s.nodes[n.parent].seen {
			extra = append(extra, ino)
		}
	}
	slices.Sort(extra)
	for _, ino := range extra {
		drop(ino, s.nodes[ino])
	}
	c.changes = append(c.changes, made...)
	return c, nil
}

// path returns the path of an inode. The lock is held.
func (s *state) path(ino uint64) string {
	var names []string
	for ino != metalog.RootIno {
		n := s.nodes[ino]
		if n == nil {
			break
		}
		names = append(names, n.name)
		ino = n.parent
	}
	slices.Reverse(names)
	return strings.Join(names, "/")
}

// describe says what a change is about, for a person.
func (s *state) describe(t *tree, c change) string {
	s.mu.RLock()
	defer s.mu.RUnlock()
	path := s.path(c.ino)
	switch {
	case c.file != nil:
		path = c.file.path
	case c.act == actMkdir:
		path = t.folders[c.dir].path
	}
	return fmt.Sprintf("%q: %s", path, c.reason)
}

// holds reports whether n has the bytes of f.
func (n *node) holds(f *oldFile) (bool, error) {
	if n.size != f.size {
		return false, nil
	}
	if n.paged == nil {
		return n.sum == f.sum(), nil
	}
	if n.sum != ([sha256.Size]byte{}) { // Verify has read the pages
		return n.sum == f.sum(), nil
	}
	// The encoding of a page is unique, so its hash is enough.
	if len(n.paged.Pages) != pageCount(f) {
		return false, nil
	}
	for i, p := range n.paged.Pages {
		data, size, err := encodePage(f, i)
		if err != nil {
			return false, err
		}
		if p.Len != size || p.Ref.Hash != pack.Sum(data) {
			return false, nil
		}
	}
	return true, nil
}

// pageChunks is how many chunks go into one page. Only tests change it.
var pageChunks = metalog.MaxChunks

// pageCount is how many pages the block list of f needs, 0 if it fits into the
// file record.
func pageCount(f *oldFile) int {
	if len(f.blocks) <= pageChunks {
		return 0
	}
	return (len(f.blocks) + pageChunks - 1) / pageChunks
}

// encodePage returns page i of the block list of f and how many bytes of the
// file it covers.
func encodePage(f *oldFile, i int) (data []byte, size int64, err error) {
	pages, err := metalog.SplitPages(f.chunks(i*pageChunks, min((i+1)*pageChunks, len(f.blocks))))
	if err != nil {
		return nil, 0, fmt.Errorf("importer: %s: %w", f.key, err)
	}
	return pages[0].Data, pages[0].Len, nil
}
