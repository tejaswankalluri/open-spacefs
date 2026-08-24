package vfs

import (
	"context"
	"fmt"
	"io"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/jacobsa/fuse"
	"github.com/jacobsa/fuse/fuseops"
	"github.com/jacobsa/fuse/fuseutil"

	"github.com/tejaswankalluri/open-spacefs/internal/fscore"
	"github.com/tejaswankalluri/open-spacefs/internal/store"
)

type dirHandle struct {
	inode   fuseops.InodeID
	dirents []fuseutil.Dirent
}

type fileHandle struct {
	node   *fscore.Node
	reader *fscore.FileReader // lazily opened on first read
}

type server struct {
	fuseutil.NotImplementedFileSystem

	space    string
	tree     *fscore.Tree
	backend  store.Backend
	attrTTL  time.Duration
	readOnly bool

	mu         sync.Mutex
	nextHandle atomic.Uint64
	dirs       map[fuseops.HandleID]*dirHandle
	files      map[fuseops.HandleID]*fileHandle
}

func (s *server) node(id fuseops.InodeID) (*fscore.Node, error) {
	n, err := s.tree.Get(id)
	if err != nil {
		return nil, notFound(fmt.Sprintf("inode %d", id))
	}
	return n, nil
}

func (s *server) fillEntry(e *fuseops.ChildInodeEntry, n *fscore.Node) {
	e.Child = n.Inode
	e.Generation = 1
	e.Attributes = s.tree.Attributes(n)
	e.AttributesExpiration = expiration(s.attrTTL)
}

// LookUpInode resolves one path component.
func (s *server) LookUpInode(_ context.Context, op *fuseops.LookUpInodeOp) error {
	n, err := s.tree.Lookup(op.Parent, op.Name)
	if err != nil {
		return notFound(fmt.Sprintf("%d/%s", op.Parent, op.Name))
	}
	s.fillEntry(&op.Entry, n)
	return nil
}

// GetInodeAttributes serves stat() for any known inode.
func (s *server) GetInodeAttributes(_ context.Context, op *fuseops.GetInodeAttributesOp) error {
	n, err := s.node(op.Inode)
	if err != nil {
		return err
	}
	op.Attributes = s.tree.Attributes(n)
	op.AttributesExpiration = expiration(s.attrTTL)
	return nil
}

// SetInodeAttributes is rejected on read-only mounts.
func (s *server) SetInodeAttributes(_ context.Context, _ *fuseops.SetInodeAttributesOp) error {
	if s.readOnly {
		return syscall.EPERM
	}
	return fuse.ENOSYS
}

func (s *server) ForgetInode(_ context.Context, _ *fuseops.ForgetInodeOp) error {
	return nil // static inodes; reference counting is a no-op in M1
}

// --- directories ---

// buildDirents snapshots a directory listing including "." and "..".
// Entry i carries Offset i+1: the cursor the kernel resumes from.
func buildDirents(dir *fscore.Node, kids []*fscore.Node) []fuseutil.Dirent {
	parent := dir.Inode
	if dir.Parent != nil {
		parent = dir.Parent.Inode
	}
	out := make([]fuseutil.Dirent, 0, len(kids)+2)
	out = append(out,
		fuseutil.Dirent{Offset: 1, Inode: dir.Inode, Name: ".", Type: fuseutil.DT_Directory},
		fuseutil.Dirent{Offset: 2, Inode: parent, Name: "..", Type: fuseutil.DT_Directory},
	)
	for _, k := range kids {
		typ := fuseutil.DT_File
		if k.IsDir {
			typ = fuseutil.DT_Directory
		}
		out = append(out, fuseutil.Dirent{
			Offset: fuseops.DirOffset(len(out)) + 1,
			Inode:  k.Inode,
			Name:   k.Name,
			Type:   typ,
		})
	}
	return out
}

func (s *server) OpenDir(_ context.Context, op *fuseops.OpenDirOp) error {
	dir, err := s.node(op.Inode)
	if err != nil {
		return err
	}
	if !dir.IsDir {
		return syscall.ENOTDIR
	}
	kids, err := s.tree.ReadDir(op.Inode)
	if err != nil {
		return err
	}
	h := &dirHandle{inode: op.Inode, dirents: buildDirents(dir, kids)}
	id := fuseops.HandleID(s.nextHandle.Add(1))
	s.mu.Lock()
	s.dirs[id] = h
	s.mu.Unlock()
	op.Handle = id
	return nil
}

func (s *server) ReadDir(_ context.Context, op *fuseops.ReadDirOp) error {
	s.mu.Lock()
	h, ok := s.dirs[op.Handle]
	s.mu.Unlock()
	if !ok {
		return fmt.Errorf("vfs: bad dir handle %d", op.Handle)
	}
	var n int
	for i := int(op.Offset); i < len(h.dirents); i++ {
		wrote := fuseutil.WriteDirent(op.Dst[n:], h.dirents[i])
		if wrote == 0 { // page full; kernel resumes at this cursor
			break
		}
		n += wrote
	}
	op.BytesRead = n
	return nil
}

func (s *server) ReleaseDirHandle(_ context.Context, op *fuseops.ReleaseDirHandleOp) error {
	s.mu.Lock()
	delete(s.dirs, op.Handle)
	s.mu.Unlock()
	return nil
}

// --- files ---

func (s *server) OpenFile(_ context.Context, op *fuseops.OpenFileOp) error {
	n, err := s.node(op.Inode)
	if err != nil {
		return err
	}
	if n.IsDir || n.File == nil {
		return syscall.EISDIR
	}
	h := &fileHandle{node: n}
	id := fuseops.HandleID(s.nextHandle.Add(1))
	s.mu.Lock()
	s.files[id] = h
	s.mu.Unlock()
	op.Handle = id
	op.UseDirectIO = false
	return nil
}

func (s *server) ReadFile(_ context.Context, op *fuseops.ReadFileOp) error {
	s.mu.Lock()
	h, ok := s.files[op.Handle]
	s.mu.Unlock()
	if !ok {
		return fmt.Errorf("vfs: bad file handle %d", op.Handle)
	}
	if h.reader == nil {
		r, err := fscore.OpenReader(context.Background(), s.backend, h.node.File)
		if err != nil {
			return fmt.Errorf("vfs: open reader %s: %w", h.node.File.UUID, err)
		}
		h.reader = r
	}
	if len(op.Dst) == 0 {
		op.BytesRead = 0
		return nil
	}
	n, err := h.reader.ReadAt(op.Dst, op.Offset)
	op.BytesRead = n
	if err != nil && err != io.EOF {
		return fmt.Errorf("vfs: read %s@%d: %w", h.node.File.UUID, op.Offset, err)
	}
	return nil
}

func (s *server) ReleaseFileHandle(_ context.Context, op *fuseops.ReleaseFileHandleOp) error {
	s.mu.Lock()
	delete(s.files, op.Handle)
	s.mu.Unlock()
	return nil
}

// StatFS reports a nominal read-only cloud view.
func (s *server) StatFS(_ context.Context, op *fuseops.StatFSOp) error {
	const bs = uint32(4096)
	op.BlockSize = bs
	op.Blocks = (uint64(1) << 30) / uint64(bs) // nominal 1 GiB view
	op.BlocksFree = 0                          // read-only: nothing writable
	op.BlocksAvailable = 0
	op.IoSize = 128 << 10
	return nil
}
