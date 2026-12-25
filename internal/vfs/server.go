package vfs

import (
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/jacobsa/fuse"
	"github.com/jacobsa/fuse/fuseops"
	"github.com/jacobsa/fuse/fuseutil"

	"github.com/tejaswankalluri/open-spacefs/internal/cache"
	"github.com/tejaswankalluri/open-spacefs/internal/fscore"
	"github.com/tejaswankalluri/open-spacefs/internal/store"
	"github.com/tejaswankalluri/open-spacefs/internal/vfs/writes"
)

type dirHandle struct {
	inode   fuseops.InodeID
	dirents []fuseutil.Dirent
}

type fileHandle struct {
	node   *fscore.Node       // as it was at open
	reader *fscore.FileReader // lazy RO reader (no write stack / clean file)
	cr     *cache.CachedReader
	ent    *writes.Entry // non-nil when opened for write or overlay
	write  bool          // written to, and not closed since. Guarded by server.mu
}

type server struct {
	fuseutil.NotImplementedFileSystem

	space    string
	tree     *fscore.Tree
	backend  store.Backend
	attrTTL  time.Duration
	readOnly bool

	writes     *writes.Registry
	writeHost  *fuseHost
	blockCache *cache.Cache
	maxAhead   int

	mu         sync.Mutex
	nextHandle atomic.Uint64
	dirs       map[fuseops.HandleID]*dirHandle
	files      map[fuseops.HandleID]*fileHandle

	lastWrite atomic.Int64 // unix nano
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
	e.Attributes = s.attrs(n)
	e.AttributesExpiration = expiration(s.attrTTL)
}

func (s *server) attrs(n *fscore.Node) fuseops.InodeAttributes {
	a := s.tree.Attributes(n)
	if s.writes != nil && !n.IsDir {
		if ent := s.writes.EntryFor(n.AbsPath()); ent != nil {
			a.Size = uint64(ent.Size())
			if t := ent.Session().Mtime(); !t.IsZero() {
				a.Mtime, a.Ctime = t, t
			}
		}
	}
	return a
}

func (s *server) LookUpInode(_ context.Context, op *fuseops.LookUpInodeOp) error {
	n, err := s.tree.Lookup(op.Parent, op.Name)
	if err != nil {
		return notFound(fmt.Sprintf("%d/%s", op.Parent, op.Name))
	}
	s.fillEntry(&op.Entry, n)
	return nil
}

func (s *server) GetInodeAttributes(_ context.Context, op *fuseops.GetInodeAttributesOp) error {
	n, err := s.node(op.Inode)
	if err != nil {
		return err
	}
	op.Attributes = s.attrs(n)
	op.AttributesExpiration = expiration(s.attrTTL)
	return nil
}

func (s *server) SetInodeAttributes(ctx context.Context, op *fuseops.SetInodeAttributesOp) error {
	if s.readOnly || s.writes == nil {
		return syscall.EPERM
	}
	n, err := s.node(op.Inode)
	if err != nil {
		return err
	}
	if op.Uid != nil || op.Gid != nil {
		return syscall.EPERM
	}
	p := n.AbsPath()
	if op.Size != nil {
		if n.IsDir {
			return syscall.EISDIR
		}
		var ent *writes.Entry
		if op.Handle != nil && *op.Size != 0 {
			// The program has the file open, so close tells it whether this worked.
			ent, err = s.writes.OpenWrite(p, os.O_RDWR)
			if err == nil && ent != nil {
				err = s.writes.Truncate(ent, int64(*op.Size))
			}
		} else {
			var cancel context.CancelFunc
			ctx, cancel = patient(ctx)
			ent, err = s.writes.TruncateNow(ctx, p, int64(*op.Size))
			cancel()
		}
		if err != nil || ent == nil {
			return fuseErr(err)
		}
		if op.Handle != nil {
			s.mu.Lock()
			if h := s.files[*op.Handle]; h != nil {
				h.ent = ent
			}
			s.mu.Unlock()
		}
	}
	if op.Mtime != nil && !n.IsDir && n.File != nil {
		_ = s.writes.SetMtime(p, *op.Mtime)
	}
	// Mode changes are acknowledged without persistence (ADR-017).
	op.Attributes = s.attrs(n)
	op.AttributesExpiration = expiration(s.attrTTL)
	return nil
}

func (s *server) ForgetInode(_ context.Context, _ *fuseops.ForgetInodeOp) error {
	return nil
}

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
		if wrote == 0 {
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

func (s *server) OpenFile(_ context.Context, op *fuseops.OpenFileOp) error {
	n, err := s.node(op.Inode)
	if err != nil {
		return err
	}
	if n.IsDir {
		return syscall.EISDIR
	}
	p := n.AbsPath()
	h := &fileHandle{node: n}

	// Kernel may open O_RDWR even for reads; treat write-intent when stack present
	// and file already has a live session, or when OpenWrite is needed for append.
	if s.writes != nil {
		if ent := s.writes.EntryFor(p); ent != nil {
			h.ent = ent
		}
	}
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
	if len(op.Dst) == 0 {
		op.BytesRead = 0
		return nil
	}
	if h.ent != nil && s.writes != nil {
		n, err := s.writes.ReadAt(h.ent, op.Dst, op.Offset)
		op.BytesRead = n
		if err != nil && err != io.EOF {
			return fmt.Errorf("vfs: overlay read %s@%d: %w", h.ent.Path(), op.Offset, err)
		}
		return nil
	}
	p, there := s.pathOf(h)
	if there && s.writes != nil {
		if ent := s.writes.EntryFor(p); ent != nil {
			s.setEntry(h, ent)
			n, err := s.writes.ReadAt(h.ent, op.Dst, op.Offset)
			op.BytesRead = n
			if err != nil && err != io.EOF {
				return err
			}
			return nil
		}
	}
	if h.cr == nil && there && s.writeHost != nil {
		h.cr = s.writeHost.CommittedReader(p)
	}
	if h.cr != nil {
		n, err := h.cr.ReadAt(op.Dst, op.Offset)
		op.BytesRead = n
		if err != nil && err != io.EOF {
			return err
		}
		return nil
	}
	if h.reader == nil {
		if h.node.File == nil {
			return syscall.EIO
		}
		r, err := fscore.OpenReader(context.Background(), s.backend, h.node.File)
		if err != nil {
			return fmt.Errorf("vfs: open reader %s: %w", h.node.File.UUID, err)
		}
		h.reader = r
	}
	n, err := h.reader.ReadAt(op.Dst, op.Offset)
	op.BytesRead = n
	if err != nil && err != io.EOF {
		return fmt.Errorf("vfs: read %s@%d: %w", h.node.File.UUID, op.Offset, err)
	}
	return nil
}

func (s *server) WriteFile(_ context.Context, op *fuseops.WriteFileOp) error {
	if s.readOnly || s.writes == nil {
		return syscall.EPERM
	}
	defer func() { s.lastWrite.Store(time.Now().UnixNano()) }()
	s.mu.Lock()
	h, ok := s.files[op.Handle]
	if ok {
		h.write = true
	}
	s.mu.Unlock()
	if !ok {
		return fmt.Errorf("vfs: bad file handle %d", op.Handle)
	}
	if h.ent == nil {
		p, there := s.pathOf(h)
		if !there {
			return fuse.ENOENT
		}
		ent, err := s.writes.OpenWrite(p, os.O_RDWR)
		if err != nil {
			return fuseErr(err)
		}
		if ent == nil {
			return nil // meta noise sink
		}
		s.setEntry(h, ent)
	}
	_, err := s.writes.WriteAt(h.ent, op.Data, op.Offset)
	return fuseErr(err)
}

// pathOf returns where the file of a handle is now. It may have been renamed since open, or
// removed, and then another file may have its name.
func (s *server) pathOf(h *fileHandle) (string, bool) {
	n, err := s.tree.Get(h.node.Inode)
	if err != nil {
		return "", false
	}
	return n.AbsPath(), true
}

func (s *server) setEntry(h *fileHandle, ent *writes.Entry) {
	s.mu.Lock()
	defer s.mu.Unlock()
	h.ent = ent
}

// writing reports whether a program has written to a file and has it still open.
func (s *server) writing(ent *writes.Entry) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, h := range s.files {
		if h.write && h.ent == ent {
			return true
		}
	}
	return false
}

// interruptTime is how long an upload goes on that a program waits for, after a signal to
// the program.
const interruptTime = 30 * time.Second

// patient returns a context that does not end with ctx at once. ctx ends with any signal to
// the program, also with one that means nothing, such as the timer of git or those that Go
// sends to itself. close would report an error although all is well. But Ctrl+C has to
// work without a network, and the kernel does not say which signal it was.
func patient(ctx context.Context) (context.Context, context.CancelFunc) {
	out, cancel := context.WithCancel(context.WithoutCancel(ctx))
	stop := context.AfterFunc(ctx, func() {
		select {
		case <-out.Done():
		case <-time.After(interruptTime):
			cancel()
		}
	})
	return out, func() { stop(); cancel() }
}

func (s *server) FlushFile(ctx context.Context, op *fuseops.FlushFileOp) error {
	return s.flush(ctx, op.Handle, true)
}

func (s *server) flush(ctx context.Context, id fuseops.HandleID, closed bool) error {
	if s.writes == nil {
		return nil
	}
	s.mu.Lock()
	h, ok := s.files[id]
	if ok && closed {
		h.write = false // until another copy of the handle is written to
	}
	s.mu.Unlock()
	if !ok || h.ent == nil {
		return nil
	}
	ctx, cancel := patient(ctx)
	defer cancel()
	return fuseErr(s.writes.Flush(ctx, h.ent))
}

func (s *server) SyncFile(ctx context.Context, op *fuseops.SyncFileOp) error {
	return s.flush(ctx, op.Handle, false)
}

func (s *server) ReleaseFileHandle(_ context.Context, op *fuseops.ReleaseFileHandleOp) error {
	s.mu.Lock()
	h := s.files[op.Handle]
	delete(s.files, op.Handle)
	s.mu.Unlock()
	if h != nil && h.ent != nil && s.writes != nil {
		// Best-effort commit on last close so cp completes before unmount races.
		_ = s.writes.Flush(context.Background(), h.ent)
	}
	return nil
}

func (s *server) CreateFile(_ context.Context, op *fuseops.CreateFileOp) error {
	if s.readOnly || s.writes == nil {
		return syscall.EPERM
	}
	parent, err := s.node(op.Parent)
	if err != nil {
		return err
	}
	if !parent.IsDir {
		return syscall.ENOTDIR
	}
	p := path.Join(parent.AbsPath(), op.Name)
	if writes.IsMetaNoise(p) {
		// Sink: fabricate nothing durable; kernel still needs an inode — refuse.
		return syscall.EPERM
	}
	ent, err := s.writes.Create(p)
	if err != nil {
		return fuseErr(err)
	}
	n, err := s.tree.Resolve(p)
	if err != nil {
		return fuseErr(err)
	}
	s.fillEntry(&op.Entry, n)
	h := &fileHandle{node: n, ent: ent, write: true}
	id := fuseops.HandleID(s.nextHandle.Add(1))
	s.mu.Lock()
	s.files[id] = h
	s.mu.Unlock()
	op.Handle = id
	return nil
}

func (s *server) MkDir(_ context.Context, op *fuseops.MkDirOp) error {
	if s.readOnly || s.writes == nil {
		return syscall.EPERM
	}
	parent, err := s.node(op.Parent)
	if err != nil {
		return err
	}
	p := path.Join(parent.AbsPath(), op.Name)
	if err := s.writes.MkdirAll(p); err != nil {
		return fuseErr(err)
	}
	n, err := s.tree.Resolve(p)
	if err != nil {
		return fuseErr(err)
	}
	s.fillEntry(&op.Entry, n)
	return nil
}

func (s *server) RmDir(_ context.Context, op *fuseops.RmDirOp) error {
	if s.readOnly || s.writes == nil {
		return syscall.EPERM
	}
	parent, err := s.node(op.Parent)
	if err != nil {
		return err
	}
	p := path.Join(parent.AbsPath(), op.Name)
	return fuseErr(s.writes.RemoveDir(p))
}

func (s *server) Unlink(_ context.Context, op *fuseops.UnlinkOp) error {
	if s.readOnly || s.writes == nil {
		return syscall.EPERM
	}
	parent, err := s.node(op.Parent)
	if err != nil {
		return err
	}
	p := path.Join(parent.AbsPath(), op.Name)
	if writes.IsMetaNoise(p) {
		return nil
	}
	node, nerr := s.tree.Resolve(p)
	if nerr != nil {
		return fuse.ENOENT
	}
	if node.IsDir {
		return syscall.EISDIR
	}
	return fuseErr(s.writes.RemoveFile(p))
}

func (s *server) Rename(_ context.Context, op *fuseops.RenameOp) error {
	if s.readOnly || s.writes == nil {
		return syscall.EPERM
	}
	oldParent, err := s.node(op.OldParent)
	if err != nil {
		return err
	}
	newParent, err := s.node(op.NewParent)
	if err != nil {
		return err
	}
	oldPath := path.Join(oldParent.AbsPath(), op.OldName)
	newPath := path.Join(newParent.AbsPath(), op.NewName)
	return fuseErr(s.writes.Rename(oldPath, newPath))
}

func (s *server) StatFS(_ context.Context, op *fuseops.StatFSOp) error {
	const bs = uint32(4096)
	op.BlockSize = bs
	op.Blocks = (uint64(1) << 40) / uint64(bs) // nominal 1 TiB cloud view
	if s.readOnly {
		op.BlocksFree = 0
		op.BlocksAvailable = 0
	} else {
		free := op.Blocks / 2
		op.BlocksFree = free
		op.BlocksAvailable = free
	}
	op.IoSize = 128 << 10
	return nil
}

func fuseErr(err error) error {
	if err == nil {
		return nil
	}
	if errors.Is(err, fs.ErrNotExist) || errors.Is(err, fscore.ErrNotFound) {
		return fuse.ENOENT
	}
	if errors.Is(err, writes.ErrRemoved) {
		return nil
	}
	if errors.Is(err, context.Canceled) {
		return syscall.EINTR
	}
	var errno syscall.Errno
	if errors.As(err, &errno) {
		return errno
	}
	switch {
	case errors.Is(err, syscall.ENOTEMPTY):
		return syscall.ENOTEMPTY
	case errors.Is(err, syscall.EISDIR):
		return syscall.EISDIR
	case errors.Is(err, syscall.ENOTDIR):
		return syscall.ENOTDIR
	case errors.Is(err, syscall.EPERM):
		return syscall.EPERM
	case errors.Is(err, syscall.EINVAL):
		return syscall.EINVAL
	}
	return err
}
