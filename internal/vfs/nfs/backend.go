// Package nfs exposes an fscore tree to the macOS kernel as a loopback NFSv3
// export (ADR-012). It adapts fscore nodes/files onto billy.Filesystem, which
// willscott/go-nfs serves. All mutating paths return EROFS in v1.
package nfs

import (
	"errors"
	"fmt"
	"io"
	"io/fs"
	"net"
	"os"
	"path"
	"sort"
	"strings"
	"syscall"
	"time"

	"github.com/go-git/go-billy/v5"
	nfsgo "github.com/willscott/go-nfs"
	nfsfile "github.com/willscott/go-nfs/file"
	nfshelper "github.com/willscott/go-nfs/helpers"

	"github.com/tejaswankalluri/open-spacefs/internal/fscore"
	"github.com/tejaswankalluri/open-spacefs/internal/store"
)

var errReadOnly = errors.New("ospacefs/nfs: read-only transport")

// Export serves space over a fresh loopback listener and returns the chosen port.
func Export(space string, tree *fscore.Tree, backend store.Backend) (port int, stop func(), err error) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return 0, nil, fmt.Errorf("nfs: listen: %w", err)
	}
	b := newBackend(space, tree, backend)
	handler := nfshelper.NewNullAuthHandler(b)
	cached := nfshelper.NewCachingHandler(handler, 4096)
	srvErr := make(chan error, 1)
	go func() {
		srvErr <- nfsgo.Serve(listener, cached)
	}()
	stopFn := func() {
		listener.Close()
		select {
		case <-srvErr:
		case <-time.After(2 * time.Second):
		}
	}
	return listener.Addr().(*net.TCPAddr).Port, stopFn, nil
}

// backend implements billy.Filesystem over the fscore tree.
type backend struct {
	space   string
	tree    *fscore.Tree
	backend store.Backend
	caches  *caches
}

func newBackend(space string, tree *fscore.Tree, be store.Backend) *backend {
	return &backend{space: space, tree: tree, backend: be, caches: newCaches()}
}

// blockSizeOf reads the block size from a reader's manifest via a probe read;
// readers memoize manifests so this stays cheap.
func blockSizeOf(r *fscore.FileReader) int64 { return r.BlockSize() }

func (b *backend) node(p string) (*fscore.Node, error) {
	n, err := b.tree.Resolve(b.clean(p))
	if err != nil {
		return nil, fs.ErrNotExist
	}
	return n, nil
}

// clean normalizes an absolute billy path ("/a/b") for tree lookups.
func (b *backend) clean(p string) string {
	p = path.Clean("/" + strings.TrimPrefix(p, "/"))
	if p == "." || p == "" {
		return "/"
	}
	return p
}

func (b *backend) openRO(filename string) (billy.File, error) {
	r, err := b.cachedReader(filename)
	if err != nil {
		if errors.Is(err, fs.ErrNotExist) || errors.Is(err, syscall.EISDIR) {
			return nil, err
		}
		return nil, err
	}
	return &roFile{name: filename, size: r.Size(), be: b}, nil
}

func (b *backend) Create(string) (billy.File, error)        { return nil, errReadOnly }
func (b *backend) Rename(_, _ string) error                 { return errReadOnly }
func (b *backend) Remove(string) error                      { return errReadOnly }
func (b *backend) TempFile(_, _ string) (billy.File, error) { return nil, errReadOnly }
func (b *backend) MkdirAll(string, os.FileMode) error       { return errReadOnly }
func (b *backend) Symlink(_, _ string) error                { return errReadOnly }

func (b *backend) Readlink(p string) (string, error) {
	if _, err := b.node(p); err != nil {
		return "", fs.ErrNotExist
	}
	return "", syscall.EINVAL // no symlinks in v1
}

func (b *backend) Open(p string) (billy.File, error) { return b.openRO(p) }

func (b *backend) OpenFile(p string, flag int, _ os.FileMode) (billy.File, error) {
	if flag&(os.O_WRONLY|os.O_RDWR|os.O_CREATE|os.O_TRUNC|os.O_APPEND) != 0 {
		return nil, errReadOnly
	}
	return b.openRO(p)
}

func (b *backend) Stat(p string) (os.FileInfo, error) {
	n, err := b.node(p)
	if err != nil {
		return nil, fs.ErrNotExist
	}
	return newNodeInfo(n), nil
}

func (b *backend) Lstat(p string) (os.FileInfo, error) { return b.Stat(p) }

func (b *backend) ReadDir(p string) ([]os.FileInfo, error) {
	n, err := b.node(p)
	if err != nil {
		return nil, fs.ErrNotExist
	}
	if !n.IsDir {
		return nil, syscall.ENOTDIR
	}
	kids, err := b.tree.ReadDir(n.Inode)
	if err != nil {
		return nil, err
	}
	sort.Slice(kids, func(i, j int) bool { return kids[i].Name < kids[j].Name })
	out := make([]os.FileInfo, 0, len(kids))
	for _, k := range kids {
		out = append(out, newNodeInfo(k))
	}
	return out, nil
}

func (b *backend) Join(elem ...string) string { return path.Join(elem...) }

func (b *backend) Chroot(p string) (billy.Filesystem, error) { return b, nil }
func (b *backend) Root() string                              { return "/" }

var _ billy.Filesystem = (*backend)(nil)

// --- file ---

type roFile struct {
	name string
	size int64
	be   *backend
}

func (f *roFile) Name() string { return f.name }
func (f *roFile) Read(p []byte) (int, error) {
	return f.ReadAt(p, 0)
}
func (f *roFile) ReadAt(p []byte, off int64) (int, error) {
	n, err := f.be.readThrough(f.name, p, off)
	if n < len(p) && err == nil {
		err = io.EOF
	}
	if err == io.EOF && n > 0 {
		err = nil
	}
	return n, err
}
func (f *roFile) Seek(offset int64, whence int) (int64, error) {
	switch whence {
	case io.SeekEnd:
		offset += f.size
	case io.SeekCurrent:
		// stateless adapter: absolute positioning only is supported
	}
	if offset < 0 || offset > f.size {
		return 0, fmt.Errorf("nfs: seek out of range")
	}
	return offset, nil
}
func (f *roFile) Write([]byte) (int, error) { return 0, errReadOnly }
func (f *roFile) Close() error              { return nil }
func (f *roFile) Lock() error               { return nil }
func (f *roFile) Unlock() error             { return nil }
func (f *roFile) Truncate(int64) error      { return errReadOnly }

var _ billy.File = (*roFile)(nil)

// --- info ---

type nodeInfo struct {
	n   *fscore.Node
	uid uint32
	gid uint32
}

func newNodeInfo(n *fscore.Node) *nodeInfo {
	return &nodeInfo{n: n, uid: uint32(os.Getuid()), gid: uint32(os.Getgid())}
}

func (i *nodeInfo) Name() string { return i.n.Name }
func (i *nodeInfo) Size() int64 {
	if i.n.IsDir {
		return 4096
	}
	if i.n.File != nil {
		return i.n.File.Size
	}
	return 0
}
func (i *nodeInfo) Mode() fs.FileMode {
	if i.n.IsDir {
		return fs.ModeDir | 0o755
	}
	return 0o644
}
func (i *nodeInfo) ModTime() time.Time {
	if !i.n.Mtime.IsZero() {
		return i.n.Mtime
	}
	if i.n.File != nil {
		return i.n.File.Mtime
	}
	return time.Time{}
}
func (i *nodeInfo) IsDir() bool { return i.n.IsDir }
func (i *nodeInfo) Sys() any {
	fileid := i.n.Inode
	return &nfsfile.FileInfo{
		Nlink:  map[bool]uint32{true: 2, false: 1}[i.n.IsDir],
		UID:    i.uid,
		GID:    i.gid,
		Fileid: uint64(fileid),
	}
}
