// Package nfs exposes an fscore tree to the macOS kernel as a loopback NFSv3
// export (ADR-012). It adapts fscore nodes/files onto billy.Filesystem, which
// willscott/go-nfs serves. All mutating paths return EROFS in v1.
package nfs

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"log/slog"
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

	"github.com/tejaswankalluri/open-spacefs/internal/cache"
	"github.com/tejaswankalluri/open-spacefs/internal/fscore"
	"github.com/tejaswankalluri/open-spacefs/internal/store"
)

var errReadOnly = errors.New("ospacefs/nfs: read-only transport")

// Export serves space over a fresh loopback listener and returns the chosen port.
func Export(space string, tree *fscore.Tree, backend store.Backend,
	cacheH *cache.Cache, maxReadahead int,
) (port int, stop func(), err error) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return 0, nil, fmt.Errorf("nfs: listen: %w", err)
	}
	b := newBackend(space, tree, backend, cacheH, maxReadahead)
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
	space    string
	tree     *fscore.Tree
	backend  store.Backend
	cacheH   *cache.Cache
	readers  *readerCache
	maxAhead int
}

func newBackend(space string, tree *fscore.Tree, be store.Backend, ch *cache.Cache, maxReadahead int) *backend {
	return &backend{
		space:    space,
		tree:     tree,
		backend:  be,
		cacheH:   ch,
		readers:  newReaderCache(512),
		maxAhead: maxReadahead,
	}
}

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
	n, err := b.node(filename)
	if err != nil {
		return nil, fs.ErrNotExist
	}
	if n.IsDir || n.File == nil {
		return nil, syscall.EISDIR
	}
	cr, err := b.readers.getOrAdd(filename, func() (*cache.CachedReader, error) {
		r, rerr := fscore.OpenReader(context.Background(), b.backend, n.File)
		if rerr != nil {
			slog.Error("ospacefs-nfs: open reader", "path", filename, "err", rerr)
			return nil, rerr
		}
		return cache.NewCachedReader(b.cacheH, r,
			n.File.Space, n.File.UUID, n.File.Version,
			cache.ReaderOpts{MaxReadahead: b.maxAhead})
	})
	if err != nil {
		return nil, err
	}
	return &roFile{name: filename, size: cr.Size(), cr: cr}, nil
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
