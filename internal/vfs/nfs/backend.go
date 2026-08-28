// Package nfs exposes an fscore tree to the macOS kernel as a loopback NFSv3
// export (ADR-012). It adapts fscore nodes/files onto billy.Filesystem, which
// willscott/go-nfs serves. Write semantics (create/write/truncate/rename/
// unlink/fsync-class) live in writer.go and pipeline sessions per ADR-017.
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

// Export serves space over a fresh loopback listener and returns the chosen
// port plus a stop function that drains write sessions before closing.
func Export(space string, tree *fscore.Tree, backend store.Backend,
	cacheH *cache.Cache, maxReadahead int, d Deps,
) (port int, stop func(), err error) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return 0, nil, fmt.Errorf("nfs: listen: %w", err)
	}
	b := newBackend(space, tree, backend, cacheH, maxReadahead)
	b.enableWrites(d)
	handler := nfshelper.NewNullAuthHandler(b)
	cached := nfshelper.NewCachingHandler(handler, 4096)
	srvErr := make(chan error, 1)
	go func() {
		srvErr <- nfsgo.Serve(listener, cached)
	}()
	stopFn := func() {
		if d.Staging != nil { // writer attached ⇒ drain sessions first
			ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
			defer cancel()
			b.w.shutdown(ctx)
		}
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

	w *writer // nil until enableWrites; guards accidental RO regressions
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

// enableWrites attaches the write layer (ADR-017).
func (b *backend) enableWrites(d Deps) {
	b.w = newWriter(b.space, b, d)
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
	clean := b.clean(filename)
	n, err := b.node(clean)
	if err != nil {
		return nil, fs.ErrNotExist
	}
	if n.IsDir || n.File == nil {
		return nil, syscall.EISDIR
	}
	// Kernel READ RPCs arrive as billy.Open, not OpenFile. The tree node is
	// visible from Create onward, but the manifest is only in object storage
	// after the first commit. Serve the live session so a separate reader
	// (Phase A dd) sees staged bytes instead of NFS3ERR_ACCESS.
	if b.w != nil {
		if ent := b.w.entryFor(clean); ent != nil {
			return &overlayROFile{rwFile: rwFile{reg: b.w, ent: ent, name: clean}}, nil
		}
	}
	cr, err := b.readers.getOrAdd(clean, func() (*cache.CachedReader, error) {
		var r *fscore.FileReader
		var rerr error
		for attempt := 0; attempt < 4; attempt++ {
			r, rerr = fscore.OpenReader(context.Background(), b.backend, n.File)
			if rerr == nil || !store.IsTransient(rerr) {
				break
			}
			time.Sleep(time.Duration(250*(attempt+1)) * time.Millisecond)
		}
		if rerr != nil {
			slog.Error("ospacefs-nfs: open reader", "path", clean, "err", rerr)
			if store.IsNotFound(rerr) {
				return nil, fs.ErrNotExist
			}
			return nil, rerr
		}
		return cache.NewCachedReader(b.cacheH, r,
			n.File.Space, n.File.UUID, n.File.Version,
			cache.ReaderOpts{MaxReadahead: b.maxAhead})
	})
	if err != nil {
		return nil, err
	}
	return &roFile{name: clean, size: cr.Size(), cr: cr}, nil
}

// --- mutating ops (wired through the write layer; ADR-017) ---

func (b *backend) Create(filename string) (billy.File, error) {
	if b.w == nil {
		return nil, errReadOnly
	}
	return b.w.create(b.clean(filename))
}

func (b *backend) Rename(oldpath, newpath string) error {
	if b.w == nil {
		return errReadOnly
	}
	return b.w.rename(oldpath, newpath)
}

func (b *backend) Remove(filename string) error {
	if b.w == nil {
		return errReadOnly
	}
	clean := b.clean(filename)
	if isMetaNoise(clean) {
		return nil // companions are transient; removal always "succeeds"
	}
	node, nerr := b.tree.Resolve(clean)
	if nerr != nil {
		// Absent from the tree — but an uncommitted session file lives only
		// in the registry; removing it must succeed (POSIX unlink semantics).
		if ent := b.w.entryFor(clean); ent != nil {
			return b.w.removeUncommitted(clean, ent)
		}
		return fs.ErrNotExist
	}
	if node.IsDir {
		return b.w.removeDir(clean)
	}
	return b.w.removeFile(clean, node)
}

func (b *backend) MkdirAll(filename string, perm os.FileMode) error {
	_ = perm // served mode is fixed 0755 for dirs
	if b.w == nil {
		return errReadOnly
	}
	return b.w.mkdirAll(b.clean(filename))
}

func (b *backend) TempFile(_, _ string) (billy.File, error) {
	return nil, syscall.EPERM // NFSv3 has no temp-file op; never observed in probes
}

func (b *backend) Symlink(_, _ string) error {
	return syscall.EPERM // no symlinks in v1
}

func (b *backend) Readlink(p string) (string, error) {
	if _, err := b.node(p); err != nil {
		return "", fs.ErrNotExist
	}
	return "", syscall.EINVAL // no symlinks in v1
}

func (b *backend) Open(p string) (billy.File, error) { return b.openRO(p) }

func (b *backend) OpenFile(p string, flag int, _ os.FileMode) (billy.File, error) {
	if flag&(os.O_WRONLY|os.O_RDWR|os.O_CREATE|os.O_TRUNC|os.O_APPEND) != 0 {
		if b.w == nil {
			return nil, errReadOnly
		}
		return b.w.openWrite(b.clean(p), flag)
	}
	return b.openRO(p)
}

// --- billy.Change: SETATTR mode/uid/gid/times support ---
// go-nfs routes chmod/chown/utimes here; without the capability cp/tar fail
// with fchmod EIO after writing data (write-probe finding #6).

// Chmod acknowledges but does not store modes: served modes are fixed 0644
// (files) / 0755 (dirs). Acknowledging unblocks cp/tar/rsync flows.
func (b *backend) Chmod(string, os.FileMode) error { return nil }

// Lchown refuses ownership changes — single-user daemon semantics.
func (b *backend) Lchown(string, int, int) error { return syscall.EPERM }

// Chown mirrors Lchown.
func (b *backend) Chown(name string, uid, gid int) error { return b.Lchown(name, uid, gid) }

// Chtimes refreshes local mtime freshness (meta row + tree) without a manifest
// version bump: utimes is cosmetic per-machine state in v1.
func (b *backend) Chtimes(name string, atime time.Time, mtime time.Time) error {
	clean := b.clean(name)
	node, err := b.tree.Resolve(clean)
	if err != nil || node.File == nil {
		return fs.ErrNotExist
	}
	row, err := b.w.d.DB.GetFileByPath(b.space, strings.TrimPrefix(clean, "/"))
	if err != nil {
		return fs.ErrNotExist
	}
	row.Mtime = mtime.Unix()
	if uerr := b.w.d.DB.UpsertFile(row); uerr != nil {
		return uerr
	}
	return b.tree.AddFile(row)
}

func (b *backend) Stat(p string) (os.FileInfo, error) {
	clean := b.clean(p)
	node, err := b.tree.Resolve(clean)
	if err != nil {
		return nil, fs.ErrNotExist
	}
	info := newNodeInfo(node)
	// Overlay-aware size/mtime for paths with a live write session: ls and
	// WCC post-attrs reflect staged progress without waiting for a commit.
	if b.w != nil && !node.IsDir && node.File != nil {
		if ent := b.w.entryFor(clean); ent != nil {
			info.overrideSize(ent.sess.Size())
		}
	}
	return info, nil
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

	overlaySize *int64 // set when a live write session owns the path
}

func newNodeInfo(n *fscore.Node) *nodeInfo {
	return &nodeInfo{n: n, uid: uint32(os.Getuid()), gid: uint32(os.Getgid())}
}

func (i *nodeInfo) Name() string { return i.n.Name }
func (i *nodeInfo) Size() int64 {
	if i.n.IsDir {
		return 4096
	}
	if i.overlaySize != nil {
		return *i.overlaySize
	}
	if i.n.File != nil {
		return i.n.File.Size
	}
	return 0
}

// overrideSize marks overlay-staged dimensions for active write sessions.
func (i *nodeInfo) overrideSize(size int64) { i.overlaySize = &size }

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
