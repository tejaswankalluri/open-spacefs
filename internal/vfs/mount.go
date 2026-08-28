package vfs

import (
	"context"
	"fmt"
	"log"
	"log/slog"
	"os"
	"path"
	"strings"
	"time"

	"github.com/jacobsa/fuse"
	"github.com/jacobsa/fuse/fuseops"
	"github.com/jacobsa/fuse/fuseutil"

	"github.com/tejaswankalluri/open-spacefs/internal/cache"
	"github.com/tejaswankalluri/open-spacefs/internal/fscore"
	"github.com/tejaswankalluri/open-spacefs/internal/store"
	"github.com/tejaswankalluri/open-spacefs/internal/vfs/writes"
)

// Options configures one mount.
type Options struct {
	Space      string
	MountPoint string
	AttrTTL    time.Duration
	ReadOnly   bool // ignored when Write != nil (forces RW)

	// Write enables ADR-017 mutate ops (Linux FUSE read-write). Nil ⇒ RO.
	Write *WriteStack
}

// WriteStack is the pipeline + registry wiring shared with the NFS transport.
type WriteStack struct {
	Deps       writes.Deps
	Cache      *cache.Cache
	MaxAhead   int
	registry   *writes.Registry
}

// Mounted is a live mount; use Join to block until unmounted.
type Mounted struct {
	mfs *fuse.MountedFileSystem
	srv *server
}

// Mount brings the tree online at opts.MountPoint.
func Mount(opts Options, backend store.Backend, tree *fscore.Tree) (*Mounted, error) {
	if opts.MountPoint == "" {
		return nil, fmt.Errorf("vfs: mount point required")
	}
	readOnly := opts.ReadOnly && opts.Write == nil
	srv := &server{
		space:    opts.Space,
		tree:     tree,
		backend:  backend,
		attrTTL:  opts.AttrTTL,
		readOnly: readOnly,
		dirs:     map[fuseops.HandleID]*dirHandle{},
		files:    map[fuseops.HandleID]*fileHandle{},
	}
	if opts.Write != nil {
		host := &fuseHost{
			tree:     tree,
			store:    backend,
			cacheH:   opts.Write.Cache,
			maxAhead: opts.Write.MaxAhead,
			readers:  newReaderCache(512),
		}
		reg := writes.New(opts.Space, host, opts.Write.Deps)
		opts.Write.registry = reg
		srv.writes = reg
		srv.writeHost = host
		srv.blockCache = opts.Write.Cache
		srv.maxAhead = opts.Write.MaxAhead
		readOnly = false
		srv.readOnly = false
	}
	mfs, err := fuse.Mount(
		opts.MountPoint,
		fuseutil.NewFileSystemServer(srv),
		&fuse.MountConfig{
			FSName:      "ospacefs",
			ReadOnly:    readOnly,
			ErrorLogger: log.New(os.Stderr, "ospacefs-vfs: ", log.LstdFlags),
			Options:     nil,
		},
	)
	if err != nil {
		if srv.writes != nil {
			srv.writes.Shutdown(context.Background())
		}
		return nil, fmt.Errorf("vfs: mount %s: %w", opts.MountPoint, err)
	}
	return &Mounted{mfs: mfs, srv: srv}, nil
}

// Join blocks until the filesystem is unmounted or ctx is done.
func (m *Mounted) Join(ctx context.Context) error {
	return m.mfs.Join(ctx)
}

// Unmount detaches the filesystem and drains write sessions if any.
func (m *Mounted) Unmount() error {
	if m.srv != nil && m.srv.writes != nil {
		ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer cancel()
		m.srv.writes.Shutdown(ctx)
	}
	return fuse.Unmount(m.mfs.Dir())
}

// Dir reports the active mount point.
func (m *Mounted) Dir() string { return m.mfs.Dir() }

func expiration(ttl time.Duration) time.Time {
	if ttl <= 0 {
		return time.Time{}
	}
	return time.Now().Add(ttl)
}

func notFound(what string) error {
	slog.Debug("vfs: enoent", "what", what)
	return fuse.ENOENT
}

// fuseHost adapts the FUSE server's tree/cache to writes.Host.
type fuseHost struct {
	tree     *fscore.Tree
	store    store.Backend
	cacheH   *cache.Cache
	maxAhead int
	readers  *readerCache
}

func (h *fuseHost) Tree() *fscore.Tree   { return h.tree }
func (h *fuseHost) Store() store.Backend { return h.store }
func (h *fuseHost) Clean(p string) string {
	p = path.Clean("/" + strings.TrimPrefix(p, "/"))
	if p == "." || p == "" {
		return "/"
	}
	return p
}
func (h *fuseHost) InvalidateReaders(p string) {
	if h.readers != nil {
		h.readers.Remove(p)
	}
}

func (h *fuseHost) CommittedReader(p string) *cache.CachedReader {
	if h.cacheH == nil {
		return nil
	}
	node, err := h.tree.Resolve(p)
	if err != nil || node.File == nil {
		return nil
	}
	cr, cerr := h.readers.getOrAdd(p, func() (*cache.CachedReader, error) {
		var r *fscore.FileReader
		var rerr error
		for attempt := 0; attempt < 4; attempt++ {
			r, rerr = fscore.OpenReader(context.Background(), h.store, node.File)
			if rerr == nil || !store.IsTransient(rerr) {
				break
			}
			time.Sleep(time.Duration(250*(attempt+1)) * time.Millisecond)
		}
		if rerr != nil {
			return nil, rerr
		}
		return cache.NewCachedReader(h.cacheH, r, node.File.Space, node.File.UUID,
			node.File.Version, cache.ReaderOpts{MaxReadahead: h.maxAhead})
	})
	if cerr != nil {
		slog.Warn("vfs: committed reader", "path", p, "err", cerr)
		return nil
	}
	return cr
}

// Minimal reader cache (mirrors nfs/rofile.go) so FUSE commits invalidate cleanly.
type readerCache struct {
	byPath map[string]*cache.CachedReader
}

func newReaderCache(_ int) *readerCache {
	return &readerCache{byPath: map[string]*cache.CachedReader{}}
}

func (rc *readerCache) getOrAdd(p string, add func() (*cache.CachedReader, error)) (*cache.CachedReader, error) {
	if r, ok := rc.byPath[p]; ok && r != nil {
		return r, nil
	}
	r, err := add()
	if err != nil {
		return nil, err
	}
	rc.byPath[p] = r
	return r, nil
}

func (rc *readerCache) Remove(p string) {
	if r, ok := rc.byPath[p]; ok {
		_ = r.Release()
		delete(rc.byPath, p)
	}
}
