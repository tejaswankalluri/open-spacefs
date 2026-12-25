package vfs

import (
	"context"
	"fmt"
	"log"
	"log/slog"
	"os"
	"path"
	"strings"
	"sync"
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
	Deps     writes.Deps
	Cache    *cache.Cache
	MaxAhead int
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
		reg.InUse = srv.writing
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
			// With that cache the kernel keeps what programs write to itself for up to
			// 30 s and then hands over many writes at once. Until then the file looks
			// unchanged and in between as if nobody wrote to it, so that it would be
			// stored half changed.
			DisableWritebackCaching: true,
		},
	)
	if err != nil {
		if srv.writes != nil {
			srv.writes.Stop(writes.StopOptions{})
		}
		return nil, fmt.Errorf("vfs: mount %s: %w", opts.MountPoint, err)
	}
	return &Mounted{mfs: mfs, srv: srv}, nil
}

// Join blocks until the filesystem is unmounted or ctx is done.
func (m *Mounted) Join(ctx context.Context) error {
	return m.mfs.Join(ctx)
}

// Unmount detaches the filesystem. It fails while a program has a file open. What is not
// uploaded then is up to Writes().Stop.
func (m *Mounted) Unmount() error { return fuse.Unmount(m.mfs.Dir()) }

// quiet is how long no write may come until HandOver takes it that there are no more.
const quiet = 300 * time.Millisecond

// HandOver makes the kernel hand over what programs have changed through memory maps. It
// is for when Unmount has failed, which does it otherwise. Not every kernel waits until
// the writes are through, so HandOver looks for itself.
func (m *Mounted) HandOver(ctx context.Context) {
	done := make(chan error, 1)
	go func() { done <- syncfs(m.mfs.Dir()) }()
	select {
	case err := <-done:
		if err != nil {
			slog.Warn("vfs: sync before the end", "err", err)
		}
	case <-ctx.Done():
		slog.Warn("vfs: the kernel may still have changes of open files")
		return
	}
	for since := time.Now(); ; {
		if t := time.Unix(0, m.srv.lastWrite.Load()); t.After(since) {
			since = t
		}
		wait := time.Until(since.Add(quiet))
		if wait <= 0 {
			return
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(wait):
		}
	}
}

// Writes returns the registry of the files that are written.
func (m *Mounted) Writes() *writes.Registry { return m.srv.writes }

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
func (h *fuseHost) InvalidateReaders(uuid string) {
	if h.readers != nil {
		h.readers.Remove(uuid)
	}
}

func (h *fuseHost) CommittedReader(f *fscore.FileEntry) *cache.CachedReader {
	if h.cacheH == nil {
		return nil
	}
	cr, cerr := h.readers.getOrAdd(f, func() (*cache.CachedReader, error) {
		// The store adapter retries transient failures itself.
		r, rerr := fscore.OpenReader(context.Background(), h.store, f)
		if rerr != nil {
			return nil, rerr
		}
		return cache.NewCachedReader(h.cacheH, r, f.Space, f.UUID, r.Version(),
			cache.ReaderOpts{MaxReadahead: h.maxAhead})
	})
	if cerr != nil {
		slog.Warn("vfs: committed reader", "uuid", f.UUID, "err", cerr)
		return nil
	}
	return cr
}

// Minimal reader cache (mirrors nfs/rofile.go) so FUSE commits invalidate cleanly.
type readerCache struct {
	mu   sync.Mutex // not held while a reader is opened
	byID map[string]*cache.CachedReader
}

func newReaderCache(_ int) *readerCache {
	return &readerCache{byID: map[string]*cache.CachedReader{}}
}

// getOrAdd returns the reader of a file. One of an older version is replaced.
func (rc *readerCache) getOrAdd(f *fscore.FileEntry, add func() (*cache.CachedReader, error)) (*cache.CachedReader, error) {
	rc.mu.Lock()
	r := rc.byID[f.UUID]
	rc.mu.Unlock()
	if r != nil && r.Version() >= f.Version {
		return r, nil
	}
	added, err := add()
	if err != nil {
		return nil, err
	}
	rc.mu.Lock()
	defer rc.mu.Unlock()
	if r = rc.byID[f.UUID]; r != nil {
		if r.Version() >= added.Version() {
			_ = added.Release()
			return r, nil
		}
		_ = r.Release()
	}
	rc.byID[f.UUID] = added
	return added, nil
}

func (rc *readerCache) Remove(uuid string) {
	rc.mu.Lock()
	defer rc.mu.Unlock()
	if r, ok := rc.byID[uuid]; ok {
		_ = r.Release()
		delete(rc.byID, uuid)
	}
}
