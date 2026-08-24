// Package vfs adapts the fscore tree and store to jacobsa/fuse. Platform
// quirks (mount flags, FUSE-T vs Linux /dev/fuse, unmount) are quarantined
// here per architecture.md §3 — no business logic lives in this package.
package vfs

import (
	"context"
	"fmt"
	"log"
	"log/slog"
	"os"
	"time"

	"github.com/jacobsa/fuse"
	"github.com/jacobsa/fuse/fuseops"
	"github.com/jacobsa/fuse/fuseutil"

	"github.com/tejaswankalluri/open-spacefs/internal/fscore"
	"github.com/tejaswankalluri/open-spacefs/internal/store"
)

// Options configures one mount.
type Options struct {
	Space      string        // space name being exposed
	MountPoint string        // absolute path of empty dir
	AttrTTL    time.Duration // attribute cache lifetime; <=0 disables
	ReadOnly   bool          // M1 mounts are read-only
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
	srv := &server{
		space:    opts.Space,
		tree:     tree,
		backend:  backend,
		attrTTL:  opts.AttrTTL,
		readOnly: opts.ReadOnly,
		dirs:     map[fuseops.HandleID]*dirHandle{},
		files:    map[fuseops.HandleID]*fileHandle{},
	}
	mfs, err := fuse.Mount(
		opts.MountPoint,
		fuseutil.NewFileSystemServer(srv),
		&fuse.MountConfig{
			FSName:      "ospacefs",
			ReadOnly:    opts.ReadOnly,
			ErrorLogger: log.New(os.Stderr, "ospacefs-vfs: ", log.LstdFlags),
			Options:     nil,
		},
	)
	if err != nil {
		return nil, fmt.Errorf("vfs: mount %s: %w", opts.MountPoint, err)
	}
	return &Mounted{mfs: mfs, srv: srv}, nil
}

// Join blocks until the filesystem is unmounted or ctx is done.
func (m *Mounted) Join(ctx context.Context) error {
	return m.mfs.Join(ctx)
}

// Unmount detaches the filesystem (platform-appropriate mechanics live here).
func (m *Mounted) Unmount() error {
	return fuse.Unmount(m.mfs.Dir())
}

// Dir reports the active mount point.
func (m *Mounted) Dir() string { return m.mfs.Dir() }

func expiration(ttl time.Duration) time.Time {
	if ttl <= 0 {
		return time.Time{} // zero = no caching hint
	}
	return time.Now().Add(ttl)
}

func notFound(what string) error {
	slog.Debug("vfs: enoent", "what", what)
	return fuse.ENOENT
}
