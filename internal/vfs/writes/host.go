// Package writes holds the ADR-017 write registry shared by the
// NFS (macOS) and FUSE (Linux) transports.
package writes

import (
	"github.com/tejaswankalluri/open-spacefs/internal/cache"
	"github.com/tejaswankalluri/open-spacefs/internal/fscore"
	"github.com/tejaswankalluri/open-spacefs/internal/store"
)

// Host is the transport-owned view the registry needs for tree/storage/readers.
type Host interface {
	Tree() *fscore.Tree
	Store() store.Backend
	Clean(p string) string
	// InvalidateReaders forgets the reader of a file, by its id.
	InvalidateReaders(uuid string)
	// CommittedReader returns a reader of the stored version of a file, which is the one
	// asked for or a newer one; nil if none can be read. It must not look at paths, since
	// another file may have the path.
	CommittedReader(f *fscore.FileEntry) *cache.CachedReader
}
