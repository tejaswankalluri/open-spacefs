// Package writes holds the ADR-017 path-keyed write registry shared by the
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
	InvalidateReaders(p string)
	// CommittedReader returns a CachedReader for backfill/overlay; nil if none.
	CommittedReader(p string) *cache.CachedReader
}
