package fscore

import (
	"context"
	"fmt"
	"strings"

	"github.com/tejaswankalluri/open-spacefs/internal/meta"
	"github.com/tejaswankalluri/open-spacefs/internal/store"
)

// LoadSpace discovers all manifests of a space in object storage, persists
// their file rows into the local metadata DB, and builds a tree.
// It is idempotent: re-running refreshes rows in place.
func LoadSpace(ctx context.Context, b store.Backend, db *meta.DB, space string) (*Tree, error) {
	prefix := fmt.Sprintf("spaces/%s/files/", space)
	objs, err := b.List(ctx, prefix)
	if err != nil {
		return nil, fmt.Errorf("fscore: list space %s: %w", space, err)
	}

	for _, o := range objs {
		if !strings.HasSuffix(o.Key, ".manifest.json") {
			continue
		}
		uuid := strings.TrimSuffix(strings.TrimPrefix(o.Key, prefix), ".manifest.json")
		if uuid == "" || strings.Contains(uuid, "/") {
			continue // stray object, not a manifest of this space root
		}
		man, err := FetchManifest(ctx, b, space, uuid)
		if err != nil {
			return nil, fmt.Errorf("fscore: %w", err)
		}
		if err := db.UpsertFile(meta.FileRow{
			FileUUID: man.FileUUID,
			Space:    space,
			Path:     man.Path,
			Size:     man.Size,
			Mtime:    man.MtimeUnix,
			MVersion: man.Version,
		}); err != nil {
			return nil, fmt.Errorf("fscore: persist %s: %w", man.Path, err)
		}
	}

	rows, err := db.ListFiles(space)
	if err != nil {
		return nil, fmt.Errorf("fscore: load rows %s: %w", space, err)
	}
	tree, err := Build(rows)
	if err != nil {
		return nil, fmt.Errorf("fscore: build tree %s: %w", space, err)
	}
	return tree, nil
}
