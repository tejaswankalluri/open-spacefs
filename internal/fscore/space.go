package fscore

import (
	"context"
	"fmt"
	"sort"
	"strings"
	"sync"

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
	// Only manifest documents participate.
	var manifestObjs []store.ObjectInfo
	for _, o := range objs {
		if strings.HasSuffix(o.Key, ".manifest.json") {
			uuid := strings.TrimSuffix(strings.TrimPrefix(o.Key, prefix), ".manifest.json")
			if uuid == "" || strings.Contains(uuid, "/") {
				continue // stray object, not a manifest of this space root
			}
			manifestObjs = append(manifestObjs, o)
		}
	}

	// Fetch manifests concurrently (object-storage RTTs dominate cold load);
	// apply results oldest-first so the NEWEST manifest wins whenever two
	// file identities claim the same path.
	sort.Slice(manifestObjs, func(i, j int) bool {
		return manifestObjs[i].ModTime.Before(manifestObjs[j].ModTime)
	})
	fetched := make([]*meta.FileRow, len(manifestObjs))
	fetchErrs := make([]error, len(manifestObjs))
	var wg sync.WaitGroup
	sem := make(chan struct{}, 8)
	for i, o := range manifestObjs {
		wg.Add(1)
		go func(i int, o store.ObjectInfo) {
			defer wg.Done()
			sem <- struct{}{}
			defer func() { <-sem }()
			uuid := strings.TrimSuffix(strings.TrimPrefix(o.Key, prefix), ".manifest.json")
			man, err := FetchManifest(ctx, b, space, uuid)
			if err != nil {
				fetchErrs[i] = err
				return
			}
			fetched[i] = &meta.FileRow{
				FileUUID: man.FileUUID,
				Space:    space,
				Path:     man.Path,
				Size:     man.Size,
				Mtime:    man.MtimeUnix,
				MVersion: man.Version,
			}
		}(i, o)
	}
	wg.Wait()
	for _, ferr := range fetchErrs {
		if ferr != nil {
			return nil, fmt.Errorf("fscore: %w", ferr)
		}
	}
	for _, row := range fetched {
		if row == nil {
			continue
		}
		if err := db.UpsertFile(*row); err != nil {
			return nil, fmt.Errorf("fscore: persist %s: %w", row.Path, err)
		}
	}

	dbRows, err := db.ListFiles(space)
	if err != nil {
		return nil, fmt.Errorf("fscore: load rows %s: %w", space, err)
	}
	tree, err := Build(dbRows)
	if err != nil {
		return nil, fmt.Errorf("fscore: build tree %s: %w", space, err)
	}
	return tree, nil
}
