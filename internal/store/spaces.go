package store

import (
	"context"
	"sort"
	"strings"
)

// ListSpaceNames returns distinct space names under the spaces/ prefix.
// Keys look like spaces/{space}/files/... or spaces/{space}/blocks/...
func ListSpaceNames(ctx context.Context, b Backend) ([]string, error) {
	objs, err := b.List(ctx, "spaces/")
	if err != nil {
		return nil, err
	}
	seen := map[string]struct{}{}
	for _, o := range objs {
		key := strings.TrimPrefix(o.Key, "/")
		if !strings.HasPrefix(key, "spaces/") {
			continue
		}
		rest := strings.TrimPrefix(key, "spaces/")
		name, _, ok := strings.Cut(rest, "/")
		if !ok || name == "" {
			continue
		}
		seen[name] = struct{}{}
	}
	out := make([]string, 0, len(seen))
	for n := range seen {
		out = append(out, n)
	}
	sort.Strings(out)
	return out, nil
}
