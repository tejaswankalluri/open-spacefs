package store

import (
	"context"
	"strings"
)

// SpaceSize is how much a space takes in the bucket.
type SpaceSize struct {
	Bytes   int64 `json:"bytes"`
	Objects int64 `json:"objects"`
}

// ListSpaces returns the spaces under the spaces/ prefix with their sizes. Keys look like
// spaces/{space}/files/... or spaces/{space}/blocks/... It lists all of them, with one
// request for each 1000, and reads none.
func ListSpaces(ctx context.Context, b Backend) (map[string]SpaceSize, error) {
	objs, err := b.List(ctx, "spaces/")
	if err != nil {
		return nil, err
	}
	sizes := map[string]SpaceSize{}
	for _, o := range objs {
		rest, ok := strings.CutPrefix(strings.TrimPrefix(o.Key, "/"), "spaces/")
		if !ok {
			continue
		}
		name, _, ok := strings.Cut(rest, "/")
		if !ok || name == "" {
			continue
		}
		size := sizes[name]
		size.Bytes += o.Size
		size.Objects++
		sizes[name] = size
	}
	return sizes, nil
}
