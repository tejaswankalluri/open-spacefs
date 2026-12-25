package store

import (
	"context"
	"maps"
	"strings"
	"testing"
)

func TestListSpaces(t *testing.T) {
	m := NewMemory()
	ctx := context.Background()
	put := func(key, body string) {
		t.Helper()
		if err := m.Put(ctx, key, strings.NewReader(body), int64(len(body))); err != nil {
			t.Fatal(err)
		}
	}
	put("spaces/alpha/files/a.manifest.json", "x")
	put("spaces/alpha/blocks/abc", "yy")
	put("spaces/beta/files/b.manifest.json", "z")
	put("other/nope", "q")

	put("spaces/loose", "in no space")
	put("spaces//x", "nor is this")

	got, err := ListSpaces(ctx, m)
	if want := map[string]SpaceSize{"alpha": {3, 2}, "beta": {1, 1}}; err != nil || !maps.Equal(got, want) {
		t.Fatalf("%v, %v, want %v", got, err, want)
	}
}
