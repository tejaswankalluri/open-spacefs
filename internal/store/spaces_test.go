package store

import (
	"context"
	"strings"
	"testing"
)

func TestListSpaceNames(t *testing.T) {
	m := NewMemory()
	ctx := context.Background()
	put := func(key, body string) {
		t.Helper()
		if err := m.Put(ctx, key, strings.NewReader(body), int64(len(body))); err != nil {
			t.Fatal(err)
		}
	}
	put("spaces/alpha/files/a.manifest.json", "x")
	put("spaces/alpha/blocks/abc", "y")
	put("spaces/beta/files/b.manifest.json", "z")
	put("other/nope", "q")

	names, err := ListSpaceNames(ctx, m)
	if err != nil {
		t.Fatal(err)
	}
	if len(names) != 2 || names[0] != "alpha" || names[1] != "beta" {
		t.Fatalf("names = %v", names)
	}
}
