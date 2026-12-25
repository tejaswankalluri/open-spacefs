package main

import (
	"maps"
	"os"
	"path/filepath"
	"slices"
	"testing"
)

func TestCollect(t *testing.T) {
	top := t.TempDir()
	for _, name := range []string{"a/x/LICENSE.txt", "a/x/license.go", "a/COPYING", "a/NOTICE", "a/other/LICENSE", "b/NOTICE", "b/x/LICENSE"} {
		path := filepath.Join(top, name)
		if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, nil, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	files := map[string]string{}
	if err := collect(files, "licenses/a", filepath.Join(top, "a"), filepath.Join(top, "a", "x")); err != nil {
		t.Error(err)
	}
	if got, want := slices.Sorted(maps.Keys(files)), []string{"licenses/a/COPYING", "licenses/a/NOTICE", "licenses/a/x/LICENSE.txt"}; !slices.Equal(got, want) {
		t.Errorf("%q, want %q", got, want)
	}
	if err := collect(files, "licenses/b", filepath.Join(top, "b"), filepath.Join(top, "b", "x")); err == nil {
		t.Error("a module without a licence")
	}
}
