package nsdb

import (
	"errors"
	"os"
	"path/filepath"
	"testing"
)

func TestGeneration(t *testing.T) {
	dir := t.TempDir()
	seen := map[string]bool{}
	// ask opens the database, which is to have a new generation or the last one.
	last := ""
	ask := func(what string, isNew bool, then func(*DB)) {
		t.Helper()
		d, err := Open(dir)
		if err != nil {
			t.Fatal(err)
		}
		defer d.Close()
		for range 2 {
			g, err := d.Generation()
			if err != nil || g == "" {
				t.Fatalf("%s: %q, %v", what, g, err)
			}
			if isNew == seen[g] || !isNew && g != last {
				t.Errorf("%s: generation %s, before %s", what, g, last)
			}
			seen[g], last, isNew = true, g, false
		}
		if then != nil {
			then(d)
		}
	}
	path := filepath.Join(dir, "live", generationFile)
	write := func(s string) {
		t.Helper()
		if err := os.WriteFile(path, []byte(s), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	ask("first", true, nil)
	ask("opened again", false, func(d *DB) {
		if err := d.Condemn(errors.New("test")); err != nil {
			t.Fatal(err)
		}
	})
	ask("condemned", true, nil)
	write("")
	ask("empty", true, nil)
	write("zz" + last[2:])
	ask("damaged", true, nil)
	if err := os.Remove(path); err != nil {
		t.Fatal(err)
	}
	ask("no file, as in v0.1.0", true, nil)
}
