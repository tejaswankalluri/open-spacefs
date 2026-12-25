package pipeline

import (
	"context"
	"errors"
	"io/fs"
	"maps"
	"os"
	"path/filepath"
	"testing"

	"github.com/tejaswankalluri/open-spacefs/internal/meta"
	"github.com/tejaswankalluri/open-spacefs/internal/store"
)

// offline is a store without a network.
type offline struct{ store.Backend }

var errOffline = errors.New("offline")

func (offline) List(context.Context, string) ([]store.ObjectInfo, error) { return nil, errOffline }

func filesIn(t *testing.T, dir string) map[string]string {
	t.Helper()
	files := map[string]string{}
	err := filepath.WalkDir(dir, func(p string, d fs.DirEntry, err error) error {
		if err != nil || d.IsDir() {
			return err
		}
		data, err := os.ReadFile(p)
		rel, _ := filepath.Rel(dir, p)
		files[filepath.ToSlash(rel)] = string(data)
		return err
	})
	if err != nil {
		t.Fatal(err)
	}
	return files
}

// A daemon was killed. What it had on the disk is kept with the names of the files, also
// if the next mount has no network, and only what was not uploaded.
func TestStagedFilesOfAKilledDaemonAreKept(t *testing.T) {
	cacheDir := t.TempDir()
	dir := filepath.Join(cacheDir, "staging")
	st, err := NewStaging(Options{Dir: dir}) // no memory, so all goes to the disk
	if err != nil {
		t.Fatal(err)
	}
	db := openJournalDB(t)
	want := map[string]string{}
	for uuid, path := range map[string]string{"u1": "a", "u2": "d/b", "u3": "stored", "u4": "changed again", "u5": "a.incomplete", "u6": "../../out", "u7": ""} {
		s, err := st.Open("sp", uuid, "x", testBlockSize, 0)
		if err != nil {
			t.Fatal(err)
		}
		write := func(data string) {
			if _, err := s.WriteAt([]byte(data), 0); err != nil {
				t.Fatal(err)
			}
		}
		write("data of " + uuid)
		switch uuid {
		case "u3":
			s.MarkStored(s.Seq())
		case "u4":
			s.MarkStored(s.Seq())
			write("DATA")
			s.MarkStored(s.Seq() - 1) // an upload that began before this change
		}
		if path == "" {
			continue // the row was lost
		}
		if err := db.UpsertFile(meta.FileRow{Space: "sp", FileUUID: uuid, Path: path}); err != nil {
			t.Fatal(err)
		}
	}
	want["a.incomplete"] = "data of u1"
	want["d/b.incomplete"] = "data of u2"
	want["changed again.incomplete"] = "DATA of u4"
	want["a.incomplete.incomplete"] = "data of u5"
	want["u6.incomplete"] = "data of u6"
	want["u7.incomplete"] = "data of u7"

	stats, err := Recover(t.Context(), offline{store.NewMemory()}, db, "sp", dir, RecoverOpts{})
	if !errors.Is(err, errOffline) || errors.Is(err, ErrStaged) {
		t.Fatal(err)
	}
	if got := filesIn(t, stats.KeptIn); !maps.Equal(got, want) {
		t.Errorf("kept %q\nwant %q", got, want)
	}
	if left := filesIn(t, dir); len(left) > 0 {
		t.Errorf("still in staging: %q", left)
	}
	if n, err := Unsaved(cacheDir, "sp"); n != len(want) || err != nil {
		t.Errorf("Unsaved: %d, %v", n, err)
	}

	// Two files with one name, and one in the place of a folder.
	folder := &UnsavedFolder{stats.KeptIn}
	for path, want := range map[string]string{"a": "a-2.incomplete", "a.incomplete/b": "id.incomplete"} {
		if got, err := folder.Name(path, "id", Incomplete); err != nil || got != filepath.Join(folder.Dir, want) {
			t.Errorf("%s: %q, %v", path, got, err)
		}
	}
	if err := folder.Remove(filepath.Join(folder.Dir, "d", "b.incomplete")); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(filepath.Join(folder.Dir, "d")); !errors.Is(err, fs.ErrNotExist) {
		t.Errorf("an empty folder is left: %v", err)
	}
}

// If they cannot be moved, nothing is lost, and the caller learns that it must not go on.
func TestStagedFilesThatCannotBeMoved(t *testing.T) {
	cacheDir := t.TempDir()
	staged := filepath.Join(cacheDir, "staging", "spaces", "sp", "u1.staging")
	for _, name := range []string{staged, filepath.Join(cacheDir, "unsaved")} { // a file where the folder belongs
		if err := os.MkdirAll(filepath.Dir(name), 0o700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(name, []byte("data"), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	_, err := Recover(t.Context(), store.NewMemory(), openJournalDB(t), "sp", filepath.Join(cacheDir, "staging"), RecoverOpts{})
	if !errors.Is(err, ErrStaged) {
		t.Errorf("got %v", err)
	}
	if got, err := os.ReadFile(staged); string(got) != "data" {
		t.Errorf("%q, %v", got, err)
	}
}
