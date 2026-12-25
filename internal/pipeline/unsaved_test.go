package pipeline

import (
	"context"
	"errors"
	"io/fs"
	"maps"
	"os"
	"path/filepath"
	"strings"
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
	want["u6.incomplete.path.txt"] = "../../out\n"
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
	if n, err := Unsaved(cacheDir, "sp"); n != len(want)-1 || err != nil {
		t.Errorf("Unsaved: %d, %v", n, err)
	}

	// Two files with one name, one in the place of a folder, and some that are too long with
	// the ending. The names in a drive can also be longer than here.
	folder := &UnsavedFolder{Dir: stats.KeptIn}
	for path, want := range map[string]string{
		"a": "a-2.incomplete", "a.incomplete/b": "id.incomplete",
		"e/" + strings.Repeat("x", 250):          "id.incomplete",
		"e/" + strings.Repeat("x", 300) + "/f/g": "id.incomplete",
	} {
		got, err := folder.Name(path, "id", Incomplete)
		if err != nil || got != filepath.Join(folder.Dir, want) {
			t.Errorf("%s: %q, %v", path, got, err)
		}
		if err := os.WriteFile(got, nil, 0o600); err != nil {
			t.Fatal(err)
		}
		if note, _ := os.ReadFile(got + ".path.txt"); (want == "id.incomplete") != (string(note) == path+"\n") {
			t.Errorf("%s: note %q", path, note)
		}
		if n, err := Unsaved(cacheDir, "sp"); n != 7 || err != nil {
			t.Errorf("Unsaved: %d, %v", n, err)
		}
		if err := folder.Remove(got); err != nil {
			t.Fatal(err)
		}
	}
	if got := filesIn(t, stats.KeptIn); !maps.Equal(got, want) {
		t.Errorf("afterwards %q", got)
	}
	if err := folder.Remove(filepath.Join(folder.Dir, "d", "b.incomplete")); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"d", "e"} {
		if _, err := os.Stat(filepath.Join(folder.Dir, name)); !errors.Is(err, fs.ErrNotExist) {
			t.Errorf("an empty folder is left: %v", err)
		}
	}
}

// Files that cannot be moved must not keep the drive from being used. They are out of the
// way of the new daemon, and the next mount tries again.
func TestStagedFilesThatCannotBeMoved(t *testing.T) {
	cacheDir := t.TempDir()
	staging := filepath.Join(cacheDir, "staging")
	staged, inTheWay := filepath.Join(staging, "spaces", "sp"), filepath.Join(cacheDir, "unsaved")
	if err := os.MkdirAll(staged, 0o700); err != nil {
		t.Fatal(err)
	}
	db := openJournalDB(t)
	leave := func(uuid, path, data string) {
		t.Helper()
		if err := os.WriteFile(filepath.Join(staged, uuid+".staging"), []byte(data), 0o600); err != nil {
			t.Fatal(err)
		}
		if err := db.UpsertFile(meta.FileRow{Space: "sp", FileUUID: uuid, Path: path}); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.WriteFile(inTheWay, nil, 0o600); err != nil { // a file where the folder belongs
		t.Fatal(err)
	}
	recover := func() *RecoverStats {
		t.Helper()
		stats, err := Recover(t.Context(), store.NewMemory(), db, "sp", staging, RecoverOpts{})
		if err != nil {
			t.Fatal(err)
		}
		return stats
	}
	leave("u1", "a", "one")
	leave("u2", "b", "two")
	recover()
	leave("u1", "a", "three")
	recover()
	want := map[string]string{
		"u1.aside": "one", "u1.aside.path.txt": "a\n", "u1-2.aside": "three", "u1-2.aside.path.txt": "a\n",
		"u2.aside": "two", "u2.aside.path.txt": "b\n",
	}
	if got := filesIn(t, staged); !maps.Equal(got, want) {
		t.Errorf("in staging %q\nwant %q", got, want)
	}
	if n, dir := Aside(cacheDir, "sp"); n != 3 || dir != staged {
		t.Errorf("Aside: %d, %s", n, dir)
	}

	if err := os.Remove(inTheWay); err != nil {
		t.Fatal(err)
	}
	got := filesIn(t, recover().KeptIn)
	if a, b := got["a.incomplete"], got["a-2.incomplete"]; len(got) != 3 || a+b != "threeone" && a+b != "onethree" || got["b.incomplete"] != "two" {
		t.Errorf("moved: %q", got)
	}
	if left := filesIn(t, staging); len(left) > 0 {
		t.Errorf("still in staging: %q", left)
	}

	// Not even a new name is possible.
	if os.Getuid() == 0 {
		t.Skip("root may do everything")
	}
	leave("u1", "a", "data")
	if err := os.Chmod(staged, 0o500); err != nil {
		t.Fatal(err)
	}
	defer os.Chmod(staged, 0o700)
	if _, err := Recover(t.Context(), store.NewMemory(), db, "sp", staging, RecoverOpts{}); !errors.Is(err, ErrStaged) {
		t.Errorf("got %v", err)
	}
	if ents, _ := os.ReadDir(inTheWay + "/sp"); len(ents) != 1 {
		t.Errorf("an empty folder is left: %d", len(ents))
	}
}
