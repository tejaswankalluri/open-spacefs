package pipeline

import (
	"bytes"
	"context"
	"errors"
	"io"
	"io/fs"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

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
	if n, dir, err := Left(cacheDir, "sp", true); n != 3 || dir != staged || err != nil {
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

// duringPut calls do in the middle of the first upload, or the first one of a manifest.
type duringPut struct {
	store.Backend
	manifest bool
	once     sync.Once
	do       func()
}

func (b *duringPut) Put(ctx context.Context, key string, r io.Reader, n int64) error {
	if !b.manifest || strings.HasSuffix(key, ".manifest.json") {
		b.once.Do(b.do)
	}
	return b.Backend.Put(ctx, key, r, n)
}

// The staged bytes go away while they are uploaded. The bucket must not get a version
// with old blocks in their place.
func TestStagedBytesGoneDuringCommit(t *testing.T) {
	for name, tc := range map[string]struct {
		do   func(s *Session) error
		want string
		err  error
	}{
		"end of the daemon": {(*Session).Release, "old", ErrClosed},
		"truncate":          {func(s *Session) error { return s.Truncate(5) }, "short", nil},
	} {
		t.Run(name, func(t *testing.T) {
			mem := store.NewMemory()
			old := [][]byte{blockPayload(t, 1, int(cbs)), blockPayload(t, 2, int(cbs)), blockPayload(t, 3, int(cbs))}
			seedRemote(t, mem, "sp", "u", testPath, old)
			s, err := newTestStaging(t, 1<<22).Open("sp", "u", testPath, cbs, 3*cbs)
			if err != nil {
				t.Fatal(err)
			}
			data := blockPayload(t, 4, int(3*cbs))
			if _, err := s.WriteAt(data, 0); err != nil {
				t.Fatal(err)
			}
			b := &duringPut{Backend: mem, do: func() {
				if err := tc.do(s); err != nil {
					t.Error(err)
				}
			}}
			f, err := NewFlusher(b, 1, nil)
			if err != nil {
				t.Fatal(err)
			}
			defer f.Close()
			gc := NewGC(mem, 0, nil)
			defer gc.Close()
			c, err := NewCommitter(b, f, gc)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := c.Commit(t.Context(), s); !errors.Is(err, tc.err) {
				t.Errorf("commit: %v, want %v", err, tc.err)
			}
			want := map[string][]byte{"old": slices.Concat(old...), "short": data[:5]}[tc.want]
			if got := readAllBlocks(t, mem, "sp", fetchRemote(t, mem, "sp", "u")); !bytes.Equal(got, want) {
				t.Errorf("the bucket has neither the old nor the new file (%d bytes, want %d)", len(got), len(want))
			}
		})
	}
}

// cp -p sets the time just when the bytes are uploaded. The next commit brings it.
func TestTimeSetDuringCommit(t *testing.T) {
	st := newTestStaging(t, 1<<22)
	s, err := st.Open("sp", "u", testPath, cbs, 0)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.WriteAt([]byte("data"), 0); err != nil {
		t.Fatal(err)
	}
	mem := store.NewMemory()
	set := time.Unix(1e9, 0)
	b := &duringPut{Backend: mem, manifest: true, do: func() { s.SetMtime(set) }}
	f, err := NewFlusher(b, 1, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	gc := NewGC(mem, 0, nil)
	defer gc.Close()
	c, err := NewCommitter(b, f, gc)
	if err != nil {
		t.Fatal(err)
	}
	before := s.Seq()
	for range 2 {
		if _, err := c.Commit(t.Context(), s); err != nil {
			t.Fatal(err)
		}
	}
	if s.Seq() == before {
		t.Error("the first commit counts as having everything")
	}
	if man := fetchRemote(t, mem, "sp", "u"); man.MtimeUnix != set.Unix() {
		t.Errorf("stored time %v", time.Unix(man.MtimeUnix, 0))
	}
}
