package localstate

import (
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/tejaswankalluri/open-spacefs/internal/config"
	"github.com/tejaswankalluri/open-spacefs/internal/maybe"
	"github.com/tejaswankalluri/open-spacefs/internal/metalog"
	"github.com/tejaswankalluri/open-spacefs/internal/store"
	"github.com/tejaswankalluri/open-spacefs/internal/wal"
)

// The names of folders that exist must stay the same in all later versions.
func TestNameNeverChanges(t *testing.T) {
	a := Address{Endpoint: "https://abc.r2.cloudflarestorage.com", Bucket: "files", Prefix: "home", Space: "photos"}
	if got, want := a.Name(), "photos-bea5e438"; got != want {
		t.Errorf("name %q, want %q", got, want)
	}
	same := a
	same.Endpoint = "https://ABC.r2.cloudflarestorage.com/"
	if same.ID() != a.ID() {
		t.Error("another way to write the address has another name")
	}
	for _, other := range []Address{
		{a.Endpoint + "x", a.Bucket, a.Prefix, a.Space}, {a.Endpoint, "other", a.Prefix, a.Space},
		{a.Endpoint, a.Bucket, "", a.Space}, {a.Endpoint, a.Bucket, a.Prefix, "photos2"},
		{a.Endpoint, "fileshome", "", a.Space},
	} {
		if other.ID() == a.ID() {
			t.Errorf("%+v has the same ID", other)
		}
	}
}

func TestSocketPathIsShort(t *testing.T) {
	a := Address{Endpoint: "https://x", Bucket: strings.Repeat("b", 63), Space: strings.Repeat("s", 63)}
	for _, run := range []string{"", "/run/user/1000"} {
		t.Setenv("XDG_RUNTIME_DIR", run)
		if p := Socket("/home/somebody-with-a-long-name/.local/state/open-spacefs", a); len(p) > 100 {
			t.Errorf("%d bytes: %s", len(p), p)
		}
		if Socket("/a", a) == Socket("/b", a) {
			t.Error("two daemons with one socket")
		}
	}
}

func TestDriveFile(t *testing.T) {
	dir := t.TempDir()
	want := Drive{Format, Address{"https://x", "b", "", "photos"}, LogID(metalog.NewID())}
	data, err := json.Marshal(want)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, DriveFile), data, 0o600); err != nil {
		t.Fatal(err)
	}
	got, err := ReadDrive(dir)
	if err != nil || got != want {
		t.Errorf("%s: %+v, %v", data, got, err)
	}
	var a Admitted
	if err := json.Unmarshal([]byte(`{"log_id":"12"}`), &a); err == nil {
		t.Error("a short ID was read")
	}
	a = Admitted{want.LogID, time.Now()}
	if data, err := json.Marshal(a); err != nil || !strings.Contains(string(data), `"log_id":"`) {
		t.Errorf("%s, %v", data, err)
	}
}

// Two addresses are the same drive exactly if the store finds the same objects there.
func TestPrefixIsThatOfTheStore(t *testing.T) {
	prefixes := []string{"", "home", "home/", "/home", "/home/", "home/a", "/", "Home"}
	key := func(prefix string) string {
		b, err := store.OpenS3(config.Storage{Endpoint: "https://x.example", Bucket: "files", Region: "auto", Prefix: prefix, AccessKeyID: "a", SecretAccessKey: "b"})
		if err != nil {
			t.Fatal(err)
		}
		defer b.Close()
		return b.Key("spaces/photos")
	}
	for _, a := range prefixes {
		for _, b := range prefixes {
			ida, idb := Address{"https://x.example", "files", a, "photos"}.ID(), Address{"https://x.example", "files", b, "photos"}.ID()
			if (ida == idb) != (key(a) == key(b)) {
				t.Errorf("%q and %q: keys %q and %q, IDs %s and %s", a, b, key(a), key(b), ida, idb)
			}
		}
	}
}

func write(t *testing.T, dir, name, data string) {
	t.Helper()
	path := filepath.Join(dir, name)
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, []byte(data), 0o600); err != nil {
		t.Fatal(err)
	}
}

func TestReadDriveRefuses(t *testing.T) {
	for data, newer := range map[string]bool{
		`{}`: false, `{`: false, ``: false,
		`{"format":0,"bucket":"b","space":"photos"}`: false,
		`{"format":1,"bucket":"b"}`:                  false,
		`{"format":2,"bucket":"b","space":"photos"}`: true,
		`{"format":2}`: true,
	} {
		dir := t.TempDir()
		write(t, dir, DriveFile, data)
		if d, err := ReadDrive(dir); err == nil || errors.Is(err, ErrNewer) != newer || d != (Drive{}) {
			t.Errorf("%s: %+v, %v", data, d, err)
		}
	}
}

func TestAdmitted(t *testing.T) {
	id := metalog.NewID()
	if !(Admitted{LogID: LogID(id)}).For(id) || (Admitted{LogID: LogID(id)}).For(metalog.NewID()) || (Admitted{}).For(metalog.ID{}) || (Admitted{}).For(id) {
		t.Error("For")
	}
	good, err := json.Marshal(Admitted{LogID(id), time.Now()})
	if err != nil {
		t.Fatal(err)
	}
	for data, want := range map[string]maybe.Bool{
		string(good): maybe.Yes, `{}`: maybe.Unknown, ``: maybe.Unknown, `{"log_id":"12"}`: maybe.Unknown,
	} {
		dir := t.TempDir()
		write(t, dir, AdmittedFile, data)
		if got := Used(dir); got != want {
			t.Errorf("%q: used %v, want %v", data, got, want)
		}
	}
	if got := Used(filepath.Join(t.TempDir(), "none")); got != maybe.No {
		t.Errorf("no folder: used %v", got)
	}
}

func TestChanges(t *testing.T) {
	log := func(t *testing.T, dir string) *wal.Log {
		t.Helper()
		if err := os.MkdirAll(dir, 0o700); err != nil {
			t.Fatal(err)
		}
		l, err := wal.Open(filepath.Join(dir, WALDir), wal.Options{})
		if err != nil {
			t.Fatal(err)
		}
		return l
	}
	add := func(t *testing.T, l *wal.Log) wal.Location {
		t.Helper()
		loc, err := l.Append(t.Context(), wal.Header{Type: 3}, []byte("change"))
		if err == nil {
			err = l.Sync(t.Context())
		}
		if err != nil {
			t.Fatal(err)
		}
		return loc
	}
	for _, c := range []struct {
		name string
		make func(t *testing.T, dir string)
		want maybe.Bool
	}{
		{"nothing", func(*testing.T, string) {}, maybe.No},
		{"a new folder", func(t *testing.T, dir string) { write(t, dir, UnsentFile, "") }, maybe.No},
		{"an empty log", func(t *testing.T, dir string) { log(t, dir).Close() }, maybe.No},
		{"a change", func(t *testing.T, dir string) {
			l := log(t, dir)
			add(t, l)
			l.Close()
		}, maybe.Yes},
		{"an uploaded one", func(t *testing.T, dir string) {
			l := log(t, dir)
			if err := l.Release(add(t, l).Seq); err != nil {
				t.Fatal(err)
			}
			l.Close()
		}, maybe.No},
		{"mounted", func(t *testing.T, dir string) {
			l := log(t, dir)
			t.Cleanup(func() { l.Close() })
		}, maybe.Unknown},
		{"not a log", func(t *testing.T, dir string) { write(t, dir, WALDir, "x") }, maybe.Unknown},
		{"a damaged log", func(t *testing.T, dir string) { write(t, dir, OldWALPrefix+"2026-12-25/x", "") }, maybe.Yes},
		{"a repair that was killed", func(t *testing.T, dir string) { write(t, dir, NewWALPrefix+"1/x", "") }, maybe.Yes},
		{"something saved", func(t *testing.T, dir string) { write(t, dir, SavedDir+"/x", "") }, maybe.Yes},
	} {
		t.Run(c.name, func(t *testing.T) {
			dir := filepath.Join(t.TempDir(), "photos-1")
			c.make(t, dir)
			if got := Changes(dir); got != c.want {
				t.Errorf("%v, want %v", got, c.want)
			}
		})
	}
}

func TestList(t *testing.T) {
	state := t.TempDir()
	if got, err := List(state); err != nil || got != nil {
		t.Errorf("without any: %v, %v", got, err)
	}
	write(t, Drives(state), "a-1/"+DriveFile, `{"format":1,"space":"a","bucket":"b","log_id":"00112233445566778899aabbccddeeff"}`)
	write(t, Drives(state), "c-3/"+DriveFile, "{")
	write(t, Drives(state), "my-music-2/"+UnsentFile, "") // killed before it could write more
	write(t, Drives(state), "file", "")
	got, err := List(state)
	if err != nil || len(got) != 3 {
		t.Fatalf("%+v, %v", got, err)
	}
	if f := got[0]; f.Space != "a" || f.Bucket != "b" || f.Err != nil || f.Unsent != maybe.No || f.ID() != "1" {
		t.Errorf("%+v", f)
	}
	if f := got[1]; f.Space != "c" || f.Err == nil || f.Unsent != maybe.No {
		t.Errorf("%+v", f)
	}
	if f := got[2]; f.Space != "my-music" || f.Err == nil || f.Unsent != maybe.Yes || f.ID() != "2" {
		t.Errorf("%+v", f)
	}
}

func TestForget(t *testing.T) {
	for _, c := range []struct {
		name    string
		file    string // beside those of every folder, or instead of one
		data    string
		deletes bool
	}{
		{"nothing waits", "", "", true},
		{"nothing waited at the end", StatusFile, `{"pending":0}`, true},
		{"mark", UnsentFile, "", false},
		{"unreadable log", WALDir, "", false},
		{"damaged log", OldWALPrefix + "1/x", "", false},
		{"saved", SavedDir + "/x", "", false},
		{"newer", DriveFile, `{"format":2,"bucket":"b","space":"photos"}`, false},
		{"damaged drive file", DriveFile, "{}", false},
		{"changes at the end", StatusFile, `{"pending":3}`, false},
		{"nobody knew at the end", StatusFile, "{}", false},
		{"damaged status", StatusFile, "", false},
	} {
		t.Run(c.name, func(t *testing.T) {
			state := t.TempDir()
			dir := filepath.Join(Drives(state), "photos-1")
			write(t, dir, DriveFile, `{"format":1,"bucket":"b","space":"photos"}`)
			write(t, Forgotten(state), deleting+"earlier/x", "")
			write(t, Forgotten(state), "kept/x", "")
			if c.file != "" {
				write(t, dir, c.file, c.data)
			}
			moved, err := Forget(state, dir, false)
			_, gone := os.Stat(dir)
			if c.deletes {
				left, _ := os.ReadDir(Forgotten(state))
				if err != nil || moved != "" || !errors.Is(gone, os.ErrNotExist) || len(left) != 1 || left[0].Name() != "kept" {
					t.Errorf("%q, %v, folder %v, left %v", moved, err, gone, left)
				}
				return
			}
			if !errors.Is(err, ErrUnsent) || gone != nil {
				t.Fatalf("%v, folder: %v", err, gone)
			}
			if moved, err = Forget(state, dir, true); err != nil {
				t.Fatal(err)
			}
			if _, err := os.Stat(filepath.Join(moved, c.file)); err != nil || filepath.Dir(moved) != Forgotten(state) {
				t.Errorf("moved to %q: %v", moved, err)
			}
			if _, err := os.Stat(dir); !errors.Is(err, os.ErrNotExist) {
				t.Errorf("still there: %v", err)
			}
		})
	}
	state := t.TempDir()
	write(t, state, "other/x", "")
	if _, err := Forget(state, filepath.Join(state, "other"), false); err == nil {
		t.Error("deleted a folder that is not that of a drive")
	}
}

// Whoever moves a folder with changes must learn where it is, whatever happens.
func TestForgetSaysWhere(t *testing.T) {
	defer func(f func(string) error) { syncDir = f }(syncDir)
	broken := errors.New("the disk is on fire")
	syncDir = func(string) error { return broken }
	state := t.TempDir()
	dir := filepath.Join(Drives(state), "photos-1")
	write(t, dir, UnsentFile, "")
	moved, err := Forget(state, dir, true)
	if _, there := os.Stat(filepath.Join(moved, UnsentFile)); !errors.Is(err, broken) || moved == "" || there != nil {
		t.Errorf("moved to %q, %v; %v", moved, err, there)
	}
	if moved, err = Forget(state, dir, true); err == nil || moved != "" { // it is not there any more
		t.Errorf("moved to %q, %v", moved, err)
	}
}
