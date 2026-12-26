package cli

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"math/rand/v2"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/tejaswankalluri/open-spacefs/internal/checkpoint"
	"github.com/tejaswankalluri/open-spacefs/internal/collector"
	"github.com/tejaswankalluri/open-spacefs/internal/control"
	"github.com/tejaswankalluri/open-spacefs/internal/drive"
	"github.com/tejaswankalluri/open-spacefs/internal/localstate"
	"github.com/tejaswankalluri/open-spacefs/internal/messages"
	"github.com/tejaswankalluri/open-spacefs/internal/metalog"
	"github.com/tejaswankalluri/open-spacefs/internal/pack"
	"github.com/tejaswankalluri/open-spacefs/internal/store"
)

// filled makes the drive photos, on another computer than that of w, and returns its store.
// It has the file keep, 1.5 MB, which was twice as long before, so half of its pack is not
// used any more. The file gone, 2.3 MB, is deleted.
func (w *world) filled() checkpoint.Store {
	w.t.Helper()
	ok := func(err error) {
		w.t.Helper()
		if err != nil {
			w.t.Fatal(err)
		}
	}
	b, err := store.OpenS3(w.bucket.Storage(""))
	ok(err)
	w.t.Cleanup(func() { b.Close() })
	_, err = metalog.CreateRoot(w.t.Context(), b, "photos")
	ok(err)
	d, err := drive.Open(w.t.Context(), drive.Config{Backend: b, Space: "photos", Dir: w.t.TempDir(), CacheDir: w.t.TempDir()})
	ok(err)
	defer d.Close(w.t.Context())
	save := func(name string, size int) *drive.Handle {
		data := make([]byte, size)
		_, _ = rand.NewChaCha8([32]byte{byte(size)}).Read(data)
		_, h, err := d.Create(w.t.Context(), drive.RootID, name, 0o644, drive.Flags{})
		ok(err)
		_, err = h.WriteAt(w.t.Context(), data, 0)
		ok(err)
		ok(h.Sync(w.t.Context()))
		return h
	}
	h := save("keep", 3_000_000)
	defer h.Close()
	ok(d.Flush(w.t.Context()))
	ok(h.Truncate(w.t.Context(), 1_500_000))
	ok(h.Sync(w.t.Context()))
	ok(d.Flush(w.t.Context()))
	gone := save("gone", 2_300_000)
	ok(gone.Close())
	ok(d.Flush(w.t.Context()))
	ok(d.Remove(w.t.Context(), drive.RootID, "gone", false))
	ok(d.Flush(w.t.Context()))
	return checkpoint.Store{Backend: b, Space: "photos"}
}

func (w *world) room() (r room) {
	w.t.Helper()
	if err := json.Unmarshal([]byte(w.run(ExitOK, []string{"--json", "cleanup", "photos"})), &r); err != nil {
		w.t.Fatal(err)
	}
	if sum := r.Used + r.Unneeded + r.HalfEmpty + r.Unknown + r.Lists + r.OldLists + r.Log + r.OldLog; sum != r.Total {
		w.t.Errorf("the parts are %d together, not %d: %+v", sum, r.Total, r)
	}
	var all int64
	for _, k := range w.bucket.Keys("spaces/photos/v3/") {
		if o, _, _ := w.bucket.Get(k); k != metalog.RootKey("photos") {
			all += o.Size
		}
	}
	if all != r.Total {
		w.t.Errorf("total %d, but the bucket has %d", r.Total, all)
	}
	return r
}

func about(n, want int64) bool { return n >= want && n < want+want/50+2000 }

// What nothing needs in the packs of the lists is left over, but a little is not worth a line.
func TestOldLists(t *testing.T) {
	for _, c := range []struct {
		live       int64
		want, none string
	}{
		{3e6, "7.0 MB  left over in the lists of files", "10.0 MB"},
		{9_500_000, "10.0 MB  lists of files", "left over in the lists"},
	} {
		r := roomOf(&collector.Plan{Space: "photos", Total: 10e6, Packs: []collector.Pack{{Object: true, Size: 10e6, Live: c.live, Reason: collector.Own}}})
		r.Cleanup = new(control.Cleanup)
		if r.Lists != c.live || r.Lists+r.OldLists != r.Total {
			t.Errorf("%+v", r)
		}
		var out bytes.Buffer
		r.print(&Context{Globals: &Globals{}, Stdout: &out})
		_, text, _ := strings.Cut(out.String(), "in the bucket:")
		if !strings.Contains(text, c.want) || strings.Contains(text, c.none) {
			t.Errorf("%d in use: %s", c.live, text)
		}
	}
}

func TestCleanup(t *testing.T) {
	w := newWorld(t)
	st := w.filled()
	if r := w.room(); !r.Late || !r.Since.IsZero() || r.Unneeded != 0 || r.Used < 5_300_000 {
		t.Errorf("before a checkpoint: %+v", r)
	}
	w.run(ExitOK, []string{"cleanup", "photos"}, "used by files, or by files that were deleted or changed\n", "deleted or changed so far still counts as used", "ospacefs mount photos")

	if _, _, err := checkpoint.Write(t.Context(), st, checkpoint.WriteOptions{}); err != nil {
		t.Fatal(err)
	}
	before := w.bucket.Counts()
	r := w.room()
	if r.Late || r.Deletes || !about(r.Used, 1_500_000) || !about(r.Unneeded, 2_300_000) || r.HalfEmpty < 1_400_000 || r.HalfEmpty > 1_900_000 || r.Unknown != 0 || r.Lists == 0 || r.Log == 0 || r.OldLog == 0 {
		t.Errorf("%+v", r)
	}
	text := w.run(ExitOK, []string{"cleanup", "photos"}, "photos takes ", " in the bucket:", "1.5 MB  used by files", "2.3 MB  left over from deleted",
		" MB  left over too", "as the cleanup is off", "ospacefs cleanup photos --on", "less than 1 % of that")
	for _, no := range []string{"still counts as used", "interrupted", "not from ospacefs"} {
		if strings.Contains(text, no) {
			t.Errorf("%q in: %s", no, text)
		}
	}
	for method, n := range w.bucket.Counts() {
		if n != before[method] && method != http.MethodGet && method != http.MethodHead && method != "LIST" {
			t.Errorf("%d %s", n-before[method], method)
		}
	}
	if left, _ := filepath.Glob(filepath.Join(w.state, "drives", "*")); len(left) > 0 {
		t.Errorf("it has made %v", left)
	}

	// An upload without an end, and something that is not from ospacefs.
	w.bucket.Put(pack.Key("photos", pack.NewID()), make([]byte, 5000))
	w.bucket.Put(pack.KeyPrefix("photos")+"holiday.jpg", nil)
	if r := w.room(); r.Unknown != 5000 || r.Foreign != 1 {
		t.Errorf("%+v", r)
	}
	w.run(ExitOK, []string{"cleanup", "photos"}, "5.0 kB  from uploads that were interrupted", "Not counted, as not from ospacefs: 1 object")
}

func TestCleanupCannotTell(t *testing.T) {
	w := newWorld(t)
	w.run(ExitRuntime, []string{"cleanup", "photos"}, `no space with the name "photos"`, "ospacefs create photos")
	w.run(ExitUsage, []string{"cleanup", "../x"})
	w.bucket.Put("spaces/old/files/x.manifest.json", []byte("{}"))
	w.run(ExitRuntime, []string{"cleanup", "old"}, "space of the old format")

	st := w.filled()
	key := metalog.RootKey("photos")
	_, first, _ := w.bucket.Get(key)
	if _, _, err := checkpoint.Write(t.Context(), st, checkpoint.WriteOptions{}); err != nil {
		t.Fatal(err)
	}
	_, second, _ := w.bucket.Get(key)
	plan, _, err := collector.Sweep(t.Context(), collector.Config{Store: st}, nil)
	if err != nil {
		t.Fatal(err)
	}

	// There is another checkpoint each time.
	n := 0
	w.bucket.Before = func(_ http.ResponseWriter, r *http.Request, k string) bool {
		if k == key && r.Method == http.MethodGet {
			w.bucket.Put(key, [][]byte{first, second}[n%2])
			n++
		}
		return false
	}
	w.run(ExitRuntime, []string{"cleanup", "photos"}, "changing too fast", "Try again")
	w.bucket.Before = nil
	w.bucket.Put(key, second)

	for _, x := range plan.Packs {
		if x.Reason == collector.Used {
			w.bucket.Delete(pack.Key("photos", x.ID))
		}
	}
	w.run(ExitRuntime, []string{"cleanup", "photos"}, "is missing in the bucket", "\n  \"keep\"", "Do not delete anything")
}

// What the daemon says about the checkpoint only changes the advice.
func TestCleanupMounted(t *testing.T) {
	for name, c := range map[string]struct {
		reply control.Reply
		want  string
	}{
		"made":          {control.Reply{Result: []byte(`{}`), End: true}, "Run this again in a few minutes"},
		"too soon":      {control.Reply{Result: []byte(`{"wait":30000000000}`), End: true}, "Run this again in 31 s"},
		"other version": {control.Reply{Error: &messages.OtherVersion("photos").Message, End: true}, "could not write its new list of files: \"photos\" was mounted by another version"},
		"it ends":       {control.Reply{}, "did not answer"},
	} {
		t.Run(name, func(t *testing.T) {
			w := newWorld(t)
			w.filled()
			w.daemon(scenario{Replies: map[string][]control.Reply{control.CallCheckpoint: {c.reply}}})
			w.mount()
			w.run(ExitOK, []string{"cleanup", "photos"}, " MB  used by files", c.want)
			if n := w.noted(); !slices.Contains(n, "call checkpoint 0s") {
				t.Errorf("the daemon got %q", n)
			}
		})
	}
}

// Each save of a small file leaves one more version in the log.
func TestCleanupSmallFile(t *testing.T) {
	w := newWorld(t)
	b, err := store.OpenS3(w.bucket.Storage(""))
	if err != nil {
		t.Fatal(err)
	}
	defer b.Close()
	if _, err := metalog.CreateRoot(t.Context(), b, "photos"); err != nil {
		t.Fatal(err)
	}
	w.run(ExitOK, []string{"cleanup", "photos"}, "photos is empty")
	d, err := drive.Open(t.Context(), drive.Config{Backend: b, Space: "photos", Dir: t.TempDir(), CacheDir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close(context.Background())
	_, h, err := d.Create(t.Context(), drive.RootID, "note", 0o644, drive.Flags{})
	if err != nil {
		t.Fatal(err)
	}
	defer h.Close()
	const size, saves = 60_000, 10
	data := make([]byte, size)
	for i := range saves {
		_, _ = rand.NewChaCha8([32]byte{byte(i)}).Read(data)
		_, err := h.WriteAt(t.Context(), data, 0)
		if err := errors.Join(err, h.Sync(t.Context()), d.Flush(t.Context())); err != nil {
			t.Fatal(err)
		}
	}
	if r := w.room(); r.Log < saves*size || r.OldLog != 0 {
		t.Errorf("before a checkpoint: %+v", r)
	}
	w.run(ExitOK, []string{"cleanup", "photos"}, "log of the latest changes, with small files in it")
	if _, _, err := checkpoint.Write(t.Context(), checkpoint.Store{Backend: b, Space: "photos"}, checkpoint.WriteOptions{}); err != nil {
		t.Fatal(err)
	}
	if r := w.room(); r.OldLog < (saves-1)*size || r.Log > size+5000 || r.Used+r.Lists < size || r.Used+r.Lists > size+5000 {
		t.Errorf("after a checkpoint: %+v", r)
	}
	w.run(ExitOK, []string{"cleanup", "photos"}, "left over from the log of changes, which has earlier versions of small files")
}

func TestCleanupSwitch(t *testing.T) {
	w := newWorld(t)
	w.filled()
	// This computer has never had it.
	for _, do := range []string{"--on", "--off", "--take", "--seen=x", "--clear-alarm=x"} {
		w.run(ExitRuntime, []string{"cleanup", "photos", do}, "is not mounted on this computer")
	}
	w.run(ExitUsage, []string{"cleanup", "photos", "--on", "--off"})

	// It has, but it is not mounted.
	dir := w.put(localstate.DriveFile, `{"format": 1, "bucket": "b", "space": "photos"}`)
	saved := func() string {
		data, _ := os.ReadFile(filepath.Join(dir, localstate.CleanupFile))
		return string(data)
	}
	w.run(ExitOK, []string{"cleanup", "photos", "--on"}, "The cleanup of photos is on", "after about 16 days", "ospacefs cleanup photos --off")
	if !strings.Contains(saved(), "true") {
		t.Errorf("saved: %s", saved())
	}
	w.run(ExitOK, []string{"cleanup", "photos"}, "Cleanup of the bucket: on, while the space is mounted")
	w.run(ExitRuntime, []string{"cleanup", "photos", "--take"}, "is not mounted on this computer")
	w.run(ExitOK, []string{"--json", "cleanup", "photos", "--off"}, `"on": false`)
	if !strings.Contains(saved(), "false") {
		t.Errorf("saved: %s", saved())
	}

	// It is mounted: only the daemon is asked.
	now := control.Status{Space: "photos", Cleanup: &control.Cleanup{
		On: true, Known: true, Last: time.Now(), Waiting: 3e9, NextBytes: 2e9, Next: time.Now().Add(48 * time.Hour), Freed: 1e9,
	}}
	data, err := json.Marshal(now)
	if err != nil {
		t.Fatal(err)
	}
	replies := map[string][]control.Reply{control.CallCheckpoint: {{Result: []byte(`{}`), End: true}}}
	for _, call := range []string{control.CallStatus, control.CallCleanupOn, control.CallCleanupOff, control.CallCleanupTake, control.CallCleanupSeen, control.CallClearAlarm} {
		replies[call] = []control.Reply{{}, {Result: data, End: true}}
	}
	w.daemon(scenario{Replies: replies})
	w.mount()
	for _, x := range [][3]string{
		{"--on", control.CallCleanupOn, "The cleanup of photos is on"},
		{"--off", control.CallCleanupOff, "is off"},
		{"--take", control.CallCleanupTake, "This computer cleans up photos"},
		{"--seen=abc", control.CallCleanupSeen, "does not show"},
		{"--clear-alarm=abc", control.CallClearAlarm, "is allowed again"},
	} {
		w.run(ExitOK, []string{"cleanup", "photos", x[0]}, x[2])
		if n := w.noted(); !slices.Contains(n, "call "+x[1]+" 0s") {
			t.Errorf("%s: the daemon got %q", x[0], n)
		}
	}
	if !strings.Contains(saved(), "false") {
		t.Error("a command has changed the file of a mounted drive")
	}
	w.run(ExitOK, []string{"cleanup", "photos"}, "It looks about once a day, the last time on ", " on, 2.0 GB go", "Freed so far: 1.0 GB")
	w.run(ExitOK, []string{"status", "photos"}, "3.0 GB were waiting to be deleted. From about ", " on, 2.0 GB go")

	// The configuration names another bucket since the mount.
	t.Setenv("SPACEFS_BUCKET", "another")
	w.noted()
	w.run(ExitRuntime, []string{"cleanup", "photos", "--now", "--yes"}, "is mounted from another bucket")
	if n := w.noted(); slices.Contains(n, "call "+control.CallCleanupNow+" 0s") {
		t.Errorf("the daemon got %q", n)
	}
}

// TestCleanupNowText: --now never sounds as if all is done while something is left.
func TestCleanupNowText(t *testing.T) {
	for _, x := range []struct {
		freed, waiting int64
		want, not      string
	}{
		{0, 8e6, "Nothing was freed now.\n8.0 MB are left over and will be deleted within about 16 days. Most of it can go after about 4 days", "Nothing else"},
		{3e6, 8e6, "Freed: 3.0 MB\n8.0 MB are left over", "Nothing"},
		{3e6, 0, "Freed: 3.0 MB\nNothing else is waiting to be deleted", "left over"},
		{0, 0, "Nothing was freed now.\nNothing else is waiting to be deleted", "left over"},
	} {
		var out bytes.Buffer
		c := &CleanupCmd{Drive: "photos", Now: true}
		if err := c.changed(&Context{Globals: &Globals{}, Stdout: &out}, &control.Cleanup{On: true, FreedNow: x.freed, Waiting: x.waiting}); err != nil {
			t.Fatal(err)
		}
		if got := out.String(); !strings.Contains(got, x.want) || strings.Contains(got, x.not) {
			t.Errorf("freed %d, %d waiting: %s", x.freed, x.waiting, got)
		}
	}
}

func TestCleanupText(t *testing.T) {
	at := time.Date(2026, 12, 26, 12, 0, 0, 0, time.Local)
	for want, c := range map[string]control.Cleanup{
		"off":                            {Known: true, Last: at, Waiting: 1},
		"on, while the space is mounted": {On: true},
		"on, has not looked yet":         {On: true, Known: true},
		"on, looking right now":          {On: true, Known: true, Running: true},
		"stopped, as something was wrong. See: ospacefs status":                                                                         {On: true, Known: true, Alarm: "x", Last: at},
		"on, but another computer does it, at least until 26 Dec":                                                                       {On: true, Known: true, Elsewhere: at},
		"on. At the last look, on 26 Dec 12:00, nothing was waiting to be deleted":                                                      {On: true, Known: true, Last: at},
		"on. At the last look, on 26 Dec 12:00, 5.0 kB were waiting to be deleted. The last time it did not get to the end: no network": {On: true, Known: true, Last: at, Waiting: 5000, Error: "no network"},
	} {
		if got := cleanupText(&c, false); got != want {
			t.Errorf("%+v: %q, want %q", c, got, want)
		}
	}
}
