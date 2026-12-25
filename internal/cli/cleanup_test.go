package cli

import (
	"encoding/json"
	"math/rand/v2"
	"net/http"
	"path/filepath"
	"strings"
	"testing"

	"github.com/tejaswankalluri/open-spacefs/internal/checkpoint"
	"github.com/tejaswankalluri/open-spacefs/internal/collector"
	"github.com/tejaswankalluri/open-spacefs/internal/drive"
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
	if sum := r.Used + r.Unneeded + r.HalfEmpty + r.Unknown + r.Lists; sum != r.Total {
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

func TestCleanup(t *testing.T) {
	w := newWorld(t)
	st := w.filled()
	if r := w.room(); !r.Late || r.Unneeded != 0 || r.Used < 5_300_000 {
		t.Errorf("before a checkpoint: %+v", r)
	}
	w.run(ExitOK, []string{"cleanup", "photos"}, "deleted or changed lately may still count as used")

	if _, _, err := checkpoint.Write(t.Context(), st, checkpoint.WriteOptions{}); err != nil {
		t.Fatal(err)
	}
	before := w.bucket.Counts()
	r := w.room()
	if r.Late || r.Deletes || !about(r.Used, 1_500_000) || !about(r.Unneeded, 2_300_000) || r.HalfEmpty < 1_400_000 || r.HalfEmpty > 1_900_000 || r.Unknown != 0 || r.Lists == 0 {
		t.Errorf("%+v", r)
	}
	text := w.run(ExitOK, []string{"cleanup", "photos"}, "photos takes ", " in the bucket:", "1.5 MB  used by files", "2.3 MB  left over from deleted",
		" MB  left over too", "does not delete anything from the bucket yet", "less than 1 % of that")
	for _, no := range []string{"lately", "interrupted", "not from ospacefs"} {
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
	w.run(ExitOK, []string{"cleanup", "photos"}, "5.0 kB  from uploads that were interrupted", "1 object in the folder of the drive")
}

func TestCleanupCannotTell(t *testing.T) {
	w := newWorld(t)
	w.run(ExitRuntime, []string{"cleanup", "photos"}, `no drive with the name "photos"`, "ospacefs create photos")
	w.run(ExitUsage, []string{"cleanup", "../x"})
	w.bucket.Put("spaces/old/files/x.manifest.json", []byte("{}"))
	w.run(ExitRuntime, []string{"cleanup", "old"}, "drive of the old format")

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
	w.run(ExitRuntime, []string{"cleanup", "photos"}, "is missing in the bucket", "\n  keep", "Do not delete anything")
}
