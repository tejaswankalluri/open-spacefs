package daemon

import (
	"bytes"
	"errors"
	"math/rand/v2"
	"os"
	"path/filepath"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	"github.com/tejaswankalluri/open-spacefs/internal/collector"
	"github.com/tejaswankalluri/open-spacefs/internal/drive"
	"github.com/tejaswankalluri/open-spacefs/internal/localstate"
	"github.com/tejaswankalluri/open-spacefs/internal/store/s3test"
)

// aged is a daemon whose clock, and that of the bucket, can be moved.
type aged struct {
	*daemon
	t      *testing.T
	bucket *s3test.Server
	ahead  atomic.Int64
	hours  int
}

func (a *aged) now() time.Time { return time.Now().Add(time.Duration(a.ahead.Load())) }

func newAged(t *testing.T) *aged { return newAgedAbove(t, 0) }

// newAgedAbove has another limit from which on the oldest goes earlier. 0 is the usual one.
func newAgedAbove(t *testing.T, full int64) *aged {
	a := &aged{t: t, bucket: s3test.New(t, "")}
	a.bucket.Now = a.now
	a.daemon = newDaemonOf(t, a.bucket, func(c *drive.Config) {
		c.Collector = func(o *collector.Options) { o.Clock, o.Rules.Full = a.now, full }
	})
	return a
}

func (a *aged) save(name string, size int) (data []byte) {
	a.t.Helper()
	data = make([]byte, size)
	_, _ = rand.NewChaCha8([32]byte{byte(size)}).Read(data)
	_, h, err := a.drive.Create(a.t.Context(), drive.RootID, name, 0o644, drive.Flags{})
	if err != nil {
		a.t.Fatal(err)
	}
	if _, err := h.WriteAt(a.t.Context(), data, 0); err != nil {
		a.t.Fatal(err)
	}
	if err := h.Close(); err != nil {
		a.t.Fatal(err)
	}
	a.flush()
	return data
}

func (a *aged) flush() {
	a.t.Helper()
	if err := a.drive.Flush(a.t.Context()); err != nil {
		a.t.Fatal(err)
	}
}

func (a *aged) stored() (sum int64) {
	for _, k := range a.bucket.Keys("spaces/photos/v3/packs/") {
		o, _, _ := a.bucket.Get(k)
		sum += o.Size
	}
	return sum
}

// pass lets the time go on, and does what cleanUp does. With passOn only while the computer
// is on.
func (a *aged) pass(d time.Duration) { a.passOn(d, always) }

func (a *aged) passOn(d time.Duration, on func(hour int) bool) {
	a.t.Helper()
	for ; d > 0; d -= time.Hour {
		a.ahead.Add(int64(time.Hour))
		a.hours++
		if clean, _ := a.clean.isOn(); !clean || !on(a.hours) {
			continue
		}
		if _, due, err := a.drive.CollectorStatus(); err != nil {
			a.t.Fatal(err)
		} else if due {
			if _, err := a.collect(a.t.Context(), collector.Order{Act: true}); err != nil {
				a.t.Fatal(err)
			}
		}
	}
}

func always(int) bool { return true }

// mustHave reads a file as another computer does, which has nothing of the drive yet.
func (a *aged) mustHave(name string, want []byte) {
	a.t.Helper()
	d, err := drive.Open(a.t.Context(), drive.Config{Backend: a.Backend, Space: "photos", Dir: a.t.TempDir(), CacheDir: a.t.TempDir()})
	if err != nil {
		a.t.Fatal(err)
	}
	defer d.Close(a.t.Context())
	at, err := d.Lookup(a.t.Context(), drive.RootID, name)
	if err != nil {
		a.t.Fatal(err)
	}
	h, err := d.OpenFile(a.t.Context(), at.ID, drive.Flags{})
	if err != nil {
		a.t.Fatal(err)
	}
	defer h.Close()
	got := make([]byte, len(want)+1)
	n, err := h.ReadAt(a.t.Context(), got, 0)
	if !bytes.Equal(got[:n], want) {
		a.t.Errorf("%s: %d bytes that are not as they were saved, %v", name, n, err)
	}
}

const day = 24 * time.Hour

// The texts of the command promise these times. The file is deleted at several times
// after the last sweep, on a drive on which nothing else happens.
func TestDeletedFileGoes(t *testing.T) {
	const size = 3_000_000
	for _, c := range []struct {
		name       string
		on         func(hour int) bool
		full       int64   // the size of the drive above which it goes earlier
		least      float64 // days, as are the next ones
		after, now float64 // the longest until it is gone, and until --now could do it
		hours      []int
	}{
		{"always on", always, 0, 14, 16.1, 4, []int{1, 6, 23}},
		{"too full", always, 1000, 7, 9.1, 4, []int{6}},
		{"8 hours a day", func(h int) bool { return h%24 < 8 }, 0, 14, 16.1, 4, []int{6}},
		{"every other day", func(h int) bool { return h%48 < 10 }, 0, 14, 20.1, 7, []int{1}},
		{"one day a week", func(h int) bool { return h%168 < 10 }, 0, 14, 35.1, 21, []int{1}},
	} {
		t.Run(c.name, func(t *testing.T) {
			for _, h := range c.hours {
				a := newAgedAbove(t, c.full)
				if err := a.switchCleanup(true); err != nil {
					t.Fatal(err)
				}
				keep := a.save("keep", 1_000_000)
				a.save("gone", size)
				a.passOn(21*day+time.Duration(h)*time.Hour, c.on)
				if err := a.drive.Remove(t.Context(), drive.RootID, "gone", false); err != nil {
					t.Fatal(err)
				}
				a.flush()
				was := a.bucket.Keys("spaces/photos/v3/packs/")
				i := slices.IndexFunc(was, func(k string) bool { o, _, _ := a.bucket.Get(k); return o.Size > size })
				now, hours := 0, 0
				for ; len(a.bucket.Keys(was[i])) > 0; hours++ {
					if hours > 100*24 {
						t.Fatal("it does not go")
					}
					a.passOn(time.Hour, c.on)
					if s, _, _ := a.drive.CollectorStatus(); now == 0 && s.Last.AtOnce >= size {
						now = hours + 1
					}
				}
				if after, now := float64(hours)/24, float64(now)/24; after < c.least || after > c.after || now < 2 || now > c.now {
					t.Errorf("deleted at hour %d: gone after %.1f days, and --now could do it after %.1f", h, after, now)
				}
				if st := a.status(); st.Cleanup.Freed < size || st.Cleanup.Waiting > 100_000 || st.Cleanup.Error != "" || len(st.NeedsYou) > 0 {
					t.Errorf("in the end: %+v, %v", st.Cleanup, st.NeedsYou)
				}
				a.mustHave("keep", keep)
			}
		})
	}
}

// With the short wait it goes after some days, but not at once.
func TestDeletedFileGoesNow(t *testing.T) {
	a := newAged(t)
	if err := a.switchCleanup(true); err != nil {
		t.Fatal(err)
	}
	keep := a.save("keep", 1_000_000)
	a.save("gone", 3_000_000)
	a.pass(2 * day)
	if err := a.drive.Remove(t.Context(), drive.RootID, "gone", false); err != nil {
		t.Fatal(err)
	}
	a.flush()
	now := func() (freed int64) {
		t.Helper()
		rep, err := a.collect(t.Context(), collector.Order{Act: true, AtOnce: true})
		if err != nil {
			t.Fatal(err)
		}
		if c := a.status().Cleanup; !c.Next.IsZero() {
			t.Errorf("it promises something for %v", c.Next)
		}
		return rep.Freed
	}
	if n := now(); n > 100_000 || a.stored() < 4_000_000 {
		t.Fatalf("freed at once: %d", n)
	}
	a.pass(5 * day)
	if a.stored() < 4_000_000 {
		t.Fatal("it is gone without a command")
	}
	if c := a.status().Cleanup; c.AtOnce < 3_000_000 || c.Next.IsZero() {
		t.Errorf("after 5 days: %+v", c)
	}
	if n := now(); n < 3_000_000 || a.stored() > 1_100_000 {
		t.Errorf("freed %d, %d are left", n, a.stored())
	}
	a.mustHave("keep", keep)
}

// Nothing goes while the cleanup is off.
func TestDeletedFileStays(t *testing.T) {
	a := newAged(t)
	a.save("gone", 3_000_000)
	if err := a.drive.Remove(t.Context(), drive.RootID, "gone", false); err != nil {
		t.Fatal(err)
	}
	a.flush()
	a.pass(5 * day)
	for _, on := range []bool{true, false} {
		if err := a.switchCleanup(on); err != nil {
			t.Fatal(err)
		}
		a.pass(10 * day)
	}
	a.pass(30 * day)
	if n := a.stored(); n < 3_000_000 {
		t.Errorf("%d bytes are left", n)
	}
	if _, err := a.collect(t.Context(), collector.Order{Act: true, AtOnce: true}); !errors.Is(err, errCleanupOff) {
		t.Errorf("--now: %v", err)
	}
}

// A broken memory of the collector is a line in status, and the drive works.
func TestCollectorCannotOpen(t *testing.T) {
	d := newDaemonOf(t, s3test.New(t, ""), func(c *drive.Config) {
		if err := os.MkdirAll(filepath.Join(c.Dir, localstate.CollectorFile, "x"), 0o700); err != nil {
			t.Fatal(err)
		}
	})
	a := &aged{t: t, daemon: d}
	a.save("file", 100_000)
	if err := d.switchCleanup(true); err != nil {
		t.Fatal(err)
	}
	if c := d.status().Cleanup; !c.On || c.Known || c.Error == "" {
		t.Errorf("%+v", c)
	}
	if _, err := d.collect(t.Context(), collector.Order{Act: true}); err == nil {
		t.Error("no error")
	}
}

func TestNoCheckpointText(t *testing.T) {
	d := newDaemon(t)
	if m := d.noCheckpoint(drive.ErrRepairing); m.Code != "unusable" {
		t.Errorf("%+v", m)
	}
}
