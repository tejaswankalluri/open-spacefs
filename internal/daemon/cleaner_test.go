package daemon

import (
	"bytes"
	"math/rand/v2"
	"sync/atomic"
	"testing"
	"time"

	"github.com/tejaswankalluri/open-spacefs/internal/collector"
	"github.com/tejaswankalluri/open-spacefs/internal/drive"
	"github.com/tejaswankalluri/open-spacefs/internal/store/s3test"
)

// aged is a daemon whose clock, and that of the bucket, can be moved.
type aged struct {
	*daemon
	t      *testing.T
	bucket *s3test.Server
	ahead  atomic.Int64
}

func (a *aged) now() time.Time { return time.Now().Add(time.Duration(a.ahead.Load())) }

func newAged(t *testing.T) *aged {
	a := &aged{t: t, bucket: s3test.New(t, "")}
	a.bucket.Now = a.now
	a.daemon = newDaemonOf(t, a.bucket, func(c *drive.Config) {
		c.Collector = func(o *collector.Options) { o.Clock = a.now }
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

// pass lets the time go on, and does what cleanUp does.
func (a *aged) pass(d time.Duration) {
	a.t.Helper()
	const step = 6 * time.Hour
	for ; d > 0; d -= step {
		a.ahead.Add(int64(step))
		if on, _ := a.clean.isOn(); !on {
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

// A deleted file leaves the bucket after about 3 weeks, if the cleanup is on, and nothing
// else does. This is also a drive on which nothing else happens in all that time.
func TestDeletedFileGoes(t *testing.T) {
	a := newAged(t)
	keep := a.save("keep", 1_000_000)
	a.save("gone", 3_000_000)
	if err := a.drive.Remove(t.Context(), drive.RootID, "gone", false); err != nil {
		t.Fatal(err)
	}
	a.flush()

	a.pass(30 * day)
	if n := a.stored(); n < 4_000_000 {
		t.Fatalf("%d bytes are left, although the cleanup is off", n)
	}
	if err := a.switchCleanup(true); err != nil {
		t.Fatal(err)
	}
	a.pass(15 * day)
	if n := a.stored(); n < 4_000_000 {
		t.Fatalf("%d bytes are left after 15 days", n)
	}
	st := a.status()
	if c := st.Cleanup; c.Waiting < 3_000_000 || c.NextBytes < 3_000_000 || c.Next.Sub(a.now()) > 4*day || c.Freed != 0 || c.Error != "" || c.Elsewhere != (time.Time{}) || len(st.NeedsYou) > 0 {
		t.Errorf("after 15 days: %+v, %v", c, st.NeedsYou)
	}
	a.pass(5 * day)
	if n := a.stored(); n < 1_000_000 || n > 1_100_000 {
		t.Errorf("%d bytes are left after 20 days", n)
	}
	a.pass(day) // what status shows is from before the last sweep has deleted
	st = a.status()
	if c := st.Cleanup; c.Waiting > 100_000 || c.Freed < 3_000_000 || c.Error != "" || len(st.NeedsYou) > 0 {
		t.Errorf("after 21 days: %+v, %v", c, st.NeedsYou)
	}
	a.mustHave("keep", keep)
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
		freed, err := a.collect(t.Context(), collector.Order{Act: true, AtOnce: true})
		if err != nil {
			t.Fatal(err)
		}
		if c := a.status().Cleanup; !c.Next.IsZero() {
			t.Errorf("it promises something for %v", c.Next)
		}
		return freed
	}
	if n := now(); n > 100_000 || a.stored() < 4_000_000 {
		t.Fatalf("freed at once: %d", n)
	}
	a.pass(7 * day)
	if a.stored() < 4_000_000 {
		t.Fatal("it is gone without a command")
	}
	if c := a.status().Cleanup; c.AtOnce < 3_000_000 || c.Next.IsZero() {
		t.Errorf("after 7 days: %+v", c)
	}
	if n := now(); n < 3_000_000 || a.stored() > 1_100_000 {
		t.Errorf("freed %d, %d are left", n, a.stored())
	}
	a.mustHave("keep", keep)
}
