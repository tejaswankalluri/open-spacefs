package daemon

import (
	"bytes"
	"fmt"
	"math/rand/v2"
	"testing"

	"github.com/tejaswankalluri/open-spacefs/internal/collector"
	"github.com/tejaswankalluri/open-spacefs/internal/drive"
)

// A pack goes once at most half of it is in use: what is used is copied out of it. So the
// old part of a file that was changed goes too, but only then. Nothing of this happens
// while the cleanup is off.
func TestOldPartGoes(t *testing.T) {
	const mb = 1_000_000
	for _, c := range []struct {
		on    bool
		parts int  // of 2 MB each that are changed in a file of 12 MB
		goes  bool // what was there before
	}{
		{true, 1, false},
		{true, 4, true},
		{false, 4, false},
	} {
		t.Run(fmt.Sprintf("%d MB, cleanup %v", 2*c.parts, c.on), func(t *testing.T) {
			a := newAged(t)
			if err := a.switchCleanup(c.on); err != nil {
				t.Fatal(err)
			}
			data := a.save("file", 12*mb)
			a.pass(2 * day)
			mark := bytes.Clone(data[3*mb : 3*mb+48])
			at, err := a.drive.Lookup(t.Context(), drive.RootID, "file")
			if err != nil {
				t.Fatal(err)
			}
			h, err := a.drive.OpenFile(t.Context(), at.ID, drive.Flags{Write: true})
			if err != nil {
				t.Fatal(err)
			}
			part := data[2*mb : (2+2*c.parts)*mb]
			_, _ = rand.NewChaCha8([32]byte{99}).Read(part)
			if _, err := h.WriteAt(t.Context(), part, 2*mb); err != nil {
				t.Fatal(err)
			}
			if err := h.Close(); err != nil {
				t.Fatal(err)
			}
			a.flush()
			old := func() (n int) {
				for _, k := range a.bucket.Keys("spaces/photos/v3/") {
					if _, d, _ := a.bucket.Get(k); bytes.Contains(d, mark) {
						n++
					}
				}
				return n
			}
			if old() != 1 {
				t.Fatal("the old part is not found: this tests nothing")
			}
			was, days := a.stored(), 0
			for ; days < 40 && old() > 0; days++ {
				a.pass(day)
				if !c.on { // looking is allowed
					if _, err := a.drive.Collect(t.Context(), collector.Order{}); err != nil {
						t.Fatal(err)
					}
				}
			}
			t.Logf("after %d days: %d bytes in packs before, %d now", days, was, a.stored())
			if gone := old() == 0; gone != c.goes || gone && (days < 14 || days > 18 || a.stored() > 13*mb) {
				t.Errorf("the old part is gone: %v", gone)
			}
			if st := a.status(); st.Cleanup.Error != "" || len(st.NeedsYou) > 0 {
				t.Errorf("%+v, %v", st.Cleanup, st.NeedsYou)
			}
			a.mustHave("file", data)
		})
	}
}

// TestNowEmpties: --now can empty a pack, which then waits as well. It says so at once, as
// status counts it only after the next look.
func TestNowEmpties(t *testing.T) {
	a := half(t)
	if _, err := a.drive.Checkpoint(t.Context(), 0); err != nil { // else the old part still counts
		t.Fatal(err)
	}
	rep, err := a.collect(t.Context(), collector.Order{Act: true, AtOnce: true})
	if err != nil {
		t.Fatal(err)
	}
	if was := a.status().Cleanup.Waiting; rep.Emptied != 1 || rep.Freed != 0 || rep.Waits < 6_000_000 || rep.Waits > 6_100_000 || was > 100_000 {
		t.Errorf("%+v, %d were waiting", rep, was)
	}
	a.pass(day)
	if now := a.status().Cleanup.Waiting; now < rep.Waits || now > rep.Waits+100_000 {
		t.Errorf("%d are waiting, not %d", now, rep.Waits)
	}
}
