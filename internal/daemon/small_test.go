package daemon

import (
	"fmt"
	"testing"

	"github.com/tejaswankalluri/open-spacefs/internal/drive"
)

// Small files are in the log. What was saved two weeks ago leaves it, whether the files
// were deleted right away or later. That they can also be in packs that stay is what the
// texts of the command say.
func TestOldLogGoes(t *testing.T) {
	const files, size = 20, 20_000
	for _, deleted := range []int{0, 5, 30} { // days after saving
		a := newAged(t)
		if err := a.switchCleanup(true); err != nil {
			t.Fatal(err)
		}
		keep := a.save("keep", 5000)
		for i := range files {
			a.save(fmt.Sprint(i), size+i)
		}
		log := func() (sum int64) {
			for _, k := range a.bucket.Keys("spaces/photos/v3/log/") {
				o, _, _ := a.bucket.Get(k)
				sum += o.Size
			}
			return sum
		}
		if n := log(); n < files*size {
			t.Fatalf("the log has %d bytes: this tests nothing", n)
		}
		days := 0
		pass := func(to int) {
			for ; days < to; days++ {
				a.pass(day)
			}
		}
		pass(deleted)
		for i := range files {
			if err := a.drive.Remove(t.Context(), drive.RootID, fmt.Sprint(i), false); err != nil {
				t.Fatal(err)
			}
		}
		a.flush()
		if pass(13); deleted < 13 && log() < files*size {
			t.Errorf("deleted on day %d: the log is gone after %d days", deleted, days)
		}
		if pass(max(16, deleted)); log() > 100_000 {
			t.Errorf("deleted on day %d: the log has %d bytes after %d days", deleted, log(), days)
		}
		if st := a.status(); st.Cleanup.Error != "" || len(st.NeedsYou) > 0 {
			t.Errorf("deleted on day %d: %+v, %v", deleted, st.Cleanup, st.NeedsYou)
		}
		a.mustHave("keep", keep)
	}
}
