package daemon

import (
	"bytes"
	"fmt"
	"strings"
	"testing"

	"github.com/tejaswankalluri/open-spacefs/internal/drive"
)

// TestSmallFilesGone looks through the whole bucket for the content of small files that
// were deleted. It is in the log at first. Each checkpoint moves it into a pack that they
// share, which goes 14 days after the last of them, and it must be nowhere else.
func TestSmallFilesGone(t *testing.T) {
	const files, size = 30, 20_000
	for _, age := range []int{0, 5, 30} { // days from saving to deleting
		t.Run(fmt.Sprint("after ", age), func(t *testing.T) {
			a := newAged(t)
			if err := a.switchCleanup(true); err != nil {
				t.Fatal(err)
			}
			keep := a.save("keep", 5000)
			a.pass(2 * day) // so it is in a pack of its own
			var marks [][]byte
			for i := range files {
				marks = append(marks, a.save(fmt.Sprint("small", i), size+i)[10_000:10_048])
			}
			// found returns how many of the contents are in the log and in packs, each as often
			// as it is there.
			found := func() (log, packs int) {
				for _, k := range a.bucket.Keys("spaces/photos/v3/") {
					_, d, _ := a.bucket.Get(k)
					for _, m := range marks {
						if !bytes.Contains(d, m) {
							continue
						}
						if strings.Contains(k, "/packs/") {
							packs++
						} else {
							log++
						}
					}
				}
				return log, packs
			}
			days := 0
			for ; days < age; days++ {
				a.pass(day)
			}
			log, packs := found()
			t.Logf("before: %d in the log, %d in packs", log, packs)
			if age == 0 && log != files || age > 0 && packs != files {
				t.Errorf("each content should be there once in the log or in packs")
			}
			for i := range files {
				if err := a.drive.Remove(t.Context(), drive.RootID, fmt.Sprint("small", i), false); err != nil {
					t.Fatal(err)
				}
			}
			a.flush()
			gone := 0
			for d := 1; d <= 30 && gone == 0; d++ {
				a.pass(day)
				if log, packs := found(); log+packs == 0 {
					gone = d
				}
			}
			t.Logf("gone after %d days", gone)
			if gone < 14 || gone > 18 {
				t.Errorf("the content was gone %d days after deletion, 0 is never", gone)
			}
			if st := a.status(); st.Cleanup.Error != "" || len(st.NeedsYou) > 0 {
				t.Errorf("%+v, %v", st.Cleanup, st.NeedsYou)
			}
			a.mustHave("keep", keep)
		})
	}
}
