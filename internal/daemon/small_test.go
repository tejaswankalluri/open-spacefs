package daemon

import (
	"bytes"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/tejaswankalluri/open-spacefs/internal/drive"
)

// Small files are in the log, and after a checkpoint in a pack as well. The texts of the
// command promise the same times for them as for large ones. So all of the bucket is
// searched for what was in them.
func TestSmallFilesGo(t *testing.T) {
	const files, size = 10, 20_000
	for _, c := range []struct {
		name  string
		on    func(hour int) bool
		full  int64
		after float64 // days until all is gone
		with  bool    // a file that stays is saved together with them
	}{
		{"always on", always, 0, 16.1, false},
		{"too full", always, 1000, 9.1, false},
		{"every other day", func(h int) bool { return h%48 < 10 }, 0, 20.1, false},
		{"one day a week", func(h int) bool { return h%168 < 10 }, 0, 35.1, false},
		{"with one that stays", always, 0, 0, true},
	} {
		t.Run(c.name, func(t *testing.T) {
			for _, age := range []int{0, 3, 8, 21} { // days between saving and deleting
				if c.with && age == 0 {
					continue // before there is a pack
				}
				a := newAgedAbove(t, c.full)
				if err := a.switchCleanup(true); err != nil {
					t.Fatal(err)
				}
				keep := a.save("keep", 1_000_000)
				if !c.with {
					a.passOn(2*day, c.on)
				}
				var marks [][]byte
				for i := range files {
					data := a.save(fmt.Sprint(i), size+i)
					marks = append(marks, data[size/2:size/2+48])
				}
				var other []byte
				if c.with {
					other = a.save("other", 5000)
				}
				a.passOn(time.Duration(age)*day+6*time.Hour, c.on)
				for i := range files {
					if err := a.drive.Remove(t.Context(), drive.RootID, fmt.Sprint(i), false); err != nil {
						t.Fatal(err)
					}
				}
				a.flush()
				left := func() (log, packs int) {
					for _, k := range a.bucket.Keys("spaces/photos/v3/") {
						_, data, _ := a.bucket.Get(k)
						for _, m := range marks {
							switch {
							case !bytes.Contains(data, m):
							case strings.Contains(k, "/packs/"):
								packs++
							default:
								log++
							}
						}
					}
					return log, packs
				}
				if log, packs := left(); log+packs < files {
					t.Fatalf("only %d and %d files are found: this tests nothing", log, packs)
				}
				limit, hours := int(c.after*24), 0
				if c.with {
					limit = 40 * 24
				}
				log, packs := left()
				for ; hours+6 <= limit && log+packs > 0; hours += 6 {
					a.passOn(6*time.Hour, c.on)
					log, packs = left()
				}
				if c.with && (log > 0 || packs != files) || !c.with && log+packs > 0 {
					t.Errorf("saved %d days before: after %.1f days %d are in the log and %d in packs", age, float64(hours)/24, log, packs)
				}
				if st := a.status(); st.Cleanup.Error != "" || len(st.NeedsYou) > 0 {
					t.Errorf("%+v, %v", st.Cleanup, st.NeedsYou)
				}
				a.mustHave("keep", keep)
				if c.with {
					a.mustHave("other", other)
				}
			}
		})
	}
}
