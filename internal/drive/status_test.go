package drive

import (
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/tejaswankalluri/open-spacefs/internal/checkpoint"
	"github.com/tejaswankalluri/open-spacefs/internal/ingest"
)

func TestStatusDetails(t *testing.T) {
	c := testConfig(newStore(), t.TempDir())
	c.Upkeep = 20 * time.Millisecond
	c.Policy = checkpoint.Policy{Segments: 1, Records: 1, Spread: time.Millisecond}
	m := boot(t, c)
	ok(t, m.mkdir("Taxes"))
	ok(t, m.mkdir("Taxes/old"))
	m.flush()
	a, err := m.Resolve(bg, "Taxes/old")
	ok(t, err)
	ino := m.ids[a.ID].ino
	m.event(ingest.Event{Kind: ingest.Parked, Op: "write", Ino: 1007, Parent: ino, Name: "2026.ods", Err: errDown})
	m.event(ingest.Event{Kind: ingest.Parked, Op: "write", Ino: 1008, Parent: 999_999, Name: "lost", Err: errDown})
	m.event(ingest.Event{Kind: ingest.Parked, Op: "commit", Err: errDown})
	paths := func() string {
		var s []string
		for _, p := range m.Status(bg).Parked {
			s = append(s, p.Path)
		}
		return strings.Join(s, "|")
	}
	eq(t, "paths", paths(), "|.../lost|Taxes/old/2026.ods")
	ok(t, m.rename("Taxes", "Money"))
	eq(t, "paths after a rename", paths(), "|.../lost|Money/old/2026.ods")

	eventually(t, "a check", func() error {
		if s := m.Status(bg); s.Checked.At.IsZero() || s.Checked.Err != nil {
			return fmt.Errorf("%+v, checkpoint %d", s.Checked, s.Checkpoint.Checkpoint)
		}
		return nil
	})
}
