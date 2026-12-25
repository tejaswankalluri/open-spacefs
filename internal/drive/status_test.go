package drive

import (
	"fmt"
	"testing"
	"time"

	"github.com/tejaswankalluri/open-spacefs/internal/checkpoint"
)

func TestStatusDetails(t *testing.T) {
	c := testConfig(newStore(), t.TempDir())
	c.Upkeep = 20 * time.Millisecond
	c.Policy = checkpoint.Policy{Segments: 1, Records: 1, Spread: time.Millisecond}
	m := boot(t, c)
	ok(t, m.put("a", "a"))
	m.flush()
	eventually(t, "a check", func() error {
		if s := m.Status(bg); s.Checked.At.IsZero() || s.Checked.Err != nil {
			return fmt.Errorf("%+v, checkpoint %d", s.Checked, s.Checkpoint.Checkpoint)
		}
		return nil
	})
}
