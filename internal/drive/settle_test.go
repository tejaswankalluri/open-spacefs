package drive

import (
	"context"
	"runtime"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/tejaswankalluri/open-spacefs/internal/nsdb"
)

// TestPendingShows waits longer than the keeper does while nothing can be uploaded.
// What was changed has to show all the time, and not what the log has.
func TestPendingShows(t *testing.T) {
	t.Parallel()
	f := &flaky{Backend: newStore()}
	m := boot(t, testConfig(f, t.TempDir()))
	for _, n := range []string{"written", "moved", "removed", "mode"} {
		ok(t, m.put(n, "old"))
	}
	ok(t, m.mkdir("d"))
	m.flush()
	m.settled()
	f.down.Store(true)
	ok(t, m.put("written", "new"))
	ok(t, m.rename("moved", "d/moved"))
	ok(t, m.remove("removed", false))
	a, err := m.Resolve(bg, "mode")
	ok(t, err)
	mode := uint32(0o600)
	_, err = m.SetAttr(bg, a.ID, SetAttr{Mode: &mode})
	ok(t, err)
	ok(t, m.put("d/made", "made"))
	want := map[string]string{"written": "644 new", "mode": "600 old", "d/": "755", "d/moved": "644 old", "d/made": "644 made"}
	for range 8 {
		if d := diffTrees(m.tree(), want); d != "" {
			t.Fatal(d)
		}
		time.Sleep(200 * time.Millisecond)
	}
}

// hooked runs a function once, after the keeper has got the answer whether something
// is still pending and before it draws a conclusion.
type hooked struct {
	*nsdb.DB
	fn atomic.Pointer[func()]
}

func (h *hooked) Stat(ctx context.Context, ino uint64) (nsdb.Entry, error) {
	x, err := h.DB.Stat(ctx, ino)
	pcs := make([]uintptr, 10)
	frames := runtime.CallersFrames(pcs[:runtime.Callers(2, pcs)])
	for more := true; more; {
		var f runtime.Frame
		if f, more = frames.Next(); strings.HasSuffix(f.Function, "drive.(*Drive).canon") {
			if do := h.fn.Swap(nil); do != nil {
				(*do)()
			}
		}
	}
	return x, err
}

// TestChangeWhileSettling changes a file at the moment at which the keeper has found
// that nothing is pending for it.
func TestChangeWhileSettling(t *testing.T) {
	t.Parallel()
	f := &flaky{Backend: newStore()}
	c := testConfig(f, t.TempDir())
	var h *hooked
	c.Namespace = func(_ context.Context, dir string) (Namespace, error) {
		db, err := nsdb.Open(dir)
		h = &hooked{DB: db}
		return h, err
	}
	m := boot(t, c)
	ok(t, m.put("f", "one"))
	m.flush()
	m.settled()
	done := make(chan error, 1)
	do := func() {
		f.down.Store(true)
		done <- m.put("f", "three")
	}
	ok(t, m.put("f", "two"))
	m.flush()
	h.fn.Store(&do)
	select {
	case err := <-done:
		ok(t, err)
	case <-time.After(10 * time.Second):
		t.Fatal("the keeper has not looked")
	}
	for range 5 {
		time.Sleep(200 * time.Millisecond)
		eq(t, "f", m.mustGet("f"), "three")
	}
}
