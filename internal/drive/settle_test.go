package drive

import (
	"fmt"
	"testing"
	"time"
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

// TestChangeWhileSettling changes a file at the moment at which the keeper has found
// that nothing is pending for it.
func TestChangeWhileSettling(t *testing.T) {
	t.Parallel()
	f := &flaky{Backend: newStore()}
	m := boot(t, testConfig(f, t.TempDir()))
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
	m.settling.Store(&do)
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

// TestSlowCheck: a check of the keeper is slow, as on a busy computer. After it an open file
// is changed and uploaded. It has to show soon what another machine saves then, and the next
// write must not become a conflict copy.
func TestSlowCheck(t *testing.T) {
	t.Parallel()
	b := newStore()
	m, o := boot(t, testConfig(b, t.TempDir())), boot(t, testConfig(b, t.TempDir()))
	ok(t, m.put("f", "one"))
	m.flush()
	m.settled()
	h, err := m.open("f", Flags{Write: true})
	ok(t, err)
	defer h.Close()
	slow := make(chan struct{})
	fn := func() {
		time.Sleep(1500 * time.Millisecond) // 20 times that is half a minute
		close(slow)
	}
	m.settling.Store(&fn)
	_, err = h.WriteAt(bg, []byte("two"), 0)
	ok(t, err)
	m.flush()
	<-slow
	time.Sleep(50 * time.Millisecond) // now the keeper rests
	_, err = h.WriteAt(bg, []byte("333"), 0)
	ok(t, err)
	m.flush()
	ok(t, o.ask())
	ok(t, o.put("f", "theirs"))
	o.flush()
	within(t, 15*time.Second, "the open file shows it", func() error {
		if s, err := readAll(h); err != nil || s != "theirs" {
			return fmt.Errorf("%q, %v", s, err)
		}
		return nil
	})
	_, err = h.WriteAt(bg, []byte("T"), 0)
	ok(t, err)
	m.flush()
	ok(t, o.ask())
	if d := diffTrees(o.tree(), map[string]string{"f": "644 Theirs"}); d != "" || m.conflicts() > 0 {
		t.Errorf("%d conflicts, %s", m.conflicts(), d)
	}
}
