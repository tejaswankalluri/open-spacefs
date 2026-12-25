package drive

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/tejaswankalluri/open-spacefs/internal/metalog"
)

var errRefused = errors.New("this drive is not ready")

// TestAdmit has changes pending while Config.Admit does not agree. Not one object may
// be written before it does, whenever it is asked.
func TestAdmit(t *testing.T) {
	for _, when := range []string{"start", "offline start", "repair"} {
		t.Run(when, func(t *testing.T) {
			t.Parallel()
			b := newStore()
			f := &flaky{Backend: b}
			c := testConfig(f, t.TempDir())
			m := boot(t, c)
			ok(t, m.put("old", "old"))
			m.flush()
			f.down.Store(true)
			large := noise(3 << 20)
			ok(t, m.put("pending", large))
			var refuse, unreachable atomic.Bool
			var asked atomic.Int32
			refuse.Store(true)
			c.Admit = func(ctx context.Context, v metalog.State) error {
				asked.Add(1)
				err := v.View(ctx, func(v metalog.View) error {
					_, err := v.Child(metalog.RootIno, "old")
					return err
				})
				if err != nil {
					t.Errorf("the namespace is not there: %v", err)
				}
				if unreachable.Load() {
					return errDown
				}
				if refuse.Load() {
					return errRefused
				}
				return nil
			}
			c.Offline = func(id metalog.ID) error {
				if id.IsZero() {
					t.Error("no log ID")
				}
				return nil
			}
			same := func(what string, before map[string][]byte) {
				t.Helper()
				if d := objects(t, b); len(d) != len(before) {
					t.Fatalf("%s: %d objects, before %d", what, len(d), len(before))
				}
			}
			before := objects(t, b)
			switch when {
			case "start":
				m.halt(50 * time.Millisecond)
				f.down.Store(false)
				_, err := Open(bg, c)
				var se *StartError
				if !errors.As(err, &se) || se.Text != errRefused.Error() || !errors.Is(err, errRefused) || !errors.Is(err, ErrNotAdmitted) {
					t.Fatalf("open: %v", err)
				}
				same("a start that is refused", before)
				unreachable.Store(true) // now it is as if there were no network
				m = boot(t, c)
				ok(t, m.put("more", "more"))
				eq(t, "connected", m.Status(bg).Connected, false)
			case "offline start":
				m.halt(50 * time.Millisecond)
				m = boot(t, c)
				ok(t, m.put("more", "more"))
				eq(t, "asked without a network", asked.Load(), 0)
				unreachable.Store(true)
				f.down.Store(false)
			case "repair":
				m.halt(50 * time.Millisecond)
				refuse.Store(false)
				f.down.Store(false)
				m = boot(t, c)
				m.flush()
				before = objects(t, b)
				refuse.Store(true)
				f.down.Store(true)
				ok(t, m.put("more", "more"))
				e, err := m.acquire(bg)
				ok(t, err)
				unreachable.Store(true)
				m.repair(e, metalog.ErrClosed)
				m.release(e)
				m.rebuilt(e)
				f.down.Store(false)
			}
			n := asked.Load()
			eventually(t, "asked again", func() error {
				if asked.Load() < n+2 {
					return errors.New("no")
				}
				return nil
			})
			same("while Admit has no network", before)
			ok(t, m.put("late", "late")) // saving goes on

			unreachable.Store(false)
			eventually(t, "read only", func() error {
				if s := m.Status(bg); !errors.Is(s.ReadOnly, errRefused) || s.Problem != errRefused.Error() || s.Newer != nil {
					return fmt.Errorf("%q, %v", s.Problem, s.ReadOnly)
				}
				return nil
			})
			eq(t, "saving", Errno(m.put("x", "x")), syscall.EROFS)
			eq(t, "reading", m.mustGet("pending") == large, true)
			if err := m.Flush(bg); !errors.Is(err, ErrNotUploaded) {
				t.Errorf("flush: %v", err)
			}
			time.Sleep(300 * time.Millisecond)
			same("after it was refused", before)

			refuse.Store(false)
			eventually(t, "saving again", func() error { return m.put("x", "x") })
			m.flush()
			want := map[string]string{"old": "644 old", "pending": "644 " + large, "more": "644 more", "late": "644 late", "x": "644 x"}
			for _, m := range []*machine{m, boot(t, testConfig(b, t.TempDir()))} {
				if d := diffTrees(m.tree(), want); d != "" {
					t.Fatal(d)
				}
			}
		})
	}
}

// TestRefusedFirstMount checks that a drive on which Admit has never agreed does not
// open without a network, also not the second time.
func TestRefusedFirstMount(t *testing.T) {
	f := &flaky{Backend: newStore()}
	o := boot(t, testConfig(f, t.TempDir()))
	ok(t, o.put("old", "old"))
	o.flush()
	c := testConfig(f, t.TempDir())
	c.Admit = func(context.Context, metalog.State) error { return errRefused }
	if _, err := Open(bg, c); !errors.Is(err, errRefused) {
		t.Fatalf("first mount: %v", err)
	}
	f.down.Store(true)
	c.Offline = func(metalog.ID) error { return nil } // it cannot know better
	if d, err := Open(bg, c); !errors.Is(err, syscall.ENETUNREACH) {
		if err == nil {
			_ = d.Close(bg)
		}
		t.Fatalf("second mount, offline: %v", err)
	}

	// A folder of a build without Admit.
	f.down.Store(false)
	c = testConfig(f, t.TempDir())
	boot(t, c).halt(time.Second)
	f.down.Store(true)
	c.Admit = func(context.Context, metalog.State) error { return nil }
	_, err := Open(bg, c)
	var se *StartError
	if !errors.As(err, &se) || !errors.Is(err, ErrNotAdmitted) || !strings.Contains(se.Text, "without a network") {
		t.Fatalf("offline without Offline: %v", err)
	}
	c.Offline = func(metalog.ID) error { return errRefused }
	if _, err := Open(bg, c); !errors.Is(err, errRefused) || !errors.Is(err, ErrNotAdmitted) {
		t.Fatalf("Offline says no: %v", err)
	}
	f.down.Store(false)
	eq(t, "with a network", boot(t, c).mustGet("old"), "old")
}

// TestSlowAdmit checks that Admit is not bound to StartWait but has a limit.
func TestSlowAdmit(t *testing.T) {
	c := testConfig(newStore(), t.TempDir())
	boot(t, c).halt(time.Second) // from now on it is not the first start
	c.StartWait = 500 * time.Millisecond
	c.Admit = func(ctx context.Context, _ metalog.State) error {
		select {
		case <-time.After(1500 * time.Millisecond):
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	m := boot(t, c)
	eq(t, "connected", m.Status(bg).Connected, true)
	m.halt(time.Second)
	c.AdmitLimit = 100 * time.Millisecond
	c.Offline = func(metalog.ID) error { return nil }
	m = boot(t, c)
	eq(t, "connected after the limit", m.Status(bg).Connected, false)
	eq(t, "read only", m.Status(bg).ReadOnly, nil)
}

// TestAdmitThenCatchUp checks that what is written while Admit runs is known before
// anything goes on.
func TestAdmitThenCatchUp(t *testing.T) {
	b := newStore()
	o := boot(t, testConfig(b, t.TempDir()))
	c := testConfig(b, t.TempDir())
	c.Admit = func(context.Context, metalog.State) error {
		err := o.put("meanwhile", "yes")
		o.flush()
		return err
	}
	c.Poll, c.PollIdle = time.Hour, time.Hour
	eq(t, "right after the start", boot(t, c).mustGet("meanwhile"), "yes")
}
