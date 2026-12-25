package drive

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/tejaswankalluri/open-spacefs/internal/checkpoint"
	"github.com/tejaswankalluri/open-spacefs/internal/metalog"
)

// TestHeld checks for which reasons nothing may be sent. A reason that nobody has
// thought of is one of them.
func TestHeld(t *testing.T) {
	for _, c := range []struct {
		err  error
		want bool
	}{
		{nil, false},
		{metalog.ErrCorrupt, false},
		{fmt.Errorf("x: %w", checkpoint.ErrGone), false},
		{checkpoint.ErrCorrupt, false},
		{fmt.Errorf("%w: %w", metalog.ErrCorrupt, ErrNotAdmitted), true}, // both
		{metalog.ErrUnsupported, true},
		{checkpoint.ErrUnsupported, true},
		{metalog.ErrNoLog, true},
		{ErrOtherDrive, true},
		{ErrNotAdmitted, true},
		{metalog.ErrDiverged, true},
		{errors.New("something new"), true},
	} {
		if got := held(c.err); got != c.want {
			t.Errorf("%v: %v", c.err, got)
		}
	}
}

// TestSpaceGone removes the space under a drive that has changes to upload, at once or
// after a newer build has marked it. Nothing may be sent there. When the space is back,
// all goes up.
func TestSpaceGone(t *testing.T) {
	for _, newer := range []bool{false, true} {
		t.Run(fmt.Sprint("newer before ", newer), func(t *testing.T) {
			t.Parallel()
			b := newStore()
			f, large := &late{flaky: &flaky{Backend: b}}, noise(5<<20)
			m := boot(t, testConfig(f, t.TempDir()))
			ok(t, m.put("old", "old"))
			m.flush()
			before, key := objects(t, b), metalog.RootKey("s")
			reason := func(want string) {
				t.Helper()
				eventually(t, "the reason in Status", func() error {
					if s := m.Status(bg); !strings.HasPrefix(s.Problem, want) {
						return fmt.Errorf("%q", s.Problem)
					}
					return nil
				})
			}
			f.by.Store(int64(2 * time.Hour)) // ROOT is read each time
			if newer {
				raised := raise(t, before[key])
				ok(t, b.Delete(bg, key))
				_, err := b.PutIfAbsent(bg, key, raised)
				ok(t, err)
				reason("This drive was changed by a newer version")
				ok(t, m.put("new", large))
				restore(t, b, nil)
			} else {
				restore(t, b, nil)
				reason("This drive is not in the storage any more.")
				if err := m.put("new", "new"); !errors.Is(err, ErrHalted) {
					t.Fatalf("a change is taken: %v", err)
				}
			}
			for end := time.Now().Add(2 * time.Second); time.Now().Before(end); time.Sleep(50 * time.Millisecond) {
				for k := range objects(t, b) {
					t.Fatalf("%s in a space that is gone", k)
				}
			}
			eq(t, "old", m.mustGet("old"), "old")
			restore(t, b, before)
			reason("")
			eventually(t, "all right again", func() error {
				if s := m.Status(bg); s.Problem != "" {
					return errors.New(s.Problem)
				}
				return nil
			})
			want := map[string]string{"old": "644 old", "last": "644 last"}
			ok(t, m.put("last", "last"))
			if newer {
				want["new"] = "644 " + large
			}
			m.flush()
			o := boot(t, testConfig(b, t.TempDir()))
			if d := diffTrees(o.tree(), want); d != "" {
				t.Fatalf("%.300s", d)
			}
		})
	}
}

// TestRefusedThenNew has the first mount of a folder refused. That does not make it a
// folder of the log that is there at that moment.
func TestRefusedThenNew(t *testing.T) {
	t.Parallel()
	b := newStore()
	c := testConfig(b, t.TempDir())
	c.Admit = func(context.Context, metalog.State) error { return errRefused }
	for range 2 {
		if _, err := Open(bg, c); !errors.Is(err, errRefused) {
			t.Fatal(err)
		}
		restore(t, b, nil)
		_, err := metalog.CreateRoot(bg, b, "s")
		ok(t, err)
	}
	c.Admit = nil
	m := boot(t, c)
	ok(t, m.put("a", "a"))
	m.flush()
	m.halt(time.Second)

	// Now it is.
	restore(t, b, nil)
	_, err := metalog.CreateRoot(bg, b, "s")
	ok(t, err)
	if _, err := Open(bg, c); !errors.Is(err, ErrOtherDrive) {
		t.Fatalf("another log: %v", err)
	}
}
