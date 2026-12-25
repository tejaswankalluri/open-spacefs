package drive

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/tejaswankalluri/open-spacefs/internal/ingest"
	"github.com/tejaswankalluri/open-spacefs/internal/metalog"
	"github.com/tejaswankalluri/open-spacefs/internal/pack"
	"github.com/tejaswankalluri/open-spacefs/internal/readpath"
	"github.com/tejaswankalluri/open-spacefs/internal/store"
)

// collector is a machine that deletes packs as the garbage collector does.
type collector struct {
	t      testing.TB
	b      store.Backend
	log    *metalog.Log
	st     metalog.State
	stream metalog.ID
	n      uint64
}

func newCollector(t testing.TB, b store.Backend) *collector {
	t.Helper()
	c := &collector{t: t, b: b, st: metalog.NewMemState(), stream: metalog.NewID()}
	var err error
	c.log, err = metalog.Open(bg, metalog.Config{Backend: b, Space: "s", Host: "collector", State: c.st})
	ok(t, err)
	t.Cleanup(func() { _ = c.log.Close(context.Background()) })
	return c
}

func (c *collector) do(ops ...metalog.Op) {
	c.t.Helper()
	c.n++
	_, err := c.log.Commit(bg, metalog.Request{ID: metalog.TxnID{Stream: c.stream, N: c.n}, Ops: ops})
	ok(c.t, err)
}

// delete deletes packs, and lets the log forget them if forget is set.
func (c *collector) delete(ids map[pack.ID]bool, forget bool) {
	c.t.Helper()
	for id := range ids {
		c.do(&metalog.SetPackState{Pack: id, State: metalog.PackRetiring})
		c.do(&metalog.SetPackState{Pack: id, State: metalog.PackDeleted})
		ok(c.t, c.b.Delete(bg, pack.Key("s", id)))
		if forget {
			c.do(&metalog.ForgetPack{Pack: id})
		}
	}
}

// packsOf returns the packs of a file in the top folder.
func (c *collector) packsOf(name string) map[pack.ID]bool {
	c.t.Helper()
	ids := map[pack.ID]bool{}
	ok(c.t, c.log.CatchUp(bg))
	ok(c.t, c.st.View(bg, func(v metalog.View) error {
		ino, err := v.Child(metalog.RootIno, name)
		if err != nil {
			return err
		}
		x, err := v.Content(ino)
		if err != nil {
			return err
		}
		for _, c := range x.Chunks {
			if ref, ok := c.Ref(); ok {
				ids[ref.Pack] = true
			}
		}
		return nil
	}))
	return ids
}

// TestOldPartsGone: a machine without a network changes a part of a file. Another one
// replaces the file, and later the collector deletes the old version. The change needs the
// rest of that. It is parked and reported once, by name, and others go on.
func TestOldPartsGone(t *testing.T) {
	for _, how := range []string{"replaced", "replaced, forgotten", "changed"} {
		t.Run(how, func(t *testing.T) {
			b := newStore()
			f := &flaky{Backend: b}
			conf := testConfig(f, t.TempDir())
			m := boot(t, conf)
			old := make([]byte, 1<<20)
			for i := range old {
				old[i] = byte(i * i >> 7)
			}
			ok(t, m.put("db", string(old)))
			m.flush()
			o := boot(t, testConfig(b, t.TempDir()))
			gc := newCollector(t, b)
			packs := gc.packsOf("db")
			if len(packs) == 0 {
				t.Fatal("no packs")
			}
			m.halt(0) // so that nothing of the file is in memory
			f.down.Store(false)
			conf.CacheDir = t.TempDir()
			m = boot(t, conf)
			f.down.Store(true)
			h, err := m.open("db", Flags{Write: true})
			ok(t, err)
			_, err = h.WriteAt(bg, []byte("changed"), 5000)
			ok(t, err)
			ok(t, h.Close())

			if how == "changed" {
				ok(t, o.put("db", "the version of the other machine"))
			} else {
				ok(t, o.put("db.new", "the version of the other machine"))
				ok(t, o.rename("db.new", "db"))
			}
			o.flush()
			gc.delete(packs, how == "replaced, forgotten")
			f.down.Store(false)
			ok(t, m.put("other", "goes on"))
			why := readpath.ErrDeleted
			if how == "replaced, forgotten" {
				why = readpath.ErrMissing
			}
			eventually(t, "the change to be parked", func() error {
				if s := m.Status(bg); len(s.Parked) != 1 || s.Parked[0].Path != "db" || !errors.Is(s.Parked[0].Err, why) {
					return fmt.Errorf("%+v", s.Parked)
				}
				return nil
			})
			eventually(t, "the other file", func() error {
				if s := m.Status(bg); s.Upload.Pending != 1 || s.Upload.Parked != 1 {
					return fmt.Errorf("%+v", s.Upload)
				}
				return nil
			})
			eventually(t, "the other file on the other machine", func() error {
				if s, err := o.get("other"); err != nil || s != "goes on" {
					return fmt.Errorf("%q, %v", s, err)
				}
				return nil
			})
			n := 0
			m.mu.Lock()
			for _, e := range m.events {
				if e.Kind == ingest.Parked {
					n++
				}
			}
			m.mu.Unlock()
			eq(t, "events", n, 1)
			// Saved again as a whole, it goes up, and nothing is parked any more. But if the
			// other machine has replaced it, that is another file, and the change stays.
			ok(t, m.put("db", strings.Repeat("whole", 1000)))
			if how == "changed" {
				m.flush()
			} else if err := m.Flush(bg); err == nil || !strings.Contains(err.Error(), "parked") {
				t.Errorf("flush: %v", err)
			}
			eventually(t, "the last save", func() error {
				if s := m.Status(bg).Upload; s.Pending != s.Parked || s.Parked != map[bool]int{false: 1}[how == "changed"] {
					return fmt.Errorf("%+v", s)
				}
				return nil
			})
		})
	}
}
