package drive

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/tejaswankalluri/open-spacefs/internal/ingest"
	"github.com/tejaswankalluri/open-spacefs/internal/metalog"
	"github.com/tejaswankalluri/open-spacefs/internal/pack"
	"github.com/tejaswankalluri/open-spacefs/internal/readpath"
	"github.com/tejaswankalluri/open-spacefs/internal/store"
)

// packDeleter is a machine that deletes packs as the garbage collector does.
type packDeleter struct {
	t      testing.TB
	b      store.Backend
	log    *metalog.Log
	st     metalog.State
	stream metalog.ID
	n      uint64
}

func newCollector(t testing.TB, b store.Backend) *packDeleter {
	t.Helper()
	c := &packDeleter{t: t, b: b, st: metalog.NewMemState(), stream: metalog.NewID()}
	var err error
	c.log, err = metalog.Open(bg, metalog.Config{Backend: b, Space: "s", Host: "collector", State: c.st})
	ok(t, err)
	t.Cleanup(func() { _ = c.log.Close(context.Background()) })
	return c
}

func (c *packDeleter) do(ops ...metalog.Op) {
	c.t.Helper()
	c.n++
	_, err := c.log.Commit(bg, metalog.Request{ID: metalog.TxnID{Stream: c.stream, N: c.n}, Ops: ops})
	ok(c.t, err)
}

// delete deletes packs, and lets the log forget them if forget is set.
func (c *packDeleter) delete(ids map[pack.ID]bool, forget bool) {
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

// packsOf returns the packs of a file.
func (c *packDeleter) packsOf(path string) map[pack.ID]bool {
	c.t.Helper()
	ids := map[pack.ID]bool{}
	ok(c.t, c.log.CatchUp(bg))
	ok(c.t, c.st.View(bg, func(v metalog.View) error {
		ino := uint64(metalog.RootIno)
		for _, name := range strings.Split(path, "/") {
			var err error
			if ino, err = v.Child(ino, name); err != nil {
				return err
			}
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

// TestSaveAndDiscard: a change that cannot be uploaded is saved to a local folder and then
// given up.
func TestSaveAndDiscard(t *testing.T) {
	const path = "Taxes/old/2026.ods"
	b := newStore()
	f := &flaky{Backend: b}
	conf := testConfig(f, t.TempDir())
	m := boot(t, conf)
	ok(t, m.mkdir("Taxes"))
	ok(t, m.mkdir("Taxes/old"))
	ok(t, m.put(path, strings.Repeat("0123456789abcdef", 1<<16)))
	m.flush()
	o := boot(t, testConfig(b, t.TempDir()))
	gc := newCollector(t, b)
	packs := gc.packsOf(path)
	m.halt(0)
	conf.CacheDir = t.TempDir()
	m = boot(t, conf)
	f.down.Store(true)
	h, err := m.open(path, Flags{Write: true})
	ok(t, err)
	_, err = h.WriteAt(bg, []byte("changed"), 5000)
	ok(t, err)
	ok(t, h.Close())
	ok(t, o.put(path, "theirs"))
	o.flush()
	gc.delete(packs, false)
	a, err := m.Resolve(bg, path) // a program knows the file from before
	ok(t, err)
	f.down.Store(false)
	eventually(t, "the change to be parked", func() error {
		if s := m.Status(bg); len(s.Parked) != 1 || s.Parked[0].Path != path {
			return fmt.Errorf("%+v", s.Parked)
		}
		return nil
	})
	ok(t, m.rename("Taxes", "Money"))
	all, err := m.Parked(bg)
	ok(t, err)
	if len(all) != 1 || all[0].Path != "Money/old/2026.ods" || !all[0].HasData || all[0].Size != 1<<20 || all[0].New {
		t.Fatalf("%+v", all)
	}
	id := all[0].ID

	dir := t.TempDir()
	mine := filepath.Join(dir, "2026.ods")
	ok(t, os.WriteFile(mine, []byte("mine"), 0o600))
	files := func() (names []string) {
		es, err := os.ReadDir(dir)
		ok(t, err)
		for _, e := range es {
			names = append(names, e.Name())
		}
		return names
	}
	for _, x := range [][2]string{{id, filepath.Join(dir, "nowhere")}, {id, mine}, {"", dir}, {"all", dir}} {
		if s, err := m.SaveParked(bg, x[0], x[1]); err == nil || s.File != "" {
			t.Errorf("%q: %+v", x, s)
		}
	}
	eq(t, "files", strings.Join(files(), "|"), "2026.ods")
	s, err := m.SaveParked(bg, id, dir)
	ok(t, err)
	eq(t, "files", strings.Join(files(), "|"), "2026 (2).ods|2026 (2).ods missing.txt|2026.ods")
	got, err := os.ReadFile(s.File)
	ok(t, err)
	want := make([]byte, 1<<20)
	copy(want[5000:], "changed")
	eq(t, "what was saved", string(got) == string(want), true)
	text, err := os.ReadFile(s.List)
	ok(t, err)
	if len(s.Missing) != 2 || !strings.Contains(string(text), "5000 bytes from byte 0 on: ") || !strings.Contains(string(text), "1043569 bytes from byte 5007 on: ") {
		t.Errorf("%+v\n%s", s.Missing, text)
	}
	was, err := os.ReadFile(mine)
	ok(t, err)
	eq(t, "the file that was there", string(was), "mine")

	h, err = m.open("Money/old/2026.ods", Flags{Write: true})
	ok(t, err)
	if err := m.DiscardParked(bg, id); !errors.Is(err, ingest.ErrInUse) {
		t.Errorf("a program has it open: %v", err)
	}
	ok(t, h.Close())
	if err := m.DiscardParked(bg); err == nil {
		t.Error("given up without a name")
	}
	ok(t, m.DiscardParked(bg, id))
	for range 2 {
		eq(t, "the file", m.mustGet("Money/old/2026.ods"), "theirs")
		m.flush()
		if s := m.Status(bg); len(s.Parked) != 0 || s.Upload.Parked != 0 || s.Upload.Pending != 0 {
			t.Errorf("%+v", s)
		}
		if a.ID != 0 {
			x, err := m.Stat(bg, a.ID)
			ok(t, err)
			eq(t, "the size for who knew it before", x.Size, 6)
			a.ID = 0
		}
		m = m.again()
	}
	if err := m.DiscardParked(bg, id); !errors.Is(err, ingest.ErrNoSuchChange) {
		t.Errorf("%v", err)
	}
}
