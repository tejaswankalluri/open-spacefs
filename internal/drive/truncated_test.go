package drive

import (
	"context"
	"errors"
	"fmt"
	"io"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/tejaswankalluri/open-spacefs/internal/checkpoint"
	"github.com/tejaswankalluri/open-spacefs/internal/collector"
	"github.com/tejaswankalluri/open-spacefs/internal/metalog"
	"github.com/tejaswankalluri/open-spacefs/internal/pack"
	"github.com/tejaswankalluri/open-spacefs/internal/scaletest"
	"github.com/tejaswankalluri/open-spacefs/internal/store"
)

// These are for machines that know nothing of truncation, like those in deleted_test.go.

// truncate deletes all segments below the checkpoint, as is done when four days have
// passed on the server.
func (c *cleaner) truncate(mem *store.Memory) {
	c.t.Helper()
	c.checkpoint()
	serverNow := func() time.Time {
		root, err := metalog.LoadRoot(bg, mem, "s")
		ok(c.t, err)
		return root.At
	}
	tr := &checkpoint.Truncator{Store: checkpoint.Store{Backend: mem, Space: "s"}, Delete: true, Clock: serverNow}
	deleted := 0
	for range 3 {
		plan, err := tr.Run(bg)
		ok(c.t, err)
		deleted += plan.Deleted
		ahead := time.Until(serverNow()) + metalog.TruncateGrace + time.Minute
		mem.SetClock(func() time.Time { return time.Now().Add(ahead) })
	}
	if deleted == 0 {
		c.t.Fatal("this test needs old segments")
	}
}

// onSegment calls do once, before the nth GET of a segment.
type onSegment struct {
	store.Backend
	n  atomic.Int32
	do func()
}

func (b *onSegment) see(key string) {
	if strings.HasPrefix(key, metalog.LogPrefix("s")) && b.n.Add(-1) == 0 {
		b.do()
	}
}

func (b *onSegment) Get(ctx context.Context, key string, off, n int64) (io.ReadCloser, error) {
	b.see(key)
	return b.Backend.Get(ctx, key, off, n)
}

func (b *onSegment) GetWithInfo(ctx context.Context, key string, off, n int64) (io.ReadCloser, store.ObjectInfo, error) {
	b.see(key)
	return b.Backend.GetWithInfo(ctx, key, off, n)
}

// TestTruncatedLog: the segments that a machine has not read yet are deleted, while it is
// off, has no network, or is just reading them. It has changes that are not uploaded, of
// small files whose content is in these segments. Nothing is lost and nothing parked.
func TestTruncatedLog(t *testing.T) {
	t.Parallel()
	for _, how := range []string{"off", "no network", "opening", "opening late", "connected"} {
		t.Run(how, func(t *testing.T) {
			t.Parallel()
			mem := store.NewMemory()
			b := scaletest.Wrap(mem)
			o := boot(t, testConfig(b, t.TempDir()))
			c := newCleaner(t, b)
			for i := range 6 {
				ok(t, o.put(fmt.Sprint("f", i), fmt.Sprint("content ", i)))
				o.flush()
			}
			seg := &onSegment{Backend: b}
			f := &flaky{Backend: seg}
			m := boot(t, testConfig(f, t.TempDir()))
			m.others, o.others = true, true
			for i := range 3 {
				eq(t, "at first", m.mustGet(fmt.Sprint("f", i)), fmt.Sprint("content ", i))
			}
			film, err := m.open("f4", Flags{})
			ok(t, err)
			if how != "connected" {
				f.down.Store(true)
			}
			ok(t, m.put("mine", "mine"))
			h, err := m.open("f0", Flags{Write: true})
			ok(t, err)
			_, err = h.WriteAt(bg, []byte("CON"), 0) // a part of it
			ok(t, err)
			ok(t, h.Close())
			ok(t, m.rename("f1", "moved"))
			ok(t, m.remove("f2", false))
			if strings.HasPrefix(how, "o") {
				ok(t, film.Close())
				m.halt(50 * time.Millisecond)
			}

			for i := range 6 { // the others go on
				ok(t, o.put(fmt.Sprint("new", i), fmt.Sprint("new ", i)))
				o.flush()
			}
			ok(t, o.remove("f3", false))
			ok(t, o.put("f4", "replaced"))
			o.flush()
			switch how {
			case "opening":
				seg.do = func() { c.truncate(mem) }
				seg.n.Store(1)
			case "opening late":
				seg.do = func() { c.truncate(mem) }
				seg.n.Store(4)
			default:
				c.truncate(mem)
			}
			f.down.Store(false)
			if strings.HasPrefix(how, "o") {
				m = boot(t, m.cfg)
				m.others = true
			}
			eventually(t, "uploaded", func() error { // it may be told once that the state is made anew
				ctx, cancel := context.WithTimeout(bg, 5*time.Second)
				defer cancel()
				return errors.Join(m.Flush(ctx), m.ask())
			})
			ok(t, o.ask())
			if n := seg.n.Load(); strings.HasPrefix(how, "opening") && n > 0 {
				t.Fatal("it was not truncated in between")
			}
			want := map[string]string{"mine": "mine", "f0": "CONtent 0", "moved": "content 1", "f4": "replaced", "f5": "content 5"}
			for i := range 6 {
				want[fmt.Sprint("new", i)] = fmt.Sprint("new ", i)
			}
			fresh := boot(t, testConfig(b, t.TempDir()))
			fresh.others = true
			for _, x := range []*machine{m, o, fresh} {
				got := x.tree()
				for p, s := range want {
					if !strings.HasSuffix(got[p], " "+s) {
						t.Errorf("%s: %q, want %q", p, got[p], s)
					}
				}
				if len(got) != len(want) {
					t.Errorf("%d files, want %d: %v", len(got), len(want), got)
				}
			}
			if !strings.HasPrefix(how, "o") {
				s, err := readAll(film)
				if err != nil || s != "replaced" && s != "content 4" {
					t.Errorf("the open file: %q, %v", s, err)
				}
				ok(t, film.Close())
			}
			eq(t, "events", len(m.events)+len(o.events), 0)
			c.checkpoint()
		})
	}
}

// TestSmallFileGone: a small file has its content in the log or in the checkpoint, not in
// a pack. It is removed or replaced, and both are deleted, while a machine that is away
// has changed a part of it.
func TestSmallFileGone(t *testing.T) {
	t.Parallel()
	for _, how := range []string{"off", "no network"} {
		for _, replaced := range []bool{false, true} {
			t.Run(fmt.Sprint(how, ",replaced=", replaced), func(t *testing.T) {
				mem := store.NewMemory()
				b := scaletest.Wrap(mem)
				o := boot(t, testConfig(b, t.TempDir()))
				c := newCleaner(t, b)
				ok(t, o.put("small", "the old content"))
				ok(t, o.put("keep", "keep"))
				o.flush()
				c.checkpoint() // it is in there now
				old := c.own()
				f := &flaky{Backend: b}
				m := boot(t, testConfig(f, t.TempDir()))
				m.others, o.others = true, true
				_, err := m.Resolve(bg, "small")
				ok(t, err)
				f.down.Store(true)
				h, err := m.open("small", Flags{Write: true})
				ok(t, err)
				_, err = h.WriteAt(bg, []byte("OLD"), 4)
				ok(t, err)
				ok(t, h.Close())
				ok(t, m.put("mine", "mine"))
				if how == "off" {
					m.halt(50 * time.Millisecond)
				}

				if replaced {
					ok(t, o.put("small", "new"))
				} else {
					ok(t, o.remove("small", false))
				}
				o.flush()
				c.truncate(mem)
				// The checkpoint that has the content goes too, as it does 48 hours after it was
				// replaced. A pack of it stays if other pages in it are still used.
				for id := range c.own() {
					delete(old, id)
				}
				if len(old) == 0 && !replaced {
					t.Fatal("this test needs a checkpoint that was replaced")
				}
				for id := range old {
					ok(t, b.Delete(bg, pack.Key("s", id)))
				}
				f.down.Store(false)
				if how == "off" {
					m = boot(t, m.cfg)
					m.others = true
				}
				eventually(t, "uploaded", func() error {
					ctx, cancel := context.WithTimeout(bg, 5*time.Second)
					defer cancel()
					return errors.Join(m.Flush(ctx), m.ask(), o.ask())
				})
				// The machine has the old content itself, so its change is complete. It is a file of
				// its own if there is a new one with that name.
				for _, x := range []*machine{m, o} {
					got := x.tree()
					found := ""
					for p, s := range got {
						if s == "644 the OLD content" {
							found = p
						}
					}
					if found == "" || (found == "small") == replaced || replaced && got["small"] != "644 new" || got["mine"] != "644 mine" {
						t.Errorf("%v", got)
					}
				}
				eq(t, "parked", len(m.Status(bg).Parked), 0)
			})
		}
	}
}

// own returns the packs with the pages of the present checkpoint.
func (c *cleaner) own() map[pack.ID]bool {
	c.t.Helper()
	root, err := metalog.LoadRoot(bg, c.b, "s")
	ok(c.t, err)
	r, err := checkpoint.OpenReader(bg, checkpoint.Store{Backend: c.b, Space: "s"}, root, 0)
	ok(c.t, err)
	lists, err := r.Lists(bg)
	ok(c.t, err)
	ids := map[pack.ID]bool{}
	for _, x := range lists.Own {
		ids[x.ID] = true
	}
	return ids
}

// TestSpaceOfSmallFiles: what a person sees who deletes many small files and waits.
func TestSpaceOfSmallFiles(t *testing.T) {
	t.Parallel()
	mem := store.NewMemory()
	o := boot(t, testConfig(scaletest.Wrap(mem), t.TempDir()))
	c := newCleaner(t, mem)
	size := func() (n int64) {
		objs, err := mem.List(bg, metalog.Prefix("s"))
		ok(t, err)
		for _, x := range objs {
			n += x.Size
		}
		return n
	}
	ok(t, o.put("keep", "keep"))
	o.flush()
	empty := size()
	for i := range 30 {
		ok(t, o.put(fmt.Sprint("small", i), noise(20<<10)))
	}
	o.flush()
	full := size()
	for i := range 30 {
		ok(t, o.remove(fmt.Sprint("small", i), false))
	}
	o.flush()

	ahead := time.Duration(0)
	now := func() time.Time { return time.Now().Add(ahead) }
	mem.SetClock(now)
	col, err := collector.Open(collector.Options{
		Store: checkpoint.Store{Backend: mem, Space: "s"}, Log: c.log, File: filepath.Join(t.TempDir(), "gc"), Generation: "1", Clock: now,
		Checkpoint: func(context.Context) error { c.checkpoint(); return nil },
	})
	ok(t, err)
	gone := 0
	for d := 1; d <= 25; d++ {
		for col.Due() {
			_, err := col.Run(bg, collector.Order{Act: true})
			ok(t, err)
			ahead += time.Hour
		}
		if s := size(); gone == 0 && s < full/10 {
			gone = d
			t.Logf("day %d: %d bytes of %d, at first %d", d, s, full, empty)
		}
		ahead += 23 * time.Hour
	}
	if gone < 14 || gone > 18 {
		t.Errorf("the space was free on day %d, %d bytes are left of %d", gone, size(), full)
	}
	eq(t, "keep", o.mustGetSoon("keep"), "keep")
}
