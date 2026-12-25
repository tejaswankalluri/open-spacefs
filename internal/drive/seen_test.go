package drive

import (
	"errors"
	"fmt"
	"math/rand/v2"
	"slices"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/tejaswankalluri/open-spacefs/internal/ingest"
	"github.com/tejaswankalluri/open-spacefs/internal/metalog"
	"github.com/tejaswankalluri/open-spacefs/internal/nsdb"
)

func (m *machine) reopen() {
	m.t.Helper()
	e, err := m.acquire(bg)
	ok(m.t, err)
	m.repair(e, metalog.ErrClosed)
	m.release(e)
}

func (m *machine) conflicts() (n int) {
	m.mu.Lock()
	defer m.mu.Unlock()
	for _, ev := range m.events {
		if ev.Kind == ingest.Conflict {
			n++
		}
	}
	return n
}

// TestSeenLocal has a program that has read what was saved here. That lands, another
// machine may save a new version, and the program, which has not noticed, writes.
func TestSeenLocal(t *testing.T) {
	t.Parallel()
	for _, how := range []string{"pending", "landed", "repair", "repair while pending", "chmod", "two versions at once", "created", "created, repair"} {
		for _, theirs := range []bool{true, false} {
			t.Run(fmt.Sprintf("%s/%v", how, theirs), func(t *testing.T) {
				t.Parallel()
				b := newStore()
				f := &flaky{Backend: b}
				o, m := boot(t, testConfig(b, t.TempDir())), boot(t, testConfig(f, t.TempDir()))
				created := strings.HasPrefix(how, "created")
				if !created {
					ok(t, o.put("x", "version 0"))
					o.flush()
					ok(t, m.ask())
				}
				opened := func() *Handle {
					h, err := m.open("x", Flags{Write: true})
					ok(t, err)
					s, err := readAll(h)
					ok(t, err)
					eq(t, "read", s, "version 1")
					return h
				}
				saved := func() {
					ok(t, o.ask())
					if theirs {
						ok(t, o.put("x", "VERSION 2"))
					} else {
						ok(t, o.put("y", "another file"))
					}
					o.flush()
				}
				var h *Handle
				f.down.Store(how != "landed" && how != "two versions at once")
				if !created {
					ok(t, m.put("x", "version 1"))
				}
				switch how {
				case "created", "created, repair": // nothing is ever read
					ok(t, m.dir("x", func(dir uint64, name string) error {
						a, x, err := m.Create(bg, dir, name, 0o644, Flags{Excl: true})
						if err != nil {
							return err
						}
						h = x
						m.Forget(a.ID, 1)
						_, err = h.WriteAt(bg, []byte("version 1"), 0)
						return err
					}))
					if how != "created" {
						m.reopen()
					}
				case "pending":
					h = opened()
				case "landed":
					m.flush()
					m.settled()
					h = opened()
				case "chmod": // only that is pending
					f.down.Store(false)
					m.flush()
					m.settled()
					f.down.Store(true)
					a, err := m.Resolve(bg, "x")
					ok(t, err)
					mode := uint32(0o600)
					_, err = m.SetAttr(bg, a.ID, SetAttr{Mode: &mode})
					ok(t, err)
					m.Forget(a.ID, 1)
					h = opened()
				case "repair":
					h = opened()
					m.reopen()
				case "repair while pending":
					h = opened()
					_, err := h.WriteAt(bg, []byte("v"), 0)
					ok(t, err)
					m.reopen()
				case "two versions at once":
					// The keeper sees ours only when the other one is there, too.
					h = opened()
					m.flush()
					saved()
					ok(t, m.ask())
				}
				f.down.Store(false)
				if how != "two versions at once" {
					m.flush()
					m.settled()
					saved()
				}
				ok(t, m.ask())
				_, err := h.WriteAt(bg, []byte("mine"), 0)
				ok(t, err)
				s, err := readAll(h)
				ok(t, err)
				eq(t, "the program sees", s, "mineion 1")
				ok(t, h.Close())
				m.flush()
				m.atRest()
				ok(t, o.ask())
				for _, m := range []*machine{m, o} {
					var got []string
					for p, s := range m.tree() {
						if p != "y" {
							got = append(got, s[4:])
						}
					}
					slices.Sort(got)
					want := []string{"mineion 1"}
					if theirs {
						want = []string{"VERSION 2", "mineion 1"}
					}
					eq(t, "files", fmt.Sprint(got), fmt.Sprint(want))
				}
				if n := m.conflicts(); (n == 1) != theirs || n > 1 {
					t.Errorf("%d events of a conflict", n)
				}
			})
		}
	}
}

// TestSeenRebuild loses the local database while our version and a newer one of
// another machine come into the log.
func TestSeenRebuild(t *testing.T) {
	t.Parallel()
	for _, theirs := range []bool{true, false} {
		t.Run(fmt.Sprint(theirs), func(t *testing.T) {
			b := newStore()
			o, m := boot(t, testConfig(b, t.TempDir())), boot(t, testConfig(b, t.TempDir()))
			ok(t, m.put("x", "version 1"))
			h, err := m.open("x", Flags{Write: true})
			ok(t, err)
			_, err = h.WriteAt(bg, []byte("V"), 0)
			ok(t, err)
			e, err := m.acquire(bg)
			ok(t, err)
			m.repair(e, nsdb.ErrDamaged)
			m.release(e)
			m.rebuilt(e)
			m.flush()
			ok(t, o.ask())
			if theirs {
				ok(t, o.put("x", "VERSION 2"))
				o.flush()
				ok(t, m.ask())
			}
			_, err = h.WriteAt(bg, []byte("mine"), 0)
			ok(t, err)
			ok(t, h.Close())
			m.flush()
			tree := m.tree()
			if theirs {
				eq(t, "x", tree["x"], "644 VERSION 2")
				eq(t, "files", len(tree), 2)
			} else {
				eq(t, "x", tree["x"], "644 mineion 1")
				eq(t, "files", len(tree), 1)
			}
		})
	}
}

// TestUnseenModel keeps files open on one machine while another one saves them again,
// changes land, and the engine is replaced. The program writes parts of what it has
// read or written last, however long ago. So after each write it must see just that
// with the change, or get ErrStale. And no version that it has not seen may be lost.
func TestUnseenModel(t *testing.T) {
	t.Parallel()
	steps := few(400, 120)
	for seed := range uint64(few(12, 6)) {
		t.Run(fmt.Sprint(seed), func(t *testing.T) {
			t.Parallel()
			r := rand.New(rand.NewPCG(seed, 5))
			b := newStore()
			f := &flaky{Backend: b}
			c1, c2 := testConfig(f, t.TempDir()), testConfig(b, t.TempDir())
			if seed%2 == 1 {
				c1, c2 = often(c1), often(c2)
			}
			m, o := boot(t, c1), boot(t, c2)
			const size = 60
			names := []string{"a", "b", "c"} // c is made here, by a handle that stays open
			type prog struct {
				h     *Handle
				known string
				blind bool // it was opened, but nothing could be read
			}
			open := map[string]*prog{}
			saw := map[string]bool{}
			last := map[string]string{} // what the other machine has saved
			var trace []string
			log := func(format string, args ...any) { trace = append(trace, fmt.Sprintf(format, args...)) }
			fail := func(format string, args ...any) {
				t.Helper()
				t.Fatalf("%s\nlast steps:\n%s", fmt.Sprintf(format, args...), strings.Join(trace[max(0, len(trace)-40):], "\n"))
			}
			look := func(n string, p *prog) {
				s, err := readAll(p.h)
				if f.down.Load() && Errno(err) == syscall.EIO { // it is not in the cache
					log("  cannot read")
					return
				}
				if err != nil {
					fail("read %s: %v", n, err)
				}
				p.known, p.blind, saw[s] = s, false, true
				log("  sees %.12s", s)
			}
			for _, n := range names[:2] {
				ok(t, o.put(n, strings.Repeat("0", size)))
			}
			o.flush()
			ok(t, m.ask())
			a, h, err := m.Create(bg, RootID, "c", 0o644, Flags{Excl: true})
			ok(t, err)
			m.Forget(a.ID, 1)
			open["c"] = &prog{h: h, known: strings.Repeat("0", size)}
			_, err = h.WriteAt(bg, []byte(open["c"].known), 0)
			ok(t, err)
			letter := 0
			for i := range steps {
				n := names[r.IntN(len(names))]
				p := open[n]
				switch op := r.IntN(20); {
				case op < 3 && p == nil:
					h, err := m.open(n, Flags{Write: true})
					if errors.Is(err, ErrStale) {
						continue
					}
					ok(t, err)
					log("%d open %s", i, n)
					open[n] = &prog{h: h, blind: true}
					saw[last[n]] = true // at most: it is opened on purpose, readable or not
					look(n, open[n])
				case op == 3 && p != nil:
					log("%d close %s", i, n)
					ok(t, p.h.Close())
					delete(open, n)
				case op < 9 && p != nil:
					letter++
					off, s := r.IntN(size-4), string([]byte{byte('a' + letter%26), byte('a' + letter/26%26), '.'})
					log("%d write %s to %s at %d", i, s, n, off)
					_, err := p.h.WriteAt(bg, []byte(s), int64(off))
					if errors.Is(err, ErrStale) {
						log("  stale")
						look(n, p)
						continue
					}
					if err != nil {
						fail("write: %v", err)
					}
					if p.blind {
						look(n, p)
						continue
					}
					want := string(overwrite([]byte(p.known), []byte(s), off))
					p.known = want
					if look(n, p); p.known != want {
						fail("after a write %s is\n%s, want\n%s", n, p.known, want)
					}
				case op < 11 && p != nil:
					log("%d read %s", i, n)
					look(n, p)
				case op < 13: // the other machine
					ok(t, o.ask())
					o.flush()
					if _, err := o.get(n); err != nil { // it has not heard of c yet
						continue
					}
					s := fmt.Sprintf("<%d>", i)
					s += strings.Repeat("-", size-len(s))
					log("%d other saves %s in %s", i, s[:6], n)
					ok(t, o.put(n, s))
					last[n] = s
					if r.IntN(3) > 0 {
						o.flush()
						if !f.down.Load() {
							_ = m.ask() // not if the engine is just being replaced
						}
					}
				case op == 13:
					log("%d reopen", i)
					m.reopen()
				case op == 14:
					log("%d network %v", i, f.down.Load())
					f.down.Store(!f.down.Load())
				case op == 15 && !f.down.Load():
					log("%d flush", i)
					m.flush()
				case op == 16 && !f.down.Load():
					log("%d settled", i)
					m.flush()
					m.settled()
				case op == 17:
					h, err := m.open(n, Flags{Write: true, WriteOnly: true, Append: true})
					ok(t, err)
					log("%d touch %s", i, n)
					ok(t, h.Close())
				default:
					time.Sleep(time.Duration(r.IntN(100)) * time.Millisecond)
				}
			}
			f.down.Store(false)
			for _, p := range open {
				ok(t, p.h.Close())
			}
			for range 2 {
				m.flush()
				o.flush()
				ok(t, m.ask())
				ok(t, o.ask())
			}
			if d := diffTrees(m.tree(), o.tree()); d != "" {
				fail("the machines differ:\n%s", d)
			}
			for n, s := range last {
				there := saw[s] // then it may have been changed
				for _, got := range m.tree() {
					there = there || strings.HasSuffix(got, s)
				}
				if !there {
					fail("%s, saved in %s by the other machine, is lost: %q", s[:6], n, m.tree())
				}
			}
			t.Logf("%d copies", m.conflicts()+o.conflicts())
		})
	}
}
