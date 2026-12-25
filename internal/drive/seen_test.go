package drive

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"math/rand/v2"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/tejaswankalluri/open-spacefs/internal/ingest"
	"github.com/tejaswankalluri/open-spacefs/internal/metalog"
	"github.com/tejaswankalluri/open-spacefs/internal/nsdb"
	"github.com/tejaswankalluri/open-spacefs/internal/store"
)

func (m *machine) reopen() {
	m.t.Helper()
	e, err := m.acquire(bg)
	ok(m.t, err)
	m.repair(e, metalog.ErrClosed)
	m.release(e)
}

// opened returns the committed content that h is based on, read by o, which has a
// network.
func opened(h *Handle, o *machine) string {
	o.t.Helper()
	h.f.mu.RLock()
	c := h.f.content
	var err error
	if h.f.ing != nil {
		_, c, _, err = h.f.ing.ReadAt(nil, 0)
	}
	h.f.mu.RUnlock()
	ok(o.t, err)
	r, err := o.fetch.Open(c)
	ok(o.t, err)
	defer r.Close()
	b := make([]byte, c.Size)
	if n, err := r.ReadAt(bg, b, 0); n < len(b) {
		o.t.Fatal(err)
	}
	return string(b)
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
			zero := strings.Repeat("0", size)
			names := []string{"a", "b", "c"} // c is made here, by a handle that stays open
			type prog struct {
				h     *Handle
				known string
				blind bool // it was opened, but nothing could be read
			}
			open := map[string]*prog{}
			saw := map[string]bool{}
			last := map[string]string{}    // what the other machine has saved
			saved := map[string][]string{} // all of it
			// Every content is there once. under is what the other machine had when it saved
			// one, and ours are those that programs have written here.
			under, ours := map[string]string{}, map[string]bool{}
			// follows reports whether the other machine has saved s when it had old.
			follows := func(s, old string) bool {
				for s != old {
					next, ok := under[s]
					if !ok {
						return false
					}
					s = next
				}
				return true
			}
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
				other := s == zero || slices.Contains(saved[n], s)
				switch {
				case s == p.known && !p.blind:
				case p.blind:
				case !other && !ours[s]:
					fail("%s has what nobody has written:\n%s, before\n%s", n, s, p.known)
				case !ours[p.known] || follows(s, p.known):
				default:
					fail("%s has lost what was written:\n%s, before\n%s", n, s, p.known)
				}
				if !other {
					ours[s] = true
				}
				p.known, p.blind, saw[s] = s, false, true
				log("  sees %.12s", s)
			}
			for _, n := range names[:2] {
				ok(t, o.put(n, zero))
			}
			o.flush()
			ok(t, m.ask())
			a, h, err := m.Create(bg, RootID, "c", 0o644, Flags{Excl: true})
			ok(t, err)
			m.Forget(a.ID, 1)
			open["c"] = &prog{h: h, known: zero}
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
					// Opened counts as seen, also if there is no network to read it with.
					// It need not be what was saved last.
					saw[opened(h, o)] = true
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
					ours[want] = true
					p.known = want
					look(n, p)
				case op < 11 && p != nil:
					log("%d read %s", i, n)
					look(n, p)
				case op < 13: // the other machine
					ok(t, o.ask())
					o.flush()
					had, err := o.get(n)
					if err != nil { // it has not heard of c yet
						continue
					}
					s := fmt.Sprintf("<%d>", i)
					s += strings.Repeat("-", size-len(s))
					log("%d other saves %s in %s", i, s[:6], n)
					ok(t, o.put(n, s))
					last[n], saved[n], under[s] = s, append(saved[n], s), had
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

// noCommit lets everything pass but new segments.
type noCommit struct {
	store.Backend
	down atomic.Bool
}

func (n *noCommit) PutIfAbsent(ctx context.Context, key string, body []byte) (string, error) {
	if n.down.Load() && strings.Contains(key, "/log/") {
		return "", errors.New("dial tcp: network is unreachable")
	}
	return n.Backend.PutIfAbsent(ctx, key, body)
}

// uploaded waits until nothing is pending, without a repair or a new engine.
func (m *machine) uploaded() {
	m.t.Helper()
	eventually(m.t, "uploaded", func() error {
		if n := m.engine().ing.Stats().Pending; n > 0 {
			return fmt.Errorf("%d pending", n)
		}
		return nil
	})
}

// TestSeenRace has a change come into the log just when the file is opened for the next
// one, after a repair: after the drive looked at what it knows, and before ingest
// opens the file.
func TestSeenRace(t *testing.T) {
	t.Parallel()
	for name, c := range map[string]struct {
		first  bool // a change is in the log and known before the repair
		theirs bool // another machine saves the file while a change is pending
		never  bool // ingest does not report the conflict
		reads  bool // it comes in while the file is read, before it is written
	}{
		"nothing landed before":           {},
		"another machine too":             {theirs: true},
		"one landed before":               {first: true},
		"one landed, another machine too": {first: true, theirs: true},
		"no event":                        {first: true, theirs: true, never: true},
		"while reading":                   {reads: true},
		"while reading, another machine":  {reads: true, theirs: true},
		"while reading, no event":         {reads: true, first: true, theirs: true, never: true},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			b := newStore()
			f := &noCommit{Backend: b}
			cfg := testConfig(f, t.TempDir())
			if c.never {
				tune := cfg.Ingest
				cfg.Ingest = func(i *ingest.Config) {
					tune(i)
					i.OnEvent = func(ingest.Event) {}
				}
			}
			o, m := boot(t, testConfig(b, t.TempDir())), boot(t, cfg)
			ok(t, m.put("x", "version 0"))
			m.flush()
			m.settled()
			ok(t, o.ask())
			h, err := m.open("x", Flags{Write: true})
			ok(t, err)
			_, err = readAll(h)
			ok(t, err)
			write := func(s string, off int64) {
				t.Helper()
				_, err := h.WriteAt(bg, []byte(s), off)
				ok(t, err)
			}
			if c.first {
				write("A", 0)
				h.f.mu.RLock() // so that the keeper does not close the ingest.File
				m.flush()
				f.down.Store(true)
				h.f.mu.RUnlock()
			} else {
				f.down.Store(true)
				write("A", 0)
			}
			if c.theirs {
				ok(t, o.ask())
				ok(t, o.put("x", "VERSION 2"))
				o.flush()
			}
			write("B", 1)
			m.reopen()
			e, err := m.acquire(bg) // the new engine
			ok(t, err)
			m.release(e)
			met := false
			fn := func(open bool) {
				if !met && open == !c.reads {
					met = true
					f.down.Store(false)
					m.uploaded()
				}
			}
			m.looking.Store(&fn)
			if c.reads {
				s, err := readAll(h)
				ok(t, err)
				eq(t, "read", s, "ABrsion 0")
			}
			write("C", 2)
			m.looking.Store(nil)
			eq(t, "it came in between", met, true)
			s, err := readAll(h)
			ok(t, err)
			eq(t, "the program sees", s, "ABCsion 0")
			ok(t, h.Close())
			m.flush()
			ok(t, o.ask())
			want := map[string]string{"x": "644 ABCsion 0"}
			if c.theirs {
				want = map[string]string{"x": "644 VERSION 2", "copy": "644 ABCsion 0"}
			}
			tree, got := o.tree(), map[string]string{} // as another machine has it
			for p, s := range tree {
				if p != "x" {
					p = "copy"
				}
				got[p] = s
			}
			if len(tree) != len(want) || !maps.Equal(got, want) {
				t.Errorf("the other machine has %q, want %q", tree, want)
			}
		})
	}
}

// TestSeenBeforeEvent reads a file after its change became a conflict copy, but before
// ingest reports that. The program must not get the version of the other machine.
func TestSeenBeforeEvent(t *testing.T) {
	t.Parallel()
	b := newStore()
	f := &noCommit{Backend: b}
	c := testConfig(f, t.TempDir())
	tune := c.Ingest
	var h *Handle
	early := make(chan string, 9)
	c.Ingest = func(i *ingest.Config) {
		tune(i)
		pass := i.OnEvent
		i.OnEvent = func(e ingest.Event) {
			if e.Kind == ingest.Conflict {
				s, err := readAll(h)
				early <- fmt.Sprint(s, err)
			}
			pass(e)
		}
	}
	o, m := boot(t, testConfig(b, t.TempDir())), boot(t, c)
	ok(t, m.put("x", "version 0"))
	m.flush()
	m.settled()
	ok(t, o.ask())
	h, err := m.open("x", Flags{Write: true})
	ok(t, err)
	_, err = readAll(h)
	ok(t, err)
	f.down.Store(true)
	_, err = h.WriteAt(bg, []byte("MINE"), 0)
	ok(t, err)
	ok(t, o.put("x", "VERSION 2"))
	o.flush()
	m.reopen()
	_, err = m.get("x")
	ok(t, err)
	f.down.Store(false)
	m.flush()
	eq(t, "read before the event", <-early, "MINEion 0<nil>")
	_, err = h.WriteAt(bg, []byte("9"), 8)
	ok(t, err)
	ok(t, h.Close())
	m.flush()
	ok(t, o.ask())
	eq(t, "theirs", o.mustGet("x"), "VERSION 2")
	tree := o.tree()
	eq(t, "entries", len(tree), 2)
	for p, s := range tree {
		if p != "x" {
			eq(t, "copy", s, "644 MINEion 9")
		}
	}
}

// TestLookAgain has a change come into the log while the drive looks where the content is.
func TestLookAgain(t *testing.T) {
	t.Parallel()
	f := &noCommit{Backend: newStore()}
	m := boot(t, testConfig(f, t.TempDir()))
	f.down.Store(true)
	ok(t, m.put("x", "version 0"))
	h, err := m.open("x", Flags{Write: true})
	ok(t, err)
	defer h.Close()
	m.reopen()
	e, err := m.acquire(bg)
	ok(t, err)
	defer m.release(e)
	h.f.mu.Lock()
	defer h.f.mu.Unlock()
	looks := 0
	fn := func(bool) {
		if looks++; looks == 1 {
			f.down.Store(false)
			m.uploaded()
		}
	}
	m.looking.Store(&fn)
	v, err := h.f.look(m.numbered(bg, e), e, nil)
	m.looking.Store(nil)
	ok(t, err)
	eq(t, "looks", looks, 2)
	eq(t, "pending", v.pending, false)
	eq(t, "ours", v.own != nil && v.own.ver == v.inode.Ver, true)
}

// TestLandedTwice has ingest tell again, as after a repair, that a copy has landed. The
// file that it was made from is open here too by now, and has changes of its own.
func TestLandedTwice(t *testing.T) {
	t.Parallel()
	b := newStore()
	f := &noCommit{Backend: b}
	o, m := boot(t, testConfig(b, t.TempDir())), boot(t, testConfig(f, t.TempDir()))
	ok(t, m.put("x", "version 0"))
	m.flush()
	m.settled()
	ok(t, o.ask())
	h, err := m.open("x", Flags{Write: true})
	ok(t, err)
	defer h.Close()
	_, err = readAll(h)
	ok(t, err)
	from := m.ino(h.f.n)
	f.down.Store(true)
	_, err = h.WriteAt(bg, []byte("mine"), 0)
	ok(t, err)
	ok(t, o.put("x", "VERSION 1"))
	o.flush()
	f.down.Store(false)
	m.flush()
	m.settled()
	own := h.f.own.Load()
	eq(t, "is a copy", own != nil && own.ino != from && own.ino == m.ino(h.f.n), true)

	h2, err := m.open("x", Flags{Write: true})
	ok(t, err)
	defer h2.Close()
	f.down.Store(true)
	_, err = h2.WriteAt(bg, []byte("more"), 0)
	ok(t, err)
	m.onLanded(ingest.Landing{Result: ingest.Diverted, Op: "write", Ino: from, Now: own.ino, Ver: own.ver, Content: own.content})
	m.reopen()
	h3, err := m.open("x", Flags{Write: true, WriteOnly: true})
	ok(t, err)
	defer h3.Close()
	_, err = h3.WriteAt(bg, []byte("?"), 8)
	ok(t, err)
	_, err = h2.WriteAt(bg, []byte("MORE"), 0)
	ok(t, err)
	f.down.Store(false)
	m.flush()
	for i, h := range []*Handle{h, h2} {
		_, err = h.WriteAt(bg, []byte("!"), 0)
		ok(t, err)
		s, err := readAll(h)
		ok(t, err)
		eq(t, "content", s, []string{"!ineion 0", "!OREION ?"}[i])
	}
	m.flush()
	eq(t, "conflicts", m.conflicts(), 1)
}

// TestTwoIDs opens a conflict copy by its name before the open file has been moved there.
// Then two IDs lead to one file, and what is written through one has to be seen by the
// other, also by a kernel. When the first is forgotten, the second still hears of changes.
func TestTwoIDs(t *testing.T) {
	t.Parallel()
	b := newStore()
	f := &noCommit{Backend: b}
	c := testConfig(f, t.TempDir())
	var mu sync.Mutex
	heard := map[Change]int{}
	c.OnChange = func(cs []Change) {
		mu.Lock()
		defer mu.Unlock()
		for _, c := range cs {
			heard[c]++
		}
	}
	o, m := boot(t, testConfig(b, t.TempDir())), boot(t, c)
	ok(t, o.put("x", "version 0"))
	o.flush()
	eventually(t, "the file", func() error { _, err := m.Resolve(bg, "x"); return err })
	h, err := m.open("x", Flags{Write: true})
	ok(t, err)
	f.down.Store(true)
	_, err = h.WriteAt(bg, []byte("mine"), 0)
	ok(t, err)
	ok(t, o.put("x", "VERSION 1"))
	o.flush()
	h.f.mu.RLock() // so that it is not moved yet
	f.down.Store(false)
	m.flush()
	var h2 *Handle
	name := ""
	eventually(t, "the copy", func() error {
		for p := range m.tree() {
			if p != "x" {
				name = p
				h2, err = m.open(p, Flags{Write: true})
				return err
			}
		}
		return errors.New("none")
	})
	s, err := readAll(h2)
	ok(t, err)
	eq(t, "the copy", s, "mineion 0")
	h.f.mu.RUnlock()
	m.settled()
	eq(t, "two IDs for one file", h.ID() != h2.ID() && m.ino(h.f.n) == m.ino(h2.f.n), true)

	hs := []*Handle{h, h2}
	for i, s := range []string{"one", "TWO", "thr", "FOU"} {
		w, r := hs[i%2], hs[1-i%2]
		told := Change{ID: r.ID(), Data: true}
		mu.Lock()
		before := heard[told]
		mu.Unlock()
		_, err := w.WriteAt(bg, []byte(s), 0)
		ok(t, err)
		mu.Lock()
		eq(t, "the front end is told about the other ID", heard[told] > before, true)
		mu.Unlock()
		for range 2 { // before and after it is in the log
			got, err := readAll(r)
			ok(t, err)
			eq(t, "through the other", got, s+"eion 0")
			m.flush()
			m.settled()
		}
	}
	ok(t, h.Truncate(bg, 3))
	got, err := readAll(h2)
	ok(t, err)
	eq(t, "after truncate", got, "FOU")

	id := h.ID()
	ok(t, h.Close())
	m.Forget(id, 1<<30)
	m.flush()
	ok(t, o.ask())
	ok(t, o.put(name, "from elsewhere"))
	o.flush()
	eventually(t, "the change of another machine", func() error {
		if s, err := readAll(h2); s != "from elsewhere" {
			return fmt.Errorf("%q, %v", s, err)
		}
		return nil
	})
	ok(t, h2.Close())
}

// TestCopyOfCopy has the file of a program become a conflict copy twice. Then another
// program opens the first copy by its name and saves it. The first program has to stay in
// the second copy.
func TestCopyOfCopy(t *testing.T) {
	t.Parallel()
	b := newStore()
	f := &noCommit{Backend: b}
	o, m := boot(t, testConfig(b, t.TempDir())), boot(t, testConfig(f, t.TempDir()))
	ok(t, o.put("x", "version 0"))
	o.flush()
	ok(t, m.ask())
	h, err := m.open("x", Flags{Write: true})
	ok(t, err)
	defer h.Close()
	write := func(h *Handle, s string) {
		t.Helper()
		_, err := h.WriteAt(bg, []byte(s), 0)
		ok(t, err)
	}
	other := func(p, s string) {
		t.Helper()
		ok(t, o.ask())
		ok(t, o.put(p, s))
		o.flush()
	}
	f.down.Store(true)
	write(h, "one")
	other("x", "THEIRS IN X")
	f.down.Store(false)
	m.flush()
	m.settled()
	first := ""
	for p := range m.tree() {
		if p != "x" {
			first = p
		}
	}
	f.down.Store(true)
	write(h, "two")
	other(first, "THEIRS IN THE COPY")
	m.reopen()
	f.down.Store(false)
	m.flush()
	m.settled()
	// Not m.tree(): that would count as read.
	h2, err := m.open(first, Flags{Write: true})
	ok(t, err)
	write(h2, "h2")
	ok(t, h2.Close())
	m.flush()
	m.settled()

	write(h, "tre")
	s, err := readAll(h)
	ok(t, err)
	if s != "tresion 0" {
		t.Errorf("the program sees %q, want %q", s, "tresion 0")
	}
	ok(t, h.Sync(bg))
	m.flush()
	tree := m.tree()
	t.Logf("%q", tree)
	if !strings.HasSuffix(tree[first], "h2EIRS IN THE COPY") {
		t.Errorf("the first copy has %q", tree[first])
	}
}

// TestBlindThenSeen has a handle that cannot read write into a file, which becomes a
// conflict copy after a repair. Nobody has seen that content, so the file stays with the
// version of the other machine. Then a program reads that and changes it, twice.
func TestBlindThenSeen(t *testing.T) {
	t.Parallel()
	b := newStore()
	f := &noCommit{Backend: b}
	o, m := boot(t, testConfig(b, t.TempDir())), boot(t, testConfig(f, t.TempDir()))
	ok(t, o.put("x", "version 0"))
	o.flush()
	ok(t, m.ask())
	h, err := m.open("x", Flags{Write: true, WriteOnly: true})
	ok(t, err)
	defer h.Close()
	f.down.Store(true)
	_, err = h.WriteAt(bg, []byte("blind"), 0)
	ok(t, err)
	ok(t, o.ask())
	ok(t, o.put("x", "THEIRS IN X"))
	o.flush()
	m.reopen()
	f.down.Store(false)
	m.flush()
	m.settled()

	h2, err := m.open("x", Flags{Write: true})
	ok(t, err)
	defer h2.Close()
	s, err := readAll(h2)
	ok(t, err)
	eq(t, "x", s, "THEIRS IN X")
	f.down.Store(true)
	_, err = h2.WriteAt(bg, []byte("one"), 0)
	ok(t, err)
	m.reopen()
	f.down.Store(false)
	m.flush()
	m.settled()
	_, err = h2.WriteAt(bg, []byte("TWO"), 0)
	ok(t, err)
	s, err = readAll(h2)
	ok(t, err)
	if s != "TWOIRS IN X" {
		t.Errorf("the program sees %q", s)
	}
	m.flush()
	tree := m.tree()
	t.Logf("%q", tree)
	for p, s := range tree {
		if p == "x" && !strings.HasSuffix(s, "TWOIRS IN X") || p != "x" && !strings.HasSuffix(s, "blindon 0") {
			t.Errorf("%s has %q", p, s)
		}
	}
}

// TestOpenedSecond opens a file for reading while another handle, which cannot read, has
// it open. Opened counts as read, so the write must not go into a version that came later.
func TestOpenedSecond(t *testing.T) {
	t.Parallel()
	b := newStore()
	o, m := boot(t, testConfig(b, t.TempDir())), boot(t, testConfig(b, t.TempDir()))
	ok(t, o.put("x", "version 0"))
	o.flush()
	ok(t, m.ask())
	h1, err := m.open("x", Flags{Write: true, WriteOnly: true})
	ok(t, err)
	defer h1.Close()
	h2, err := m.open("x", Flags{Write: true})
	ok(t, err)
	ok(t, o.put("x", "VERSION 1"))
	o.flush()
	ok(t, m.ask())
	_, err = h2.WriteAt(bg, []byte("mine"), 0)
	ok(t, err)
	ok(t, h2.Close())
	m.flush()
	m.settled()
	tree := m.tree()
	if tree["x"] != "644 VERSION 1" || len(tree) != 2 {
		t.Errorf("%q", tree)
	}
}

// TestChmodCopy changes the mode of an open file that has become a conflict copy, before
// the drive has moved it there. That is about the copy.
func TestChmodCopy(t *testing.T) {
	t.Parallel()
	b := newStore()
	f := &noCommit{Backend: b}
	o, m := boot(t, testConfig(b, t.TempDir())), boot(t, testConfig(f, t.TempDir()))
	ok(t, o.put("x", "version 0"))
	o.flush()
	ok(t, m.ask())
	h, err := m.open("x", Flags{Write: true})
	ok(t, err)
	defer h.Close()
	f.down.Store(true)
	_, err = h.WriteAt(bg, []byte("mine"), 0)
	ok(t, err)
	ok(t, o.put("x", "VERSION 1"))
	o.flush()
	h.f.mu.RLock()
	f.down.Store(false)
	m.flush()
	mode := uint32(0o600)
	a, err := m.SetAttr(bg, h.ID(), SetAttr{Mode: &mode})
	h.f.mu.RUnlock()
	ok(t, err)
	eq(t, "mode", a.Mode, mode)
	m.flush()
	m.settled()
	for p, s := range m.tree() {
		if want := map[bool]string{true: "644 VERSION 1", false: "600 mineion 0"}[p == "x"]; s != want {
			t.Errorf("%s: %q, want %q", p, s, want)
		}
	}
}

// TestGoesOn has a file become a copy while its node is still at the old number. What lands
// there now is not its own. Only a file that nobody has read stays there, and only if
// nothing has landed since that was looked up.
func TestGoesOn(t *testing.T) {
	m := boot(t, testConfig(newStore(), t.TempDir()))
	ok(t, m.put("x", "x"))
	m.flush()
	m.settled()
	h, err := m.open("x", Flags{Write: true})
	ok(t, err)
	defer h.Close()
	d, f := m.Drive, h.f
	x := m.ino(f.n)
	const first, second = 1 << 40, 1 << 41
	land := func(ver, now uint64) {
		d.onLanded(ingest.Landing{Ino: x, Now: now, Ver: ver})
	}
	goes := func() uint64 {
		d.mu.Lock()
		defer d.mu.Unlock()
		if n := len(d.copies); n > 1 || (n == 1) != (f.goes != 0) || f.goes != 0 && !slices.Contains(d.copies[f.goes], f) {
			t.Errorf("goes to %d, table %v", f.goes, d.copies)
		}
		return f.goes
	}
	take := func(s *seen, own *landing) {
		f.mu.Lock()
		defer f.mu.Unlock()
		was, saw, src, have := f.base, f.seen.Load(), f.ing, f.have
		f.seen.Store(s)
		f.take(&view{own: own})
		f.base, f.ing, f.have = was, src, have
		f.seen.Store(saw)
	}
	land(1, first)
	eq(t, "goes", goes(), first)
	land(2, x) // of another ID
	eq(t, "own", f.own.Load().ino, first)
	old := f.own.Load()
	take(&seen{local: true}, old)
	eq(t, "goes, as it was read", goes(), first)
	d.mu.Lock()
	d.goOn(f, 0)
	d.mu.Unlock()
	land(3, second)
	take(nil, old)
	eq(t, "goes, as that is newer", goes(), second)
	take(nil, f.own.Load())
	eq(t, "goes, if it stays", goes(), 0)
	land(4, x)
	eq(t, "own", f.own.Load().ino, x)
}

// TestLandedAfterWrite is TestLandedTwice, but the program has written into the copy
// again before the landing is repeated.
func TestLandedAfterWrite(t *testing.T) {
	t.Parallel()
	b := newStore()
	f := &noCommit{Backend: b}
	o, m := boot(t, testConfig(b, t.TempDir())), boot(t, testConfig(f, t.TempDir()))
	ok(t, m.put("x", "version 0"))
	m.flush()
	m.settled()
	ok(t, o.ask())
	h, err := m.open("x", Flags{Write: true})
	ok(t, err)
	defer h.Close()
	_, err = readAll(h)
	ok(t, err)
	from := m.ino(h.f.n)
	f.down.Store(true)
	_, err = h.WriteAt(bg, []byte("mine"), 0)
	ok(t, err)
	ok(t, o.put("x", "VERSION 1"))
	o.flush()
	f.down.Store(false)
	m.flush()
	m.settled()
	own := h.f.own.Load()
	eq(t, "is a copy", own != nil && own.ino != from && own.ino == m.ino(h.f.n), true)

	f.down.Store(true)
	h2, err := m.open("x", Flags{Write: true})
	ok(t, err)
	defer h2.Close()
	_, err = readAll(h2)
	ok(t, err)
	_, err = h2.WriteAt(bg, []byte("more"), 0)
	ok(t, err)
	_, err = readAll(h)
	ok(t, err)
	_, err = h.WriteAt(bg, []byte("MINE"), 0)
	ok(t, err)
	t.Logf("own after the write: %v", h.f.own.Load())
	m.onLanded(ingest.Landing{Result: ingest.Diverted, Op: "write", Ino: from, Now: own.ino, Ver: own.ver, Content: own.content})
	m.reopen()
	f.down.Store(false)
	m.flush()
	for i, h := range []*Handle{h, h2} {
		s, err := readAll(h)
		ok(t, err)
		if want := []string{"MINEion 0", "moreION 1"}[i]; s != want {
			t.Errorf("handle %d: %q, want %q", i, s, want)
		}
	}
}

// TestTwoIDsSeen writes through one of two IDs of a file that has not seen what came
// through the other, or what was read there. That is one computer, so the write goes into
// it, as between two programs that have the file open.
func TestTwoIDsSeen(t *testing.T) {
	t.Parallel()
	for _, c := range []struct {
		name string
		do   func(t *testing.T, o, m *machine, down *atomic.Bool, h, h2 *Handle)
		want string // in x, after h2 has written into the last slot
	}{
		{"landed", func(t *testing.T, o, m *machine, down *atomic.Bool, h, _ *Handle) {
			_, err := h.WriteAt(bg, []byte("mine"), 0)
			ok(t, err)
			m.flush()
			m.settled()
		}, "mine........last"},
		{"landed, open in ingest", func(t *testing.T, o, m *machine, down *atomic.Bool, h, _ *Handle) {
			_, err := h.WriteAt(bg, []byte("mine"), 0)
			ok(t, err)
			m.flush()
		}, "mine........last"},
		{"pending", func(t *testing.T, o, m *machine, down *atomic.Bool, h, _ *Handle) {
			down.Store(true)
			_, err := h.WriteAt(bg, []byte("mine"), 0)
			ok(t, err)
		}, "mine........last"},
		{"pending after a repair", func(t *testing.T, o, m *machine, down *atomic.Bool, h, _ *Handle) {
			down.Store(true)
			_, err := h.WriteAt(bg, []byte("mine"), 0)
			ok(t, err)
			m.reopen()
		}, "mine........last"},
		{"of another machine", func(t *testing.T, o, m *machine, down *atomic.Bool, h, _ *Handle) {
			ok(t, o.put("x", "....they........"))
			o.flush()
			ok(t, m.ask())
			s, err := readAll(h)
			ok(t, err)
			eq(t, "what the first reads", s, "....they........")
		}, "....they....last"},
		{"of another machine, after ours", func(t *testing.T, o, m *machine, down *atomic.Bool, h, _ *Handle) {
			_, err := h.WriteAt(bg, []byte("mine"), 0)
			ok(t, err)
			m.flush()
			m.settled()
			ok(t, o.ask())
			ok(t, o.put("x", "mine....they...."))
			o.flush()
			ok(t, m.ask())
			s, err := readAll(h)
			ok(t, err)
			eq(t, "what the first reads", s, "mine....they....")
		}, "mine....theylast"},
		{"of another machine, while the second is still open in ingest", func(t *testing.T, o, m *machine, down *atomic.Bool, h, h2 *Handle) {
			_, err := h2.WriteAt(bg, []byte("mine"), 0)
			ok(t, err)
			h2.f.mu.RLock() // so that the keeper does not close it before the write
			defer h2.f.mu.RUnlock()
			eq(t, "open in ingest", h2.f.ing != nil, true)
			m.flush()
			ok(t, o.ask())
			ok(t, o.put("x", "mine....they...."))
			o.flush()
			ok(t, m.ask())
			s, err := readAll(h)
			ok(t, err)
			eq(t, "what the first reads", s, "mine....they....")
		}, "mine....theylast"},
	} {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			b := newStore()
			f := &noCommit{Backend: b}
			o, m := boot(t, testConfig(b, t.TempDir())), boot(t, testConfig(f, t.TempDir()))
			ok(t, m.put("x", "................"))
			m.flush()
			m.settled()
			ok(t, o.ask())
			h, h2 := twins(t, m, "x")
			c.do(t, o, m, &f.down, h, h2)
			_, err := h2.WriteAt(bg, []byte("last"), 12)
			ok(t, err)
			for i, h := range []*Handle{h, h2} {
				s, err := readAll(h)
				ok(t, err)
				eq(t, fmt.Sprintf("handle %d", i+1), s, c.want)
			}
			f.down.Store(false)
			m.flush()
			m.settled()
			ok(t, o.ask())
			for _, m := range []*machine{m, o} {
				if d := diffTrees(m.tree(), map[string]string{"x": "644 " + c.want}); d != "" {
					t.Error(d)
				}
			}
			eq(t, "events", len(m.events), 0)
		})
	}
}

// twins opens a file twice, with two IDs, and reads it through both.
func twins(t *testing.T, m *machine, name string) (h, h2 *Handle) {
	t.Helper()
	h, err := m.open(name, Flags{Write: true})
	ok(t, err)
	t.Cleanup(func() { h.Close() })
	d := m.Drive
	d.mu.Lock()
	n := d.know(1<<40, metalog.TypeFile, h.f.n.place)
	d.move(n, h.f.n.ino)
	d.mu.Unlock()
	h2, err = m.OpenFile(bg, n.id, Flags{Write: true})
	ok(t, err)
	t.Cleanup(func() { h2.Close() })
	eq(t, "two files", h.f != h2.f, true)
	for _, h := range []*Handle{h, h2} {
		_, err := readAll(h)
		ok(t, err)
	}
	return h, h2
}

// TestTwoIDsNewest has the first ID write, and another machine save after that, which
// nobody here has seen. A write through the second ID is then based on what the first
// wrote, and not on the older version that was read through the second.
func TestTwoIDsNewest(t *testing.T) {
	t.Parallel()
	b := newStore()
	o, m := boot(t, testConfig(b, t.TempDir())), boot(t, testConfig(b, t.TempDir()))
	ok(t, m.put("x", "................"))
	m.flush()
	m.settled()
	h, h2 := twins(t, m, "x")
	_, err := h.WriteAt(bg, []byte("mine"), 0)
	ok(t, err)
	m.flush()
	m.settled()
	ok(t, o.ask())
	ok(t, o.put("x", "....they........"))
	o.flush()
	ok(t, m.ask())
	_, err = h2.WriteAt(bg, []byte("last"), 12)
	ok(t, err)
	for range 2 {
		for i, h := range []*Handle{h, h2} {
			s, err := readAll(h)
			ok(t, err)
			eq(t, fmt.Sprintf("handle %d", i+1), s, "mine........last")
		}
		m.flush()
		m.settled()
	}
	tree := m.tree()
	eq(t, "files", len(tree), 2)
	for p, s := range tree {
		if want := map[bool]string{true: "644 ....they........", false: "644 mine........last"}[p == "x"]; s != want {
			t.Errorf("%s: %q, want %q", p, s, want)
		}
	}
	eq(t, "events", m.conflicts(), 1)
}

// TestTwoIDsOneGone has the first of two IDs go on with a conflict copy. What was seen
// through it is in the copy, so it does not count for the file that the second stays with.
func TestTwoIDsOneGone(t *testing.T) {
	m := boot(t, testConfig(newStore(), t.TempDir()))
	ok(t, m.put("x", "x"))
	m.flush()
	m.settled()
	h, h2 := twins(t, m, "x")
	d := m.Drive
	x := d.ino(h.f.n)
	h.f.mu.Lock()
	h.f.local()
	h.f.mu.Unlock()
	h2.f.mu.Lock()
	defer h2.f.mu.Unlock()
	s, _ := h2.f.known(x, nil)
	eq(t, "seen through the first", s, h.f.seen.Load())
	d.mu.Lock()
	d.goOn(h.f, 1<<41)
	d.mu.Unlock()
	s, _ = h2.f.known(x, nil)
	eq(t, "seen here", s, h2.f.seen.Load())
}
