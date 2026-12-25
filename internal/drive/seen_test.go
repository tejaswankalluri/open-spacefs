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

func (m *machine) jumped() int {
	m.Drive.mu.Lock()
	defer m.Drive.mu.Unlock()
	return m.jumps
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
			type written struct {
				s     string
				off   int
				jumps int // Drive.jumps after it
			}
			type prog struct {
				h     *Handle
				known string
				blind bool // it was opened, but nothing could be read
				jumps int  // Drive.jumps when it was read last
				since []written
			}
			open := map[string]*prog{}
			saw := map[string]bool{}
			last := map[string]string{}    // what the other machine has saved
			saved := map[string][]string{} // all of it
			doubts := 0
			var trace []string
			log := func(format string, args ...any) { trace = append(trace, fmt.Sprintf(format, args...)) }
			fail := func(format string, args ...any) {
				t.Helper()
				t.Fatalf("%s\nlast steps:\n%s", fmt.Sprintf(format, args...), strings.Join(trace[max(0, len(trace)-40):], "\n"))
			}
			look := func(n string, p *prog) {
				jumps := m.jumped()
				s, err := readAll(p.h)
				if f.down.Load() && Errno(err) == syscall.EIO { // it is not in the cache
					log("  cannot read")
					return
				}
				if err != nil {
					fail("read %s: %v", n, err)
				}
				p.known, p.blind, saw[s] = s, false, true
				p.jumps, p.since = jumps, nil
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
					p.known, p.since = want, append(p.since, written{s, off, m.jumped()})
					jumps, since := p.jumps, p.since
					if look(n, p); p.known == want {
						continue
					}
					// If the drive has loaded a checkpoint since the file was read, it may not
					// know what became of our change. Then the next write goes into a copy of
					// what is there now. That it is a copy shows in the end: what the other
					// machine saved is still there.
					there := false
					for i, w := range since {
						for _, v := range saved[n] {
							if w.jumps == jumps {
								break
							}
							for _, w := range since[i:] {
								v = string(overwrite([]byte(v), []byte(w.s), w.off))
							}
							there = there || p.known == v
						}
					}
					if !there {
						fail("after a write %s is\n%s, want\n%s\n%d jumps, writes %v", n, p.known, want, jumps, since)
					}
					log("  in doubt")
					doubts++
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
					last[n], saved[n] = s, append(saved[n], s)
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
			t.Logf("%d copies, %d in doubt, %d jumps", m.conflicts()+o.conflicts(), doubts, m.jumped())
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
	}{
		"nothing landed before":           {},
		"another machine too":             {theirs: true},
		"one landed before":               {first: true},
		"one landed, another machine too": {first: true, theirs: true},
		"no event":                        {first: true, theirs: true, never: true},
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
			m.opening = func() {
				if !met {
					met = true
					f.down.Store(false)
					m.uploaded()
				}
			}
			write("C", 2)
			m.opening = nil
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

// TestSeenBetween opens a file after a change of ours came into the log as a conflict
// copy, and before ingest has taken note. It still has the content under the old number.
func TestSeenBetween(t *testing.T) {
	t.Parallel()
	for name, c := range map[string]struct {
		noted, more bool
		jump        bool // it was in a part of the log that a checkpoint has skipped
	}{
		"repair at once":                {},
		"repair at once, after more":    {more: true},
		"repair after it is noted":      {noted: true},
		"more, repair after it's noted": {noted: true, more: true},
		"skipped":                       {jump: true},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			b := newStore()
			f := &noCommit{Backend: b}
			o, m := boot(t, testConfig(b, t.TempDir())), boot(t, testConfig(f, t.TempDir()))
			ok(t, m.put("x", "version 0"))
			m.flush()
			m.settled()
			ok(t, o.ask())
			f.down.Store(true)
			h, err := m.open("x", Flags{Write: true})
			ok(t, err)
			_, err = readAll(h)
			ok(t, err)
			_, err = h.WriteAt(bg, []byte("MINE"), 0)
			ok(t, err)
			ino := m.ino(h.f.n)
			ok(t, h.Close())
			ok(t, o.put("x", "VERSION 2"))
			o.flush()

			came, on := make(chan struct{}), make(chan struct{})
			var once sync.Once
			copied := func() bool {
				m.Drive.mu.Lock()
				defer m.Drive.mu.Unlock()
				_, ok := m.moved[ino]
				return ok
			}
			m.Drive.mu.Lock()
			m.landing = func() {
				if copied() {
					once.Do(func() { close(came); <-on })
				}
			}
			m.Drive.mu.Unlock()
			f.down.Store(false)
			<-came
			f.down.Store(true)
			if c.jump {
				m.Drive.mu.Lock()
				m.followed--
				m.skippedLocked(m.followed + 1)
				m.Drive.mu.Unlock()
			}
			p, err := m.open("x", Flags{Write: true})
			ok(t, err)
			s, err := readAll(p)
			ok(t, err)
			eq(t, "read before ingest has noted it", s, "MINEion 0")
			// The repair may come before ingest notes it, or after. Before, only this helps.
			if c.jump {
				if p.f.seen.Load().at == p.f.theirs.Load() {
					t.Error("there is no doubt about what is in the log")
				}
			} else if own := p.f.own.Load(); own == nil || own.ino == ino {
				t.Errorf("the file does not know the copy: %v", own)
			}
			want := "MINEion 0"
			if c.more {
				_, err = p.WriteAt(bg, []byte("1"), 8)
				ok(t, err)
				want = "MINEion 1"
			}
			if !c.noted {
				m.reopen()
			}
			close(on)
			if c.noted {
				eventually(t, "noted", func() error {
					if copied() {
						return errors.New("not yet")
					}
					return nil
				})
				m.reopen()
			}
			_, err = p.WriteAt(bg, []byte("X"), 5)
			ok(t, err)
			want = want[:5] + "X" + want[6:]
			s, err = readAll(p)
			ok(t, err)
			if !c.jump {
				eq(t, "the program sees", s, want)
			}
			f.down.Store(false)
			ok(t, p.Close())
			m.flush()
			ok(t, o.ask())
			eq(t, "theirs", o.mustGet("x"), "VERSION 2")
			tree := o.tree()
			if c.jump { // in one copy or two
				all := fmt.Sprint(tree)
				if !strings.Contains(all, "MINE") || !strings.Contains(all, "X") {
					t.Errorf("something is lost: %q", tree)
				}
				return
			}
			eq(t, "entries", len(tree), 2)
			for p, s := range tree {
				if p != "x" {
					eq(t, "copy", s, "644 "+want)
				}
			}
		})
	}
}
