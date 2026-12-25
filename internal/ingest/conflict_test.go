package ingest

import (
	"errors"
	"fmt"
	"math/rand/v2"
	"strings"
	"testing"
	"time"

	"github.com/tejaswankalluri/open-spacefs/internal/metalog"
)

// TestModelConflicts has two machines that change the same few files and die now
// and then. Every save has a content of its own, a token. A token may be missing
// in the end only if someone who had seen it wrote over it or deleted it.
func TestModelConflicts(t *testing.T) {
	t.Parallel()
	eachSeed(t, *modelRuns, func(t *testing.T, seed uint64) {
		r := rand.New(rand.NewPCG(seed, 3))
		b := newStore(t)
		b.nsdb = *modelNsdb || seed%5 == 1
		b.latency = time.Duration(r.IntN(200)) * time.Millisecond
		b.failPut, b.lostBefore, b.lostAfter, b.late, b.conflict = r.IntN(10), r.IntN(10), r.IntN(10), r.IntN(10), r.IntN(10)
		var ms []*machine
		var log journal
		fail := func(format string, args ...any) {
			t.Helper()
			log.print(t)
			t.Fatalf(format, args...)
		}
		reported := map[string]bool{}
		note := func(m *machine) {
			for _, e := range m.takeEvents() {
				log.add("  %s: event %+v", m.host, e)
				reported[e.Name] = true
				if e.Kind == Parked {
					fail("parked")
				}
			}
		}
		for _, host := range []string{"anna", "ben"} {
			m := newMachine(t, b, func(c *Config) {
				c.InlineBytes = 1 + r.Int64N(200)
				c.MaxAge = 2 * time.Second
			})
			defer m.stop()
			m.crash()
			m.host = host
			check(t, m.start(&gate{}))
			onlyOneTxn(t, m.mem, func(s string) { log.add("  %s%s", host, s) })
			ms = append(ms, m)
		}
		seen := map[string]bool{}  // tokens somebody removed knowingly
		maybe := map[string]bool{} // written by a call that did not return
		tokens := map[string]bool{}
		open := map[*machine]*File{}
		read := func(m *machine, dir uint64, name string) string {
			s, err := m.in.Lookup(bg, dir, name)
			if err != nil || s.Type != metalog.TypeFile {
				return ""
			}
			f, err := m.in.Open(bg, s.Ino)
			if err != nil {
				return ""
			}
			defer f.Close()
			return string(m.readFile(f))
		}
		names := []string{"a.txt", "b.txt", "c"}
		for i := range 120 {
			m := ms[r.IntN(2)]
			dir, err := uint64(root), error(nil)
			name, name2 := names[r.IntN(3)], names[r.IntN(3)]
			// Nothing may change between the look at a file and what is done to it.
			// Its holder may sleep, for which time has to pass: no Lock here.
			held := m.in.doneMu.TryLock()
			for ; !held && !m.gate.isDead(); held = m.in.doneMu.TryLock() {
				time.Sleep(time.Millisecond)
			}
			m.st.freeze.Lock()
			if r.IntN(3) == 0 {
				s, err := m.in.Lookup(bg, root, "dir")
				if errors.Is(err, ErrNotExist) {
					s.Ino, err = m.in.Mkdir(bg, root, "dir", 0o755, 1)
				}
				if err == nil && s.Type == metalog.TypeDir {
					dir = s.Ino
				}
			}
			token := fmt.Sprintf("token %d of %s %s", i, m.host, strings.Repeat("x", r.IntN(100)))
			what, old := "", ""
			switch k := r.IntN(20); {
			case k < 5:
				what = "save " + name
				old = read(m, dir, name)
				var f *File
				if s, e := m.in.Lookup(bg, dir, name); e == nil {
					f, err = m.in.Open(bg, s.Ino)
				} else {
					f, err = m.in.Create(bg, dir, name, 0o644, 1)
				}
				if err != nil {
					break
				}
				tokens[token] = true
				if err = f.Truncate(bg, 0, 2); err == nil {
					_, err = f.WriteAt(bg, []byte(token), 0, 2)
				}
				_ = f.Close()
			case k < 8:
				what = "editor saves " + name
				old = read(m, dir, name)
				var f *File
				if f, err = m.in.Create(bg, dir, "tmp", 0o600, 1); err != nil {
					break
				}
				tokens[token] = true
				if _, err = f.WriteAt(bg, []byte(token), 0, 2); err == nil {
					err = m.in.Rename(bg, dir, "tmp", dir, name)
				}
				_ = f.Close()
			case k < 10:
				what = "rename " + name + " to " + name2
				if name != name2 {
					old = read(m, dir, name2)
				}
				err = m.in.Rename(bg, dir, name, dir, name2)
			case k < 12:
				what = "remove " + name
				old = read(m, dir, name)
				err = m.in.Remove(bg, dir, name, false)
			case k < 14: // a file that stays open for long
				if f := open[m]; f == nil {
					if s, e := m.in.Lookup(bg, dir, name); e == nil && s.Type == metalog.TypeFile {
						open[m], err = m.in.Open(bg, s.Ino)
						what = "open " + name
					}
				} else if what = "write to the open file"; !f.n.gone {
					old = string(m.readFile(f))
					tokens[token] = true
					if err = f.Truncate(bg, 0, 2); err == nil {
						_, err = f.WriteAt(bg, []byte(token), 0, 2)
					}
				}
			case k < 15:
				if open[m] != nil {
					_ = open[m].Close()
					delete(open, m)
				}
			case k < 16:
				what = "remove dir"
				err = m.in.Remove(bg, root, "dir", true)
			case k < 17:
				retire(t, r, b)
			}
			m.st.freeze.Unlock()
			if held {
				m.in.doneMu.Unlock()
			}
			if what != "" {
				log.add("%s: %s in %d: %.20q over %.20q: %v", m.host, what, dir, token, old, err)
			}
			if tokens[token] && err != nil {
				maybe[token] = true
			}
			if old != "" && (err == nil || errors.Is(err, errKilled)) {
				seen[old] = true
			}
			if r.IntN(4) == 0 {
				time.Sleep(time.Duration(r.IntN(3000)) * time.Millisecond)
			}
			if r.IntN(8) == 0 && !m.gate.isDead() {
				_ = m.log.CatchUp(bg)
			}
			if m.gate.isDead() || r.IntN(25) == 0 {
				m.crash()
				note(m)
				delete(open, m)
				log.add("%s: dead at %q", m.host, m.gate.at)
				for {
					err := m.start(&gate{killAt: 1 + r.IntN(200), after: r.IntN(2) == 0})
					if err == nil {
						break
					}
					if !m.gate.isDead() { // before crash, which kills it
						fail("start: %v", err)
					}
					m.crash()
				}
			}
			note(m)
		}
		for _, m := range ms {
			m.restart()
			m.flush()
			note(m)
		}
		b.late_.Wait()
		_, files := logFiles(t, b)
		where := map[string]string{}
		for path, data := range files {
			if len(data) == 0 {
				continue
			}
			if !tokens[string(data)] {
				fail("%s has %q, which nobody wrote", path, data)
			}
			if p, ok := where[string(data)]; ok {
				fail("%.20q is at %s and %s", data, p, path)
			}
			where[string(data)] = path
			if i := strings.LastIndex(path, "/") + 1; strings.Contains(path[i:], "(conflict") && !reported[path[i:]] {
				fail("nobody was told of %s", path)
			}
		}
		for token := range tokens {
			if where[token] == "" && !seen[token] && !maybe[token] {
				fail("%.20q is lost; there is %v", token, where)
			}
		}
		for _, m := range ms {
			m.checkLanded()
			check(t, m.log.CatchUp(bg))
			if s := diff(m.seen(), logTree(t, b)); s != "" {
				fail("%s sees\n%s", m.host, s)
			}
		}
	})
}
