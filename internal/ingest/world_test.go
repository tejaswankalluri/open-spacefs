package ingest

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"math/rand/v2"
	"slices"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/tejaswankalluri/open-spacefs/internal/metalog"
)

var worldOps = flag.Int("model.ops", 200, "operations per world")

type citizen struct {
	*machine
	files   []*File
	r       *rand.Rand // of the hook, which runs in a goroutine of the machine
	unsaved []string   // tokens since the last Sync
	bad     []uint64   // records that the running build cannot read
}

// saysFirst reports whether what Open found has to be told or stored first.
func (g *Ingest) saysFirst() bool {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.unsaved || len(g.notices) > 0
}

// spoil decides, while m does not run, which records the next build cannot read. If
// some is not set, it can read all. TestUnreadableModel does this to data too.
func (m *citizen) spoil(r *rand.Rand, some bool) {
	m.bad = slices.DeleteFunc(m.bad, func(seq uint64) bool {
		rec := m.mem.recs[seq]
		if rec != nil && some && r.IntN(2) == 0 {
			return false
		}
		if rec != nil {
			rec.data[0]--
		}
		return true
	})
	if !some {
		return
	}
	for _, rec := range m.mem.Live() {
		if rec.Type != recData && !slices.Contains(m.bad, rec.Seq) && (r.IntN(15) == 0 || rec.Type == recDone && r.IntN(3) == 0) {
			m.mem.recs[rec.Seq].data[0]++
			m.bad = append(m.bad, rec.Seq)
		}
	}
}

// TestWorld has three machines on one small tree. File contents are lists of
// lines. Every line has a token. At the end:
//   - each file has exactly a content some user had before him at some moment,
//   - a line is gone only if somebody who had it before him replaced or removed it,
//   - each conflict name was reported.
//
// Now and then one runs a build that cannot read some records, and its user goes on.
func TestWorld(t *testing.T) {
	t.Parallel()
	eachSeed(t, *modelRuns/5, func(t *testing.T, seed uint64) {
		r := rand.New(rand.NewPCG(seed, 77))
		b := newStore(t)
		b.nsdb = *modelNsdb || seed%5 == 1
		b.latency = time.Duration(r.IntN(400)) * time.Millisecond
		if r.IntN(3) > 0 {
			b.failPut, b.lostBefore, b.lostAfter, b.late, b.conflict = r.IntN(15), r.IntN(15), r.IntN(15), r.IntN(15), r.IntN(10)
		}
		var log journal
		fail := func(f string, a ...any) { t.Helper(); log.print(t); t.Fatalf(f, a...) }
		contents := map[string]bool{"": true}
		tokens, seen, maybe := map[string]bool{}, map[string]bool{}, map[string]bool{}
		reported := map[string]bool{}
		ends, settledTrick := seed%4 == 2, false
		resent := map[string]bool{} // by whom. Of what lands twice, only one is reported
		var ms []*citizen
		done := false
		var hook func(*citizen, Event) // runs between an outcome and its done record
		for _, host := range []string{"ann", "bob", "cyd"} {
			inline := 1 + r.Int64N(3000)
			var self *citizen
			m := newMachine(t, b, func(c *Config) {
				c.InlineBytes = inline
				c.MaxAge = 3 * time.Second
				c.FullWait = 10 * time.Minute
				old := c.OnEvent
				c.OnEvent = func(e Event) {
					old(e)
					if self != nil && hook != nil && self.running.Load() && !self.gate.isDead() {
						hook(self, e)
					}
				}
			})
			m.crash()
			m.host = host
			check(t, m.start(&gate{}))
			defer m.stop()
			onlyOneTxn(t, m.mem, func(s string) { log.add("  %s%s", host, s) })
			self = &citizen{machine: m, r: rand.New(rand.NewPCG(seed, uint64(host[0])))}
			ms = append(ms, self)
		}
		note := func(m *citizen) {
			for _, e := range m.takeEvents() {
				log.add("  %s: event %v %s %d->%d %d/%s %v", m.host, e.Kind, e.Op, e.Ino, e.NewIno, e.Parent, e.Name, e.Err)
				reported[e.Name] = true
				if e.Kind == Parked && len(m.bad) == 0 {
					fail("parked: %+v", e)
				}
			}
		}
		see := func(data []byte) {
			for _, l := range strings.Split(string(data), "\n") {
				if l != "" {
					seen[l] = true
				}
			}
		}
		n := 0
		token := func(r *rand.Rand, m *citizen) string {
			n++
			s := fmt.Sprintf("<%s %d %s>", m.host, n, strings.Repeat("z", r.IntN(60)*r.IntN(20)))
			return s
		}
		names := []string{"a.txt", "b", "c", "d"}
		dirNames := []string{"p", "q"}
		pickDir := func(r *rand.Rand, m *citizen) uint64 {
			d := uint64(root)
			for range r.IntN(3) {
				s, err := m.in.Lookup(bg, d, dirNames[r.IntN(2)])
				if err != nil || s.Type != metalog.TypeDir {
					break
				}
				d = s.Ino
			}
			return d
		}
		readName := func(m *citizen, dir uint64, name string) ([]byte, bool) {
			s, err := m.in.Lookup(bg, dir, name)
			if err != nil || s.Type != metalog.TypeFile {
				return nil, false
			}
			f, err := m.in.Open(bg, s.Ino)
			if err != nil {
				return nil, false
			}
			defer f.Close()
			return m.readFile(f), true
		}
		world := make(chan struct{}, 1) // like a mutex, but time may pass
		hook = func(m *citizen, e Event) {
			r := m.r
			world <- struct{}{}
			defer func() { <-world }()
			if done || r.IntN(2) == 0 || m.in.saysFirst() {
				return // a change would wait for a done record, and that for this function
			}
			for range 1 + r.IntN(3) {
				tok := token(r, m)
				line := []byte(tok + "\n")
				var err error
				what := "nothing"
				var f *File
				if r.IntN(2) == 0 { // the one that has just landed
					if x, err := m.in.Open(bg, e.NewIno); err == nil {
						defer x.Close()
						f = x
					}
				}
				if f == nil && len(m.files) > 0 && r.IntN(2) == 0 {
					f = m.files[r.IntN(len(m.files))]
				}
				if f != nil {
					m.in.mu.Lock()
					gone := f.n.gone
					m.in.mu.Unlock()
					if gone {
						continue
					}
					old := m.readFile(f)
					tokens[tok] = true
					contents[string(old)+string(line)] = true
					what = "append"
					_, err = f.WriteAt(bg, line, int64(len(old)), 1)
				} else {
					d := e.Ino
					if s, e := m.in.Stat(bg, d); e != nil || s.Type != metalog.TypeDir {
						d = pickDir(r, m)
					}
					name := fmt.Sprint("ev", n)
					what = fmt.Sprintf("create %d/%s", d, name)
					if f, err = m.in.Create(bg, d, name, 0o644, 1); err == nil {
						tokens[tok] = true
						contents[string(line)] = true
						_, err = f.WriteAt(bg, line, 0, 1)
						_ = f.Close()
					}
				}
				if err != nil {
					maybe[tok] = true
				}
				m.unsaved = append(m.unsaved, tok)
				log.add("  %s IN EVENT: %s %.14q: %v", m.host, what, tok, err)
			}
			if r.IntN(2) == 0 {
				m.gate.kill()
			}
		}
		for i := range *worldOps {
			m := ms[r.IntN(3)]
			in := m.in
			// Now and then no outcome was stored since the last turn. Whoever tries to
			// has doneMu.
			stuck := m.mem.noDone.Load()
			held := false
			for !held && !stuck && !m.gate.isDead() {
				if held = in.doneMu.TryLock(); held && in.saysFirst() {
					in.doneMu.Unlock() // changes wait for a done record
					held = false
				}
				if !held {
					time.Sleep(time.Millisecond)
				}
			}
			world <- struct{}{}
			m.st.freeze.Lock()
			dir, dir2 := pickDir(r, m), pickDir(r, m)
			name, name2 := names[r.IntN(4)], names[r.IntN(4)]
			what := ""
			var err error
			var tok string
			// put writes new content through f in one or two calls.
			put := func(f *File, off int64, old, data []byte) error {
				tok = token(r, m)
				line := []byte(tok + "\n")
				tokens[tok] = true
				m.unsaved = append(m.unsaved, tok)
				full := append(slices.Clone(old[:off]), line...)
				if int(off)+len(line) < len(old) {
					full = append(full, old[int(off)+len(line):]...)
				}
				contents[string(full)] = true
				_, err := f.WriteAt(bg, line, off, int64(i))
				if err != nil {
					maybe[tok] = true
				}
				return err
			}
			switch k := r.IntN(100); {
			case k < 12: // save in place
				what = "truncate+write " + name
				old, ok := readName(m, dir, name)
				var f *File
				if ok {
					f, err = in.Open(bg, m.lookup(dir, name).Ino)
				} else {
					f, err = in.Create(bg, dir, name, 0o644, 1)
				}
				if err != nil {
					break
				}
				if ok {
					see(old)
					err = f.Truncate(bg, 0, 1)
				}
				if err == nil {
					err = put(f, 0, nil, nil)
				}
				if r.IntN(3) == 0 && len(m.files) < 4 {
					m.files = append(m.files, f)
				} else {
					_ = f.Close()
				}
			case k < 25: // append through a new or an old handle
				what = "append " + name
				s, e := in.Lookup(bg, dir, name)
				if e != nil || s.Type != metalog.TypeFile {
					break
				}
				f, e := in.Open(bg, s.Ino)
				if e != nil {
					break
				}
				old := m.readFile(f)
				err = put(f, int64(len(old)), old, nil)
				if r.IntN(3) == 0 && len(m.files) < 4 {
					m.files = append(m.files, f)
				} else {
					_ = f.Close()
				}
			case k < 45: // editor
				tmp := "tmp"
				if r.IntN(3) == 0 {
					tmp = fmt.Sprint("tmp", i)
				}
				backup := r.IntN(4) == 0
				what = fmt.Sprintf("editor saves %s through %s, backup %v", name, tmp, backup)
				old, ok := readName(m, dir, name)
				if o, k := readName(m, dir, tmp); k { // left by another
					see(o)
					if err = in.Remove(bg, dir, tmp, false); err != nil {
						break
					}
				}
				var f *File
				if f, err = in.Create(bg, dir, tmp, 0o600, 1); err != nil {
					break
				}
				keep := r.IntN(2) == 0
				if keep && len(old) > 0 {
					contents[string(old)] = true
					if _, err = f.WriteAt(bg, old, 0, 1); err == nil {
						err = put(f, int64(len(old)), old, nil)
					}
				} else {
					err = put(f, 0, nil, nil)
				}
				if r.IntN(2) == 0 {
					_ = f.Close()
				} else {
					m.files = append(m.files, f)
				}
				if err != nil {
					break
				}
				if backup && ok {
					if o, k := readName(m, dir, name+"~"); k {
						see(o)
					}
					if err = in.Rename(bg, dir, name, dir, name+"~"); err != nil {
						break
					}
				} else if ok {
					see(old)
				}
				if r.IntN(2) == 0 {
					mode := uint32(0o640)
					_ = in.SetAttr(bg, f.Ino(), &mode, nil)
				}
				err = in.Rename(bg, dir, tmp, dir, name)
			case k < 52: // rename a file
				what = fmt.Sprintf("rename %d/%s to %d/%s", dir, name, dir2, name2)
				if dir != dir2 || name != name2 {
					if o, k := readName(m, dir2, name2); k {
						see(o)
					}
				}
				err = in.Rename(bg, dir, name, dir2, name2)
			case k < 58:
				what = "remove " + name
				if o, k := readName(m, dir, name); k {
					see(o)
				}
				err = in.Remove(bg, dir, name, false)
				if err == nil && r.IntN(2) == 0 { // and again
					what += " and create"
					var f *File
					if f, err = in.Create(bg, dir, name, 0o644, 1); err == nil {
						err = put(f, 0, nil, nil)
						_ = f.Close()
					}
				}
			case k < 72: // a handle that is open for long
				if len(m.files) == 0 {
					break
				}
				j := r.IntN(len(m.files))
				f := m.files[j]
				in.mu.Lock()
				gone := f.n.gone
				in.mu.Unlock()
				if gone || r.IntN(5) == 0 {
					what = "close a handle"
					if r.IntN(3) > 0 {
						_ = f.Close()
						m.files = slices.Delete(m.files, j, j+1)
					}
					break
				}
				old := m.readFile(f)
				switch r.IntN(4) {
				case 0:
					what = "handle: truncate"
					see(old)
					err = f.Truncate(bg, 0, 1)
				case 1:
					what = "handle: overwrite"
					see(old)
					contents[""] = true
					err = put(f, 0, old, nil)
				default:
					what = "handle: append"
					err = put(f, int64(len(old)), old, nil)
				}
			case k < 78:
				what = "mkdir"
				_, err = in.Mkdir(bg, dir, dirNames[r.IntN(2)], 0o755, 1)
			case k < 84:
				d, d2 := dirNames[r.IntN(2)], dirNames[r.IntN(2)]
				what = fmt.Sprintf("move folder %d/%s to %d/%s", dir, d, dir2, d2)
				err = in.Rename(bg, dir, d, dir2, d2)
			case k < 87:
				what = "rmdir"
				err = in.Remove(bg, dir, dirNames[r.IntN(2)], true)
			case k < 90:
				if s, e := in.Lookup(bg, dir, name); e == nil {
					what = "chmod " + name
					mode := uint32(r.IntN(0o777))
					err = in.SetAttr(bg, s.Ino, &mode, nil)
				}
			case k < 92:
				retire(t, r, b)
			case k < 95:
				what = "sync"
				if err = in.Sync(bg); err == nil {
					m.unsaved = nil
				}
			}
			m.st.freeze.Unlock()
			<-world
			if held {
				in.doneMu.Unlock()
			}
			if what != "" {
				log.add("%d %s: %s in %d: %.14q: %v, no outcome stored %v", i, m.host, what, dir, tok, err, stuck)
			}
			if stuck && r.IntN(3) > 0 {
				m.gate.kill()
			}
			switch r.IntN(6) {
			case 0:
				time.Sleep(time.Duration(r.IntN(2500)) * time.Millisecond)
			case 1:
				if !m.gate.isDead() {
					_ = m.log.CatchUp(bg)
				}
			}
			if m.gate.isDead() || r.IntN(30) == 0 {
				m.crash()
				m.mem.noDone.Store(false)
				m.mem.flaky.Store(r.Int32N(2) * r.Int32N(50))
				m.files = nil
				note(m)
				power := r.IntN(2) == 0
				log.add("%s: dead at %q, power loss %v", m.host, m.gate.at, power)
				for {
					if power {
						m.mem.losePower(r)
						if r.IntN(2) == 0 {
							m.st = b.newState(t)
						}
						world <- struct{}{}
						for _, s := range m.unsaved {
							maybe[s] = true
						}
						<-world
						m.unsaved = nil
					}
					if ends && r.IntN(3) == 0 {
						// Another copy of the disk finished our stream.
						settledTrick = true
						ended := map[metalog.ID]bool{}
						for id := range m.mem.intents {
							ended[id.Stream] = true
						}
						o := newOther(t, &netStore{Backend: b.Backend})
						for id := range ended {
							o.log.Settled(id, lastN)
						}
						o.do(&metalog.Create{Inode: metalog.Inode{Ino: metalog.NewIno(), Parent: root, Name: fmt.Sprint("x", i), Type: metalog.TypeSymlink, Target: "x", Mode: 0o777}})
						o.log.Close(bg)
						log.add("%s: streams ended by another", m.host)
					}
					killAt := 0
					if r.IntN(3) > 0 {
						killAt = 1 + r.IntN(1+r.IntN(300))
					}
					m.spoil(r, r.IntN(3) == 0)
					if len(m.bad) > 0 {
						resent["(conflict "+m.host] = true
						log.add("%s: cannot read %v", m.host, m.bad)
					}
					m.records(func(s string) { log.add("  %s has %s", m.host, s) })
					err := m.start(&gate{killAt: killAt, after: r.IntN(2) == 0})
					if err == nil {
						// Nobody may wait for doneMu while a change waits for the upload: the
						// time of the test would stand still. See also saysFirst.
						synctest.Wait()
						break
					}
					flaky := m.mem.flaky.Swap(0) > 0 && (errors.Is(err, errDisk) || errors.Is(err, context.DeadlineExceeded))
					if !flaky && !m.gate.isDead() { // before crash, which kills it
						fail("start %s: %v", m.host, err)
					}
					m.crash()
					note(m)
				}
			}
			note(m)
			m.mem.noDone.Store(r.IntN(8) == 0)
			m.mem.flaky.Store(r.Int32N(3) / 2 * r.Int32N(80))
		}
		world <- struct{}{}
		done = true
		<-world
		for _, m := range ms {
			m.mem.noDone.Store(false)
			m.mem.flaky.Store(0)
			m.crash()
			note(m)
			m.spoil(r, false)
			check(t, m.start(&gate{}))
			m.flush()
			note(m)
		}
		b.late_.Wait()
		_, files := logFiles(t, b)
		all := map[string]string{}
		for path, data := range files {
			if !contents[string(data)] {
				fail("%s has a content nobody ever had:\n%.300q", path, data)
			}
			for _, l := range strings.Split(string(data), "\n") {
				all[l] = path
			}
			if j := strings.LastIndex(path, "/") + 1; strings.Contains(path[j:], "(conflict") && !reported[path[j:]] && !settledTrick {
				by := path[strings.LastIndex(path, "(conflict"):]
				aside := strings.HasPrefix(by, "(conflict set aside ") && len(resent) > 0 // it does not say by whom
				for _, l := range strings.Split(string(data), "\n") {
					there := l == "" || seen[l]
					for other, x := range files {
						there = there || other != path && strings.Contains(string(x), l+"\n")
					}
					aside = aside && there // else it has not landed twice
				}
				if !aside && !resent[by[:len("(conflict ann")]] {
					fail("HIDDEN: nobody was told of %s", path)
				}
			}
		}
		for tok := range tokens {
			if all[tok] == "" && !seen[tok] && !maybe[tok] {
				fail("LOST: %.20q", tok)
			}
		}
		for _, m := range ms {
			check(t, m.log.CatchUp(bg))
			if s := diff(m.seen(), logTree(t, b)); s != "" {
				fail("%s sees\n%s", m.host, s)
			}
			if st := m.in.Stats(); st.Pending > 0 {
				fail("left: %+v", st)
			}
		}
	})
}
