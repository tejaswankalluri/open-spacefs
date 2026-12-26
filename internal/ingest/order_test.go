package ingest

import (
	"errors"
	"fmt"
	"maps"
	"math/rand/v2"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/tejaswankalluri/open-spacefs/internal/metalog"
	"github.com/tejaswankalluri/open-spacefs/internal/pack"
)

// TestMovesInOrder: two moves of folders, the second of which is only possible after the first. The first
// one goes into a new folder, so it waits for the second commit. Between them the user
// makes a folder, moves it, and removes it. That must not let the second move go first.
func TestMovesInOrder(t *testing.T) {
	for _, between := range []bool{false, true} {
		for _, restart := range []bool{false, true} {
			t.Run(fmt.Sprintf("between %v, restart %v", between, restart), func(t *testing.T) {
				bubble(t, nil, func(t *testing.T, b *netStore, m *machine) {
					a := m.mkdir(root, "a")
					inner := m.mkdir(a, "b")
					m.save(a, "file", []byte("file"))
					m.flush()
					b.down.Store(true)
					check(t, m.in.Rename(bg, a, "b", m.mkdir(root, "new"), "b"))
					if between {
						m.mkdir(root, "tmp")
						check(t, m.in.Rename(bg, root, "tmp", root, "tmp2"))
						check(t, m.in.Remove(bg, root, "tmp2", true))
					}
					check(t, m.in.Rename(bg, root, "a", inner, "a"))
					check(t, m.in.Sync(bg))
					want := m.seen()
					if restart {
						m.crash()
						b.down.Store(false)
						b.latency = time.Second // nothing is sent before the next line
						check(t, m.start(&gate{}))
					}
					b.down.Store(false)
					m.flush()
					time.Sleep(time.Minute)
					for _, e := range m.takeEvents() {
						t.Errorf("event %v %v %q %v", e.Kind, e.Op, e.Name, e.Err)
					}
					if s := diff(want, logTree(t, b)); s != "" {
						t.Errorf("the log is not what the user did: %s\n%v", s, slices.Sorted(maps.Keys(logTree(t, b))))
					}
				})
			})
		}
	}
}

// TestHeldFolder: the mode of a new folder is changed, and another folder replaces it. The process ends
// at any time, and the replacement can be refused, as somebody has put a file into it.
func TestHeldFolder(t *testing.T) {
	for _, refused := range []bool{false, true} {
		for crash := range 30 {
			t.Run(fmt.Sprintf("refused %v, crash after %d", refused, crash), func(t *testing.T) {
				bubble(t, nil, func(t *testing.T, b *netStore, m *machine) {
					o := newOther(t, b)
					defer o.log.Close(bg)
					m.mkdir(root, "other")
					m.flush()
					b.setLatency(30 * time.Millisecond)
					b.down.Store(true)
					x := m.mkdir(root, "x")
					mode := uint32(0o700)
					check(t, m.in.SetAttr(bg, x, &mode, nil))
					check(t, m.in.Rename(bg, root, "other", root, "x"))
					check(t, m.in.Sync(bg))
					put := false
					m.onSubmit = func(r *metalog.Request) {
						if _, ok := r.Ops[0].(*metalog.Create); !ok && refused && !put {
							put = true
							o.do(&metalog.Create{Inode: metalog.Inode{Ino: metalog.NewIno(), Parent: x, Name: "in it", Type: metalog.TypeDir, Mode: 0o755}})
						}
					}
					b.down.Store(false)
					time.Sleep(time.Duration(crash*10) * time.Millisecond)
					m.crash()
					check(t, m.start(&gate{}))
					m.flush()
					check(t, m.log.CatchUp(bg))
					all := logTree(t, b)
					n := 0
					for _, e := range m.takeEvents() {
						n++
						t.Logf("event %v %v %q %v", e.Kind, e.Op, e.Name, e.Err)
					}
					if !refused && (len(all) != 1 || all["x"] != "dir 755") {
						t.Errorf("%v", all)
					}
					if refused && put {
						t.Logf("%v", all)
						if all["x/in it"] == "" || all["x"] != "dir 700" && all["other"] != "" {
							t.Errorf("%v", all)
						}
					}
					if s := diff(m.seen(), all); s != "" {
						t.Error(s)
					}
				})
			})
		}
	}
}

// TestFolderMoves makes, moves and removes folders at random on one machine, often without
// a network and with a restart in between. A folder can only be moved into another one if
// the changes before that are in the log, so none may overtake another one that it needs.
// In the end the log must have what the user sees, and nobody else is there for a conflict.
func TestFolderMoves(t *testing.T) {
	t.Parallel()
	eachSeed(t, *modelRuns, func(t *testing.T, seed uint64) {
		r := rand.New(rand.NewPCG(seed, 21))
		b := newStore(t)
		m := newMachine(t, b, func(c *Config) { c.MaxAge, c.MaxPending = time.Second, 1000 })
		defer m.stop()
		var did journal
		fail := func(f string, a ...any) { t.Helper(); did.print(t); t.Fatalf(f, a...) }
		number := func(path string) uint64 {
			ino := uint64(root)
			for _, name := range strings.Split(path, "/") {
				if path != "" {
					ino = m.lookup(ino, name).Ino
				}
			}
			return ino
		}
		split := func(path string) (dir uint64, name string) {
			i := strings.LastIndexByte(path, '/')
			return number(path[:max(i, 0)]), path[i+1:]
		}
		do := func(what string, err error) {
			did.add("%s: %v", what, err)
			for _, e := range []error{nil, ErrExist, ErrNotExist, ErrNotEmpty, ErrInvalid, ErrNotDir, ErrIsDir} {
				if errors.Is(err, e) {
					return
				}
			}
			fail("%s: %v", what, err)
		}
		move := func(from, to string) {
			dir, name := split(from)
			dir2, name2 := split(to)
			do("move "+from+" to "+to, m.in.Rename(bg, dir, name, dir2, name2))
		}
		for round := range 6 {
			for range 5 + r.IntN(25) {
				all := m.seen()
				paths := slices.Sorted(maps.Keys(all))
				dirs := []string{""}
				for _, p := range paths {
					if strings.HasPrefix(all[p], "dir") {
						dirs = append(dirs, p)
					}
				}
				any := func(of []string) string { return of[r.IntN(len(of))] }
				fresh := func() string {
					return strings.TrimPrefix(any(dirs)+"/"+string(rune('a'+r.IntN(4))), "/")
				}
				switch k := r.IntN(23); {
				case k < 6 || len(paths) == 0:
					p := fresh()
					dir, name := split(p)
					_, err := m.in.Mkdir(bg, dir, name, 0o755, 1)
					do("mkdir "+p, err)
				case k < 13:
					move(any(paths), fresh())
				case k < 14: // a change of the mode is held by what replaces or removes the folder
					p := any(paths)
					dir, name := split(p)
					mode := uint32(0o700 + r.IntN(8))
					do("chmod "+p, m.in.SetAttr(bg, m.lookup(dir, name).Ino, &mode, nil))
				case k < 15: // two change places
					x, y := any(paths), any(paths)
					if x+"/" > y+"/" {
						x, y = y, x
					}
					if x == y || strings.HasPrefix(y, x+"/") {
						continue
					}
					if _, ok := all["tmp"]; ok {
						continue
					}
					move(x, "tmp")
					move(y, x)
					move("tmp", y)
				case k < 18:
					p := any(paths)
					dir, name := split(p)
					do("remove "+p, m.in.Remove(bg, dir, name, strings.HasPrefix(all[p], "dir")))
				case k < 19:
					p := fresh()
					dir, name := split(p)
					f, err := m.in.Create(bg, dir, name, 0o644, 1)
					do("create "+p, err)
					if err == nil {
						m.write(f, 0, []byte(p))
						check(t, f.Close())
					}
				case k < 21:
					d := time.Duration(r.IntN(3000)) * time.Millisecond
					did.add("wait %v", d)
					time.Sleep(d)
				case r.IntN(3) == 0:
					did.add("restart")
					m.restart()
					if s := diff(m.seen(), all); s != "" {
						fail("after a restart: %s", s)
					}
				}
				if r.IntN(10) == 0 {
					b.down.Store(!b.down.Load())
					did.add("down %v", b.down.Load())
				}
			}
			b.setLatency(time.Duration(r.IntN(500)) * time.Millisecond)
			b.down.Store(false)
			want := m.seen()
			m.flush()
			for _, s := range []string{diff(m.seen(), want), diff(logTree(t, b), want)} {
				if s != "" {
					fail("round %d: %s", round, s)
				}
			}
			if e := m.takeEvents(); len(e) > 0 {
				fail("round %d: events %+v", round, e)
			}
			b.down.Store(r.IntN(3) > 0)
			did.add("all is in the log; down %v", b.down.Load())
		}
	})
}

// TestNeedlessWait: a new file that was called tmp for a moment waits for another tmp,
// which could not be read when it was made. Then something replaces or removes it. That
// waits for the other tmp only after a restart, see checkReplay. It must not matter in
// which order the two get into the log, and what comes in between.
func TestNeedlessWait(t *testing.T) {
	for _, then := range []string{"replace", "replace, write", "replace, remove", "replace, make tmp anew"} {
		for _, first := range []string{"none", "the rename"} {
			for _, how := range []string{"", "lost", "dies", "dies often", "tmp is taken", "refused"} {
				t.Run(fmt.Sprintf("%s, %s first, %s", then, first, how), func(t *testing.T) {
					bubble(t, func(c *Config) { c.InlineBytes = 1 << 10; c.MaxAge = time.Second }, func(t *testing.T, b *netStore, m *machine) {
						o := newOther(t, b)
						defer o.log.Close(bg)
						m.save(root, "a", []byte("old"))
						m.save(root, "b", []byte("theirs"))
						m.flush()
						b.down.Store(true)
						late := []byte("LATE")
						if first == "the rename" {
							late = noise(3, 5<<10) // its upload takes time
						}
						m.save(root, "tmp", late)
						m.crash()
						undo := spoil(t, m, ofType(recCreate))
						check(t, m.start(&gate{}))
						m.save(root, "tmp", []byte("replaced"))
						check(t, m.in.Rename(bg, root, "tmp", root, "d"))
						m.crash()
						undo()
						m.takeEvents()
						check(t, m.start(&gate{}))
						check(t, m.in.Rename(bg, root, "b", root, "d"))
						want := "theirs"
						switch then {
						case "replace, write":
							f := m.open(root, "d")
							m.write(f, 0, []byte("OURS"))
							check(t, f.Close())
							want = "OURSrs"
						case "replace, remove":
							check(t, m.in.Remove(bg, root, "d", false))
							want = ""
						case "replace, make tmp anew":
							if _, err := m.in.Lookup(bg, root, "tmp"); err == nil {
								check(t, m.in.Rename(bg, root, "tmp", root, "e"))
							}
							m.save(root, "tmp", []byte("anew"))
						}
						// All of this is set before the lock is taken, and read after the committer has
						// had it.
						refused := false
						if first == "the rename" {
							b.onPut = func(key string) {
								i := strings.Index(key, "/packs/")
								if refused || i < 0 {
									return
								}
								refused = true // tmp is refused, but not the rename in the same commit
								id, err := pack.ParseID(key[len(key)-32:])
								check(t, err)
								o.do(&metalog.AddPack{Pack: id, Size: 100, Kind: pack.KindData}, &metalog.SetPackState{Pack: id, State: metalog.PackRetiring},
									&metalog.SetPackState{Pack: id, State: metalog.PackDeleted})
							}
						}
						tries, after := 0, false // of the late one, and whether the last came after the rename
						in := m.in
						var tmp *step
						m.onSubmit = func(q *metalog.Request) {
							in.mu.Lock()
							ino := tmp.node.base.logIno
							in.mu.Unlock()
							for _, op := range q.Ops {
								if c, ok := op.(*metalog.Create); ok && c.Inode.Ino == ino {
									tries, after = tries+1, logTree(t, b)["b"] == ""
								}
							}
						}
						if how == "lost" {
							b.lostAfter = 1
						}
						// A process that did all this without a restart may not have the wait.
						m.in.mu.Lock()
						waits := 0
						tmp = m.in.steps[0]
						if tmp.kind != stepCreate || len(tmp.seqs) == 0 {
							t.Fatal("the late file is not the first")
						}
						for _, s := range m.in.steps {
							if s.held == nil && s.node != tmp.node {
								n := len(s.deps)
								s.deps = slices.DeleteFunc(s.deps, func(d *step) bool { return d == tmp })
								waits += n - len(s.deps)
							}
						}
						m.in.mu.Unlock()
						if waits == 0 {
							t.Fatal("the test does not reach what it is about")
						}
						switch how {
						case "tmp is taken":
							m.in.mu.Lock()
							i := slices.IndexFunc(m.in.steps, func(s *step) bool { return s.kind == stepCreate && s.held == nil })
							ino := m.in.steps[i].node.base.logIno
							m.in.mu.Unlock()
							o.take(ino)
						case "refused":
							n := o.at("b")
							o.do(&metalog.Remove{Ino: n.Ino, Seen: n.Ver})
						}
						b.setLatency(200 * time.Millisecond)
						b.down.Store(false)
						switch how {
						case "lost":
							time.Sleep(3 * time.Second)
						case "dies", "dies often":
							for i := range 40 {
								time.Sleep(time.Duration(100+37*i) * time.Millisecond)
								m.crash()
								check(t, m.start(&gate{}))
								if how == "dies" {
									break
								}
							}
						}
						m.flush()
						check(t, m.log.CatchUp(bg))
						all := logTree(t, b)
						if s := diff(m.seen(), all); s != "" {
							t.Errorf("the user sees something else: %s", s)
						}
						if how != "refused" {
							if have := all["d"]; want != "" && have != describe(metalog.TypeFile, 0o644, []byte(want), "") || want == "" && have != "" {
								t.Errorf("d is %q", have)
							}
						}
						if first == "the rename" && !refused {
							t.Error("no pack of tmp was refused")
						}
						if first == "the rename" && how == "" && (tries != 2 || !after) {
							t.Errorf("the late one was sent %d times, after the rename %v: %v", tries, after, all)
						}
						n := 0
						for path, x := range all {
							if strings.HasSuffix(x, fmt.Sprintf("%x", pack.Sum(late))) {
								n++
							}
							if how != "refused" && strings.HasSuffix(x, fmt.Sprintf("%x", pack.Sum([]byte("replaced")))) {
								t.Errorf("what was replaced is back as %s", path)
							}
						}
						if n != 1 {
							t.Errorf("there are %d of the late file: %v", n, all)
						}
					})
				})
			}
		}
	}
}

// TestLateFolderReplaces: two new folders cannot be read for a while, and the second one
// was to replace the first. Meanwhile the user makes a folder with the same name, moves it
// and goes on there. In the log the first one becomes that folder, and the second one is
// still to replace it. It must not.
func TestLateFolderReplaces(t *testing.T) {
	for _, work := range []bool{false, true} {
		t.Run(fmt.Sprintf("work %v", work), func(t *testing.T) {
			bubble(t, nil, func(t *testing.T, b *netStore, m *machine) {
				m.save(root, "keep", nil)
				m.flush()
				b.down.Store(true)
				m.mkdir(root, "dir")
				check(t, m.in.Rename(bg, root, "dir", root, "dir2"))
				m.mkdir(root, "dir")
				check(t, m.in.Rename(bg, root, "dir", root, "dir2"))
				m.crash()
				undo := spoil(t, m, ofType(recCreate))
				check(t, m.start(&gate{}))
				m.mkdir(root, "dir")
				b.down.Store(false)
				time.Sleep(time.Minute) // it is in the log
				b.down.Store(true)
				check(t, m.in.Rename(bg, root, "dir", root, "dir2"))
				dir := m.lookup(root, "dir2").Ino
				if work {
					m.save(dir, "work", []byte("work"))
				}
				m.crash()
				undo()
				check(t, m.start(&gate{}))
				b.down.Store(false)
				m.flush()
				m.save(m.lookup(root, "dir2").Ino, "more", []byte("more"))
				m.flush()
				check(t, m.log.CatchUp(bg))
				if now := m.lookup(root, "dir2"); now.LogIno != dir {
					t.Errorf("dir2 is %d, was %d", now.LogIno, dir)
				}
				all := logTree(t, b)
				if all["dir2/more"] == "" || (all["dir2/work"] != "") != work || all["dir2 (conflict set aside 2000-01-01)"] == "" {
					t.Errorf("the log has %v", all)
				}
				if s := diff(m.seen(), all); s != "" {
					t.Error(s)
				}
			})
		})
	}
}

// TestLateFolderRemove: a new folder that was removed again cannot be read for a while.
// Meanwhile the user makes a folder of that name and saves a file in it. The removal goes
// first, as what the file was sent with is taken. The file must get into the log all the
// same, and the user be told where.
func TestLateFolderRemove(t *testing.T) {
	bubble(t, nil, func(t *testing.T, b *netStore, m *machine) {
		x := m.save(root, "keep", nil)
		m.flush()
		b.down.Store(true)
		m.mkdir(root, "p")
		check(t, m.in.Remove(bg, root, "p", true))
		m.crash()
		undo := spoil(t, m, ofType(recCreate))
		check(t, m.start(&gate{}))
		m.mkdir(root, "p")
		b.down.Store(false)
		time.Sleep(time.Minute)
		b.down.Store(true)
		m.save(m.lookup(root, "p").Ino, "work", []byte("work"))
		m.crash()
		undo()
		check(t, m.start(&gate{}))
		both := false // are to be sent
		old := m.in.cfg.OnEvent
		m.in.cfg.OnEvent = func(e Event) {
			old(e)
			m.in.mu.Lock()
			defer m.in.mu.Unlock()
			n := 0
			for _, s := range m.in.steps {
				if s.state == stepPending && (s.kind == stepRemove || s.kind == stepCreate) {
					n++
				}
			}
			both = both || n == 2 && len(m.in.late) == 0
			checkTouch(m.in)
		}
		took := false
		m.onSubmit = func(r *metalog.Request) {
			if c, ok := r.Ops[0].(*metalog.Create); ok && c.Inode.Name == "work" && !took {
				took = true
				c := *c
				c.Inode.Ino = x
				r.Ops = []metalog.Op{&c}
			}
		}
		b.down.Store(false)
		m.flush()
		check(t, m.log.CatchUp(bg))
		if !both {
			t.Error("the removal and the new file were not waiting together")
		}
		all := logTree(t, b)
		if all["p (conflict me 2000-01-01)/work"] == "" {
			t.Errorf("the log has %v", all)
		}
		if s := diff(m.seen(), all); s != "" {
			t.Error(s)
		}
		if !slices.ContainsFunc(m.takeEvents(), func(e Event) bool { return e.Kind == Conflict && e.Name == "work" }) {
			t.Error("the user was not told")
		}
	})
}

// touched returns what checkTouch panics with.
func touched(g *Ingest) (what string) {
	defer func() {
		if r := recover(); r != nil {
			what = fmt.Sprint(r)
		}
	}()
	checkTouch(g)
	return ""
}

// TestCheckTouch: checkTouch fails if a folder can be removed or replaced before the file
// in it is gone, also if a commit was begun for both and the process has started since.
func TestCheckTouch(t *testing.T) {
	for _, how := range []string{"removed", "replaced", "removed after a move"} {
		for _, sent := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s, sent %v", how, sent), func(t *testing.T) {
				bubble(t, nil, func(t *testing.T, b *netStore, m *machine) {
					m.save(m.mkdir(root, "p"), "f", nil)
					m.mkdir(root, "q")
					m.save(root, "g", nil)
					m.flush()
					b.down.Store(true)
					if p := m.lookup(root, "p").Ino; how == "removed after a move" {
						check(t, m.in.Rename(bg, p, "f", root, "g"))
					} else {
						check(t, m.in.Remove(bg, p, "f", false))
					}
					kind := stepRemove
					if how == "replaced" {
						kind = stepRename
						check(t, m.in.Rename(bg, root, "q", root, "p"))
					} else {
						check(t, m.in.Remove(bg, root, "p", true))
					}
					if sent {
						m.crash()
						check(t, m.start(&gate{}))
					}
					m.in.mu.Lock()
					defer m.in.mu.Unlock()
					i := slices.IndexFunc(m.in.steps, func(s *step) bool {
						return s.kind == kind && s.state != stepSettled && s.node.base.typ == metalog.TypeDir
					})
					s := m.in.steps[i]
					if sent {
						m.mem.mu.Lock()
						m.mem.begun = map[uint64]bool{}
						for _, x := range m.in.steps { // all of them in one commit
							for _, seq := range x.seqs {
								m.mem.begun[seq] = true
							}
						}
						m.mem.mu.Unlock()
					}
					if what := touched(m.in); what != "" {
						t.Fatal(what)
					}
					deps := s.deps
					s.deps = nil
					if what := touched(m.in); !strings.Contains(what, "a folder in common and no order") {
						t.Errorf("without the order: %q", what)
					}
					m.gate.kill()
					if what := touched(m.in); what != "" {
						t.Errorf("a killed process was checked: %s", what)
					}
					s.deps = deps
				})
			})
		}
	}
}

// TestRefusedThenLost: a folder is removed, or replaced by another one. The log does not do
// that, as another machine has put something in it. So the folder is back, and the user
// saves a file there. The power fails before the outcome is stored, another record cannot
// be read, so that no commit is sent again as it was, and what the other machine had there
// is gone. Now the log would end the folder, and nothing says that the file comes first.
// The file must get into the log all the same, and the user be told where.
func TestRefusedThenLost(t *testing.T) {
	for _, how := range []string{"removed", "replaced"} {
		t.Run(how, func(t *testing.T) {
			bubble(t, nil, func(t *testing.T, b *netStore, m *machine) {
				m.mkdir(root, "p")
				m.mkdir(root, "q")
				m.flush()
				o := newOther(t, &netStore{Backend: b.Backend})
				defer o.log.Close(bg)
				x := metalog.NewIno()
				o.do(&metalog.Create{Inode: metalog.Inode{Ino: x, Parent: m.lookup(root, "p").LogIno, Name: "x", Type: metalog.TypeSymlink, Target: "x", Mode: 0o777}})
				var disk map[uint64]*memRec // as the power loss leaves it
				m.onSubmit = func(r *metalog.Request) {
					if disk == nil {
						m.mem.set(func() { disk = maps.Clone(m.mem.recs) })
					}
				}
				if how == "removed" {
					check(t, m.in.Remove(bg, root, "p", true))
				} else {
					check(t, m.in.Rename(bg, root, "q", root, "p"))
				}
				time.Sleep(time.Minute)
				b.down.Store(true)
				kind := map[string]EventKind{"removed": Refused, "replaced": Conflict}[how]
				if !slices.ContainsFunc(m.takeEvents(), func(e Event) bool { return e.Kind == kind }) {
					t.Fatal("the folder was ended")
				}
				from := m.lastSeq()
				m.save(m.lookup(root, "p").Ino, "work", []byte("work"))
				to := m.lastSeq()
				m.save(root, "bad", nil)
				m.crash()
				for seq, r := range m.mem.recs {
					if seq > from {
						disk[seq] = r
					}
				}
				m.mem.recs = disk
				spoil(t, m, func(r *memRec) bool { return r.Type == recCreate && r.Seq > to })
				o.do(&metalog.Remove{Ino: x})
				check(t, m.start(&gate{}))
				m.in.mu.Lock()
				if what := touched(m.in); what != "" {
					t.Error(what)
				}
				opened := m.in.opened
				m.in.opened = from // then this process would have made the file
				if touched(m.in) == "" {
					t.Error("a file in a folder that is removed here was not found")
				}
				m.in.opened = opened
				m.in.mu.Unlock()
				b.down.Store(false)
				time.Sleep(5 * time.Minute)
				check(t, m.log.CatchUp(bg))
				all := logTree(t, b)
				if all["p (conflict me 2000-01-01)/work"] == "" {
					t.Errorf("the log has %v", all)
				}
				if s := diff(m.seen(), all); s != "" {
					t.Error(s)
				}
				if !slices.ContainsFunc(m.takeEvents(), func(e Event) bool { return e.Kind == Conflict && e.Name == "work" }) {
					t.Error("the user was not told")
				}
			})
		})
	}
}

// TestLateNewFile: a new file cannot be read for a while. Meanwhile the user makes another
// one of its name. Then it is renamed and written to, cannot be read again, and the other
// one is removed. Whether a process creates it under its first or its last name, it
// has to get into the log once, whole and under the last name. See folded in checkReplay.
func TestLateNewFile(t *testing.T) {
	reached := 0
	for _, again := range []string{"readable", "not readable again", "other removed before"} {
		for _, dies := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s, dies %v", again, dies), func(t *testing.T) {
				bubble(t, func(c *Config) { c.MaxAge = time.Second }, func(t *testing.T, b *netStore, m *machine) {
					b.down.Store(true)
					m.save(root, "b", []byte("one "))
					ofA := func(id uint64) func(*memRec) bool {
						return func(r *memRec) bool { x, _ := parseIDs(r.Header); return x == id && r.Type == recCreate }
					}
					id, _ := parseIDs(lastOf(t, m, recCreate).Header)
					restart := func(change func()) {
						t.Helper()
						m.crash()
						change()
						check(t, m.start(&gate{}))
					}
					var undo func()
					restart(func() { undo = spoil(t, m, ofA(id)) })
					m.save(root, "b", []byte("other"))
					restart(func() { undo() })
					var late string
					for name := range m.seen() {
						if strings.HasPrefix(name, "b (") {
							late = name
						}
					}
					if late == "" {
						t.Fatalf("the user sees %v", m.seen())
					}
					write := func(at int64, s string) {
						f := m.open(root, "d")
						m.write(f, at, []byte(s))
						check(t, f.Close())
					}
					remove := func() { check(t, m.in.Remove(bg, root, "b", false)) }
					check(t, m.in.Rename(bg, root, late, root, "d"))
					write(4, "two ")
					if again == "other removed before" {
						remove()
					}
					if again != "readable" {
						restart(func() { undo = spoil(t, m, ofA(id)) })
						restart(func() { undo() })
					}
					write(8, "three")
					if again != "other removed before" {
						remove()
					}
					m.in.mu.Lock()
					kinds := ""
					for _, s := range m.in.steps {
						if s.state != stepSettled && s.node.base.id == id {
							kinds += s.kind.String() + " "
						}
					}
					m.in.mu.Unlock()
					t.Log(kinds)
					if strings.Contains(kinds, "rename") {
						reached++
					}
					if dies {
						restart(func() {})
					}
					b.down.Store(false)
					m.flush()
					if have := contents(t, b); !slices.Equal(have, []string{"one two three"}) {
						t.Errorf("the log has %q", have)
					}
					if tr := logTree(t, b); len(tr) != 1 || tr["d"] == "" {
						t.Errorf("the log has %v", tr)
					}
				})
			})
		}
	}
	if reached == 0 {
		t.Error("no case creates the file under its first name")
	}
}
