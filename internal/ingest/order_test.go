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
