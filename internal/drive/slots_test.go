package drive

import (
	"errors"
	"fmt"
	"maps"
	"math/rand/v2"
	"os"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/tejaswankalluri/open-spacefs/internal/ingest"
	"github.com/tejaswankalluri/open-spacefs/internal/metalog"
	"github.com/tejaswankalluri/open-spacefs/internal/nsdb"
)

// slots is how many a file has, and how many steps there are.
const slots = 300

// slotsIn says which slots of a content are written.
func slotsIn(s string) map[int]bool {
	out := map[int]bool{}
	for i := 0; i+4 <= len(s); i += 4 {
		if s[i] != '.' {
			out[i/4] = true
		}
	}
	return out
}

// TestSlots has two machines write each into slots of their own, always after they
// have opened the file for reading too. So nothing that was taken may ever be lost,
// whatever becomes a copy, and what a handle has shown does not go away again.
//
// DRIVE_SEED and DRIVE_RUNS choose the runs. With DRIVE_FULL there are more, with new seeds.
func TestSlots(t *testing.T) {
	seeds := []uint64{0, 1, 44}
	if full {
		seeds = nil
		for range 20 {
			seeds = append(seeds, rand.Uint64N(1<<32))
		}
	}
	if from, err := strconv.ParseUint(os.Getenv("DRIVE_SEED"), 10, 64); err == nil {
		n, _ := strconv.Atoi(os.Getenv("DRIVE_RUNS"))
		seeds = nil
		for i := range max(1, n) {
			seeds = append(seeds, from+uint64(i))
		}
	}
	for _, seed := range seeds {
		for _, more := range []bool{false, true} {
			t.Run(fmt.Sprintf("%d,more=%t", seed, more), func(t *testing.T) {
				t.Parallel()
				watchdog(t, 2*time.Minute)
				slotsRun(t, seed, more)
			})
		}
	}
}

// slotsRun is one run. more also makes, renames and rebuilds.
func slotsRun(t *testing.T, seed uint64, more bool) {
	r := rand.New(rand.NewPCG(seed, 77))
	b := newStore()
	type hand struct {
		h    *Handle
		has  map[int]bool
		path string
		id   int
	}
	type side struct {
		m    *machine
		f    *noCommit
		open []*hand

		rebuilds int
	}
	var ms []*side
	for range 2 {
		f := &noCommit{Backend: b}
		c := testConfig(f, t.TempDir())
		if seed%2 == 1 {
			c = often(c)
		}
		ms = append(ms, &side{m: boot(t, c), f: f})
	}
	for _, n := range []string{"a", "b"} {
		ok(t, ms[0].m.put(n, strings.Repeat("....", slots)))
	}
	ms[0].m.flush()
	ok(t, ms[1].m.ask())
	var trace []string
	log := func(s string, a ...any) { trace = append(trace, fmt.Sprintf(s, a...)) }
	bad := func(s string, a ...any) {
		t.Helper()
		t.Fatalf("%s\n%s", fmt.Sprintf(s, a...), strings.Join(trace[max(0, len(trace)-60):], "\n"))
	}
	read := func(w int, x *hand) {
		s, err := readAll(x.h)
		if errors.Is(err, ErrStale) {
			log("   m%d h%d read: stale", w, x.id)
			return
		}
		if err != nil {
			bad("read: %v", err)
		}
		now := slotsIn(strings.ReplaceAll(s, "\x00", "."))
		for k := range x.has {
			if !now[k] {
				bad("m%d h%d (%s, ino %x, twin %v) lost slot %d", w, x.id, x.path, x.h.f.n.ino, x.h.f.n.twin, k)
			}
		}
		x.has = now
	}
	ids := 0
	written, stales, writes := map[int]string{}, 0, 0
	names := func(m *machine) []string {
		var names []string
		var walk func(id uint64, path string)
		walk = func(id uint64, path string) {
			var sub []Entry
			var drop []uint64
			_, err := m.ReadDir(bg, id, "", 1000, true, func(e *Entry) bool {
				if e.Type == metalog.TypeDir {
					sub = append(sub, *e)
				} else {
					names = append(names, path+e.Name)
					if r.IntN(3) > 0 { // else as a kernel that keeps it
						drop = append(drop, e.ID)
					}
				}
				return true
			})
			if err != nil && !errors.Is(err, ErrStale) {
				bad("list: %v", err)
			}
			for _, id := range drop {
				m.Forget(id, 1)
			}
			for _, e := range sub {
				walk(e.ID, path+e.Name+"/")
				m.Forget(e.ID, 1)
			}
		}
		walk(RootID, "")
		slices.Sort(names)
		return names
	}
	news := 0
	for i := 0; i < slots; i++ {
		w := r.IntN(2)
		if more && r.IntN(12) == 0 {
			s := ms[w]
			switch r.IntN(6) {
			case 4:
				if s.rebuilds++; s.rebuilds > 2 {
					continue
				}
				log("%d m%d rebuild", i, w)
				e, err := s.m.acquire(bg)
				if err != nil {
					bad("acquire: %v", err)
				}
				s.m.repair(e, nsdb.ErrDamaged)
				s.m.release(e)
			case 5:
				log("%d m%d is closed and opened", i, w)
				for _, x := range s.open {
					ok(t, x.h.Close())
				}
				s.open = nil
				s.m = s.m.again()
			case 0:
				all := names(s.m)
				p := all[r.IntN(len(all))]
				news++
				to := fmt.Sprintf("r%d", news)
				err := s.m.rename(p, to)
				log("%d m%d rename %s to %s: %v", i, w, p, to, err)
				if err != nil && !errors.Is(err, ErrStale) && !isGone(err) {
					bad("rename: %v", err)
				}
			case 1:
				err := s.m.mkdir(fmt.Sprintf("d%d", r.IntN(6)))
				log("%d m%d mkdir: %v", i, w, err)
				if err != nil && !errors.Is(err, ingest.ErrExist) {
					bad("mkdir: %v", err)
				}
			default:
				p := fmt.Sprintf("n%d", r.IntN(8))
				if r.IntN(2) == 0 {
					p = fmt.Sprintf("d%d/n%d", r.IntN(6), r.IntN(3))
				}
				err := s.m.dir(p, func(dir uint64, name string) error {
					a, h, err := s.m.Create(bg, dir, name, 0o644, Flags{Excl: true})
					if err != nil {
						return err
					}
					ids++
					s.open = append(s.open, &hand{h: h, path: p, id: ids})
					s.m.Forget(a.ID, 1)
					log("   as h%d ino %x", ids, h.f.n.ino)
					return nil
				})
				log("%d m%d create %s: %v", i, w, p, err)
				if err != nil && !errors.Is(err, ingest.ErrExist) && !isGone(err) && !errors.Is(err, ErrStale) {
					bad("create: %v", err)
				}
			}
			continue
		}
		s := ms[w]
		var x *hand
		if len(s.open) > 0 {
			x = s.open[r.IntN(len(s.open))]
		}
		switch op := r.IntN(24); {
		case op < 4 && len(s.open) < 6:
			all := names(s.m)
			p := all[r.IntN(len(all))]
			if !more && r.IntN(2) == 0 {
				p = []string{"a", "b"}[r.IntN(2)]
			}
			h, err := s.m.open(p, Flags{Write: true})
			if err != nil {
				if !errors.Is(err, ErrStale) && !isGone(err) {
					bad("open: %v", err)
				}
				continue
			}
			ids++
			x = &hand{h: h, path: p, id: ids}
			log("%d m%d open %s as h%d ino %x", i, w, p, ids, h.f.n.ino)
			s.open = append(s.open, x)
			if r.IntN(3) > 0 {
				read(w, x)
			}
		case op < 6 && x != nil:
			log("%d m%d close h%d", i, w, x.id)
			ok(t, x.h.Close())
			s.open = slices.DeleteFunc(s.open, func(o *hand) bool { return o == x })
		case op < 14 && x != nil:
			_, err := x.h.WriteAt(bg, []byte(fmt.Sprintf("%04d", i)), int64(4*i))
			log("%d m%d write h%d ino %x: %v", i, w, x.id, x.h.f.n.ino, err)
			writes++
			if errors.Is(err, ErrStale) {
				stales++
				read(w, x)
				continue
			}
			if err != nil {
				bad("write: %v", err)
			}
			written[i] = fmt.Sprintf("m%d h%d", w, x.id)
			if x.has == nil {
				x.has = map[int]bool{}
			}
			x.has[i] = true
			if r.IntN(2) == 0 {
				read(w, x)
			}
		case op < 16 && x != nil:
			log("%d m%d read h%d", i, w, x.id)
			read(w, x)
		case op == 16:
			log("%d m%d reopen", i, w)
			s.m.reopen()
		case op == 17 || op == 18:
			s.f.down.Store(!s.f.down.Load())
			log("%d m%d down %v", i, w, s.f.down.Load())
		case op == 19 && !s.f.down.Load():
			log("%d m%d flush", i, w)
			s.m.flush()
		case op == 20 && x != nil:
			mode := uint32(0o600 + r.IntN(8))
			log("%d m%d chmod h%d", i, w, x.id)
			if _, err := s.m.SetAttr(bg, x.h.ID(), SetAttr{Mode: &mode}); err != nil && !errors.Is(err, ErrStale) {
				bad("chmod: %v", err)
			}
		case op == 21 && !s.f.down.Load():
			log("%d m%d settled", i, w)
			s.m.flush()
			s.m.settled()
		case op == 22:
			_ = s.m.ask()
		default:
			time.Sleep(time.Duration(r.IntN(60)) * time.Millisecond)
		}
	}
	for _, s := range ms {
		s.f.down.Store(false)
		for _, x := range s.open {
			ok(t, x.h.Close())
		}
	}
	for range 2 {
		for _, s := range ms {
			ok(t, s.m.ask())
			s.m.flush()
		}
	}
	ok(t, ms[0].m.ask())
	ta, tb := ms[0].m.tree(), ms[1].m.tree()
	if d := diffTrees(ta, tb); d != "" {
		bad("the machines differ: %.500s", d)
	}
	there := map[int]bool{}
	for _, s := range ta {
		if len(s) < 4 {
			continue // a folder
		}
		s = strings.ReplaceAll(s, "\x00", ".")
		maps.Copy(there, slotsIn(s[4:]))
	}
	for k, who := range written {
		if !there[k] {
			bad("slot %d of %s is lost", k, who)
		}
	}
	t.Logf("%d files, %d writes, %d stale", len(ta), writes, stales)
}
