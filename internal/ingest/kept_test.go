package ingest

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/tejaswankalluri/open-spacefs/internal/metalog"
)

// sink is a file in memory.
type sink struct {
	b    []byte
	puts int
}

func (s *sink) WriteAt(p []byte, off int64) (int, error) {
	s.puts++
	if need := int(off) + len(p); need > len(s.b) {
		s.b = append(s.b, make([]byte, need-len(s.b))...)
	}
	return copy(s.b[off:], p), nil
}

// keptNames returns what is kept, by name.
func (m *machine) keptNames() map[string]Kept {
	all := map[string]Kept{}
	for _, k := range m.in.Kept() {
		if all[k.Name].ID != "" {
			m.t.Errorf("%q is there twice", k.Name)
		}
		all[k.Name] = k
	}
	return all
}

// one returns the only thing that is kept.
func (m *machine) one(name string) Kept {
	m.t.Helper()
	all := m.in.Kept()
	if len(all) != 1 || all[0].Name != name {
		m.t.Fatalf("kept: %+v", all)
	}
	return all[0]
}

func isData(text string) func(*memRec) bool {
	return func(r *memRec) bool { return r.Type == recData && bytes.Equal(r.data[1:], []byte(text)) }
}

// clean makes sure that nothing is left of what was given up, now and after a restart.
func (m *machine) clean(b *netStore, want tree) {
	m.t.Helper()
	for range 2 {
		if d := diff(m.seen(), want); d != "" {
			m.t.Errorf("here: %s", d)
		}
		m.flush()
		if d := diff(logTree(m.t, b), want); d != "" {
			m.t.Errorf("in the log: %s", d)
		}
		if st := m.in.Stats(); st.Pending != 0 || st.Parked != 0 || len(m.in.Kept()) != 0 {
			m.t.Errorf("%+v, kept %+v", st, m.in.Kept())
		}
		m.noEvents()
		m.restart()
	}
}

// TestGiveUpAPart: one of two changes of a file cannot be read.
func TestGiveUpAPart(t *testing.T) {
	bubble(t, nil, func(t *testing.T, b *netStore, m *machine) {
		old := noise(1, 3<<20)
		m.save(root, "f", old)
		m.save(root, "other", []byte("other"))
		m.flush()
		b.down.Store(true)
		f := m.open(root, "f")
		m.write(f, 1000, []byte("one"))
		mode := uint32(0o600)
		check(t, m.in.SetAttr(bg, f.Ino(), &mode, nil))
		m.write(f, 2000, []byte("two"))
		m.write(f, 4<<20, []byte("end"))
		check(t, f.Close())
		spoil(t, m, isData("one"))
		b.down.Store(false)
		time.Sleep(3 * time.Minute)
		if e := m.takeEvents(); len(e) == 0 || e[0].Kind != Parked || e[0].Name != "f" {
			t.Fatalf("%+v", e)
		}
		k := m.one("f")
		if k.Size != 4<<20+3 || !k.HasData || k.New || k.Type != metalog.TypeFile || k.Op != "write" || !errors.Is(k.Err, errDamaged) || k.Ino != m.lookup(root, "f").Ino || k.Parent != root || k.Time.IsZero() {
			t.Errorf("%+v", k)
		}

		// Save has all but that, and changes nothing.
		want := append(slices.Clone(old), make([]byte, 1<<20+3)...)
		copy(want[2000:], "two")
		copy(want[4<<20:], "end")
		var s sink
		got, err := m.in.Save(bg, k.ID, &s)
		check(t, err)
		if got.Size != k.Size || len(got.Notes) != 0 || len(got.Missing) != 1 || got.Missing[0].Off != 1000 || got.Missing[0].Len != 3 || !errors.Is(got.Missing[0].Err, errRecord) {
			t.Errorf("%+v", got)
		}
		clear(want[1000:1003])
		if !bytes.Equal(s.b, want) {
			t.Error("Save has written something else")
		}
		ended, cancel := context.WithCancel(bg)
		cancel()
		if _, err := m.in.Save(ended, k.ID, &s); !errors.Is(err, context.Canceled) {
			t.Errorf("%v", err)
		}
		if err := m.in.Discard(ended, k.ID); !errors.Is(err, context.Canceled) {
			t.Errorf("%v", err)
		}

		// Nothing goes away that was not named as it is now.
		for _, ids := range [][]string{nil, {""}, {"all"}, {k.ID, "0123456789ab"}} {
			if err := m.in.Discard(bg, ids...); err == nil {
				t.Fatalf("%q was given up", ids)
			}
		}
		f = m.open(root, "f")
		if err := m.in.Discard(bg, k.ID); !errors.Is(err, ErrInUse) {
			t.Errorf("%v", err)
		}
		m.write(f, 3000, []byte("three"))
		check(t, f.Close())
		if err := m.in.Discard(bg, k.ID); !errors.Is(err, ErrNoSuchChange) {
			t.Errorf("%v", err)
		}
		if _, err := m.in.Save(bg, k.ID, &s); !errors.Is(err, ErrNoSuchChange) {
			t.Errorf("%v", err)
		}
		was := m.one("f").ID
		m.restart()
		time.Sleep(3 * time.Minute)
		m.takeEvents()
		if k = m.one("f"); k.ID != was {
			t.Errorf("another ID after a restart: %s, %s", k.ID, was)
		}
		check(t, m.in.Discard(bg, k.ID, k.ID))
		all := tree{"other": describe(metalog.TypeFile, 0o644, []byte("other"), ""), "f": describe(metalog.TypeFile, 0o600, old, "")}
		m.clean(b, all)

		f = m.open(root, "f") // it can be used again
		check(t, f.Truncate(bg, 0, 5))
		m.write(f, 0, []byte("new"))
		check(t, f.Close())
		all["f"] = describe(metalog.TypeFile, 0o600, []byte("new"), "")
		m.clean(b, all)
	})
}

// TestGiveUpNew: a new file cannot be read. If it has replaced another, that is back, with
// what was changed in it.
func TestGiveUpNew(t *testing.T) {
	for _, how := range []string{"new", "over another", "over a changed one"} {
		over := how != "new"
		bubble(t, nil, func(t *testing.T, b *netStore, m *machine) {
			m.save(root, "app", []byte("old"))
			m.flush()
			want := m.seen()
			b.down.Store(true)
			if how == "over a changed one" {
				f := m.open(root, "app")
				m.write(f, 3, []byte(" and new"))
				check(t, f.Close())
				want = m.seen()
			}
			m.save(root, "tmp", []byte("one"))
			name := "tmp"
			if over {
				name = "app"
				check(t, m.in.Rename(bg, root, "tmp", root, "app"))
			}
			spoil(t, m, isData("one"))
			b.down.Store(false)
			time.Sleep(3 * time.Minute)
			m.takeEvents()
			k := m.one(name)
			if !k.New || !k.HasData || k.Size != 3 {
				t.Errorf("%+v", k)
			}
			var s sink
			got, err := m.in.Save(bg, k.ID, &s)
			check(t, err)
			if got.Size != 3 || len(got.Missing) != 1 || got.Missing[0].Len != 3 || s.puts > 0 {
				t.Errorf("%+v", got)
			}
			check(t, m.in.Discard(bg, k.ID))
			m.clean(b, want)
		})
	}
}

// TestGiveUpReplaced: a new file cannot be read, and the next save has replaced it since.
// That waits for it. With the first one given up it lands beside the version in the log.
func TestGiveUpReplaced(t *testing.T) {
	for _, restart := range []bool{false, true} {
		bubble(t, nil, func(t *testing.T, b *netStore, m *machine) {
			m.save(root, "app", []byte("old"))
			m.flush()
			b.down.Store(true)
			for _, text := range []string{"one", "two"} {
				m.save(root, "tmp", []byte(text))
				check(t, m.in.Rename(bg, root, "tmp", root, "app"))
			}
			spoil(t, m, isData("one"))
			b.down.Store(false)
			time.Sleep(3 * time.Minute)
			if restart {
				m.restart()
				time.Sleep(3 * time.Minute)
			}
			k := m.one("app")
			if !k.New || k.Size != 3 {
				t.Errorf("%+v", k)
			}
			check(t, m.in.Discard(bg, k.ID))
			m.flush()
			var all []string
			_, files := logFiles(t, b)
			for name, text := range files {
				all = append(all, strings.TrimPrefix(name, "/")+"="+string(text))
			}
			slices.Sort(all)
			if len(all) != 2 || !slices.ContainsFunc(all, func(s string) bool { return strings.HasSuffix(s, "=two") }) || !slices.Contains(all, "app=old") {
				t.Errorf("the log has %q", all)
			}
			if d := diff(logTree(t, b), m.seen()); d != "" {
				t.Error(d)
			}
		})
	}
}

// TestGiveUpFolder: a new folder is parked, and has a new file in it. It is not given up
// before that is gone.
func TestGiveUpFolder(t *testing.T) {
	bubble(t, nil, func(t *testing.T, b *netStore, m *machine) {
		b.down.Store(true)
		d := m.mkdir(root, "d")
		m.save(d, "in", []byte("in"))
		m.in.mu.Lock()
		i := slices.IndexFunc(m.in.steps, func(s *step) bool { return s.kind == stepCreate && s.name == "d" })
		s := m.in.steps[i]
		m.in.mu.Unlock()
		m.in.park(s, errRecord)
		k := m.one("d")
		if err := m.in.Discard(bg, k.ID); !errors.Is(err, ErrTied) {
			t.Errorf("%v", err)
		}
		if m.lookup(d, "in").Size != 2 || m.one("d").ID != k.ID {
			t.Error("something was given up")
		}
		check(t, m.in.Remove(bg, d, "in", false))
		check(t, m.in.Discard(bg, k.ID))
		m.takeEvents() // that it is parked
		b.down.Store(false)
		m.clean(b, tree{})
	})
}

// TestGiveUpSentReplacer: the rename that replaced a new file since is on its way. Then the
// outcome is needed first.
func TestGiveUpSentReplacer(t *testing.T) {
	bubble(t, nil, func(t *testing.T, b *netStore, m *machine) {
		m.save(root, "app", []byte("old"))
		m.flush()
		b.down.Store(true)
		for _, text := range []string{"one", "two"} {
			m.save(root, "tmp", []byte(text))
			check(t, m.in.Rename(bg, root, "tmp", root, "app"))
		}
		spoil(t, m, isData("one"))
		b.down.Store(false)
		time.Sleep(3 * time.Minute)
		k := m.one("app")
		m.in.mu.Lock()
		n, _ := m.in.findKept(k.ID)
		by := n.replacedBy()
		m.in.mu.Unlock()
		set := func(state stepState) {
			m.in.mu.Lock()
			defer m.in.mu.Unlock()
			by.state = state
		}
		set(stepGrouped)
		err := m.in.Discard(bg, k.ID)
		set(stepPending)
		if !errors.Is(err, ErrInUse) {
			t.Fatalf("%v", err)
		}
		check(t, m.in.Discard(bg, k.ID))
		m.flush()
	})
}

// TestGiveUpNotStored: there is no room to store what was given up. Until there is, nothing
// else is sent, not even what was about to be.
func TestGiveUpNotStored(t *testing.T) {
	bubble(t, func(c *Config) { c.Linger = time.Second }, func(t *testing.T, b *netStore, m *machine) {
		m.save(root, "f", []byte("old"))
		m.flush()
		b.down.Store(true)
		m.save(root, "new", []byte("one"))
		spoil(t, m, isData("one"))
		b.down.Store(false)
		time.Sleep(3 * time.Minute)
		k := m.one("new")
		m.mkdir(root, "d")
		time.Sleep(100 * time.Millisecond) // it is about to be sent
		m.mem.noDone.Store(true)
		if err := m.in.Discard(bg, k.ID); !errors.Is(err, ErrNotStored) {
			t.Errorf("%v", err)
		}
		time.Sleep(time.Minute)
		if all := logTree(t, b); len(all) != 1 {
			t.Errorf("the log has %q", all)
		}
		if err := m.in.Discard(bg, k.ID); !errors.Is(err, ErrFull) { // it does not wait forever
			t.Errorf("again: %v", err)
		}
		ctx, cancel := context.WithTimeout(bg, time.Millisecond)
		defer cancel()
		if err := m.in.Discard(ctx, k.ID); !errors.Is(err, context.DeadlineExceeded) {
			t.Errorf("again: %v", err)
		}
		m.mem.noDone.Store(false)
		m.flush()
		if all := logTree(t, b); len(all) != 2 {
			t.Errorf("the log has %q", all)
		}
		m.restart()
		if all := m.in.Kept(); len(all) > 0 {
			t.Errorf("%+v", all)
		}
	})
}

// TestSaveAfterLanding: of two changes of a file one has landed. The new base is in a record
// after those of the other. Then a record cannot be read, so the file is set aside. Save has
// both changes, wherever the process ended.
func TestSaveAfterLanding(t *testing.T) {
	old := noise(1, 5000)
	seconds := []struct {
		name string
		do   func(t *testing.T, m *machine, f *File)
		want func() []byte
	}{
		{"write", func(t *testing.T, m *machine, f *File) { m.write(f, 2000, []byte("two")) },
			func() []byte { return append(append(slices.Clone(old[:2000]), "two"...), old[2003:]...) }},
		{"append", func(t *testing.T, m *machine, f *File) { m.write(f, 6000, []byte("two")) },
			func() []byte { return append(append(slices.Clone(old), make([]byte, 1000)...), "two"...) }},
		{"shorten", func(t *testing.T, m *machine, f *File) { check(t, f.Truncate(bg, 3000, 5)) },
			func() []byte { return slices.Clone(old[:3000]) }},
		{"shorten and extend", func(t *testing.T, m *machine, f *File) {
			check(t, f.Truncate(bg, 3000, 5))
			check(t, f.Truncate(bg, 7000, 5))
		}, func() []byte { return append(slices.Clone(old[:3000]), make([]byte, 4000)...) }},
	}
	for _, second := range seconds {
		hits := 0
		for k := 1; k < 40; k++ {
			bubble(t, nil, func(t *testing.T, b *netStore, m *machine) {
				m.save(root, "f", old)
				m.flush()
				b.down.Store(true)
				f := m.open(root, "f")
				m.write(f, 1000, []byte("one"))
				mode, mtime := uint32(0o600), int64(9)
				check(t, m.in.SetAttr(bg, f.Ino(), &mode, nil))
				second.do(t, m, f)
				check(t, m.in.SetAttr(bg, f.Ino(), nil, &mtime))
				check(t, f.Close())
				m.gate.mu.Lock()
				m.gate.n, m.gate.killAt = 0, k
				m.gate.mu.Unlock()
				b.down.Store(false)
				time.Sleep(3 * time.Minute)
				m.crash()
				types := map[uint16]int{}
				last := uint64(0)
				for _, r := range m.mem.Live() {
					types[r.Type]++
					if r.Type == recAttr {
						last = r.Seq
					}
				}
				if last == 0 || types[recData]+types[recTruncate] == 0 {
					return
				}
				if types[recNext] > 0 {
					hits++
				}
				m.mem.recs[last].data[0]++
				check(t, m.start(&gate{}))
				time.Sleep(3 * time.Minute)
				want := second.want()
				copy(want[1000:], "one")
				if len(m.in.Kept()) == 0 { // that record was done
					m.flush()
					_, files := logFiles(t, b)
					for name, have := range files {
						if !bytes.Equal(have, want) {
							t.Errorf("%s, killed at step %q: %s is wrong in the log", second.name, m.gate.at, name)
						}
					}
					return
				}
				k := m.one("f")
				s := sink{}
				got, err := m.in.Save(bg, k.ID, &s)
				check(t, err)
				have := append(s.b, make([]byte, max(0, int(got.Size)-len(s.b)))...)
				if len(got.Missing)+len(got.Notes) > 0 || k.Size != got.Size || !bytes.Equal(have, want) {
					t.Errorf("%s, killed at step %q, records %v: %d bytes, want %d; %+v", second.name, m.gate.at, types, len(have), len(want), got)
				}
			})
		}
		if hits == 0 {
			t.Errorf("%s: it never came to that", second.name)
		}
	}
}

// TestSaveShort: the content in the log is shorter than its size. Save says so.
func TestSaveShort(t *testing.T) {
	r := &salvor{ctx: bg, w: &sink{}}
	b := &build{old: []metalog.Chunk{{Kind: metalog.ChunkInline, Len: 3, Data: []byte("abc")}}, at: []int64{0, 3}}
	for _, p := range []piece{{kind: pieceBelow, off: 1, n: 5}, {kind: pieceBelow, off: 10, n: 2}} {
		check(t, r.below(b, p))
	}
	if all := r.out.Missing; len(all) != 2 || all[0].Off != 3 || all[0].Len != 3 || all[1].Off != 10 || all[1].Len != 2 || !errors.Is(all[0].Err, errShort) {
		t.Errorf("%+v", all)
	}
}

// TestGiveUpAside: Open could not read a record about something.
func TestGiveUpAside(t *testing.T) {
	old := noise(1, 2<<20)
	for _, c := range []struct {
		name  string
		do    func(t *testing.T, m *machine)
		spoil func(*memRec) bool
		check func(t *testing.T, m *machine, kept map[string]Kept) // gives all up
	}{
		{"attributes", func(t *testing.T, m *machine) {
			f := m.open(root, "f")
			m.write(f, 1000, []byte("one"))
			mode := uint32(0o600)
			check(t, m.in.SetAttr(bg, f.Ino(), &mode, nil))
			check(t, f.Truncate(bg, 1<<20, 5))
			m.write(f, 2000, []byte("two"))
			check(t, f.Close())
		}, ofType(recAttr), func(t *testing.T, m *machine, kept map[string]Kept) {
			k := kept["f"]
			if len(kept) != 1 || k.Op != "unreadable" || k.Size != 1<<20 || !k.HasData || k.New || len(k.With) != 0 {
				t.Errorf("%+v", kept)
			}
			var s sink
			got, err := m.in.Save(bg, k.ID, &s)
			check(t, err)
			want := slices.Clone(old[:1<<20])
			copy(want[1000:], "one")
			copy(want[2000:], "two")
			if len(got.Missing) > 0 || len(got.Notes) > 0 || !bytes.Equal(s.b, want) {
				t.Errorf("%+v", got)
			}
			check(t, m.in.Discard(bg, k.ID))
		}},
		{"what it was", func(t *testing.T, m *machine) {
			f := m.open(root, "f")
			m.write(f, 1000, []byte("one"))
			check(t, f.Close())
		}, ofType(recBase), func(t *testing.T, m *machine, kept map[string]Kept) {
			k := kept[""] // nobody knows its name
			if len(kept) != 1 || !k.HasData {
				t.Fatalf("%+v", kept)
			}
			var s sink
			got, err := m.in.Save(bg, k.ID, &s)
			check(t, err)
			if len(got.Notes) != 2 || got.Size != 1003 || len(s.b) != 1003 || string(s.b[1000:]) != "one" {
				t.Errorf("%+v", got)
			}
			if len(got.Missing) != 1 || got.Missing[0].Off != 0 || got.Missing[0].Len != 1000 {
				t.Errorf("not said to be missing: %+v", got)
			}
			check(t, m.in.Discard(bg, k.ID))
		}},
		{"one replaces another", func(t *testing.T, m *machine) {
			f := m.open(root, "f")
			m.write(f, 1000, []byte("one"))
			check(t, f.Close())
			m.save(root, "tmp", []byte("new"))
			check(t, m.in.Rename(bg, root, "tmp", root, "f"))
		}, ofType(recRename), func(t *testing.T, m *machine, kept map[string]Kept) {
			a, x := kept["f"], kept["tmp"]
			if len(kept) != 2 || !slices.Equal(a.With, []string{x.ID}) || !slices.Equal(x.With, []string{a.ID}) || !x.New || a.New {
				t.Fatalf("%+v", kept)
			}
			for _, id := range []string{a.ID, x.ID} {
				if err := m.in.Discard(bg, id); !errors.Is(err, ErrTied) {
					t.Errorf("%v", err)
				}
			}
			if n := len(m.in.Kept()); n != 2 {
				t.Errorf("%d are left", n)
			}
			check(t, m.in.Discard(bg, a.ID, x.ID))
		}},
		{"a folder", func(t *testing.T, m *machine) {
			dir := m.mkdir(root, "dir")
			m.save(dir, "in", []byte("new"))
			m.mkdir(dir, "sub")
		}, func(r *memRec) bool {
			c, err := decodeCreate(r.data)
			return r.Type == recCreate && err == nil && c.name == "dir"
		}, func(t *testing.T, m *machine, kept map[string]Kept) {
			dir := kept[""]
			if len(kept) != 3 || len(dir.With) != 2 || !dir.New || len(kept["in"].With) != 0 {
				t.Fatalf("%+v", kept)
			}
			if err := m.in.Discard(bg, dir.ID); !errors.Is(err, ErrTied) {
				t.Errorf("%v", err)
			}
			check(t, m.in.Discard(bg, kept["in"].ID))
			if all := m.keptNames(); len(all) != 2 || !slices.Equal(all[""].With, []string{kept["sub"].ID}) {
				t.Errorf("%+v", all)
			}
			if _, err := m.in.Save(bg, kept["sub"].ID, &sink{}); !errors.Is(err, ErrInvalid) {
				t.Errorf("%v", err)
			}
			check(t, m.in.Discard(bg, dir.ID, kept["sub"].ID))
		}},
	} {
		t.Run(c.name, func(t *testing.T) {
			bubble(t, nil, func(t *testing.T, b *netStore, m *machine) {
				m.save(root, "f", old)
				m.flush()
				b.down.Store(true)
				c.do(t, m)
				m.save(root, "fine", []byte("fine"))
				m.crash()
				spoil(t, m, c.spoil)
				b.down.Store(false)
				check(t, m.start(&gate{}))
				time.Sleep(time.Minute)
				m.takeEvents()
				want := tree{"f": describe(metalog.TypeFile, 0o644, old, ""), "fine": describe(metalog.TypeFile, 0o644, []byte("fine"), "")}
				if d := diff(m.seen(), want); d != "" {
					t.Error(d)
				}
				c.check(t, m, m.keptNames())
				m.clean(b, want)
			})
		})
	}
}

// TestGiveUpRandom: whatever was changed and damaged, giving up one after the other ends
// only what was named, and then all that is left is uploaded.
func TestGiveUpRandom(t *testing.T) {
	for seed := range uint64(300 / scale()) {
		t.Run(fmt.Sprint(seed), func(t *testing.T) {
			bubble(t, nil, func(t *testing.T, b *netStore, m *machine) {
				rnd := rand.New(rand.NewPCG(seed, 1))
				dirs := []uint64{root, m.mkdir(root, "d0")}
				names := []string{"a", "b", "c", "e"}
				step := func() {
					dir, name := dirs[rnd.IntN(len(dirs))], names[rnd.IntN(len(names))]
					s, err := m.in.Lookup(bg, dir, name)
					switch x := rnd.IntN(10); {
					case err != nil && x < 8:
						m.save(dir, name, noise(rnd.Uint64(), 1+rnd.IntN(200)))
					case err != nil:
						if n := fmt.Sprint("d", len(dirs)); len(dirs) < 5 {
							dirs = append(dirs, m.mkdir(dir, n))
						}
					case x < 4:
						f, err := m.in.Open(bg, s.Ino)
						check(t, err)
						m.write(f, int64(rnd.IntN(300)), noise(rnd.Uint64(), 1+rnd.IntN(100)))
						if x == 0 {
							check(t, f.Truncate(bg, int64(rnd.IntN(300)), 7))
						}
						check(t, f.Close())
					case x < 5:
						mode := uint32(rnd.IntN(0o777))
						check(t, m.in.SetAttr(bg, s.Ino, &mode, nil))
					case x < 6:
						check(t, m.in.Remove(bg, dir, name, false))
					default:
						_ = m.in.Rename(bg, dir, name, dirs[rnd.IntN(len(dirs))], names[rnd.IntN(len(names))])
					}
				}
				for range rnd.IntN(8) {
					step()
				}
				m.flush()
				b.down.Store(true)
				for range 3 + rnd.IntN(12) {
					step()
				}
				restart := rnd.IntN(3) > 0
				if restart {
					m.crash()
				}
				live := m.mem.Live()
				m.mem.mu.Lock()
				for _, r := range live {
					if x := m.mem.recs[r.Seq]; x != nil && rnd.IntN(6) == 0 && (x.Type == recData || restart && x.Type != recStream && x.Type != recDone) {
						x.data[0]++
					}
				}
				m.mem.mu.Unlock()
				b.down.Store(false)
				if restart {
					check(t, m.start(&gate{}))
				}
				time.Sleep(3 * time.Minute)
				busy, tied := 0, 0
				for {
					all := m.in.Kept()
					if len(all) == 0 {
						if time.Sleep(3 * time.Minute); len(m.in.Kept()) == 0 { // nor what has waited
							break
						}
						continue
					}
					k := all[rnd.IntN(len(all))]
					if k.HasData {
						_, err := m.in.Save(bg, k.ID, &sink{})
						check(t, err)
					}
					ids := append(slices.Clone(k.With), k.ID)
					err := m.in.Discard(bg, ids...)
					if errors.Is(err, ErrTied) && k.Op == "create" && tied < 1000 { // things in a new folder
						tied++
						continue
					}
					if errors.Is(err, ErrInUse) && busy < 5 {
						busy++
						time.Sleep(time.Minute)
						continue
					}
					if err != nil {
						m.in.mu.Lock()
						for _, s := range m.in.steps {
							t.Logf("%v of %q (%p), state %d, seqs %v, held %v, other %p, made %v", s.kind, s.node.view.name, s.node, s.state, s.seqs, s.held != nil, s.other, s.node.created())
						}
						m.in.mu.Unlock()
						t.Fatalf("%+v: %v", k, err)
					}
					have := map[string]bool{}
					for _, k := range m.in.Kept() {
						have[k.ID] = true
					}
					for _, k := range all {
						if have[k.ID] == slices.Contains(ids, k.ID) {
							t.Errorf("gave up %v; %s, %q: kept %v", ids, k.ID, k.Name, have[k.ID])
						}
					}
					time.Sleep(time.Duration(rnd.IntN(3)) * time.Minute)
				}
				m.takeEvents()
				m.flush()
				if d := diff(logTree(t, b), m.seen()); d != "" {
					t.Error(d)
				}
				m.restart()
				m.flush()
				if n := len(m.in.Kept()); n > 0 || m.in.Stats().Parked > 0 {
					t.Errorf("%d are back", n)
				}
			})
		})
	}
}
