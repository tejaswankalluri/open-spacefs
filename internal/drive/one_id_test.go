package drive

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/tejaswankalluri/open-spacefs/internal/ingest"
	"github.com/tejaswankalluri/open-spacefs/internal/metalog"
	"github.com/tejaswankalluri/open-spacefs/internal/nsdb"
)

// copied has program A with x open, which becomes a conflict copy. down keeps this machine
// from uploading. The copy has the name copy. If busy is set, A cannot read, and its file
// is locked, so that the copy can be looked up before A has been brought there; then the
// caller has to unlock it.
func copied(t *testing.T, busy bool) (o, m *machine, down *noCommit, a *Handle, copy string, heard func(Change) bool) {
	t.Helper()
	b := newStore()
	down = &noCommit{Backend: b}
	c := testConfig(down, t.TempDir())
	var mu sync.Mutex
	all := map[Change]bool{}
	c.OnChange = func(cs []Change) {
		mu.Lock()
		defer mu.Unlock()
		for _, c := range cs {
			all[c] = true
		}
	}
	heard = func(c Change) bool {
		mu.Lock()
		defer mu.Unlock()
		return all[c]
	}
	o, m = boot(t, testConfig(b, t.TempDir())), boot(t, c)
	ok(t, o.put("x", "................"))
	o.flush()
	ok(t, m.ask())
	a, err := m.open("x", Flags{Write: true, WriteOnly: busy})
	ok(t, err)
	t.Cleanup(func() { a.Close() })
	down.down.Store(true)
	_, err = a.WriteAt(bg, []byte("AAAA"), 0)
	ok(t, err)
	ok(t, o.put("x", "THEIRS"))
	o.flush()
	a.f.mu.Lock()
	down.down.Store(false)
	m.flush()
	eventually(t, "the copy", func() error {
		_, err := m.ReadDir(bg, RootID, "", 10, false, func(e *Entry) bool {
			if e.Name != "x" {
				copy = e.Name
			}
			return true
		})
		if err == nil && copy == "" {
			err = errors.New("none")
		}
		return err
	})
	if !busy {
		a.f.mu.Unlock()
	}
	return o, m, down, a, copy, heard
}

// TestOneID opens a conflict copy by its name as soon as it is there, while the program
// that made it still has it open. Both must have the same file, whatever they do.
func TestOneID(t *testing.T) {
	t.Parallel()
	write := func(t *testing.T, h *Handle, s string, off int64) {
		t.Helper()
		_, err := h.WriteAt(bg, []byte(s), off)
		ok(t, err)
	}
	lands := func(m *machine) { m.flush(); m.settled() }
	for _, c := range []struct {
		name string
		// do gets the two programs in turn as a and b, and does all but the last step,
		// which is that b writes "BBBB" at 12.
		do   func(t *testing.T, o, m *machine, down *noCommit, copy string, a, b *Handle)
		want string
	}{
		{"writes, lands", func(t *testing.T, o, m *machine, down *noCommit, copy string, a, b *Handle) {
			write(t, a, "aaaa", 4)
			lands(m)
		}, "AAAAaaaa....BBBB"},
		{"writes, closes, lands", func(t *testing.T, o, m *machine, down *noCommit, copy string, a, b *Handle) {
			write(t, a, "aaaa", 4)
			ok(t, a.Close())
			lands(m)
		}, "AAAAaaaa....BBBB"},
		{"closes while it is pending", func(t *testing.T, o, m *machine, down *noCommit, copy string, a, b *Handle) {
			down.down.Store(true)
			write(t, a, "aaaa", 4)
			ok(t, a.Close())
			down.down.Store(false)
			lands(m)
		}, "AAAAaaaa....BBBB"},
		{"cannot read, closes", func(t *testing.T, o, m *machine, down *noCommit, copy string, a, b *Handle) {
			h, err := m.open(copy, Flags{Write: true, WriteOnly: true})
			ok(t, err)
			write(t, h, "aaaa", 4)
			ok(t, h.Close())
			lands(m)
		}, "AAAAaaaa....BBBB"},
		{"cannot read, stays open", func(t *testing.T, o, m *machine, down *noCommit, copy string, a, b *Handle) {
			h, err := m.open(copy, Flags{Write: true, WriteOnly: true})
			ok(t, err)
			t.Cleanup(func() { h.Close() })
			write(t, h, "aaaa", 4)
			lands(m)
		}, "AAAAaaaa....BBBB"},
		{"truncates by name", func(t *testing.T, o, m *machine, down *noCommit, copy string, a, b *Handle) {
			size := int64(8)
			_, err := m.SetAttr(bg, a.ID(), SetAttr{Size: &size})
			ok(t, err)
			lands(m)
		}, "AAAA....\x00\x00\x00\x00BBBB"},
		{"truncates to 0 and writes", func(t *testing.T, o, m *machine, down *noCommit, copy string, a, b *Handle) {
			ok(t, a.Truncate(bg, 0))
			write(t, a, "aaaa", 0)
		}, "aaaa\x00\x00\x00\x00\x00\x00\x00\x00BBBB"},
		{"changes the mode while it is pending", func(t *testing.T, o, m *machine, down *noCommit, copy string, a, b *Handle) {
			down.down.Store(true)
			write(t, b, "bbbb", 4)
			mode := uint32(0o644)
			_, err := m.SetAttr(bg, a.ID(), SetAttr{Mode: &mode})
			ok(t, err)
			down.down.Store(false)
		}, "AAAAbbbb....BBBB"},
		{"becomes a copy again", func(t *testing.T, o, m *machine, down *noCommit, copy string, a, b *Handle) {
			down.down.Store(true)
			write(t, a, "aaaa", 4)
			ok(t, o.ask())
			ok(t, o.put(copy, "THEIRS TOO"))
			o.flush()
			down.down.Store(false)
			m.flush()
			s, err := readAll(b)
			ok(t, err)
			eq(t, "what b reads", s, "AAAAaaaa........")
		}, "AAAAaaaa....BBBB"},
	} {
		for _, swap := range []bool{false, true} {
			for _, repair := range []bool{false, true} {
				t.Run(fmt.Sprintf("%s,swap=%t,repair=%t", c.name, swap, repair), func(t *testing.T) {
					t.Parallel()
					o, m, down, a, name, _ := copied(t, false)
					b, err := m.open(name, Flags{Write: true})
					ok(t, err)
					t.Cleanup(func() { b.Close() })
					eq(t, "the IDs", b.ID(), a.ID())
					_, err = readAll(b)
					ok(t, err)
					if swap {
						a, b = b, a
					}
					c.do(t, o, m, down, name, a, b)
					if repair {
						m.reopen()
					}
					write(t, b, "BBBB", 12)
					for range 2 {
						s, err := readAll(b)
						ok(t, err)
						eq(t, "content", s, c.want)
						lands(m)
					}
					tree, n := m.tree(), 0
					for p, s := range tree {
						if p != "x" && s == "644 "+c.want {
							n++
						}
					}
					if n != 1 || tree["x"] != "644 THEIRS" || len(tree) != 2+strings.Count(c.name, "again") {
						t.Errorf("%q", tree)
					}
					eq(t, "copies", m.conflicts(), 1+strings.Count(c.name, "again"))
					eq(t, "IDs that were given up", m.gaveUp(), 0)
				})
			}
		}
	}
}

func (m *machine) gaveUp() int {
	m.Drive.mu.Lock()
	defer m.Drive.mu.Unlock()
	return m.Drive.retired
}

// TestOneIDAtOnce has both programs write at the same time, while changes land: each into
// slots of its own, and then both append.
func TestOneIDAtOnce(t *testing.T) {
	t.Parallel()
	for _, appends := range []bool{false, true} {
		t.Run(fmt.Sprint("appends=", appends), func(t *testing.T) { atOnce(t, appends) })
	}
}

func atOnce(t *testing.T, appends bool) {
	_, m, _, a, name, _ := copied(t, false)
	b, err := m.open(name, Flags{Write: true, Append: appends})
	ok(t, err)
	defer b.Close()
	if appends {
		if a, err = m.open(name, Flags{Write: true, Append: true}); err != nil {
			t.Fatal(err)
		}
		defer a.Close()
	}
	n := few(8000, 1500)
	var wg sync.WaitGroup
	var inode sync.Mutex // the kernel holds it from finding the end to the answer
	for w, h := range []*Handle{a, b} {
		wg.Go(func() {
			for i := range n {
				off := int64(16 + 4*(2*i+w))
				if appends {
					inode.Lock()
					at, err := m.Stat(bg, h.ID())
					ok(t, err)
					off = at.Size
				}
				_, err := h.WriteAt(bg, fmt.Appendf(nil, "%d%03d", w, i%1000), off)
				ok(t, err)
				if appends {
					inode.Unlock()
				}
			}
		})
	}
	wg.Go(func() {
		for range 10 {
			m.flush()
			time.Sleep(10 * time.Millisecond)
		}
	})
	wg.Wait()
	m.flush()
	m.settled()
	s := m.tree()[name]
	eq(t, "size", len(s), len("644 ")+16+8*n)
	eq(t, "of both", strings.Count(s, "0000")+strings.Count(s, "1000") >= 2*((n+999)/1000), true)
	next := [2]int{}
	for i := len("644 ") + 16; i < len(s); i += 4 {
		w := s[i] - '0'
		if want := fmt.Sprintf("%d%03d", w, next[w]%1000); s[i:i+4] != want {
			t.Fatalf("at %d: %q, want %q", i, s[i:i+4], want)
		}
		next[w]++
	}
	eq(t, "the copies", m.conflicts(), 1)
	eq(t, "IDs that were given up", m.gaveUp(), 0)
}

// TestOneIDGone removes or replaces the copy by its name while both have it open.
func TestOneIDGone(t *testing.T) {
	t.Parallel()
	for _, replace := range []bool{false, true} {
		_, m, _, a, name, _ := copied(t, false)
		b, err := m.open(name, Flags{Write: true})
		ok(t, err)
		defer b.Close()
		want := map[string]string{"x": "644 THEIRS"}
		if replace {
			ok(t, m.put("new", "new"))
			ok(t, m.rename("new", name))
			want[name] = "644 new"
		} else {
			ok(t, m.remove(name, false))
		}
		for i, h := range []*Handle{a, b} {
			_, err := h.WriteAt(bg, []byte{'0' + byte(i)}, int64(4+i))
			ok(t, err)
		}
		for _, h := range []*Handle{a, b} {
			s, err := readAll(h)
			ok(t, err)
			eq(t, "what is open", s, "AAAA01..........")
		}
		m.flush()
		m.settled()
		if d := diffTrees(m.tree(), want); d != "" {
			t.Error(d)
		}
	}
}

// TestRetired looks a copy up while the program that made it is busy, so that there is an
// ID more. When that program is brought to the copy, the ID is given up: nothing works with
// it any more, what was written through it stays, and the name leads to the other ID.
func TestRetired(t *testing.T) {
	t.Parallel()
	for _, landed := range []bool{false, true} {
		_, m, down, a, name, heard := copied(t, true)
		at, err := m.Lookup(bg, RootID, name)
		ok(t, err)
		eq(t, "another ID", at.ID != a.ID(), true)
		b, err := m.OpenFile(bg, at.ID, Flags{Write: true})
		ok(t, err)
		reader, err := m.OpenFile(bg, at.ID, Flags{})
		ok(t, err)
		s, err := readAll(b)
		ok(t, err)
		eq(t, "what b reads", s, "AAAA............")
		down.down.Store(!landed)
		_, err = b.WriteAt(bg, []byte("BBBB"), 12)
		ok(t, err)
		ok(t, b.Err())
		if landed {
			m.flush()
		}
		a.f.mu.Unlock()
		eventually(t, "the end of the ID", func() error {
			if m.gaveUp() != 1 {
				return errors.New("it is still there")
			}
			return nil
		})

		size, mode := int64(1), uint32(0o600)
		_, serr := m.Stat(bg, at.ID)
		_, oerr := m.OpenFile(bg, at.ID, Flags{})
		_, terr := m.SetAttr(bg, at.ID, SetAttr{Size: &size})
		_, merr := m.SetAttr(bg, at.ID, SetAttr{Mode: &mode})
		_, werr := b.WriteAt(bg, []byte("no"), 0)
		_, perr := b.WriteBack(bg, []byte("no"), 0)
		_, rerr := b.ReadAt(bg, make([]byte, 4), 0)
		_, rerr2 := reader.ReadAt(bg, make([]byte, 4), 0)
		for what, err := range map[string]error{
			"stat": serr, "open": oerr, "truncate by name": terr, "chmod": merr, "write": werr, "page": perr, "read": rerr, "read of a reader": rerr2,
			"truncate": b.Truncate(bg, 1), "fsync": b.Sync(bg), "the end": b.Err(),
		} {
			if !errors.Is(err, ErrStale) {
				t.Errorf("%s: %v", what, err)
			}
		}
		ok(t, reader.Err()) // it has not written
		for _, c := range []Change{{ID: at.ID, Data: true}, {ID: RootID, Name: name}} {
			eventually(t, "the kernel is told", func() error {
				if !heard(c) {
					return fmt.Errorf("%+v is missing", c)
				}
				return nil
			})
		}
		now, err := m.Lookup(bg, RootID, name)
		ok(t, err)
		eq(t, "the ID of the name", now.ID, a.ID())
		b2, err := m.OpenFile(bg, now.ID, Flags{Write: true})
		ok(t, err)
		_, err = b2.WriteAt(bg, []byte("b"), 8)
		ok(t, err)
		_, err = a.WriteAt(bg, []byte("aaaa"), 4)
		ok(t, err)
		down.down.Store(false)
		m.flush() // the handles of the ID do not keep it waiting
		s, err = readAll(b2)
		ok(t, err)
		eq(t, "content", s, "AAAAaaaab...BBBB")
		late := func() {
			f := m.hold(b.f.n, true) // by a call that had found the ID just before
			err := f.modify(bg, m.engine(), false, true, func(*ingest.File) error { return nil })
			if !errors.Is(err, ErrStale) {
				t.Errorf("a late write, file open %t: %v", f == b.f, err)
			}
			m.unhold(f, true)
		}
		late()
		m.renumber(b.f.n, 1<<40) // by such a call too
		m.Drive.mu.Lock()
		if m.inos[1<<40] != nil {
			t.Error("the ID has a number again")
		}
		m.Drive.mu.Unlock()
		ok(t, b.Close())
		ok(t, reader.Close())
		late()
		ok(t, b2.Close())
		m.Forget(at.ID, 1)
		m.Forget(now.ID, 1)
		m.settled()
		if d := diffTrees(m.tree(), map[string]string{"x": "644 THEIRS", name: "644 AAAAaaaab...BBBB"}); d != "" {
			t.Error(d)
		}
		eq(t, "copies", m.conflicts(), 1)
		m.Drive.mu.Lock()
		if m.ids[at.ID] != nil || len(m.leftover) != 0 {
			t.Error("something is left of the ID")
		}
		m.Drive.mu.Unlock()
	}
}

// TestOneIDFound finds the copy in each way in which a name can be found, with a program
// that has read the file, and with one that cannot.
func TestOneIDFound(t *testing.T) {
	t.Parallel()
	for _, blind := range []bool{false, true} {
		for _, by := range []string{"lookup", "list"} {
			t.Run(fmt.Sprintf("%s,blind=%t", by, blind), func(t *testing.T) {
				_, m, _, a, name, _ := copied(t, blind)
				if blind {
					a.f.mu.Unlock()
				}
				id := uint64(0)
				if by == "lookup" {
					at, err := m.Lookup(bg, RootID, name)
					ok(t, err)
					id = at.ID
				} else {
					_, err := m.ReadDir(bg, RootID, "", 10, true, func(e *Entry) bool {
						if e.Name == name {
							id = e.ID
						}
						return true
					})
					ok(t, err)
				}
				eq(t, "the ID", id, a.ID())
				m.settled()
				eq(t, "IDs that were given up", m.gaveUp(), 0)
			})
		}
	}
}

// TestCopyRemovedUnseen removes the copy before the program that made it was brought there.
// The program keeps its content.
func TestCopyRemovedUnseen(t *testing.T) {
	t.Parallel()
	_, m, _, a, name, _ := copied(t, false)
	ok(t, m.Remove(bg, RootID, name, false))
	s, err := readAll(a)
	ok(t, err)
	eq(t, "what is open", s, "AAAA............")
	_, err = a.WriteAt(bg, []byte("more"), 4)
	ok(t, err)
	m.flush()
	m.settled()
	if d := diffTrees(m.tree(), map[string]string{"x": "644 THEIRS"}); d != "" {
		t.Error(d)
	}
}

type gapNS struct {
	Namespace
	hook *atomic.Pointer[func()] // once
}

func (g gapNS) Inode(ctx context.Context, ino uint64) (*metalog.Inode, error) {
	if fn := g.hook.Swap(nil); fn != nil {
		(*fn)()
	}
	return g.Namespace.Inode(ctx, ino)
}

// TestOneIDOpening has one program write, or read what another machine has written, while
// a write of the other program finds out what it is based on.
func TestOneIDOpening(t *testing.T) {
	t.Parallel()
	for _, theirs := range []bool{false, true} {
		t.Run(fmt.Sprint("theirs=", theirs), func(t *testing.T) {
			b := newStore()
			c := testConfig(b, t.TempDir())
			var hook atomic.Pointer[func()]
			c.Namespace = func(_ context.Context, dir string) (Namespace, error) {
				ns, err := nsdb.Open(dir)
				return gapNS{ns, &hook}, err
			}
			m := boot(t, c)
			ok(t, m.put("x", "................"))
			m.flush()
			m.settled()
			var hs [2]*Handle
			for i := range hs {
				h, err := m.open("x", Flags{Write: true})
				ok(t, err)
				defer h.Close()
				_, err = readAll(h)
				ok(t, err)
				hs[i] = h
			}
			if theirs {
				o := boot(t, testConfig(b, t.TempDir()))
				ok(t, o.put("x", "....they........"))
				o.flush()
				ok(t, m.ask())
			}
			var wg sync.WaitGroup
			met := make(chan bool, 1)
			fn := func() {
				met <- true
				wg.Go(func() {
					if theirs {
						_, err := readAll(hs[0])
						ok(t, err)
						return
					}
					_, err := hs[0].WriteAt(bg, []byte("mine"), 0)
					ok(t, err)
					m.flush()
				})
				time.Sleep(50 * time.Millisecond)
			}
			hook.Store(&fn)
			_, werr := hs[1].WriteAt(bg, []byte("last"), 12)
			wg.Wait()
			eq(t, "met", len(met), 1)
			m.flush()
			m.settled()
			tree := m.tree()
			if !theirs {
				ok(t, werr)
				if d := diffTrees(tree, map[string]string{"x": "644 mine........last"}); d != "" {
					t.Error(d)
				}
				return
			}
			// The write is refused, or it is in a copy with what the program had read.
			eq(t, "x", tree["x"], "644 ....they........")
			if delete(tree, "x"); errors.Is(werr, ErrStale) {
				eq(t, "copies", len(tree), 0)
				return
			}
			ok(t, werr)
			eq(t, "copies", len(tree), 1)
			eq(t, "events", m.conflicts(), 1)
			for p, s := range tree {
				eq(t, p, s, "644 ............last")
			}
		})
	}
}

// TestDroppedMoves: the keeper and a repair go through the open files without holding them.
// So one can be closed and forgotten just before it is brought to the number of its conflict
// copy. No name may lead to it then, and an ID of the copy that is out stays.
func TestDroppedMoves(t *testing.T) {
	t.Parallel()
	m := boot(t, testConfig(newStore(), t.TempDir()))
	ok(t, m.put("a", "aaaa"))
	ok(t, m.put("b", "bbbb"))
	m.flush()
	m.settled()
	for _, known := range []bool{false, true} {
		h, err := m.open("a", Flags{})
		ok(t, err)
		n := h.f.n
		ok(t, h.Close())
		b, err := m.Resolve(bg, "b")
		ok(t, err)
		copy, err := m.node(b.ID)
		ok(t, err)
		ino := m.ino(copy)
		if !known {
			m.Forget(b.ID, 1)
		}
		m.renumber(n, ino)
		if m.ino(n) != ino {
			t.Error("look would go on for ever")
		}
		for name, want := range map[string]string{"a": "aaaa", "b": "bbbb"} {
			if s, err := m.get(name); err != nil || s != want {
				t.Errorf("known %v: %s is %q, %v", known, name, s, err)
			}
		}
		if known {
			_, err := m.Stat(bg, b.ID)
			ok(t, err)
			m.Forget(b.ID, 1)
		}
	}
}
