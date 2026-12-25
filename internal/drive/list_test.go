package drive

import (
	"fmt"
	"maps"
	"slices"
	"strings"
	"testing"

	"github.com/tejaswankalluri/open-spacefs/internal/metalog"
)

// TestListPending lists a large folder of which nothing is uploaded. No call may do work
// for all that is still to come: then twice the files take four times as long.
func TestListPending(t *testing.T) {
	t.Parallel()
	f := &flaky{Backend: newStore()}
	m := boot(t, testConfig(f, t.TempDir()))
	f.down.Store(true)
	const n, limit = 2000, 50
	d, err := m.Mkdir(bg, RootID, "d", 0o755)
	ok(t, err)
	for i := range n {
		a, h, err := m.Create(bg, d.ID, fmt.Sprintf("%06d", i), 0o644, Flags{})
		ok(t, err)
		ok(t, h.Close())
		m.Forget(a.ID, 1)
	}
	l, after, got := m.List(d.ID), "", 0
	defer l.Close()
	var first *string
	for {
		c, err := l.Read(bg, after, limit, false, func(e *Entry) bool {
			eq(t, "name", e.Name, fmt.Sprintf("%06d", got))
			after = e.Name
			got++
			return true
		})
		ok(t, err)
		if c == 0 {
			break
		}
		if c > 2*limit {
			t.Fatalf("asked for %d entries at once", c)
		}
		if first == nil {
			first = &l.names[0]
		}
		eq(t, "the names were made again", &l.names[0] != first, false)
	}
	eq(t, "entries", got, n)
}

// TestListDense has many pending names between a few that are uploaded, and the other
// way round, so that one of the two has to wait for the other.
func TestListDense(t *testing.T) {
	t.Parallel()
	f := &noCommit{Backend: newStore()}
	m := boot(t, testConfig(f, t.TempDir()))
	ok(t, m.mkdir("d"))
	all := map[string]bool{}
	put := func(format string, n int) {
		for i := range n {
			name := fmt.Sprintf(format, i)
			ok(t, m.put("d/"+name, ""))
			all[name] = true
		}
	}
	put("%02d", 10)
	put("05-%02d", 30)
	m.flush()
	m.settled()
	f.down.Store(true)
	put("03-%02d", 30)
	put("05-15-%d", 2)
	put("x%02d", 30)
	a, err := m.Resolve(bg, "d")
	ok(t, err)
	want := slices.Sorted(maps.Keys(all))
	for _, limit := range []int{1, 2, 5, 29, 200} {
		var got []string
		l, after := m.List(a.ID), ""
		for {
			c, err := l.Read(bg, after, limit, false, func(e *Entry) bool {
				got, after = append(got, e.Name), e.Name
				return true
			})
			ok(t, err)
			if c == 0 || len(got) > len(want) {
				break
			}
		}
		l.Close()
		if !slices.Equal(got, want) {
			t.Errorf("limit %d: %q", limit, got)
		}
	}
	f.down.Store(false)
}

// TestListChanges has all that can happen to entries happen during a listing. What is
// there all the time has to come once, in order.
func TestListChanges(t *testing.T) {
	t.Parallel()
	f := &noCommit{Backend: newStore()}
	m := boot(t, testConfig(f, t.TempDir()))
	ok(t, m.mkdir("d"))
	for i := range 40 {
		ok(t, m.put(fmt.Sprintf("d/%02d", 2*i), "old"))
	}
	m.flush()
	m.settled()
	for _, when := range []int{0, 1, 3, 5} { // reads before it lands
		f.down.Store(true)
		for i := range 40 {
			ok(t, m.put(fmt.Sprintf("d/%02d", 2*i+1), fmt.Sprint("new ", when)))
			if i%4 == 0 {
				ok(t, m.put(fmt.Sprintf("d/%02d", 2*i), strings.Repeat("c", 10+when)))
			}
		}
		ok(t, m.put("d/85", "is removed before"))
		ok(t, m.remove("d/85", false))
		a, err := m.Resolve(bg, "d")
		ok(t, err)
		l, after, reads := m.List(a.ID), "", 0
		seen := map[string]int64{}
		for {
			if reads == when {
				f.down.Store(false)
				m.flush()
				m.settled()
			}
			reads++
			c, err := l.Read(bg, after, 7, true, func(e *Entry) bool {
				if e.Name <= after {
					t.Fatalf("%s after %s", e.Name, after)
				}
				after, seen[e.Name] = e.Name, e.Size
				return true
			})
			ok(t, err)
			if c == 0 {
				break
			}
		}
		if reads <= when {
			t.Fatalf("only %d reads", reads)
		}
		eq(t, "entries", len(seen), 80)
		for i := range 40 {
			eq(t, "size of a new one", seen[fmt.Sprintf("%02d", 2*i+1)], 5)
			if i%4 == 0 {
				eq(t, "size of a changed one", seen[fmt.Sprintf("%02d", 2*i)], int64(10+when))
			}
		}
		for i := range 40 {
			ok(t, m.remove(fmt.Sprintf("d/%02d", 2*i+1), false))
		}
		m.flush()
		m.settled()
	}
}

// TestListRename renames files while their folder is listed, to names that are still to
// come, and has all of it land, or not, or has the local database made anew from a
// checkpoint. No file may be missing under both names.
func TestListRename(t *testing.T) {
	t.Parallel()
	for _, c := range []struct {
		name string
		then func(m *machine)
	}{
		{"not uploaded", func(m *machine) {}},
		{"landed", func(m *machine) { m.flush(); m.settled() }},
		{"reopened", func(m *machine) { m.reopen() }},
		{"from a checkpoint", func(m *machine) {
			for i := range 10 { // so that there is one with all of it
				ok(m.t, m.put("top", fmt.Sprint(i)))
				m.flush()
			}
			m.checkpointed(m.Status(bg).Position.Seq - 5)
			e, err := m.acquire(bg)
			ok(m.t, err)
			m.repair(e, metalog.ErrDiverged)
			m.release(e)
			m.rebuilt(e)
		}},
	} {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			f := &noCommit{Backend: newStore()}
			m := boot(t, often(testConfig(f, t.TempDir())))
			ok(t, m.mkdir("d"))
			for i := range 60 {
				ok(t, m.put(fmt.Sprintf("d/%02d", i), fmt.Sprint(i)))
			}
			m.flush()
			m.settled()
			f.down.Store(true)
			for i := 60; i < 90; i++ { // these are pending from before
				ok(t, m.put(fmt.Sprintf("d/%02d", i), fmt.Sprint(i)))
			}
			a, err := m.Resolve(bg, "d")
			ok(t, err)
			l, after := m.List(a.ID), ""
			defer l.Close()
			seen := map[string]bool{}
			for reads := 0; ; reads++ {
				if reads == 3 { // committed ones, some read already, and pending ones
					for i := 5; i < 90; i += 10 {
						ok(t, m.rename(fmt.Sprintf("d/%02d", i), fmt.Sprintf("d/x%02d", i)))
					}
					f.down.Store(c.name == "not uploaded")
					c.then(m)
				}
				n, err := l.Read(bg, after, 7, true, func(e *Entry) bool {
					if e.Name <= after || seen[e.Name] {
						t.Errorf("%s after %s", e.Name, after)
					}
					after, seen[e.Name] = e.Name, true
					return true
				})
				ok(t, err)
				if n == 0 {
					break
				}
			}
			for i := range 90 {
				old, now := seen[fmt.Sprintf("%02d", i)], seen[fmt.Sprintf("x%02d", i)]
				if i%10 == 5 {
					eq(t, fmt.Sprintf("%d under one of its names", i), old || now, true)
					eq(t, fmt.Sprintf("%d under its new name", i), now, true)
				} else {
					eq(t, fmt.Sprint(i), old, true)
				}
			}
			f.down.Store(false)
		})
	}
}

// TestListRenamedElsewhere has another machine rename files while their folder is listed.
func TestListRenamedElsewhere(t *testing.T) {
	t.Parallel()
	b := newStore()
	m, o := boot(t, testConfig(b, t.TempDir())), boot(t, testConfig(b, t.TempDir()))
	ok(t, m.mkdir("d"))
	for i := range 60 {
		ok(t, m.put(fmt.Sprintf("d/%02d", i), ""))
	}
	m.flush()
	m.settled()
	eventually(t, "to see them", func() error { _, err := o.Resolve(bg, "d/59"); return err })
	a, err := m.Resolve(bg, "d")
	ok(t, err)
	l, after := m.List(a.ID), ""
	defer l.Close()
	seen := map[string]bool{}
	for reads := 0; ; reads++ {
		if reads == 3 {
			for i := 5; i < 60; i += 10 {
				ok(t, o.rename(fmt.Sprintf("d/%02d", i), fmt.Sprintf("d/x%02d", i)))
			}
			o.flush()
			eventually(t, "to see the new names", func() error { _, err := m.Resolve(bg, "d/x55"); return err })
		}
		n, err := l.Read(bg, after, 7, true, func(e *Entry) bool {
			if e.Name <= after {
				t.Errorf("%s after %s", e.Name, after)
			}
			after, seen[e.Name] = e.Name, true
			return true
		})
		ok(t, err)
		if n == 0 {
			break
		}
	}
	for i := range 60 {
		eq(t, fmt.Sprint(i), seen[fmt.Sprintf("%02d", i)] || seen[fmt.Sprintf("x%02d", i)], true)
	}
}

// TestListNumber has files get other numbers while they are listed.
func TestListNumber(t *testing.T) {
	t.Parallel()
	b := newStore()
	f := &noCommit{Backend: b}
	m := boot(t, testConfig(f, t.TempDir()))
	m.others = true
	ok(t, m.mkdir("d"))
	m.flush()
	m.settled()
	f.down.Store(true)
	var ops []metalog.Op
	for i := range 40 {
		p := fmt.Sprintf("d/%02d", i)
		ok(t, m.put(p, "mine"))
		if i%5 == 0 {
			a, err := m.Resolve(bg, p)
			ok(t, err)
			ops = append(ops, &metalog.Create{Inode: metalog.Inode{Ino: m.ino(m.ids[a.ID]), Parent: metalog.RootIno, Name: fmt.Sprint("taken", i),
				Type: metalog.TypeFile, Mode: 0o644, Mtime: 1, Ver: metalog.NewVersion(), Content: metalog.NewContent(metalog.InlineChunk([]byte("theirs, longer")))}})
		}
	}
	a, err := m.Resolve(bg, "d")
	ok(t, err)
	l, after := m.List(a.ID), ""
	defer l.Close()
	seen := map[string]bool{}
	for reads := 0; ; reads++ {
		if reads == 2 {
			o, err := metalog.Open(bg, metalog.Config{Backend: b, Space: "s", State: metalog.NewMemState()})
			ok(t, err)
			_, err = o.Commit(bg, metalog.Request{ID: metalog.TxnID{Stream: metalog.NewID(), N: 1}, Ops: ops})
			ok(t, err)
			ok(t, o.Close(bg))
			f.down.Store(false)
			m.flush()
		}
		n, err := l.Read(bg, after, 7, true, func(e *Entry) bool {
			if e.Name <= after || e.Size != 4 {
				t.Errorf("%s of %d bytes after %s", e.Name, e.Size, after)
			}
			after, seen[e.Name] = e.Name, true
			return true
		})
		ok(t, err)
		if n == 0 {
			break
		}
	}
	eq(t, "entries", len(seen), 40)
}

// TestListKeptOpen changes many files of a folder that a program keeps open, before,
// during and after a listing. Nothing may pile up, and nothing may be missing.
func TestListKeptOpen(t *testing.T) {
	t.Parallel()
	f := &noCommit{Backend: newStore()}
	m := boot(t, testConfig(f, t.TempDir()))
	f.down.Store(true)
	d, err := m.Mkdir(bg, RootID, "d", 0o755)
	ok(t, err)
	l := m.List(d.ID)
	defer l.Close()
	put := func(format string, n int) {
		for i := range n {
			a, h, err := m.Create(bg, d.ID, fmt.Sprintf(format, i), 0o644, Flags{})
			ok(t, err)
			ok(t, h.Close())
			m.Forget(a.ID, 1)
		}
	}
	noted := func() int { m.Drive.mu.Lock(); defer m.Drive.mu.Unlock(); return len(l.added) }
	put("a%04d", 50)
	eq(t, "noted before", noted(), 0)
	all, after := 0, ""
	read := func() int {
		n, err := l.Read(bg, after, 20, false, func(e *Entry) bool { after = e.Name; all++; return true })
		ok(t, err)
		return n
	}
	read()
	put("b%04d", 30)
	eq(t, "noted meanwhile", noted() >= 30, true)
	read()
	eq(t, "noted after the next read", noted(), 0)
	put("c%04d", 2*maxAdded) // too many
	eq(t, "noted then", noted() <= maxAdded, true)
	for read() > 0 {
	}
	eq(t, "entries", all, 50+30+2*maxAdded)
	put("d%04d", 50)
	eq(t, "noted after the end", noted(), 0)
	after = "c9999" // it can go on all the same
	all = 0
	for read() > 0 {
	}
	eq(t, "entries since", all, 50)
	f.down.Store(false)
}

// TestListRefs counts the references that a listing gives: one for each entry that was
// taken, and none for the one that did not fit.
func TestListRefs(t *testing.T) {
	t.Parallel()
	m := boot(t, testConfig(newStore(), t.TempDir()))
	ok(t, m.mkdir("d"))
	for _, n := range []string{"a", "b", "c"} {
		ok(t, m.put("d/"+n, n))
	}
	d, err := m.Resolve(bg, "d")
	ok(t, err)
	read := func(take int) (ids []uint64) {
		l := m.List(d.ID)
		defer l.Close()
		_, err := l.Read(bg, "", 10, true, func(e *Entry) bool {
			ids = append(ids, e.ID)
			return len(ids) <= take
		})
		ok(t, err)
		return ids
	}
	known := func(id uint64) bool {
		_, err := m.Stat(bg, id)
		return err == nil
	}
	ids := read(2)
	eq(t, "entries", len(ids), 3)
	eq(t, "the one that did not fit is known", known(ids[2]), false)
	again := read(2)
	eq(t, "the same IDs", slices.Equal(ids[:2], again[:2]), true)
	for i, id := range ids[:2] {
		eq(t, fmt.Sprint(i, " is known"), known(id), true)
		m.Forget(id, 1)
		eq(t, fmt.Sprint(i, " is known after one of two"), known(id), true)
		m.Forget(id, 1)
		eq(t, fmt.Sprint(i, " is known after both"), known(id), false)
	}
}
