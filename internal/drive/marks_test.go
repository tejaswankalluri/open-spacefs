package drive

import (
	"context"
	"fmt"
	"math/rand/v2"
	"slices"
	"testing"
	"time"

	"github.com/tejaswankalluri/open-spacefs/internal/metalog"
)

// TestMarkTable compares marks with a plain list.
func TestMarkTable(t *testing.T) {
	type entry struct {
		p    metalog.Place
		inos []uint64
	}
	r := rand.New(rand.NewPCG(rand.Uint64(), 1))
	var m marks
	var list []entry
	find := func(p metalog.Place) int { return slices.IndexFunc(list, func(e entry) bool { return e.p == p }) }
	add := func(p metalog.Place, inos ...uint64) {
		i := find(p)
		if i < 0 {
			i, list = len(list), append(list, entry{p: p})
		}
		for _, x := range inos {
			if !slices.Contains(list[i].inos, x) {
				list[i].inos = append(list[i].inos, x)
			}
		}
	}
	remove := func(p metalog.Place) {
		if i := find(p); i >= 0 {
			list = slices.Delete(list, i, i+1)
		}
	}
	for range 20_000 {
		p := metalog.Place{Parent: 1 + r.Uint64N(5), Name: fmt.Sprint(r.IntN(6))}
		switch r.IntN(8) {
		case 0, 1, 2:
			inos := []uint64{r.Uint64N(20), r.Uint64N(20)}[:r.IntN(3)]
			m.add(p, inos...)
			add(p, inos...)
		case 3, 4, 5:
			m.remove(p)
			remove(p)
		case 6:
			from, to := uint64(1+r.IntN(5)), uint64(1+r.IntN(5))
			if from == to {
				continue
			}
			m.moved(from, to)
			for _, e := range slices.Clone(list) {
				if e.p.Parent == from {
					remove(e.p)
					add(metalog.Place{Parent: to, Name: e.p.Name}, e.inos...)
				}
			}
		}
		n := 0
		for p, x := range m.all() {
			n++
			if i := find(p); i < 0 || len(list[i].inos) != len(x.inos) {
				t.Fatalf("%v is there with %v", p, x.inos)
			}
		}
		eq(t, "marks", n, len(list))
		eq(t, "count", m.n, len(list))
		of := 0
		for _, e := range list {
			for _, i := range e.inos {
				of++
				if !slices.Contains(m.of[i], e.p) {
					t.Fatalf("%v is not known for %d", e.p, i)
				}
			}
		}
		for i, ps := range m.of {
			if of -= len(ps); len(ps) == 0 {
				t.Fatalf("nothing is left of %d", i)
			}
		}
		eq(t, "more by inode", of, 0)
	}
}

// TestMarkBothFolders has a change under way in a folder that gets the number of another,
// where the same name has a mark too. The mark has to stay until both are over.
func TestMarkBothFolders(t *testing.T) {
	m := boot(t, testConfig(newStore(), t.TempDir()))
	m.settled()
	a, b := metalog.Place{Parent: 1 << 40, Name: "x"}, metalog.Place{Parent: 1 << 41, Name: "x"}
	d := m.Drive
	endA, endB := d.begin([]uint64{7}, a), d.begin([]uint64{8}, b)
	d.mu.Lock()
	d.newParent(a.Parent, b.Parent)
	d.mu.Unlock()
	there := func() bool {
		time.Sleep(600 * time.Millisecond) // the keeper looks twice
		return d.isDirtyPlace(b)
	}
	eq(t, "the old place", d.isDirtyPlace(a), false)
	endB()
	eq(t, "while the other goes on", there(), true)
	endA()
	m.settled()
}

// TestNothingStays has a folder with two IDs get another number. Nothing of it may stay
// under the old one, which can be a folder of somebody else, and both IDs must be told.
func TestNothingStays(t *testing.T) {
	m := boot(t, testConfig(newStore(), t.TempDir()))
	m.settled()
	d := m.Drive
	const from, to = 1 << 40, 1 << 41
	d.entered(from)
	d.mu.Lock()
	was := d.times[from]
	a := d.know(from, metalog.TypeDir, metalog.Place{Parent: metalog.RootIno, Name: "a"})
	b := d.know(from+1, metalog.TypeDir, metalog.Place{Parent: metalog.RootIno, Name: "b"})
	d.move(b, from)
	d.mu.Unlock()
	c := d.around(from)
	for _, name := range []string{"a", "b"} {
		if p := (metalog.Place{Parent: metalog.RootIno, Name: name}); !slices.Contains(c.places, p) {
			t.Errorf("%s is not told", name)
		}
	}
	d.onNumber(from, to)
	d.mu.Lock()
	defer d.mu.Unlock()
	eq(t, "a", a.ino, to)
	eq(t, "b", b.ino, to)
	eq(t, "time", d.times[to], was)
	if _, ok := d.times[from]; ok || d.inos[from] != nil || len(d.twins[from]) != 0 {
		t.Error("something is left under the old number")
	}
}

// TestMergeMany uploads many folders that were made offline, and that another machine has
// made as well. The time must grow like their number.
func TestMergeMany(t *testing.T) {
	watchdog(t, 12*time.Minute)
	b := newStore()
	f := &noCommit{Backend: b}
	o, m := boot(t, testConfig(b, t.TempDir())), boot(t, testConfig(f, t.TempDir()))
	f.down.Store(true)
	n := few(3000, 600)
	for i := range n {
		p := fmt.Sprintf("%04d", i)
		ok(t, m.mkdir(p))
		ok(t, o.mkdir(p))
		for j := range 8 {
			ok(t, m.put(fmt.Sprintf("%s/%d", p, j), "m"))
		}
	}
	o.flush()
	f.down.Store(false)
	began := time.Now()
	ctx, cancel := context.WithTimeout(bg, 4*time.Minute) // seconds, but not on a busy machine
	defer cancel()
	ok(t, m.Flush(ctx))
	t.Logf("%d folders in %v", n, time.Since(began))
	// The keeper rests 20 times as long as it has worked, so with a busy processor the
	// second look at so many files comes late: after 80 to 120 s with -race.
	began = time.Now()
	m.settledIn(5 * time.Minute)
	t.Logf("settled after %v", time.Since(began))
	ok(t, o.ask())
	tree := o.tree()
	eq(t, "files and folders", len(tree), 9*n)
	if n := m.conflicts(); n > 0 {
		m.mu.Lock()
		t.Errorf("%d conflicts, such as %+v", n, m.events[:min(3, len(m.events))])
		m.mu.Unlock()
	}
	if d := diffTrees(m.tree(), tree); d != "" {
		t.Errorf("%.500s", d)
	}
	m.Drive.mu.Lock()
	defer m.Drive.mu.Unlock()
	eq(t, "marks left", m.places.n+len(m.places.in)+len(m.places.of), 0)
	if len(m.under) > 1 {
		t.Errorf("%d folders with nodes are left", len(m.under))
	}
}
