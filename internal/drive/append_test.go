package drive

import (
	"fmt"
	"slices"
	"sync"
	"testing"
	"time"
)

// TestAppendPlaces says where writes go through a handle that appends, when the caller
// may not have taken the last answer about the size.
func TestAppendPlaces(t *testing.T) {
	type step struct {
		theirs string // what another machine adds, after which the caller is told the size
		mine   string // a write
		at     int64
		page   bool
	}
	for name, c := range map[string]struct {
		steps []step
		want  string
	}{
		"known end":               {[]step{{mine: "b", at: 1}}, "ab"},
		"stale end":               {[]step{{theirs: "BB"}, {mine: "c", at: 1}}, "aBBc"},
		"two answers late":        {[]step{{theirs: "BB"}, {theirs: "CC"}, {mine: "d", at: 1}}, "aBBCCd"},
		"in pieces":               {[]step{{theirs: "BBBB"}, {mine: "c", at: 1}, {mine: "d", at: 2}, {mine: "e", at: 3}}, "aBBBBcde"},
		"page at the stale end":   {[]step{{theirs: "BB"}, {mine: "c", at: 1, page: true}}, "acB"},
		"written before the end":  {[]step{{theirs: "BB"}, {mine: "X", at: 0}, {mine: "c", at: 1}}, "XBBc"},
		"in the middle":           {[]step{{mine: "bcd", at: 1}, {mine: "X", at: 2}, {mine: "Y", at: 0}, {mine: "Z", at: 1}}, "YZXd"},
		"where the end was":       {[]step{{mine: "b", at: 1}, {mine: "c", at: 2}, {mine: "X", at: 1}}, "aXc"},
		"where theirs ended once": {[]step{{theirs: "BB"}, {mine: "c", at: 3}, {mine: "X", at: 1}}, "aXBc"},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			b := newStore()
			o, m := boot(t, testConfig(b, t.TempDir())), boot(t, testConfig(b, t.TempDir()))
			ok(t, o.put("x", "a"))
			o.flush()
			ok(t, m.ask())
			h, err := m.open("x", Flags{Write: true, Append: true})
			ok(t, err)
			told := func() {
				a, err := m.Stat(bg, h.f.n.id)
				ok(t, err)
				eq(t, "size", a.Size, int64(len(o.mustGet("x"))))
			}
			told()
			for _, s := range c.steps {
				switch {
				case s.theirs != "":
					ok(t, o.put("x", o.mustGet("x")+s.theirs))
					o.flush()
					ok(t, m.ask())
					told()
					_, err = readAll(h) // so that a page of it is no conflict
				case s.page:
					_, err = h.WriteBack(bg, []byte(s.mine), s.at)
				default:
					_, err = h.WriteAt(bg, []byte(s.mine), s.at)
				}
				ok(t, err)
			}
			got, err := readAll(h)
			ok(t, err)
			eq(t, "content", got, c.want)
			ok(t, h.Close())
		})
	}
}

// TestOlds bounds what is kept about sizes.
func TestOlds(t *testing.T) {
	n := &node{told: -1}
	for i := range int64(1000) {
		n.tell(i)
	}
	eq(t, "kept", len(n.olds), maxOlds)
	eq(t, "newest", n.maybeEnd(999) && n.maybeEnd(998), true)
	n.wrote(2000, false)
	eq(t, "after a write", n.told, int64(2000))
	eq(t, "olds", len(n.olds), 0)
	n.tell(3000)
	n.wrote(2100, true) // the next part of the append
	eq(t, "part", n.maybeEnd(2100) && n.maybeEnd(3000) && !n.maybeEnd(2000), true)
}

// TestAppendMoved appends where the caller believes the end to be, after another machine
// has made the file longer. The data goes to the real end, and the caller, who believes it
// to be elsewhere, is told so.
func TestAppendMoved(t *testing.T) {
	t.Parallel()
	b := newStore()
	c := testConfig(b, t.TempDir())
	var mu sync.Mutex
	var heard []Change
	c.OnChange = func(cs []Change) { mu.Lock(); heard = append(heard, cs...); mu.Unlock() }
	m, o := boot(t, c), boot(t, testConfig(b, t.TempDir()))
	ok(t, m.put("log", "1234"))
	m.flush()
	m.settled()
	h, err := m.open("log", Flags{Write: true, Append: true})
	ok(t, err)
	defer h.Close()
	id := h.f.n.id
	was := "1234"
	for _, page := range []bool{false, true} { // such a write can come without a process number
		mu.Lock()
		heard = nil
		mu.Unlock()
		tells := func() error {
			mu.Lock()
			defer mu.Unlock()
			if !slices.Contains(heard, Change{ID: id, Data: true}) {
				return fmt.Errorf("heard %v", heard)
			}
			heard = nil
			return nil
		}
		eventually(t, "the file elsewhere", func() error {
			if s, err := o.get("log"); s != was {
				return fmt.Errorf("%q, %v", s, err)
			}
			return nil
		})
		ok(t, o.put("log", was+"theirs"))
		o.flush()
		eventually(t, "the change", tells)
		eventually(t, "the new size", func() error { // not by asking the Drive: that counts as told
			if x, err := m.engine().db.Stat(bg, m.ino(h.f.n)); err != nil || x.Size != int64(len(was)+6) {
				return fmt.Errorf("%d bytes, %v", x.Size, err)
			}
			return nil
		})
		time.Sleep(300 * time.Millisecond) // for what else there is to hear
		mu.Lock()
		heard = nil
		mu.Unlock()
		write := h.WriteAt
		if page {
			write = h.WriteBack
		}
		_, err = write(bg, []byte("mine"), int64(len(was)))
		ok(t, err)
		ok(t, tells())
		was += "theirsmine"
		eq(t, "content", m.mustGet("log"), was)
		m.flush()
	}
	eq(t, "conflicts", m.conflicts(), 0)
}

// TestNotTaken lists a file whose entry does not fit. Its size then has not reached the
// caller, and must not count as told.
func TestNotTaken(t *testing.T) {
	t.Parallel()
	m := boot(t, testConfig(newStore(), t.TempDir()))
	ok(t, m.mkdir("d"))
	ok(t, m.put("d/f", "1234"))
	a, err := m.Resolve(bg, "d/f")
	ok(t, err)
	d, err := m.Resolve(bg, "d")
	ok(t, err)
	n := m.ids[a.ID]
	eq(t, "told", n.told, 4)
	n.told, n.olds = 2, nil // as if it had been longer since
	_, err = m.ReadDir(bg, d.ID, "", 10, true, func(e *Entry) bool { return false })
	ok(t, err)
	eq(t, "told after it did not fit", n.told, 2)
	eq(t, "ends", len(n.olds), 0)
	_, err = m.ReadDir(bg, d.ID, "", 10, true, func(e *Entry) bool { return true })
	ok(t, err)
	eq(t, "told after it was taken", n.told, 4)
	m.Forget(a.ID, 2)
	m.Forget(d.ID, 1)
}
