package drive

import (
	"testing"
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
