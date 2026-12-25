package drive

import (
	"iter"
	"maps"
	"slices"

	"github.com/tejaswankalluri/open-spacefs/internal/metalog"
)

// touch is a place that ingest may know more about than the namespace.
type touch struct {
	gen  uint64 // of the last change
	inos []uint64
	busy int // changes that are under way, see begin
	// more are marks for the same place from when its folder had two numbers. Whoever
	// began a change there still holds them.
	more []*touch
}

// at returns the last gen of t, and whether a change is under way.
func (t *touch) at() (gen uint64, busy bool) {
	gen, busy = t.gen, t.busy > 0
	for _, o := range t.more {
		g, b := o.at()
		gen, busy = max(gen, g), busy || b
	}
	return gen, busy
}

// marks are the places that are touched. They can be found by folder and by inode, as
// there can be very many of them when a number changes.
type marks struct {
	in map[uint64]map[string]*touch
	of map[uint64][]metalog.Place // by inode in touch.inos
	n  int
}

func (m *marks) get(p metalog.Place) *touch { return m.in[p.Parent][p.Name] }

// add returns the mark of p, which also stands for these inodes from now on.
func (m *marks) add(p metalog.Place, inos ...uint64) *touch {
	t := m.get(p)
	if t == nil {
		t = &touch{}
		m.set(p, t)
	}
	for _, i := range inos {
		if !slices.Contains(t.inos, i) {
			t.inos = append(t.inos, i)
			m.of[i] = append(m.of[i], p)
		}
	}
	return t
}

func (m *marks) set(p metalog.Place, t *touch) {
	if m.in == nil {
		m.in, m.of = map[uint64]map[string]*touch{}, map[uint64][]metalog.Place{}
	}
	if m.in[p.Parent] == nil {
		m.in[p.Parent] = map[string]*touch{}
	}
	m.in[p.Parent][p.Name] = t
	m.n++
}

func (m *marks) remove(p metalog.Place) {
	t := m.get(p)
	if t == nil {
		return
	}
	for _, i := range t.inos {
		if of := slices.DeleteFunc(m.of[i], func(o metalog.Place) bool { return o == p }); len(of) > 0 {
			m.of[i] = of
		} else {
			delete(m.of, i)
		}
	}
	if delete(m.in[p.Parent], p.Name); len(m.in[p.Parent]) == 0 {
		delete(m.in, p.Parent)
	}
	m.n--
}

// moved puts the marks of a folder under its new number.
func (m *marks) moved(from, to uint64) {
	for name, t := range maps.Clone(m.in[from]) {
		old := metalog.Place{Parent: from, Name: name}
		inos := t.inos
		m.remove(old)
		p := metalog.Place{Parent: to, Name: name}
		if o := m.get(p); o != nil {
			o.more = append(o.more, t)
		} else {
			t.inos = nil
			m.set(p, t)
		}
		m.add(p, inos...)
	}
}

// all are the marks in no order. Nothing may be changed meanwhile.
func (m *marks) all() iter.Seq2[metalog.Place, *touch] {
	return func(yield func(metalog.Place, *touch) bool) {
		for dir, in := range m.in {
			for name, t := range in {
				if !yield(metalog.Place{Parent: dir, Name: name}, t) {
					return
				}
			}
		}
	}
}
