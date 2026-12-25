package drive

import (
	"bytes"
	"fmt"
	"slices"
	"testing"

	"github.com/tejaswankalluri/open-spacefs/internal/checkpoint"
	"github.com/tejaswankalluri/open-spacefs/internal/metalog"
	"github.com/tejaswankalluri/open-spacefs/internal/pack"
)

// These tests put a machine that knows nothing of compaction next to one that moves
// chunks to other packs. Like those of deletion they were run against v0.1.0 (c55522e):
// unpack "git archive v0.1.0", copy this file and deleted_test.go into internal/drive
// there, and run TestMoved and TestMovedOften.

// files returns all files of the log.
func (c *cleaner) files() (fs []metalog.Inode) {
	c.t.Helper()
	c.checkpoint()
	root, err := metalog.LoadRoot(bg, c.b, "s")
	ok(c.t, err)
	r, err := checkpoint.OpenReader(bg, checkpoint.Store{Backend: c.b, Space: "s"}, root, 0)
	ok(c.t, err)
	_, err = r.Walk(bg, func(n *metalog.Inode) error {
		if n.Type == metalog.TypeFile {
			fs = append(fs, *n)
		}
		return nil
	})
	ok(c.t, err)
	return fs
}

// move moves what files use out of the packs in from. Until relocate is called, the files
// still say the old places. It returns the new pack.
func (c *cleaner) move(from ...pack.ID) (to pack.ID, relocate func()) {
	c.t.Helper()
	b, err := pack.NewBuilder(pack.KindData)
	ok(c.t, err)
	now := map[pack.Ref]pack.Ref{}
	var ops []metalog.Op
	fs := c.files()
	for _, f := range fs {
		for _, ch := range f.Content.Chunks {
			ref, packed := ch.Ref()
			if _, done := now[ref]; !packed || done || !slices.Contains(from, ref.Pack) {
				continue
			}
			obj := object(c.t, c.b, pack.Key("s", ref.Pack))
			data, err := pack.ReadChunk(bg, pack.WithoutContext(bytes.NewReader(obj)), ref)
			ok(c.t, err)
			now[ref], err = b.Add(data)
			ok(c.t, err)
			ops = append(ops, &metalog.RemapChunk{From: ref.Pack, To: now[ref]})
		}
	}
	id := b.ID()
	obj, err := b.Seal()
	ok(c.t, err)
	ok(c.t, c.b.Put(bg, pack.Key("s", id), bytes.NewReader(obj), int64(len(obj))))
	first := []metalog.Op{&metalog.AddPack{Pack: id, Size: int64(len(obj)), Kind: pack.KindData}}
	for _, x := range from {
		first = append(first, &metalog.SetPackState{Pack: x, State: metalog.PackRetiring})
	}
	ok(c.t, c.commit(append(first, ops...)...))
	return id, func() {
		c.t.Helper()
		for _, f := range fs {
			moved := false
			for i, ch := range f.Content.Chunks {
				if ref, packed := ch.Ref(); packed && slices.Contains(from, ref.Pack) {
					f.Content.Chunks[i], moved = metalog.PackedChunk(now[ref]), true
				}
			}
			if moved {
				ok(c.t, c.commit(&metalog.Relocate{Ino: f.Ino, Ver: f.Ver, Content: f.Content}))
			}
		}
	}
}

// drop deletes packs that are retiring already.
func (c *cleaner) drop(ids ...pack.ID) {
	c.t.Helper()
	c.set(metalog.PackDeleted, ids...)
	c.checkpoint()
	for _, id := range ids {
		ok(c.t, c.b.Delete(bg, pack.Key("s", id)))
	}
}

// TestMoved: a machine has files open, some read and some not, one of them changed and not
// uploaded, and is away while the chunks go to another pack and the old one is deleted.
// It also saves a file with a content whose old place it knows.
func TestMoved(t *testing.T) {
	t.Parallel()
	for _, how := range []string{"online", "offline", "restarted", "remaps only"} {
		t.Run(how, func(t *testing.T) {
			t.Parallel()
			b := newStore()
			f := &flaky{Backend: b}
			o := boot(t, testConfig(b, t.TempDir()))
			want := map[string]string{}
			for i := range 6 {
				p := fmt.Sprint("f", i)
				want[p] = noise(3 << 20)
				ok(t, o.put(p, want[p]))
			}
			o.flush()
			c := newCleaner(t, b)
			c.checkpoint()
			m := boot(t, noCache(testConfig(f, t.TempDir())))
			m.others = true
			hs := map[string]*Handle{}
			for _, p := range []string{"f0", "f1"} {
				h, err := m.open(p, Flags{Write: p == "f1"})
				ok(t, err)
				hs[p] = h
				_, err = h.ReadAt(bg, make([]byte, 1000), 0)
				ok(t, err)
			}
			_, err := m.Resolve(bg, "f2")
			ok(t, err)
			if how != "online" {
				f.down.Store(true)
			}
			change := func() { // in the middle, so the rest comes from the old place
				_, err := hs["f1"].WriteAt(bg, []byte("changed"), 1<<20)
				ok(t, err)
				s := want["f1"]
				want["f1"] = s[:1<<20] + "changed" + s[1<<20+7:]
			}
			if how != "online" {
				change()
			}
			ok(t, o.remove("f5", false))
			delete(want, "f5")
			o.flush()

			old := c.packs(metalog.PackLive)
			to, relocate := c.move(old...)
			if how != "remaps only" {
				relocate()
				c.drop(old...)
			}
			if how == "online" {
				ok(t, m.ask())
				change()
			}
			if how == "restarted" {
				for _, h := range hs {
					ok(t, h.Close())
				}
				m = m.again()
				f.down.Store(false)
				for p := range hs {
					hs[p], err = m.open(p, Flags{})
					ok(t, err)
				}
			}
			f.down.Store(false)
			for p, h := range hs {
				var s string
				eventually(t, p, func() (err error) { s, err = readAll(h); return err })
				eq(t, "open "+p, s == want[p], true)
				ok(t, h.Close())
			}
			// The same content under another name, whose place the machine knows.
			want["again"] = want["f3"]
			ok(t, m.put("again", want["again"]))
			m.flush()
			ok(t, o.ask())
			for p, s := range want {
				eq(t, p, m.mustGetSoon(p) == s, true)
				eq(t, p+" over there", o.mustGetSoon(p) == s, true)
			}
			eq(t, "events", len(m.events), 0)

			// This program makes a checkpoint of it, and a new machine starts from there.
			c.checkpoint()
			for _, n := range c.files() {
				for _, ch := range n.Content.Chunks {
					if ref, packed := ch.Ref(); packed && slices.Contains(old, ref.Pack) && how != "remaps only" {
						t.Errorf("%s is in an old pack", n.Name)
					}
				}
			}
			eq(t, "the new pack is live", slices.Contains(c.packs(metalog.PackLive), to), true)
			n := boot(t, noCache(testConfig(b, t.TempDir())))
			for p, s := range want {
				eq(t, p+" on a new machine", n.mustGet(p) == s, true)
			}
		})
	}
}

// TestMovedOften: a chunk moves five times, and each time the pack it was in is deleted.
// Files that are open since before the first time still find it, one that was read in
// between and one that was not. One has a change that is not uploaded.
func TestMovedOften(t *testing.T) {
	t.Parallel()
	for _, away := range []bool{false, true} {
		t.Run(fmt.Sprint(away), func(t *testing.T) {
			t.Parallel()
			b := newStore()
			f := &flaky{Backend: b}
			o := boot(t, testConfig(b, t.TempDir()))
			want := map[string]string{}
			for i := range 3 {
				p := fmt.Sprint("f", i)
				want[p] = noise(700 << 10)
				ok(t, o.put(p, want[p]))
			}
			o.flush()
			c := newCleaner(t, b)
			c.checkpoint()
			m := boot(t, noCache(testConfig(f, t.TempDir())))
			m.others = true
			hs := map[string]*Handle{}
			for p := range want {
				h, err := m.open(p, Flags{Write: p == "f1"})
				ok(t, err)
				hs[p] = h
				_, err = h.ReadAt(bg, make([]byte, 1000), 0)
				ok(t, err)
			}
			f.down.Store(away)
			_, err := hs["f1"].WriteAt(bg, []byte("changed"), 300<<10)
			ok(t, err)
			s := want["f1"]
			want["f1"] = s[:300<<10] + "changed" + s[300<<10+7:]
			for range 5 {
				old := c.packs(metalog.PackLive)
				_, relocate := c.move(old...)
				relocate()
				c.drop(old...)
				if !away {
					ok(t, m.ask())
					_, err = hs["f0"].ReadAt(bg, make([]byte, 1000), 200<<10)
					ok(t, err)
				}
			}
			f.down.Store(false)
			for p, h := range hs {
				var s string
				eventually(t, p, func() (err error) { s, err = readAll(h); return err })
				eq(t, "open "+p, s == want[p], true)
				ok(t, h.Close())
			}
			m.flush()
			ok(t, o.ask())
			for p, s := range want {
				eq(t, p, m.mustGetSoon(p) == s, true)
				eq(t, p+" over there", o.mustGetSoon(p) == s, true)
			}
			eq(t, "events", len(m.events), 0)
		})
	}
}
