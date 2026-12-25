package nsdb

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"os"
	"slices"
	"testing"

	"github.com/tejaswankalluri/open-spacefs/internal/metalog"
	"github.com/tejaswankalluri/open-spacefs/internal/pack"
)

// partly is a DB that loads folders from a checkpoint, as T6-11 will. Load makes
// it a metalog.Loader.
type partly struct {
	*DB
	t     testing.TB
	base  *contents
	calls int
}

// newPartly gives d the state of a checkpoint, with the folders pick chooses.
func newPartly(t testing.TB, d *DB, c *contents, pick func() bool) *partly {
	t.Helper()
	check(t, d.Replace(ctx, c.pos, func(b *Base) error {
		check(t, b.Root(c.inodes[metalog.RootIno]))
		for k, ino := range c.copies {
			check(t, b.Copy(k[0], k[1], ino))
		}
		for ino, to := range c.aliases {
			check(t, b.Alias(ino, to))
		}
		for _, p := range c.packs {
			check(t, b.Pack(p))
		}
		for _, r := range c.remaps {
			check(t, b.Remap(r.from, r.to))
		}
		for id, n := range c.floors {
			check(t, b.Floor(id, n))
		}
		for id, seq := range c.txns {
			check(t, b.Txn(id, seq))
		}
		return nil
	}))
	p := &partly{DB: d, t: t, base: c}
	for ino, n := range c.inodes {
		if n.Type == metalog.TypeDir && pick() {
			check(t, p.loadDir(ctx, ino))
		}
	}
	return p
}

func (p *partly) entries(dir uint64) (out []*metalog.Inode) {
	for _, n := range p.base.inodes {
		if n.Parent == dir && n.Ino != metalog.RootIno {
			out = append(out, n)
		}
	}
	return out
}

func (p *partly) loadDir(ctx context.Context, dir uint64) error {
	part := Part{Inodes: p.entries(dir), Folders: []uint64{dir}}
	for i := 0; ; i++ {
		missing, err := p.Fill(ctx, p.base.pos.Seq, part)
		if err != nil || len(missing) == 0 {
			return err
		}
		if i == 2 { // first the folder itself, and then what moved there
			return fmt.Errorf("folder %d still needs %+v", dir, missing)
		}
		part = Part{Folders: part.Folders}
		for _, m := range missing {
			p.add(&part, m.Ino)
			if n := p.base.inodes[m.Ino]; n != nil && m.At != (metalog.Place{}) && m.At != (metalog.Place{Parent: n.Parent, Name: n.Name}) {
				p.t.Errorf("inode %d is looked for at %+v, but is at %d/%q", m.Ino, m.At, n.Parent, n.Name)
			}
		}
	}
}

func (p *partly) add(part *Part, ino uint64) {
	if n := p.base.inodes[ino]; n != nil {
		part.Inodes = append(part.Inodes, n)
	} else {
		part.Absent = append(part.Absent, ino)
	}
}

func (p *partly) Load(ctx context.Context, need []*metalog.NotLoadedError) error {
	p.calls++
	for _, n := range need {
		if n.Entries {
			if err := p.loadDir(ctx, n.Ino); err != nil {
				return err
			}
			continue
		}
		var part Part
		p.add(&part, n.Ino)
		if _, err := p.Fill(ctx, p.base.pos.Seq, part); err != nil {
			return err
		}
	}
	return nil
}

// loadAll walks the tree like a file system that loads what it needs.
func (p *partly) loadAll() {
	p.t.Helper()
	for dirs := []uint64{metalog.RootIno}; len(dirs) > 0; dirs = dirs[1:] {
		es, err := p.ReadDir(ctx, dirs[0], "", 1<<20)
		if need := (*metalog.NotLoadedError)(nil); errors.As(err, &need) {
			if !need.Entries || need.Ino != dirs[0] {
				p.t.Fatalf("listing %d needs %+v", dirs[0], need)
			}
			check(p.t, p.Load(ctx, []*metalog.NotLoadedError{need}))
			es, err = p.ReadDir(ctx, dirs[0], "", 1<<20)
		}
		check(p.t, err)
		for _, e := range es {
			if e.Type == metalog.TypeDir {
				dirs = append(dirs, e.Ino)
			}
		}
	}
	check(p.t, p.read(ctx, func(v *view) error {
		if partial, err := v.isPartial(); err != nil || partial {
			p.t.Errorf("still partly loaded: %v, %v", partial, err)
		}
		return nil
	}))
}

// TestPartial replays histories on databases that hold random folders of some
// checkpoint. Until the end they never load anything to apply a segment and know
// nothing wrong, and once everything is loaded they are equal to a full state.
func TestPartial(t *testing.T) {
	t.Parallel()
	missing, patched := 0, int64(0)
	// Some histories have little to miss.
	for i := 0; i < *rounds || i < 20 && (missing == 0 || patched == 0) && !t.Failed(); i++ {
		seed := rand.Uint64()
		t.Run(fmt.Sprint(i), func(t *testing.T) {
			t.Logf("seed %d", seed)
			w := newWorld(t, seed, metalog.NewMemState(), metalog.NewMemState())
			w.run(*steps)
			logID, segs := w.history()
			mem, full := metalog.NewMemState(), openDB(t, t.TempDir())
			check(t, mem.Init(ctx, logID))
			check(t, full.Init(ctx, logID))
			places := map[pack.Ref]bool{}
			for _, ref := range w.refs {
				places[ref] = true
			}
			checkpoints := []*contents{dump(t, full)}
			dir := t.TempDir()
			var p *partly
			from, percent := len(segs)/4+w.r.IntN(len(segs)/2), i%5*20 // the first loads nothing
			pick := func() bool { return w.r.IntN(100) < percent }
			for i, s := range segs {
				if i == from {
					p = newPartly(t, openDB(t, dir), checkpoints[i], pick)
					check(t, p.Check(ctx))
				}
				if p != nil && i%5 == 0 {
					for name, bad := range badSegments(w.r, s, segs[:i]) {
						// Not all of them can be told from good ones, but none is damage.
						undo := errors.New("undo")
						err := p.update(ctx, func(x *tx) error {
							return cmp.Or(x.apply(bad), undo)
						})
						if err == undo && name != "missing inode" && name != "other history" || errors.Is(err, ErrDamaged) {
							t.Fatalf("segment %d, %s: %v", s.Seq, name, err)
						}
					}
				}
				check(t, mem.Apply(ctx, s))
				check(t, full.Apply(ctx, s))
				checkpoints = append(checkpoints, dump(t, full))
				if p == nil {
					continue
				}
				if err := p.Apply(ctx, s); err != nil {
					t.Fatalf("segment %d: %v", s.Seq, err)
				}
				if i%7 == 0 {
					missing += compareViews(t, w, mem, p.DB)
					patched += rowsIn(t, p.DB, "patches")
					check(t, p.Check(ctx))
				}
				switch now := i + 1; w.r.IntN(20) {
				case 0: // a newer checkpoint, but not newer than the state
					p.base = checkpoints[int(p.base.pos.Seq)+w.r.IntN(now+1-int(p.base.pos.Seq))]
					if w.r.IntN(2) == 0 {
						check(t, p.Rebase(ctx, p.base.pos.Seq))
					}
				case 1:
					for ino, n := range checkpoints[now].inodes {
						if n.Type == metalog.TypeDir && w.r.IntN(4) == 0 {
							check(t, p.loadDir(ctx, ino))
						}
					}
					check(t, p.Check(ctx))
				case 2:
					var part Part // any numbers, also of what is gone or new
					for range 5 {
						p.add(&part, w.inos[w.r.IntN(len(w.inos))])
					}
					must[[]Missing](t)(p.Fill(ctx, p.base.pos.Seq, part))
				case 3:
					check(t, p.Close())
					p.DB = openDB(t, dir)
				}
			}
			compareIndexTrue(t, w, mem, p.DB, places)
			p.loadAll()
			compareViews(t, w, mem, p.DB)
			if digest(t, p.DB) != mem.Digest() {
				t.Error("fully loaded, the state is another one")
			}
			check(t, p.Check(ctx))
		})
	}
	if missing == 0 || patched == 0 {
		t.Errorf("%d answers were missing, %d patches: nothing was tested", missing, patched)
	}
}

// TestPartialWriter lets a machine with a partly loaded database write, against
// one that has everything.
func TestPartialWriter(t *testing.T) {
	t.Parallel()
	calls := 0
	for range *rounds {
		seed := rand.Uint64()
		t.Logf("seed %d", seed)
		mem, full := metalog.NewMemState(), openDB(t, t.TempDir())
		w := newWorld(t, seed, mem, full)
		w.run(*steps / 2)
		p := newPartly(t, openDB(t, t.TempDir()), dump(t, full), func() bool { return w.r.IntN(4) == 0 })
		w.join(p)
		w.run(*steps * 4 / 3)
		calls += p.calls
		check(t, p.Check(ctx))
		compareViews(t, w, mem, p.DB)
		p.loadAll()
		if digest(t, p.DB) != mem.Digest() || digest(t, full) != mem.Digest() {
			t.Error("the machines ended in different states")
		}
	}
	if calls == 0 {
		t.Error("nothing was loaded")
	}
}

func TestNotLoaded(t *testing.T) {
	d, m := newMadeDB(t, t.TempDir())
	c1, c2 := metalog.Inode{Ino: 7, Parent: 2, Name: "copy", Type: metalog.TypeFile, Ver: 5, Origin: 99}, metalog.Inode{Ino: 8, Parent: 2, Name: "copy2", Type: metalog.TypeFile, Ver: 6, Origin: 99}
	check(t, d.Apply(ctx, m.segment([][]metalog.Record{{
		mkdir(2, 1, "cold"), mkdir(3, 1, "warm"), mkfile(4, 1, "f"), mkfile(5, 2, "in"), mkdir(6, 2, "sub"), mkfile(9, 6, "deep"),
		&metalog.CreateRecord{Inode: c1}, &metalog.CreateRecord{Inode: c2},
	}})))
	at := dump(t, d)
	loaded := map[uint64]bool{1: true, 3: true}
	p := newPartly(t, openDB(t, t.TempDir()), at, func() bool { return false })
	for dir := range loaded {
		check(t, p.loadDir(ctx, dir))
	}
	needs := func(err error, want metalog.NotLoadedError) {
		t.Helper()
		var e *metalog.NotLoadedError
		if !errors.As(err, &e) || !errors.Is(err, metalog.ErrNotLoaded) || *e != want {
			t.Errorf("got %v, want %+v", err, want)
		}
	}
	needs(second(p.Lookup(ctx, 2, "x")), metalog.NotLoadedError{Ino: 2, Entries: true, Name: "x"})
	needs(second(p.ReadDir(ctx, 2, "", 1)), metalog.NotLoadedError{Ino: 2, Entries: true})
	needs(second(p.Resolve(ctx, "cold/x")), metalog.NotLoadedError{Ino: 2, Entries: true, Name: "x"})
	needs(second(p.Stat(ctx, 5)), metalog.NotLoadedError{Ino: 5})
	needs(second(p.DB.Inode(ctx, 5)), metalog.NotLoadedError{Ino: 5})
	needs(second(p.ReadDir(ctx, 6, "", 1)), metalog.NotLoadedError{Ino: 6})
	needs(second(p.Lookup(ctx, 6, "deep")), metalog.NotLoadedError{Ino: 6, Entries: true, Name: "deep"})
	must[Entry](t)(p.Stat(ctx, 2))
	must[Entry](t)(p.Lookup(ctx, 1, "f"))
	wantErr(t, second(p.Lookup(ctx, 3, "x")), ErrNotExist)
	wantErr(t, second(p.Lookup(ctx, 4, "x")), ErrNotExist)
	check(t, p.View(ctx, func(v metalog.View) error {
		needs(second(v.ChildCount(2)), metalog.NotLoadedError{Ino: 2, Entries: true})
		needs(second(v.Content(5)), metalog.NotLoadedError{Ino: 5})
		if ino, err := v.CopyOf(99, 5); ino != 7 || err != nil {
			t.Errorf("copy %d, %v", ino, err)
		}
		if ino, err := v.CopyOf(98, 5); ino != 0 || err != nil {
			t.Errorf("copy %d, %v", ino, err)
		}
		return nil
	}))

	// Records that a full state refuses, as far as this one can tell.
	place := func(parent uint64, name string) metalog.Place { return metalog.Place{Parent: parent, Name: name} }
	for name, recs := range map[string][]metalog.Record{
		"version of another copy":  {&metalog.WriteRecord{Ino: 8, At: place(2, "copy2"), Base: 6, Ver: 5}},
		"not in a loaded folder":   {&metalog.RemoveRecord{Ino: 5, At: place(3, "in")}},
		"place of another":         {&metalog.RemoveRecord{Ino: 5, At: place(1, "f")}},
		"create of a known copy":   {&metalog.CreateRecord{Inode: metalog.Inode{Ino: 8, Parent: 1, Name: "new", Type: metalog.TypeFile, Ver: 1}}},
		"create of what was moved": {&metalog.RenameRecord{Ino: 5, At: place(2, "in"), Parent: 3, Name: "in"}, mkfile(5, 1, "new")},
		"wrong place": {&metalog.RenameRecord{Ino: 5, At: place(2, "in"), Parent: 3, Name: "in"},
			&metalog.RemoveRecord{Ino: 5, At: place(2, "in")}},
		"folder with entries":         {mkfile(20, 2, "new"), &metalog.RemoveRecord{Ino: 2, At: place(1, "cold")}},
		"unknown folder with entries": {mkfile(20, 6, "new"), &metalog.RemoveRecord{Ino: 6, At: place(2, "sub")}},
		"twice removed":               {&metalog.RemoveRecord{Ino: 5, At: place(2, "in")}, &metalog.RemoveRecord{Ino: 5, At: place(2, "in")}},
	} {
		s := *m.wrap([][]metalog.Record{recs})
		m.pos.Seq, m.pos.Nonce = s.Seq-1, s.Prev
		if err := try(p.DB, &s); !errors.Is(err, metalog.ErrDiverged) || errors.Is(err, ErrDamaged) {
			t.Errorf("%s: %v", name, err)
		}
	}

	// Something unknown moves into a loaded folder, and something else goes away.
	s := m.wrap([][]metalog.Record{{
		&metalog.RenameRecord{Ino: 5, At: place(2, "in"), Parent: 3, Name: "moved"},
		&metalog.WriteRecord{Ino: 7, At: place(2, "copy"), Base: 5, Ver: 50, Content: metalog.NewContent(metalog.InlineChunk([]byte("new")))},
		&metalog.RemoveRecord{Ino: 8, At: place(2, "copy2")}, mkfile(20, 6, "made"),
	}})
	check(t, d.Apply(ctx, s))
	check(t, p.Apply(ctx, s))
	needs(second(p.Lookup(ctx, 3, "moved")), metalog.NotLoadedError{Ino: 5})
	needs(second(p.Resolve(ctx, "warm/moved")), metalog.NotLoadedError{Ino: 5})
	needs(second(p.ReadDir(ctx, 3, "", 9)), metalog.NotLoadedError{Ino: 3, Entries: true})
	wantErr(t, second(p.Stat(ctx, 8)), ErrNotExist)
	check(t, p.View(ctx, func(v metalog.View) error {
		if ino, err := v.Child(3, "moved"); ino != 5 || err != nil {
			t.Errorf("name of %d, %v", ino, err)
		}
		if n, err := v.ChildCount(3); n != 1 || err != nil {
			t.Errorf("%d entries, %v", n, err)
		}
		if a, err := v.CopyOf(99, 50); a != 7 || err != nil {
			t.Errorf("copy %d, %v", a, err)
		}
		if a, err := v.CopyOf(99, 6); a != 0 || err != nil {
			t.Errorf("copy %d, %v", a, err)
		}
		return nil
	}))
	check(t, p.Check(ctx))

	// Parts that cannot be from this checkpoint, and wrong checkpoints.
	wrong := *at.inodes[5]
	wrong.Name = "other"
	stray := metalog.Inode{Ino: 30, Parent: 3, Name: "stray", Type: metalog.TypeFile, Ver: 1}
	copied := metalog.Inode{Ino: 31, Parent: 2, Name: "stray", Type: metalog.TypeFile, Ver: 1, Origin: 9}
	for name, part := range map[string]Part{
		"place": {Inodes: []*metalog.Inode{&wrong}}, "stray": {Inodes: []*metalog.Inode{&stray}},
		"copy": {Inodes: []*metalog.Inode{&copied}}, "absent": {Absent: []uint64{5}}, "absent folder": {Absent: []uint64{6}},
	} {
		if _, err := p.Fill(ctx, 1, part); !errors.Is(err, metalog.ErrDiverged) {
			t.Errorf("%s: %v", name, err)
		}
	}
	for _, seq := range []uint64{0, 3} {
		if _, err := p.Fill(ctx, seq, Part{}); err == nil {
			t.Errorf("checkpoint %d was accepted", seq)
		}
		if err := p.Rebase(ctx, seq); err == nil {
			t.Errorf("rebase to %d was accepted", seq)
		}
	}
	p.loadAll()
	if digest(t, p.DB) != digest(t, d) {
		t.Error("the state is another one")
	}
	check(t, p.Check(ctx))
}

// TestReplace gives a database that was in use another state.
func TestReplace(t *testing.T) {
	a, m := newMadeDB(t, t.TempDir())
	check(t, a.Apply(ctx, m.segmentOf(300, 50)))
	b, n := newMadeDB(t, t.TempDir())
	check(t, b.Apply(ctx, n.segmentOf(200, 50)))
	c := dump(t, b)
	before := digest(t, a)
	boom := errors.New("boom")
	wantErr(t, a.Replace(ctx, c.pos, func(*Base) error { return boom }), boom)
	for name, fn := range map[string]func(b *Base) error{
		"no root": func(*Base) error { return nil },
		"no folder": func(b *Base) error {
			return b.Root(&metalog.Inode{Ino: 1, Type: metalog.TypeFile})
		},
		"copy twice":      func(b *Base) error { return errors.Join(b.Copy(9, 1, 5), b.Copy(9, 1, 6)) },
		"inode in copies": func(b *Base) error { return errors.Join(b.Copy(9, 1, 5), b.Copy(9, 2, 5)) },
	} {
		if err := a.Replace(ctx, c.pos, fn); !errors.Is(err, metalog.ErrDiverged) || errors.Is(err, ErrDamaged) {
			t.Errorf("%s: %v", name, err)
		}
	}
	if digest(t, a) != before {
		t.Error("a failed Replace changed something")
	}
	p := newPartly(t, a, c, func() bool { return false })
	p.loadAll()
	if digest(t, a) != digest(t, b) {
		t.Error("the state is another one")
	}
	check(t, a.Check(ctx))
	s := n.segmentOf(10, 50)
	check(t, a.Apply(ctx, s))
	if found := must[map[pack.Hash]pack.Ref](t)(a.FindChunks(ctx, n.hashes)); len(found) != len(slices.Compact(n.hashes)) {
		t.Errorf("%d of %d chunks", len(found), len(n.hashes))
	}
}

// TestFolderKeepsSegment: loading a folder must not hide that it has changed since
// the checkpoint.
func TestFolderKeepsSegment(t *testing.T) {
	d, m := newMadeDB(t, t.TempDir())
	check(t, d.Apply(ctx, m.segment([][]metalog.Record{{mkfile(2, 1, "f")}})))
	p := newPartly(t, d, dump(t, d), func() bool { return false })
	check(t, d.Apply(ctx, m.segment([][]metalog.Record{{&metalog.AttrRecord{Ino: 2, Mtime: new(int64)}}})))
	p.loadAll()
	check(t, d.read(ctx, func(v *view) error {
		if state, changed, err := v.dir(1); state != dirLoaded || changed != 2 || err != nil {
			t.Errorf("state %d, changed %d, %v", state, changed, err)
		}
		return nil
	}))
}

// TestRebase: Rebase must keep what is newer than the checkpoint, or else changes
// are lost and removed files come back, and must not take an older one any more.
func TestRebase(t *testing.T) {
	at := func(name string) metalog.Place { return metalog.Place{Parent: 10, Name: name} }
	mode := func(n uint32) *uint32 { return &n }
	for to := uint64(1); to <= 5; to++ {
		d, m := newMadeDB(t, t.TempDir())
		states := []*contents{nil} // after each segment
		var p *partly
		apply := func(recs ...metalog.Record) {
			s := m.wrap([][]metalog.Record{recs})
			check(t, d.Apply(ctx, s))
			states = append(states, dump(t, d))
			if p != nil {
				check(t, p.Apply(ctx, s))
			}
		}
		apply(mkdir(10, 1, "cold"), mkfile(2, 10, "f"), mkfile(3, 10, "g"), mkfile(4, 10, "h"), mkfile(5, 10, "k"), mkdir(6, 10, "sub"))
		p = newPartly(t, openDB(t, t.TempDir()), states[1], func() bool { return false })
		apply(&metalog.AttrRecord{Ino: 4, At: at("h"), Mode: mode(1)}, &metalog.RemoveRecord{Ino: 5, At: at("k")})
		apply(&metalog.AttrRecord{Ino: 2, At: at("f"), Mode: mode(2)}, &metalog.RenameRecord{Ino: 6, At: at("sub"), Parent: 1, Name: "sub"})
		apply(&metalog.RemoveRecord{Ino: 3, At: at("g")}, &metalog.AttrRecord{Ino: 2, At: at("f"), Mode: mode(3)})
		apply(&metalog.AttrRecord{Ino: 6, At: metalog.Place{Parent: 1, Name: "sub"}, Mode: mode(4)}, mkfile(100, 6, "new"))

		check(t, p.Rebase(ctx, to))
		check(t, p.Check(ctx))
		if _, err := p.Fill(ctx, to-1, Part{}); err == nil {
			t.Errorf("rebased to %d, an older checkpoint is still taken", to)
		}
		for ino, seq := range map[uint64]uint64{5: 2, 3: 4} {
			check(t, p.read(ctx, func(v *view) error {
				state, _, err := v.dir(ino)
				if (state == dirRemoved) != (seq > to) {
					t.Errorf("rebased to %d, inode %d, removed in %d, has state %d", to, ino, seq, state)
				}
				return err
			}))
		}
		p.base = states[to]
		p.loadAll()
		if digest(t, p.DB) != digest(t, d) {
			t.Errorf("rebased to %d: another state", to)
		}
		check(t, p.Check(ctx))
	}
}

// TestPartialSteps looks at what is stored between the steps of loading.
func TestPartialSteps(t *testing.T) {
	d, m := newMadeDB(t, t.TempDir())
	at := metalog.Place{Parent: 10, Name: "f"}
	check(t, d.Apply(ctx, m.wrap([][]metalog.Record{{mkdir(10, 1, "cold"), mkdir(11, 1, "colder"), mkfile(2, 10, "f"), mkfile(3, 10, "g")}})))
	checkpoint := dump(t, d)
	check(t, d.update(ctx, func(t *tx) error { return t.setReindex(reindexFill, start) }))
	p := newPartly(t, d, checkpoint, func() bool { return false })
	if must[bool](t)(d.Reindexing(ctx)) {
		t.Error("a Reindex goes on that was for another state")
	}
	check(t, p.loadDir(ctx, 1))

	// Inode 3 moves to a folder that is loaded, and is still not known.
	check(t, d.Apply(ctx, m.wrap([][]metalog.Record{{&metalog.RenameRecord{Ino: 3, At: metalog.Place{Parent: 10, Name: "g"}, Parent: 1, Name: "g"}}})))
	if missing := must[[]Missing](t)(d.Fill(ctx, 1, Part{Folders: []uint64{1}})); len(missing) != 1 || missing[0].Ino != 3 {
		t.Errorf("missing %+v", missing)
	}

	// Meta alone must not decide what is there, and neither must dirs.
	ask := func(name string) error {
		return d.View(ctx, func(v metalog.View) error { return second(v.Child(10, name)) })
	}
	check(t, d.update(ctx, func(t *tx) error { return t.setNumber(metaPartial, 0) }))
	wantErr(t, ask("none"), metalog.ErrNotLoaded)
	check(t, d.update(ctx, func(t *tx) error { return t.setNumber(metaPartial, 1) }))

	check(t, p.loadDir(ctx, 10))
	check(t, ask("none"))
	// In one segment, the second removal must see the first, while folder 11 is
	// still missing.
	remove := &metalog.RemoveRecord{Ino: 2, At: at}
	err := d.update(ctx, func(t *tx) error {
		if err := metalog.ApplySegment(t, m.wrap([][]metalog.Record{{remove}})); err != nil {
			return err
		}
		if state, _, err := t.dir(2); err != nil || state != dirRemoved {
			return fmt.Errorf("a removed file has state %d, %v", state, err)
		}
		return t.flush()
	})
	check(t, err)
	check(t, d.Check(ctx))

	raw(t, d, `DELETE FROM dirs WHERE ino = 10`)
	wantErr(t, ask("none"), ErrDamaged)
}

// TestMetaLost: without its rows, meta must not look like that of a new database.
func TestMetaLost(t *testing.T) {
	dir := t.TempDir()
	d, _ := newMadeDB(t, dir)
	raw(t, d, `DELETE FROM meta`)
	wantErr(t, second(d.Position(ctx)), ErrDamaged)
	check(t, d.Close())
	if openDB(t, dir).MovedAside() == nil {
		t.Error("a database without a position is used")
	}
}

// TestLooksComplete: the index of unloaded folders is small, and its loss must not
// make a database look complete.
func TestLooksComplete(t *testing.T) {
	src := t.TempDir()
	d, m := newMadeDB(t, src)
	check(t, d.Apply(ctx, m.segment([][]metalog.Record{{mkdir(10, 1, "cold"), mkfile(2, 10, "f"), mkfile(3, 1, "g")}})))
	p := newPartly(t, d, dump(t, d), func() bool { return false })
	check(t, p.loadDir(ctx, 1))
	next := m.segment([][]metalog.Record{{mkfile(4, 1, "h")}})
	pages := map[string]int64{}
	for _, r := range query(t, must[*conn](t)(d.reader(ctx)), `SELECT name, pageno FROM dbstat WHERE name IN ('dirs_unloaded', 'meta')`) {
		pages[r[0].(string)] = r[1].(int64)
	}
	check(t, d.Close())
	good := must[[]byte](t)(os.ReadFile(d.path()))
	damaged := 0
	for name, page := range pages {
		for at := range 12 {
			b := slices.Clone(good)
			b[int(page-1)*pageSize+at] ^= 1 << rand.IntN(8)
			if at == 4 { // the number of cells
				b[int(page-1)*pageSize+at] = 0
			}
			dir := putDB(t, b)
			d := openDB(t, dir)
			if d.MovedAside() != nil {
				damaged++
				continue
			}
			for what, ask := range map[string]func(v metalog.View) error{
				"name":  func(v metalog.View) error { return second(v.Child(10, "f")) },
				"inode": func(v metalog.View) error { return second(v.Inode(2)) },
				"count": func(v metalog.View) error { return second(v.ChildCount(10)) },
			} {
				err := d.View(ctx, ask)
				if errors.Is(err, ErrDamaged) {
					damaged++
				} else if !errors.Is(err, metalog.ErrNotLoaded) {
					t.Errorf("%s, byte %d: %s: %v", name, at, what, err)
				}
				d.mu.Lock()
				d.broken = nil
				d.mu.Unlock()
			}
			// A segment must not make it final.
			if err := try(d, next); err != nil {
				wantErr(t, err, ErrDamaged)
				continue
			}
			check(t, d.read(ctx, func(v *view) error {
				if partial, err := v.isPartial(); err == nil && !partial {
					t.Errorf("%s, byte %d: complete after a segment", name, at)
				}
				return nil
			}))
		}
	}
	if damaged == 0 {
		t.Error("nothing was tested")
	}
}
