package nsdb

import (
	"bytes"
	"cmp"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"math/rand/v2"
	"os"
	"slices"
	"strings"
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

func noFolder(uint64) bool { return false }

// newPartly gives d the state of a checkpoint, with the folders pick chooses.
func newPartly(t testing.TB, d *DB, c *contents, pick func(dir uint64) bool) *partly {
	t.Helper()
	check(t, d.Replace(ctx, c.pos, func(b *Base) error {
		check(t, b.Root(c.inodes[metalog.RootIno]))
		for _, k := range inOrder(c.copies) {
			check(t, b.Copy(k[0], k[1], c.copies[k]))
		}
		for _, ino := range inOrder(c.aliases) {
			check(t, b.Alias(ino, c.aliases[ino]))
		}
		for _, p := range c.packs {
			check(t, b.Pack(p))
		}
		for _, r := range c.remaps {
			check(t, b.Remap(r.from, r.to))
		}
		for _, id := range inOrder(c.floors) {
			check(t, b.Floor(id, c.floors[id]))
		}
		for _, id := range inOrder(c.txns) {
			check(t, b.Txn(id, c.txns[id]))
		}
		return nil
	}))
	p := &partly{DB: d, t: t, base: c}
	for _, ino := range inOrder(c.inodes) {
		if c.inodes[ino].Type == metalog.TypeDir && pick(ino) {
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
	slices.SortFunc(out, func(a, b *metalog.Inode) int { return cmp.Compare(a.Ino, b.Ino) })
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
			pick := func(uint64) bool { return w.r.IntN(100) < percent }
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
	for range *rounds {
		seed := newSeed()
		t.Logf("seed %d", seed)
		mem, full := metalog.NewMemState(), openDB(t, t.TempDir())
		w := newWorld(t, seed, mem, full)
		w.run(*steps / 2)
		folder := metalog.Inode{Ino: metalog.NewIno(), Parent: metalog.RootIno, Name: "never loaded by chance", Type: metalog.TypeDir}
		file := metalog.Inode{Ino: metalog.NewIno(), Parent: folder.Ino, Name: "f", Type: metalog.TypeFile, Ver: metalog.NewVersion()}
		must[metalog.Result](t)(w.actors[0].commit(&metalog.Create{Inode: folder}, &metalog.Create{Inode: file}))
		check(t, w.actors[1].l.CatchUp(ctx))
		p := newPartly(t, openDB(t, t.TempDir()), dump(t, full), func(dir uint64) bool { return dir != folder.Ino && w.r.IntN(4) == 0 })
		w.join(p)
		must[metalog.Result](t)(w.actors[2].commit(&metalog.SetAttr{Ino: file.Ino, Seen: file.Ver, Mode: new(uint32)}))
		if p.calls == 0 {
			t.Error("nothing was loaded")
		}
		w.run(*steps * 4 / 3)
		check(t, p.Check(ctx))
		compareViews(t, w, mem, p.DB)
		p.loadAll()
		if digest(t, p.DB) != mem.Digest() || digest(t, full) != mem.Digest() {
			t.Error("the machines ended in different states")
		}
	}
}

// TestRemovedStays: a flipped bit in dirs must not bring a removed file back. The
// machine would then commit a change of it, and all others would refuse the log.
func TestRemovedStays(t *testing.T) {
	mem, full := metalog.NewMemState(), openDB(t, t.TempDir())
	w := newWorld(t, 1, mem, full)
	folder := metalog.Inode{Ino: metalog.NewIno(), Parent: metalog.RootIno, Name: "cold", Type: metalog.TypeDir}
	file := metalog.Inode{Ino: metalog.NewIno(), Parent: folder.Ino, Name: "f", Type: metalog.TypeFile, Ver: metalog.NewVersion()}
	must[metalog.Result](t)(w.actors[0].commit(&metalog.Create{Inode: folder}, &metalog.Create{Inode: file}))
	check(t, w.actors[1].l.CatchUp(ctx))
	p := newPartly(t, openDB(t, t.TempDir()), dump(t, full), noFolder)
	check(t, p.loadDir(ctx, metalog.RootIno))
	must[metalog.Result](t)(w.actors[0].commit(&metalog.Remove{Ino: file.Ino, Seen: file.Ver}))
	open := func(p *partly) *metalog.Log {
		return must[*metalog.Log](t)(metalog.Open(ctx, metalog.Config{Backend: w.b, Space: testSpace, Host: "x", State: p}))
	}
	check(t, open(p).CatchUp(ctx))
	page := treePages(t, p.DB, "dirs")[0]
	check(t, p.Close())
	good := must[[]byte](t)(os.ReadFile(p.path()))
	key := binary.BigEndian.AppendUint64(nil, file.Ino)
	at := bytes.Index(good[(page-1)*pageSize:page*pageSize], key)
	if at < 0 {
		t.Fatal("no row for the removed file")
	}
	at += (page - 1) * pageSize
	for bit := range 9 { // the last one is not flipped
		bad := slices.Clone(good)
		if bit < 8 {
			bad[at+7] ^= 1 << bit
		}
		q := &partly{DB: openDB(t, putDB(t, bad)), t: t, base: p.base}
		_, err := open(q).Commit(ctx, metalog.Request{ID: metalog.TxnID{Stream: metalog.NewID(), N: 1},
			Ops: []metalog.Op{&metalog.SetAttr{Ino: file.Ino, Seen: file.Ver, Mode: new(uint32)}}})
		var refused *metalog.RejectError
		if bit < 8 && !errors.Is(err, ErrDamaged) || bit == 8 && !errors.As(err, &refused) {
			t.Errorf("bit %d: %v", bit, err)
		}
		check(t, w.actors[0].l.CatchUp(ctx))
		check(t, q.Close())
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
	p := newPartly(t, openDB(t, t.TempDir()), at, noFolder)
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
	p := newPartly(t, a, c, noFolder)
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
	p := newPartly(t, d, dump(t, d), noFolder)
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
		p = newPartly(t, openDB(t, t.TempDir()), states[1], noFolder)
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
	p := newPartly(t, d, checkpoint, noFolder)
	if must[bool](t)(d.Reindexing(ctx)) {
		t.Error("a Reindex goes on that was for another state")
	}
	check(t, p.loadDir(ctx, 1))

	// Inode 3 moves to a folder that is loaded, and is still not known.
	check(t, d.Apply(ctx, m.wrap([][]metalog.Record{{&metalog.RenameRecord{Ino: 3, At: metalog.Place{Parent: 10, Name: "g"}, Parent: 1, Name: "g"}}})))
	if missing := must[[]Missing](t)(d.Fill(ctx, 1, Part{Folders: []uint64{1}})); len(missing) != 1 || missing[0].Ino != 3 {
		t.Errorf("missing %+v", missing)
	}

	ask := func(name string) error {
		return d.View(ctx, func(v metalog.View) error { return second(v.Child(10, name)) })
	}
	wantErr(t, ask("none"), metalog.ErrNotLoaded)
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
	wantErr(t, d.Check(ctx), ErrDamaged)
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

	// Nor if there was nothing in it yet.
	for _, change := range []string{fmt.Sprint("DELETE FROM meta WHERE k = ", metaPosition), "DELETE FROM meta"} {
		d := openDB(t, t.TempDir())
		raw(t, d, change)
		wantErr(t, second(d.Position(ctx)), ErrDamaged)
	}
	for _, k := range []uint64{metaBase, metaPartial} {
		d, _ := newMadeDB(t, t.TempDir())
		raw(t, d, fmt.Sprint("DELETE FROM meta WHERE k = ", k))
		wantErr(t, d.Check(ctx), ErrDamaged)
	}
	for _, n := range []uint64{1, 2} { // though all is loaded
		d, _ = newMadeDB(t, t.TempDir())
		check(t, d.update(ctx, func(t *tx) error { return t.setNumber(metaPartial, n) }))
		wantErr(t, d.Check(ctx), ErrDamaged)
	}
}

// TestLooksComplete: the index of unloaded folders is small, and its loss must not
// make a database look complete.
func TestLooksComplete(t *testing.T) {
	src := t.TempDir()
	d, m := newMadeDB(t, src)
	check(t, d.Apply(ctx, m.segment([][]metalog.Record{{mkdir(10, 1, "cold"), mkfile(2, 10, "f"), mkfile(3, 1, "g")}})))
	p := newPartly(t, d, dump(t, d), noFolder)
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

// TestDamagedPartial flips bits of a partly loaded database, goes on with it, and
// loads the rest. The result must be right, or damage must be noticed. dirs is all
// that knows of removed files then, and a file that comes back is published again.
func TestDamagedPartial(t *testing.T) {
	t.Parallel()
	const files = 200
	full, m := newMadeDB(t, t.TempDir())
	name := func(i int) string { return fmt.Sprintf("file %04d", i) }
	ino := func(i int) uint64 { return uint64(100_000 + 1000*i) }
	dirs := []uint64{10, 11, 12, 13}
	recs := []metalog.Record{mkdir(10, 1, "a"), mkdir(11, 1, "b"), mkdir(12, 10, "c"), mkdir(13, 1, "d")}
	for i := range files {
		n := metalog.Inode{Ino: ino(i), Parent: dirs[i%4], Name: name(i), Type: metalog.TypeFile, Ver: 1}
		if i%3 == 0 {
			n.Origin = uint64(50_000 + i)
		}
		recs = append(recs, &metalog.CreateRecord{Inode: n})
	}
	var segs []*metalog.Segment
	apply := func(recs ...metalog.Record) {
		segs = append(segs, m.segment([][]metalog.Record{recs}))
		check(t, full.Apply(ctx, segs[len(segs)-1]))
	}
	// Each touches other files, of loaded and of unloaded folders.
	change := func(round int) (recs []metalog.Record) {
		for i := round; i < files; i += 10 {
			recs = append(recs, &metalog.RemoveRecord{Ino: ino(i)})
			recs = append(recs, &metalog.WriteRecord{Ino: ino(i + 1), Base: 1, Ver: 2, Mtime: 7})
			recs = append(recs, &metalog.RenameRecord{Ino: ino(i + 2), Parent: dirs[i/10%4], Name: name(i+2) + " moved"})
		}
		return append(recs, mkfile(uint64(900+round), 13, fmt.Sprint("new ", round)))
	}
	apply(recs...)
	base := dump(t, full)
	src := t.TempDir()
	p := newPartly(t, openDB(t, src), base, noFolder)
	check(t, p.loadDir(ctx, 1))
	check(t, p.loadDir(ctx, 11))
	apply(change(0)...)
	check(t, p.Apply(ctx, segs[1]))
	later := dump(t, full)
	apply(change(3)...)
	check(t, p.Apply(ctx, segs[2]))
	apply(change(6)...)
	want := dump(t, full)
	wantInodes := (&contents{inodes: want.inodes}).digest(t)

	trees := []string{"dirs", "dirs", "dirs", "dirs_unloaded", "entries", "entries_ino", "copies", "copies_ino", "patches", "meta"}
	pages := map[string][]int{}
	for _, tree := range trees {
		pages[tree] = treePages(t, p.DB, tree)
	}
	check(t, p.Close())
	good := must[[]byte](t)(os.ReadFile(p.path()))
	run := func(b []byte, rebase bool) (err error) {
		dir := putDB(t, b)
		defer os.RemoveAll(dir)
		x := openDB(t, dir)
		defer x.Close()
		if x.MovedAside() != nil {
			return ErrDamaged
		}
		q := &partly{DB: x, t: t, base: base}
		if rebase {
			if err := q.Rebase(ctx, 2); err != nil {
				return err
			}
			q.base = later
		}
		if err := q.Apply(ctx, segs[3]); err != nil {
			return err
		}
		for _, dir := range append([]uint64{1}, dirs...) {
			if err := q.loadDir(ctx, dir); err != nil {
				return err
			}
		}
		// Not with dump, which ends the test if something is damaged.
		got := &contents{inodes: map[uint64]*metalog.Inode{}}
		for _, dir := range append([]uint64{0, 1}, dirs...) {
			es := []Entry{{Ino: metalog.RootIno}}
			if dir != 0 {
				if es, err = q.ReadDir(ctx, dir, "", 1<<20); err != nil {
					return err
				}
			}
			for _, e := range es {
				if got.inodes[e.Ino], err = q.Inode(ctx, e.Ino); err != nil {
					return err
				}
			}
		}
		for k, ino := range want.copies {
			var is uint64
			if err := q.View(ctx, func(v metalog.View) (err error) { is, err = v.CopyOf(k[0], k[1]); return err }); err != nil {
				return err
			}
			if is != ino {
				return fmt.Errorf("copy of %d is %d", k[0], is)
			}
		}
		if got.digest(t) == wantInodes {
			return nil
		}
		return errors.New("another state")
	}
	for _, rebase := range []bool{false, true} {
		check(t, run(good, rebase))
	}
	res := map[string]int{}
	for i := range *flips {
		tree := trees[i%len(trees)]
		page := pages[tree][rand.IntN(len(pages[tree]))]
		at := (page - 1) * pageSize
		b := slices.Clone(good)
		cells := int(b[at+3])<<8 | int(b[at+4])
		head := 8
		if b[at] < 10 { // an inner page
			head = 12
		}
		bit := byte(1) << rand.IntN(8)
		what := "cell"
		switch cell := at + head + 2*rand.IntN(max(cells, 1)); {
		case i%3 == 0: // hide the last cells
			for what = "count"; b[at+4]&bit == 0; {
				bit = 1 << rand.IntN(8)
			}
			at += 4
		case cells == 0:
			continue
		default: // but not the page number in an inner page, see the package doc
			at += int(b[cell])<<8 | int(b[cell+1]) + rand.IntN(20)
			if head == 12 {
				at += 4
			}
		}
		b[at] ^= bit
		err := run(b, i/2%2 == 0)
		switch {
		case err == nil:
			res[what+" right"]++
		case errors.Is(err, ErrDamaged):
			res[what+" noticed"]++
		default:
			t.Errorf("%s, page %d, byte %d, bit %#x, rebase %v: %v", tree, page, at%pageSize, bit, i/2%2 == 0, err)
		}
	}
	t.Log(res)
	if res["count noticed"] == 0 || res["cell noticed"] == 0 {
		t.Error("nothing was tested")
	}
}

// TestHiddenPartial hides rows that a partly loaded database has to find, or else it
// would go on with a wrong state.
func TestHiddenPartial(t *testing.T) {
	full, m := newMadeDB(t, t.TempDir())
	base := metalog.Inode{Ino: 20, Parent: 10, Name: "copy", Type: metalog.TypeFile, Ver: 5, Origin: 99}
	check(t, full.Apply(ctx, m.segment([][]metalog.Record{{
		mkdir(10, 1, "cold"), mkdir(11, 1, "warm"), &metalog.CreateRecord{Inode: base}, mkfile(21, 10, "gone"), mkfile(22, 11, "a"), mkfile(23, 10, "moves"),
	}})))
	p := newPartly(t, openDB(t, t.TempDir()), dump(t, full), func(dir uint64) bool { return dir != 10 })
	check(t, p.Apply(ctx, m.segment([][]metalog.Record{{
		&metalog.RemoveRecord{Ino: 21}, &metalog.RenameRecord{Ino: 22, Parent: 11, Name: "b"}, &metalog.RenameRecord{Ino: 23, Parent: 11, Name: "moved"},
	}})))
	write := m.segment([][]metalog.Record{{&metalog.WriteRecord{Ino: 20, Base: 5, Ver: 6}}})
	m.pos.Seq, m.pos.Nonce = write.Seq-1, write.Prev
	remove := m.segment([][]metalog.Record{{&metalog.RemoveRecord{Ino: 20}}})
	pages := map[string]int{}
	for _, tree := range []string{"copies_ino", "entries_ino", "dirs"} {
		if all := treePages(t, p.DB, tree); len(all) == 1 {
			pages[tree] = all[0]
		} else {
			t.Fatalf("%s has %d pages", tree, len(all))
		}
	}
	check(t, p.Close())
	good := must[[]byte](t)(os.ReadFile(p.path()))
	apply := func(s *metalog.Segment) func(q *partly) error {
		return func(q *partly) error { return q.Apply(ctx, s) }
	}
	for _, c := range []struct {
		what, tree string
		do         func(q *partly) error
	}{
		{what: "a changed copy", tree: "copies_ino", do: apply(write)},
		{what: "a loaded file that has moved", tree: "entries_ino", do: func(q *partly) error {
			return second(q.Fill(ctx, 2, Part{Inodes: []*metalog.Inode{q.base.inodes[22]}}))
		}},
		{what: "a removed file, before Fill", tree: "dirs", do: func(q *partly) error {
			return second(q.Fill(ctx, 2, Part{Inodes: []*metalog.Inode{q.base.inodes[21]}}))
		}},
		{what: "a removed file, before another", tree: "dirs", do: apply(remove)},
		{what: "a removed file, before Rebase", tree: "dirs", do: func(q *partly) error { return q.Rebase(ctx, 2) }},
	} {
		for _, hide := range []bool{false, true} {
			bad := slices.Clone(good)
			if hide {
				at := (pages[c.tree]-1)*pageSize + 3
				bad[at], bad[at+1] = 0, 0
			}
			q := &partly{DB: openDB(t, putDB(t, bad)), t: t, base: p.base}
			if err := c.do(q); hide != errors.Is(err, ErrDamaged) || !hide && err != nil {
				t.Errorf("%s, hidden %v: %v", c.what, hide, err)
			}
			check(t, q.Close())
		}
	}
}

// TestFillBlames: if a part does not fit, it must be clear whether the part or the
// database is wrong, and nothing may be asked for twice.
func TestFillBlames(t *testing.T) {
	full, m := newMadeDB(t, t.TempDir())
	check(t, full.Apply(ctx, m.segment([][]metalog.Record{{mkdir(10, 1, "cold"), mkfile(20, 10, "a"), mkfile(21, 10, "b")}})))
	base := dump(t, full)
	open := func() *partly {
		p := newPartly(t, openDB(t, t.TempDir()), base, noFolder)
		check(t, p.loadDir(ctx, 1))
		return p
	}
	wrong := Part{Inodes: []*metalog.Inode{{Ino: 30, Parent: 1, Name: "not in the folder", Type: metalog.TypeFile, Ver: 1}}}
	p := open()
	if err := second(p.Fill(ctx, base.pos.Seq, wrong)); !errors.Is(err, metalog.ErrDiverged) || errors.Is(err, ErrDamaged) {
		t.Error(err)
	}
	check(t, p.Check(ctx))
	raw(t, p.DB, `INSERT INTO aliases VALUES (9, 2, 5)`)
	wantErr(t, second(p.Fill(ctx, base.pos.Seq, wrong)), ErrDamaged)

	part := Part{Inodes: wrong.Inodes, Absent: []uint64{31}}
	check(t, stillMissing([]Missing{{Ino: 32}}, part))
	wantErr(t, stillMissing([]Missing{{Ino: 32}, {Ino: 30}}, part), ErrDamaged)
	wantErr(t, stillMissing([]Missing{{Ino: 31}}, part), ErrDamaged)
}

// TestFillMany: files that are added together end in the same rows as those added one
// by one, whatever has happened to them since the checkpoint.
func TestFillMany(t *testing.T) {
	t.Parallel()
	const files = 300
	full, m := newMadeDB(t, t.TempDir())
	packs := []pack.ID{pack.NewID(), pack.NewID(), pack.NewID()}
	recs := []metalog.Record{addPack(packs[0], pack.KindData), addPack(packs[1], pack.KindData), addPack(packs[2], pack.KindData),
		mkdir(2, 1, "big"), mkdir(3, 1, "loaded"), mkdir(4, 1, "cold")}
	var made []*metalog.CreateRecord
	content := func(i int) metalog.Content {
		// Many have the same chunk, often in another pack, and some a long content.
		var chunks []metalog.Chunk
		for j := range []int{0, 1, 1, 2, 20}[i%5] {
			chunks = append(chunks, metalog.PackedChunk(testRef(packs[m.r.IntN(3)], fmt.Sprint(m.r.IntN(files)), int64(10*j))))
		}
		return metalog.NewContent(chunks...)
	}
	for i := range files {
		n := metalog.Inode{Ino: m.r.Uint64()>>1 | 1<<40, Parent: 2, Name: fmt.Sprintf("f%04d", i), Type: metalog.TypeFile, Ver: uint64(i + 1)}
		switch i % 40 {
		case 0:
			n.Type, n.Ver = metalog.TypeDir, 0
		case 1:
			n.Type, n.Ver, n.Target = metalog.TypeSymlink, 0, strings.Repeat("x", i)
		case 2:
			n.Origin = 5
			fallthrough
		default:
			n.Content = content(i)
		}
		made = append(made, &metalog.CreateRecord{Inode: n})
		recs = append(recs, made[i])
	}
	check(t, full.Apply(ctx, m.segment([][]metalog.Record{recs})))
	base := dump(t, full)
	open := func() *partly {
		p := newPartly(t, openDB(t, t.TempDir()), base, noFolder)
		check(t, p.loadDir(ctx, 1))
		check(t, p.loadDir(ctx, 3))
		return p
	}
	together, single := open(), open()

	tables := []string{"meta", "entries", "contents", "copies", "aliases", "dirs", "patches", "packs", "remaps", "streams", "txns", "chunks"}
	same := func(when string) {
		t.Helper()
		var rows [2]map[string][]string
		for i, d := range []*DB{together.DB, single.DB} {
			rows[i] = map[string][]string{}
			check(t, d.read(ctx, func(v *view) error {
				for _, table := range tables {
					for _, r := range query(t, v.conn, "SELECT * FROM "+table+" ORDER BY 1, 2") {
						if table != "meta" || r[0] != int64(metaChecked) { // a time
							rows[i][table] = append(rows[i][table], fmt.Sprint(r))
						}
					}
				}
				return nil
			}))
		}
		for _, table := range tables {
			if !slices.Equal(rows[0][table], rows[1][table]) {
				t.Fatalf("%s: %s has other rows (%d and %d)", when, table, len(rows[0][table]), len(rows[1][table]))
			}
		}
	}
	// change does something to every second file, before or after it is loaded.
	fresh := uint64(1000)
	change := func() {
		var recs []metalog.Record
		for i, c := range made {
			ino, at := c.Inode.Ino, m.places[c.Inode.Ino]
			if at == (metalog.Place{}) || c.Inode.Type == metalog.TypeDir || i%40 == 2 {
				continue
			}
			fresh++
			switch m.r.IntN(12) {
			case 0:
				recs = append(recs, &metalog.RemoveRecord{Ino: ino})
				made[i] = &metalog.CreateRecord{}
			case 1: // the name goes to a new file
				recs = append(recs, &metalog.RemoveRecord{Ino: ino}, mkfile(fresh, at.Parent, at.Name))
				made[i] = &metalog.CreateRecord{}
			case 2:
				recs = append(recs, &metalog.RenameRecord{Ino: ino, Parent: 2, Name: fmt.Sprintf("%s-%d", at.Name, fresh)})
			case 3, 4:
				recs = append(recs, &metalog.RenameRecord{Ino: ino, Parent: 3 + uint64(i%2), Name: fmt.Sprint("moved-", fresh)})
			case 5:
				mode := uint32(0o600)
				recs = append(recs, &metalog.AttrRecord{Ino: ino, Mode: &mode})
			case 6:
				if c.Inode.Type == metalog.TypeFile {
					recs = append(recs, &metalog.WriteRecord{Ino: ino, Base: c.Inode.Ver, Ver: fresh, Content: content(m.r.IntN(5))})
					c.Inode.Ver = fresh
				}
			}
		}
		recs = append(recs, mkfile(fresh+1, 2, fmt.Sprint("f0150-new-", fresh)))
		fresh++
		s := m.segment([][]metalog.Record{recs})
		for _, d := range []*DB{full, together.DB, single.DB} {
			check(t, d.Apply(ctx, s))
		}
	}
	change()
	same("changed")

	asked := together.entries(2)
	slices.SortFunc(asked, func(a, b *metalog.Inode) int { return cmp.Compare(a.Name, b.Name) })
	// All kinds have to occur, or nothing is tested.
	var free, byName, gone, elsewhere int
	for some := range slices.Chunk(asked, files/3) {
		undo := errors.New("undo")
		err := together.update(ctx, func(x *tx) error {
			k, err := x.knownAmong(some)
			if err != nil {
				return err
			}
			if k == nil {
				t.Error("files are looked at one by one")
				return undo
			}
			for _, n := range some {
				r := must[*row](t)(x.entry(n.Ino))
				switch {
				case k.names[n.Name]:
					byName++
				case k.inos[n.Ino]:
					gone++
				case r != nil:
					elsewhere++
				default:
					free++
				}
			}
			return undo
		})
		if err != undo {
			t.Fatal(err)
		}
		must[[]Missing](t)(together.Fill(ctx, base.pos.Seq, Part{Inodes: some}))
		for _, n := range some {
			must[[]Missing](t)(single.Fill(ctx, base.pos.Seq, Part{Inodes: []*metalog.Inode{n}}))
		}
		same("filled")
		change()
		same("changed after that")
		// What is known already is not added again.
		for _, p := range []*partly{together, single} {
			must[[]Missing](t)(p.Fill(ctx, base.pos.Seq, Part{Inodes: some}))
		}
		same("filled again")
	}
	if min(free, byName, gone, elsewhere) == 0 {
		t.Errorf("%d not known, %d names known, %d removed, %d elsewhere", free, byName, gone, elsewhere)
	}
	for _, p := range []*partly{together, single} {
		p.loadAll()
		check(t, p.Check(ctx))
		if digest(t, p.DB) != digest(t, full) {
			t.Error("fully loaded, the state is another one")
		}
	}
	same("fully loaded")

	// A part that contradicts the state is refused as a whole.
	p := open()
	var stray []*metalog.Inode
	for i := range 100 {
		stray = append(stray, &metalog.Inode{Ino: uint64(i + 100), Parent: 3, Name: fmt.Sprint(i), Type: metalog.TypeFile, Ver: 1})
	}
	twin, copied := *asked[50], *asked[50]
	twin.Ino++
	copied.Ino, copied.Name, copied.Origin = 99, "copy", 9
	before := rowsIn(t, p.DB, "entries")
	for name, part := range map[string][]*metalog.Inode{
		"two inodes with one name": append(slices.Clone(asked[:100]), &twin),
		"not a known copy":         append(slices.Clone(asked[:100]), &copied),
		"new in a loaded folder":   stray,
		"after another folder":     append(slices.Clone(asked[:100]), stray...),
	} {
		if err := second(p.Fill(ctx, base.pos.Seq, Part{Inodes: part})); !errors.Is(err, metalog.ErrDiverged) || errors.Is(err, ErrDamaged) {
			t.Errorf("%s: %v", name, err)
		}
		if n := rowsIn(t, p.DB, "entries"); n != before {
			t.Errorf("%s: %d entries, not %d", name, n, before)
		}
	}
}
