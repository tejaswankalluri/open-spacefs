package nsdb

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/tejaswankalluri/open-spacefs/internal/metalog"
	"github.com/tejaswankalluri/open-spacefs/internal/pack"
)

func mkdir(ino, parent uint64, name string) metalog.Record {
	return &metalog.CreateRecord{Inode: metalog.Inode{Ino: ino, Parent: parent, Name: name, Type: metalog.TypeDir, Mode: 0o755}}
}

func mkfile(ino, parent uint64, name string, chunks ...metalog.Chunk) metalog.Record {
	return &metalog.CreateRecord{Inode: metalog.Inode{Ino: ino, Parent: parent, Name: name, Type: metalog.TypeFile, Mode: 0o644, Ver: 1, Content: metalog.NewContent(chunks...)}}
}

func names(es []Entry) (out []string) {
	for _, e := range es {
		out = append(out, e.Name)
	}
	return out
}

func TestReads(t *testing.T) {
	// The path has everything that means something in a URI.
	d, m := newMadeDB(t, filepath.Join(t.TempDir(), "a?b#c%20d é"))
	target := strings.Repeat("long/", 100)
	mode, mtime := uint32(0o700), int64(-5)
	check(t, d.Apply(ctx, m.segment([][]metalog.Record{{
		&metalog.AttrRecord{Ino: metalog.RootIno, Mode: &mode, Mtime: &mtime},
		mkdir(2, 1, "dir"), mkdir(3, 2, "sub"), mkdir(4, 1, "empty"),
		mkfile(5, 3, "file", metalog.InlineChunk([]byte("abc")), metalog.InlineChunk([]byte("de"))),
		mkfile(6, 1, "b"), mkfile(7, 1, "a\xff"), mkfile(8, 1, "B"), mkfile(9, 1, "a"),
		&metalog.CreateRecord{Inode: metalog.Inode{Ino: 10, Parent: 1, Name: "link", Type: metalog.TypeSymlink, Mode: 0o777, Target: target}},
	}})))

	root := must[Entry](t)(d.Stat(ctx, metalog.RootIno))
	if root != (Entry{Ino: 1, Type: metalog.TypeDir, Mode: mode, Mtime: mtime}) {
		t.Errorf("top folder %+v", root)
	}
	file := Entry{Ino: 5, Parent: 3, Name: "file", Type: metalog.TypeFile, Mode: 0o644, Size: 5, Ver: 1}
	for how, e := range map[string]Entry{
		"stat": must[Entry](t)(d.Stat(ctx, 5)), "lookup": must[Entry](t)(d.Lookup(ctx, 3, "file")),
		"path": must[Entry](t)(d.Resolve(ctx, "/dir//sub/file")), "list": must[[]Entry](t)(d.ReadDir(ctx, 3, "", 10))[0],
	} {
		if e != file {
			t.Errorf("%s: %+v", how, e)
		}
	}
	if e := must[Entry](t)(d.Resolve(ctx, "/")); e != root {
		t.Errorf("/ is %+v", e)
	}
	if e := must[Entry](t)(d.Lookup(ctx, 1, "link")); e.Size != int64(len(target)) {
		t.Errorf("link %+v", e)
	}
	if n := must[*metalog.Inode](t)(d.Inode(ctx, 10)); n.Target != target {
		t.Errorf("link to %q", n.Target)
	}
	if n := must[*metalog.Inode](t)(d.Inode(ctx, 5)); len(n.Content.Chunks) != 2 || string(n.Content.Chunks[1].Data) != "de" {
		t.Errorf("content %+v", n.Content)
	}

	want := []string{"B", "a", "a\xff", "b", "dir", "empty", "link"}
	if got := names(must[[]Entry](t)(d.ReadDir(ctx, 1, "", 100))); !slices.Equal(got, want) {
		t.Errorf("list %q", got)
	}
	var paged []string
	for after := ""; ; {
		es := must[[]Entry](t)(d.ReadDir(ctx, 1, after, 2))
		paged = append(paged, names(es)...)
		if len(es) < 2 {
			break
		}
		after = es[1].Name
	}
	if !slices.Equal(paged, want) {
		t.Errorf("pages %q", paged)
	}
	if es := must[[]Entry](t)(d.ReadDir(ctx, 4, "", 1)); len(es) != 0 {
		t.Errorf("empty folder has %+v", es)
	}

	for what, err := range map[string][2]error{
		"stat":           {second(d.Stat(ctx, 99)), ErrNotExist},
		"inode":          {second(d.Inode(ctx, 99)), ErrNotExist},
		"lookup":         {second(d.Lookup(ctx, 1, "x")), ErrNotExist},
		"empty name":     {second(d.Lookup(ctx, 1, "")), ErrNotExist},
		"lookup in none": {second(d.Lookup(ctx, 99, "x")), ErrNotExist},
		"path":           {second(d.Resolve(ctx, "dir/x/file")), ErrNotExist},
		"path end":       {second(d.Resolve(ctx, "dir/x")), ErrNotExist},
		"through a file": {second(d.Resolve(ctx, "a/x")), ErrNotDir},
		"list":           {second(d.ReadDir(ctx, 99, "", 1)), ErrNotExist},
		"list a file":    {second(d.ReadDir(ctx, 5, "", 1)), ErrNotDir},
		"os error":       {second(d.Stat(ctx, 99)), os.ErrNotExist},
	} {
		if !errors.Is(err[0], err[1]) {
			t.Errorf("%s: %v", what, err[0])
		}
	}
	if _, err := d.ReadDir(ctx, 1, "", 0); err == nil {
		t.Error("a limit of 0 was accepted")
	}
	gone, cancel := context.WithCancel(ctx)
	cancel()
	wantErr(t, second(d.Stat(gone, 1)), context.Canceled)
	wantErr(t, d.Apply(gone, m.segment(nil)), context.Canceled)
}

func second[T any](_ T, err error) error { return err }

// TestCancelApply gives up in the middle of a transaction.
func TestCancelApply(t *testing.T) {
	d, m := newMadeDB(t, t.TempDir())
	c, cancel := context.WithCancel(ctx)
	s := m.segment([][]metalog.Record{{mkdir(2, 1, "a")}})
	err := d.update(c, func(x *tx) error {
		if err := metalog.ApplySegment(x, s); err != nil {
			return err
		}
		cancel()
		return nil
	})
	wantErr(t, err, context.Canceled)
	wantErr(t, second(d.Stat(ctx, 2)), ErrNotExist)
	check(t, d.Apply(ctx, s))
	must[Entry](t)(d.Stat(ctx, 2))
}

// TestReadersDuringApply holds a segment half applied and reads.
func TestReadersDuringApply(t *testing.T) {
	d, m := newMadeDB(t, t.TempDir())
	check(t, d.Apply(ctx, m.segment([][]metalog.Record{{mkdir(2, 1, "a"), mkdir(3, 1, "b")}})))
	s := m.segment([][]metalog.Record{{&metalog.RemoveRecord{Ino: 2}, mkdir(4, 1, "c")}})
	check(t, d.update(ctx, func(x *tx) error {
		if err := metalog.ApplySegment(x, s); err != nil {
			return err
		}
		if err := x.flush(); err != nil {
			return err
		}
		if got := names(must[[]Entry](t)(d.ReadDir(ctx, 1, "", 9))); !slices.Equal(got, []string{"a", "b"}) {
			t.Errorf("before the commit: %q", got)
		}
		if p := must[metalog.Position](t)(d.Position(ctx)); p.Seq != 1 {
			t.Errorf("position %d before the commit", p.Seq)
		}
		return nil
	}))
	// The other way round, an open view does not hold up a segment.
	check(t, d.View(ctx, func(v metalog.View) error {
		if n, err := v.ChildCount(1); n != 2 || err != nil {
			t.Errorf("%d entries, %v", n, err)
		}
		check(t, d.Apply(ctx, m.segment([][]metalog.Record{{mkdir(5, 1, "d")}})))
		if n, err := v.ChildCount(1); n != 2 || err != nil {
			t.Errorf("the view changed to %d entries, %v", n, err)
		}
		return nil
	}))
	if got := names(must[[]Entry](t)(d.ReadDir(ctx, 1, "", 9))); !slices.Equal(got, []string{"b", "c", "d"}) {
		t.Errorf("after the commit: %q", got)
	}
}

// TestWholeSegments lets readers look at files that each segment changes all at
// once, and moves between two folders.
func TestWholeSegments(t *testing.T) {
	files, segments := size(200, 60), size(40, 15)
	d, m := newMadeDB(t, t.TempDir())
	first := []metalog.Record{mkdir(2, 1, "x"), mkdir(3, 1, "y")}
	for i := range files {
		first = append(first, mkfile(uint64(10+i), 2, fmt.Sprintf("%04d", i)))
	}
	check(t, d.Apply(ctx, m.segment([][]metalog.Record{first})))

	var stop atomic.Bool
	var reads, inside atomic.Int64
	var applying atomic.Uint64
	var wg sync.WaitGroup
	for g := range 4 {
		wg.Go(func() {
			for !stop.Load() {
				if g == 0 { // several statements in one view
					check(t, d.View(ctx, func(v metalog.View) error {
						pos, err := v.Position()
						if err != nil {
							return err
						}
						a, err := v.ChildCount(2)
						if err != nil {
							return err
						}
						b, err := v.ChildCount(3)
						if err != nil {
							return err
						}
						n, err := v.Inode(uint64(10 + files - 1))
						if err != nil {
							return err
						}
						if in := []int64{b, a}[pos.Seq%2]; in != int64(files) || a+b != int64(files) || n.Mode != uint32(pos.Seq) && pos.Seq > 1 {
							t.Errorf("at segment %d: %d and %d files, mode %d", pos.Seq, a, b, n.Mode)
						}
						return nil
					}))
					continue
				}
				before := applying.Load()
				es := append(must[[]Entry](t)(d.ReadDir(ctx, 2, "", files*2)), must[[]Entry](t)(d.ReadDir(ctx, 3, "", files*2))...)
				if len(es) > 0 && before > 0 && applying.Load() == before {
					inside.Add(1)
				}
				reads.Add(1)
				modes := map[uint64]map[uint32]bool{2: {}, 3: {}}
				count := map[uint64]int{}
				for _, e := range es {
					modes[e.Parent][e.Mode] = true
					count[e.Parent]++
				}
				for dir := range modes {
					if c := count[dir]; c != 0 && c != files || len(modes[dir]) > 1 {
						t.Errorf("folder %d has %d files with modes %v", dir, c, modes[dir])
					}
				}
			}
		})
	}
	for range segments {
		mode := uint32(m.pos.Seq + 1)
		var recs []metalog.Record
		for i := range files {
			ino := uint64(10 + i)
			recs = append(recs, &metalog.AttrRecord{Ino: ino, Mode: &mode},
				&metalog.RenameRecord{Ino: ino, Parent: 3 - uint64(mode%2), Name: fmt.Sprintf("%04d", i)})
		}
		s := m.segment([][]metalog.Record{recs})
		applying.Store(uint64(mode))
		check(t, d.Apply(ctx, s))
		applying.Store(0)
	}
	stop.Store(true)
	wg.Wait()
	if inside.Load() == 0 {
		t.Error("no read finished while a segment was applied")
	}
	t.Logf("%d listings, %d of them inside one apply", reads.Load(), inside.Load())
}

// TestStableCursor lists a large folder in pages while others change it.
func TestStableCursor(t *testing.T) {
	d, m := newMadeDB(t, t.TempDir())
	const stay = 2000
	recs := []metalog.Record{mkdir(2, 1, "big")}
	for i := range stay {
		recs = append(recs, mkfile(uint64(10+i), 2, fmt.Sprintf("%05d", i)), mkfile(uint64(10_000+i), 2, fmt.Sprintf("%05d go", i)))
	}
	check(t, d.Apply(ctx, m.segment([][]metalog.Record{recs})))
	var seen []string
	for after, page := "", 0; ; page++ {
		es := must[[]Entry](t)(d.ReadDir(ctx, 2, after, 100))
		for _, e := range es {
			if e.Ino < 10_000 {
				seen = append(seen, e.Name)
			}
		}
		if len(es) < 100 {
			break
		}
		last := es[99]
		after = last.Name
		// Remove an entry, the cursor itself if it is one that may go, and add
		// some before and after the cursor.
		recs := []metalog.Record{
			mkfile(uint64(20_000+2*page), 2, fmt.Sprintf("%05d new", max(0, page*40-30))),
			mkfile(uint64(20_001+2*page), 2, fmt.Sprintf("%05d new", 5000+page)),
			&metalog.RemoveRecord{Ino: uint64(10_000 + stay - 1 - page)},
		}
		if last.Ino >= 10_000 && last.Ino < 20_000 {
			recs = append(recs, &metalog.RemoveRecord{Ino: last.Ino})
		}
		check(t, d.Apply(ctx, m.segment([][]metalog.Record{recs})))
	}
	if len(seen) != stay || !slices.IsSorted(seen) || len(slices.Compact(seen)) != stay {
		t.Errorf("%d of %d entries", len(seen), stay)
	}
}

// TestLongContent checks that only a new version rewrites a long chunk list.
func TestLongContent(t *testing.T) {
	d, m := newMadeDB(t, t.TempDir())
	p := pack.NewID()
	chunks := make([]metalog.Chunk, size(30_000, 5000))
	for i := range chunks {
		chunks[i] = metalog.PackedChunk(pack.Ref{Hash: pack.Sum(fmt.Append(nil, i)), Pack: p, Off: int64(16 + i), StoredLen: 9, Len: 9})
	}
	check(t, d.Apply(ctx, m.segment([][]metalog.Record{{
		&metalog.PackAddRecord{Pack: p, Size: 1 << 20, Kind: pack.KindData}, mkdir(2, 1, "dir"), mkfile(3, 1, "long", chunks...),
	}})))
	stored := false
	written := func(recs ...metalog.Record) int64 {
		s := m.segment([][]metalog.Record{recs})
		c := <-d.writer
		check(t, c.run("PRAGMA wal_checkpoint(TRUNCATE)"))
		if st := c.stmts[sContentPut]; st != nil {
			check(t, st.Close())
			c.stmts[sContentPut] = nil // it comes back when it is used
		}
		d.writer <- c
		check(t, d.Apply(ctx, s))
		// The size alone does not tell: SQLite leaves out pages that would get
		// the same bytes again.
		c = <-d.writer
		stored = c.stmts[sContentPut] != nil
		d.writer <- c
		return must[os.FileInfo](t)(os.Stat(d.path() + "-wal")).Size()
	}
	mode := uint32(0o600)
	if n := written(&metalog.RenameRecord{Ino: 3, Parent: 2, Name: "other"}); n > 100_000 || stored {
		t.Errorf("a rename wrote %d bytes", n)
	}
	if n := written(&metalog.AttrRecord{Ino: 3, Mode: &mode}); n > 100_000 || stored {
		t.Errorf("a new mode wrote %d bytes", n)
	}
	n := must[*metalog.Inode](t)(d.Inode(ctx, 3))
	if n.Name != "other" || n.Mode != mode || !slices.EqualFunc(n.Content.Chunks, chunks, func(a, b metalog.Chunk) bool { return a.Hash == b.Hash && a.Off == b.Off }) {
		t.Errorf("content of %s changed", n.Name)
	}
	short := metalog.NewContent(chunks[0])
	if n := written(&metalog.WriteRecord{Ino: 3, Base: 1, Ver: 2, Content: short}); n > 100_000 {
		t.Errorf("a short content wrote %d bytes", n)
	}
	if n := must[*metalog.Inode](t)(d.Inode(ctx, 3)); len(n.Content.Chunks) != 1 || n.Ver != 2 {
		t.Errorf("version %d has %d chunks", n.Ver, len(n.Content.Chunks))
	}
	written(&metalog.WriteRecord{Ino: 3, Base: 2, Ver: 3, Content: metalog.NewContent(chunks...)})
	if !stored {
		t.Error("a new long content was not stored")
	}
	written(&metalog.RemoveRecord{Ino: 3})
	check(t, d.Check(ctx)) // finds a content that was left
}

// TestNotLoaded uses the states that T6-11 will set.
func TestNotLoaded(t *testing.T) {
	d, m := newMadeDB(t, t.TempDir())
	check(t, d.Apply(ctx, m.segment([][]metalog.Record{{mkdir(2, 1, "cold"), mkdir(3, 1, "empty"), mkfile(4, 1, "f")}})))
	cold := func(state uint64) {
		sum := newSum(tagDir).num(2).num(state).num(1).of()
		raw(t, d, fmt.Sprintf(`UPDATE dirs SET state = %d, sum = %d WHERE ino = 2`, state, sum))
	}
	cold(dirUnloaded)
	dir := func(err error, want uint64) {
		t.Helper()
		var e *NotLoadedError
		if !errors.As(err, &e) || !errors.Is(err, ErrNotLoaded) || e.Dir != want {
			t.Errorf("got %v, want folder %d", err, want)
		}
	}
	dir(second(d.Lookup(ctx, 2, "x")), 2)
	dir(second(d.ReadDir(ctx, 2, "", 1)), 2)
	dir(second(d.Resolve(ctx, "cold/x")), 2)
	dir(second(d.Stat(ctx, 99)), 0) // may be in there
	check(t, d.View(ctx, func(v metalog.View) error {
		dir(second(v.ChildCount(2)), 2)
		dir(second(v.CopyOf(99, 1)), 0)
		return nil
	}))
	must[Entry](t)(d.Stat(ctx, 2))
	must[Entry](t)(d.Lookup(ctx, 1, "f"))
	wantErr(t, second(d.Lookup(ctx, 3, "x")), ErrNotExist)
	if es := must[[]Entry](t)(d.ReadDir(ctx, 3, "", 1)); len(es) != 0 {
		t.Errorf("%+v", es)
	}
	// A change in there is not applied on top of what is not known.
	before := m.pos
	s := m.segment([][]metalog.Record{{&metalog.RemoveRecord{Ino: 2}}})
	dir(d.Apply(ctx, s), 2)
	if p := must[metalog.Position](t)(d.Position(ctx)); p != before {
		t.Errorf("position %+v", p)
	}
	cold(dirLoaded)
	check(t, d.Apply(ctx, s))
	wantErr(t, second(d.Stat(ctx, 2)), ErrNotExist)
}

// TestChanged checks which folders a checkpoint would have to write.
func TestChanged(t *testing.T) {
	d, m := newMadeDB(t, t.TempDir())
	apply := func(recs ...metalog.Record) { check(t, d.Apply(ctx, m.segment([][]metalog.Record{recs}))) }
	mode := uint32(1)
	apply(mkdir(2, 1, "a"), mkdir(3, 1, "b"), mkdir(4, 1, "c"), mkfile(5, 2, "f"))
	apply(&metalog.RenameRecord{Ino: 5, Parent: 3, Name: "f"}) // changes 2 and 3
	apply(&metalog.AttrRecord{Ino: 5, Mode: &mode})            // changes 3
	apply(&metalog.RemoveRecord{Ino: 4})                       // changes 1, removes 4
	want := map[uint64][2]uint64{1: {dirLoaded, 4}, 2: {dirLoaded, 2}, 3: {dirLoaded, 3}, 4: {dirRemoved, 4}}
	check(t, d.read(ctx, func(v *view) error {
		for ino, w := range want {
			state, changed, err := v.dir(ino)
			if err != nil || state != w[0] || changed != w[1] {
				t.Errorf("folder %d: state %d, changed %d, %v; want %v", ino, state, changed, err, w)
			}
		}
		return nil
	}))
}

// TestClose closes while others read and write.
func TestClose(t *testing.T) {
	d, m := newMadeDB(t, t.TempDir())
	var wg sync.WaitGroup
	for range 4 {
		wg.Go(func() {
			for {
				if _, err := d.Stat(ctx, 1); errors.Is(err, ErrClosed) {
					return
				} else if err != nil {
					t.Error(err)
				}
			}
		})
	}
	wg.Go(func() {
		for {
			if err := d.Apply(ctx, m.segment(nil)); errors.Is(err, ErrClosed) {
				return
			} else if err != nil {
				t.Error(err)
			}
		}
	})
	time.Sleep(20 * time.Millisecond)
	check(t, d.Close())
	wg.Wait()
}
