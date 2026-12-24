package metalog

import (
	"fmt"
	"maps"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/tejaswankalluri/open-spacefs/internal/pack"
)

// tree lists a state as "path" or "path=content" lines. Today's date is
// replaced by DATE.
func tree(st *MemState) []string {
	var out []string
	var walk func(dir uint64, prefix string)
	walk = func(dir uint64, prefix string) {
		for k, ino := range st.l.names {
			if k.parent != dir {
				continue
			}
			n := st.l.inodes[ino]
			p := prefix + k.name
			switch n.Type {
			case TypeDir:
				out = append(out, p+"/")
				walk(ino, p+"/")
			case TypeSymlink:
				out = append(out, p+"->"+n.Target)
			default:
				out = append(out, p+"="+text(n))
			}
		}
	}
	walk(RootIno, "")
	for i := range out {
		for d := range 2 { // the date may change during the test
			out[i] = strings.ReplaceAll(out[i], time.Now().UTC().AddDate(0, 0, -d).Format(time.DateOnly), "DATE")
		}
	}
	slices.Sort(out)
	return out
}

func wantTree(t *testing.T, st *MemState, want ...string) {
	t.Helper()
	slices.Sort(want)
	if got := tree(st); !slices.Equal(got, want) {
		t.Fatalf("tree is\n  %s\nwant\n  %s", strings.Join(got, "\n  "), strings.Join(want, "\n  "))
	}
}

// TestConflictPairs is the conflict table of the package doc: both machines
// start from the same state, A commits first, then B, who has not seen it.
func TestConflictPairs(t *testing.T) {
	type world struct{ f, g, d, e, sub *Inode }
	const c = " (conflict B DATE)"
	rm := func(n *Inode) Op { return &Remove{Ino: n.Ino, Seen: n.Ver} }
	mv := func(n *Inode, dir uint64, name string) *Rename {
		return &Rename{Ino: n.Ino, Seen: n.Ver, Parent: dir, Name: name, ParentName: "dir"}
	}
	over := func(n *Inode, old *Inode) *Rename {
		r := mv(n, old.Parent, old.Name)
		r.Replace, r.ReplaceSeen = old.Ino, old.Ver
		return r
	}
	one := func(op func(w world) Op) func(world) []Op { return func(w world) []Op { return []Op{op(w)} } }
	// The world: files f and g, directory d, directory e with directory sub.
	for _, tc := range []struct {
		name string
		a, b func(w world) []Op
		err  error // of B
		want string
	}{
		{"edit, edit",
			one(func(w world) Op { return edit(w.f, "A") }), one(func(w world) Op { return edit(w.f, "B") }),
			nil, "f=A|f" + c + "=B|g=g|d/|e/|e/sub/"},
		{"edit, chained edits",
			one(func(w world) Op { return edit(w.f, "A") }),
			func(w world) []Op {
				e1 := edit(w.f, "B1")
				e2 := edit(w.f, "B2")
				e2.Base = e1.Ver
				e3 := edit(w.f, "B3")
				e3.Base = e2.Ver
				return []Op{e1, e2, e3}
			},
			nil, "f=A|f" + c + "=B3|g=g|d/|e/|e/sub/"},
		{"edit, delete",
			one(func(w world) Op { return edit(w.f, "A") }), one(func(w world) Op { return rm(w.f) }),
			ErrChanged, "f=A|g=g|d/|e/|e/sub/"},
		{"delete, edit",
			one(func(w world) Op { return rm(w.f) }), one(func(w world) Op { return edit(w.f, "B") }),
			nil, "f=B|g=g|d/|e/|e/sub/"},
		{"delete and create, edit",
			func(w world) []Op { return []Op{rm(w.f), newFile(RootIno, "f", "A")} }, one(func(w world) Op { return edit(w.f, "B") }),
			nil, "f=A|f" + c + "=B|g=g|d/|e/|e/sub/"},
		{"delete, delete",
			one(func(w world) Op { return rm(w.f) }), one(func(w world) Op { return rm(w.f) }),
			nil, "g=g|d/|e/|e/sub/"},
		{"edit, rename",
			one(func(w world) Op { return edit(w.f, "A") }), one(func(w world) Op { return mv(w.f, w.d.Ino, "x") }),
			nil, "d/x=A|g=g|d/|e/|e/sub/"},
		{"rename, edit",
			one(func(w world) Op { return mv(w.f, w.d.Ino, "x") }), one(func(w world) Op { return edit(w.f, "B") }),
			nil, "d/x=B|g=g|d/|e/|e/sub/"},
		{"delete, rename",
			one(func(w world) Op { return rm(w.f) }), one(func(w world) Op { return mv(w.f, w.d.Ino, "x") }),
			ErrNotFound, "g=g|d/|e/|e/sub/"},
		{"rename, delete",
			one(func(w world) Op { return mv(w.f, w.d.Ino, "x") }), one(func(w world) Op { return rm(w.f) }),
			nil, "g=g|d/|e/|e/sub/"},
		{"rename, rename of one file",
			one(func(w world) Op { return mv(w.f, w.d.Ino, "x") }), one(func(w world) Op { return mv(w.f, w.e.Ino, "y") }),
			nil, "e/y=f|g=g|d/|e/|e/sub/"},
		{"rename, rename to one name",
			one(func(w world) Op { return mv(w.f, w.d.Ino, "x") }), one(func(w world) Op { return mv(w.g, w.d.Ino, "x") }),
			nil, "d/x=f|d/x" + c + "=g|d/|e/|e/sub/"},
		{"edit, replace by rename",
			one(func(w world) Op { return edit(w.f, "A") }), one(func(w world) Op { return over(w.g, w.f) }),
			nil, "f=A|f" + c + "=g|d/|e/|e/sub/"},
		{"replace by rename, edit",
			one(func(w world) Op { return over(w.g, w.f) }), one(func(w world) Op { return edit(w.f, "B") }),
			nil, "f=g|f" + c + "=B|d/|e/|e/sub/"},
		{"replace, replace of one file",
			func(w world) []Op {
				n := newFile(RootIno, "tmpA", "A")
				return []Op{n, over(&n.Inode, w.f)}
			},
			func(w world) []Op {
				n := newFile(RootIno, "tmpB", "B")
				return []Op{n, over(&n.Inode, w.f)}
			},
			nil, "f=A|f" + c + "=B|g=g|d/|e/|e/sub/"},
		{"edit, edit then replace",
			one(func(w world) Op { return edit(w.f, "A") }),
			func(w world) []Op {
				e := edit(w.f, "B1")
				seen := *w.f
				seen.Ver = e.Ver
				n := newFile(RootIno, "tmp", "B2")
				return []Op{e, n, over(&n.Inode, &seen)}
			},
			nil, "f=A|f" + c + "=B2|g=g|d/|e/|e/sub/"},
		{"create, create",
			one(func(w world) Op { return newFile(w.d.Ino, "n", "A") }), one(func(w world) Op { return newFile(w.d.Ino, "n", "B") }),
			nil, "d/n=A|d/n" + c + "=B|f=f|g=g|d/|e/|e/sub/"},
		{"mkdir, mkdir, each with a file",
			func(w world) []Op {
				d := newDir(RootIno, "n")
				return []Op{d, newFile(d.Inode.Ino, "a", "A")}
			},
			func(w world) []Op {
				d := newDir(RootIno, "n")
				return []Op{d, newFile(d.Inode.Ino, "b", "B")}
			},
			nil, "n/|n/a=A|n/b=B|f=f|g=g|d/|e/|e/sub/"},
		{"create, mkdir with a file",
			one(func(w world) Op { return newFile(RootIno, "n", "A") }),
			func(w world) []Op {
				d := newDir(RootIno, "n")
				return []Op{d, newFile(d.Inode.Ino, "b", "B")}
			},
			nil, "n=A|n" + c + "/|n" + c + "/b=B|f=f|g=g|d/|e/|e/sub/"},
		{"create, symlink",
			one(func(w world) Op { return newFile(RootIno, "n", "A") }),
			one(func(w world) Op {
				return &Create{Inode: Inode{Ino: NewIno(), Parent: RootIno, Name: "n", Type: TypeSymlink, Target: "t"}}
			}),
			nil, "n=A|n" + c + "->t|f=f|g=g|d/|e/|e/sub/"},
		{"create inside, rmdir",
			one(func(w world) Op { return newFile(w.d.Ino, "n", "A") }), one(func(w world) Op { return rm(w.d) }),
			ErrNotEmpty, "d/n=A|f=f|g=g|d/|e/|e/sub/"},
		{"rmdir, creates inside",
			one(func(w world) Op { return rm(w.d) }),
			func(w world) []Op {
				in := newDir(w.d.Ino, "in")
				return []Op{newFile(w.d.Ino, "n", "B"), in, newFile(in.Inode.Ino, "m", "B")}
			},
			nil, "parent" + c + "/|parent" + c + "/n=B|parent" + c + "/in/|parent" + c + "/in/m=B|f=f|g=g|e/|e/sub/"},
		{"rmdir, create inside and take it back",
			one(func(w world) Op { return rm(w.d) }),
			func(w world) []Op {
				n := newFile(w.d.Ino, "n", "B")
				return []Op{n, rm(&n.Inode), rm(w.d)}
			},
			nil, "f=f|g=g|e/|e/sub/"},
		{"rmdir, rename into it",
			one(func(w world) Op { return rm(w.d) }), one(func(w world) Op { return mv(w.f, w.d.Ino, "x") }),
			nil, "dir" + c + "/|dir" + c + "/x=f|g=g|e/|e/sub/"},
		{"rmdir, rmdir",
			one(func(w world) Op { return rm(w.d) }), one(func(w world) Op { return rm(w.d) }),
			nil, "f=f|g=g|e/|e/sub/"},
		{"directory renames that would make a cycle",
			one(func(w world) Op { return mv(w.d, w.sub.Ino, "d") }), one(func(w world) Op { return mv(w.e, w.d.Ino, "e") }),
			ErrCycle, "f=f|g=g|e/|e/sub/|e/sub/d/"},
		{"directory rename, create inside",
			one(func(w world) Op { return mv(w.d, w.e.Ino, "x") }), one(func(w world) Op { return newFile(w.d.Ino, "n", "B") }),
			nil, "e/x/n=B|f=f|g=g|e/|e/sub/|e/x/"},
		{"create inside, replace directory",
			one(func(w world) Op { return newFile(w.d.Ino, "n", "A") }), one(func(w world) Op { return over(w.e, w.d) }),
			nil, "d/n=A|d/|d" + c + "/|d" + c + "/sub/|f=f|g=g"},
		{"nothing, replace directory",
			func(world) []Op { return nil }, one(func(w world) Op { return over(w.e, w.d) }),
			nil, "d/|d/sub/|f=f|g=g"},
		{"attributes, edit",
			one(func(w world) Op { return &SetAttr{Ino: w.f.Ino, Mode: ptr(uint32(0o600))} }), one(func(w world) Op { return edit(w.f, "B") }),
			nil, "f=B|g=g|d/|e/|e/sub/"},
		{"delete, attributes",
			one(func(w world) Op { return rm(w.f) }), one(func(w world) Op { return &SetAttr{Ino: w.f.Ino, Seen: w.f.Ver, Mtime: ptr(int64(5))} }),
			ErrNotFound, "g=g|d/|e/|e/sub/"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			b := newSpace(t)
			A, B := newMachine(t, b, "A"), newMachine(t, b, "B")
			f, g, d, e := newFile(RootIno, "f", "f"), newFile(RootIno, "g", "g"), newDir(RootIno, "d"), newDir(RootIno, "e")
			sub := newDir(e.Inode.Ino, "sub")
			A.do(f, g, d, e, sub)
			B.sync()
			w := world{&f.Inode, &g.Inode, &d.Inode, &e.Inode, &sub.Inode}
			A.do(tc.a(w)...)
			_, err := B.try(tc.b(w)...)
			if tc.err == nil {
				check(t, err)
			} else {
				wantErr(t, err, tc.err)
			}
			wantTree(t, B.st, strings.Split(tc.want, "|")...)
			A.sync()
			if A.st.Digest() != B.st.Digest() {
				t.Fatal("the machines disagree")
			}
			if replay(t, b).Digest() != A.st.Digest() {
				t.Fatal("a replay of the log disagrees")
			}
		})
	}
}

// TestDivertedEditsAcrossTransactions: once an edit went to a conflict copy,
// everything the writer had queued on top of it follows, in later segments too.
func TestDivertedEditsAcrossTransactions(t *testing.T) {
	b := newSpace(t)
	A, B := newMachine(t, b, "A"), newMachine(t, b, "B")
	f := newFile(RootIno, "f", "0")
	A.do(f)
	B.sync()
	A.do(edit(&f.Inode, "A"))
	seen := f.Inode
	for i := range 3 {
		w := edit(&seen, fmt.Sprint("B", i))
		if r := B.do(w); !r.Effects[0].Diverted || r.Effects[0].Ino == f.Inode.Ino {
			t.Fatalf("edit %d: %+v", i, r)
		}
		seen.Ver = w.Ver
	}
	wantTree(t, B.st, "f=A", "f (conflict B DATE)=B2")
	B.do(&Rename{Ino: seen.Ino, Seen: seen.Ver, Parent: RootIno, Name: "mine"})
	wantTree(t, B.st, "f=A", "mine=B2")
	B.do(&Remove{Ino: seen.Ino, Seen: seen.Ver})
	wantTree(t, B.st, "f=A")
	// Having seen A's version, B can change the real file.
	B.do(edit(B.inode(f.Inode.Ino), "both"))
	wantTree(t, B.st, "f=both")
}

func TestConflictNames(t *testing.T) {
	b := newSpace(t)
	m := newMachine(t, b, "bad/host\x00")
	name := strings.Repeat("ü", 127) // 254 bytes
	for range 104 {
		m.do(newFile(RootIno, name, "x"))
	}
	names := map[string]bool{}
	for k := range m.st.l.names {
		names[k.name] = true
		if len(k.name) > MaxName || strings.ContainsRune(k.name, '�') || strings.ContainsAny(k.name, "/\x00") {
			t.Errorf("bad name %q", k.name)
		}
	}
	if len(names) != 104 {
		t.Fatalf("%d names", len(names))
	}
}

func TestPackRules(t *testing.T) {
	b := newSpace(t)
	m := newMachine(t, b, "A")
	p1, p2, unknown, meta := pack.NewID(), pack.NewID(), pack.NewID(), pack.NewID()
	add := func(id pack.ID, k pack.Kind) Op { return &AddPack{Pack: id, Size: 1000, Kind: k} }
	packed := func(name string, ref pack.Ref) *Create {
		f := newFile(RootIno, name, "")
		f.Inode.Content = NewContent(PackedChunk(ref))
		return f
	}
	m.do(add(p1, pack.KindData), packed("a", testRef(p1, "one", 10)), add(p2, pack.KindData), add(meta, pack.KindMeta))
	reject := func(want error, ops ...Op) {
		t.Helper()
		before := m.pos()
		_, err := m.try(ops...)
		wantErr(t, err, want)
		if m.pos() != before {
			t.Fatal("a refused transaction wrote a segment")
		}
	}
	reject(ErrPackExists, add(p1, pack.KindData))
	reject(ErrPackNotLive, packed("b", testRef(unknown, "one", 10)))
	reject(ErrPackNotLive, packed("b", testRef(meta, "one", 10)))
	reject(ErrPackState, &SetPackState{p1, PackDeleted})
	reject(ErrPackState, &RemapChunk{p1, testRef(p2, "one", 10)}) // p1 is not retiring

	paged := newFile(RootIno, "paged", "")
	paged.Inode.Content = NewPagedContent([]Chunk{PackedChunk(testRef(p1, "one", 10))}, []pack.Ref{testRef(meta, "page", 10)})
	m.do(paged)

	m.do(&SetPackState{p1, PackRetiring})
	reject(ErrPackNotLive, packed("b", testRef(p1, "one", 10)))
	paged2 := *paged
	paged2.Inode.Ino, paged2.Inode.Name = NewIno(), "paged2"
	reject(ErrPackNotLive, &paged2)
	reject(ErrPackState, &RemapChunk{p1, testRef(unknown, "one", 10)})
	m.do(&RemapChunk{p1, testRef(p2, "one", 10)})

	// Content that still names the old place is moved on commit.
	late := packed("b", testRef(p1, "one", 10))
	m.do(late)
	if got := m.inode(late.Inode.Ino).Content.Chunks[0].Pack; got != p2 {
		t.Fatalf("the new file uses pack %s", got)
	}
	reject(ErrPackNotLive, packed("c", testRef(p1, "two", 10)))
	m.do(&SetPackState{p1, PackDeleted})
	reject(ErrPackState, &SetPackState{p1, PackRetiring})
	check(t, m.st.View(t.Context(), func(v View) error {
		ref, err := ResolveRef(v, testRef(p1, "one", 10))
		if ref != testRef(p2, "one", 10) {
			t.Errorf("old ref resolves to %+v", ref)
		}
		return err
	}))

	// How GC deletes a pack that was uploaded but never logged: it condemns the
	// pack in the log first. A sleeper that wakes up with it is then refused.
	m.do(add(unknown, pack.KindData), &SetPackState{unknown, PackRetiring}, &SetPackState{unknown, PackDeleted})
	reject(ErrPackExists, add(unknown, pack.KindData), packed("d", testRef(unknown, "one", 10)))
	if replay(t, b).Digest() != m.st.Digest() {
		t.Fatal("replay differs")
	}
}

// TestAliasCycle: no writer makes one, but a damaged or hostile log might.
func TestAliasCycle(t *testing.T) {
	l := &layer{}
	check(t, InitState(l, NewID()))
	_ = l.PutAlias(5, 6)
	_ = l.PutAlias(6, 5)
	_, err := newResolver("h", time.Now(), l).run([]Op{newFile(5, "x", "")})
	wantErr(t, err, ErrDiverged)
}

func TestRejects(t *testing.T) {
	b := newSpace(t)
	m := newMachine(t, b, "A")
	f, d := newFile(RootIno, "f", "x"), newDir(RootIno, "d")
	m.do(f, d)
	again := newFile(RootIno, "h", "x")
	again.Inode.Ino = f.Inode.Ino
	big := newFile(RootIno, "big", "")
	for range MaxInlineBytes/MaxInlineChunk + 1 {
		big.Inode.Content.Chunks = append(big.Inode.Content.Chunks, InlineChunk(make([]byte, MaxInlineChunk)))
		big.Inode.Content.Size += MaxInlineChunk
	}
	for name, tc := range map[string]struct {
		op   Op
		want error
	}{
		"nil":            {nil, ErrInvalid},
		"inode twice":    {again, ErrInodeExists},
		"in a file":      {newFile(f.Inode.Ino, "x", ""), ErrNotDir},
		"bad name":       {newFile(RootIno, "a/b", ""), ErrInvalid},
		"too large":      {big, ErrTooLarge},
		"write to dir":   {&Write{Ino: d.Inode.Ino, Base: 1, Ver: 2, Parent: 1, Name: "d"}, ErrInvalid},
		"remove top":     {&Remove{Ino: RootIno}, ErrInvalid},
		"into itself":    {&Rename{Ino: d.Inode.Ino, Parent: d.Inode.Ino, Name: "x"}, ErrCycle},
		"unknown inode":  {&Rename{Ino: 77, Parent: RootIno, Name: "x"}, ErrNotFound},
		"wrong size":     {&Create{Inode: Inode{Ino: 9, Parent: 1, Name: "s", Type: TypeFile, Ver: 1, Content: Content{Size: 4}}}, ErrInvalid},
		"no attributes":  {&SetAttr{Ino: f.Inode.Ino}, ErrInvalid},
		"content on dir": {&Create{Inode: Inode{Ino: 9, Parent: 1, Name: "s", Type: TypeDir, Ver: 1}}, ErrInvalid},
	} {
		// The good operation before the bad one must go with it.
		_, err := m.try(newFile(RootIno, "good", ""), tc.op)
		wantErr(t, err, tc.want)
		var r *RejectError
		if e, ok := err.(*RejectError); ok {
			r = e
		}
		if r == nil || r.Op != 1 && tc.want != ErrTooLarge {
			t.Errorf("%s: %v", name, err)
		}
	}
	wantTree(t, m.st, "d/", "f=x")
	if len(slices.Collect(maps.Keys(m.st.l.inodes))) != 3 {
		t.Error("stray inodes")
	}
}
