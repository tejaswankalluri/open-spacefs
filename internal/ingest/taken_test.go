package ingest

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"math/rand/v2"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/tejaswankalluri/open-spacefs/internal/metalog"
)

// takenCase makes something new, whose number is taken before it lands, and changes it.
type takenCase struct {
	typ metalog.FileType
	// do changes x, which has just been made.
	do func(t *testing.T, m *machine)
	// inner is a path in x. It is its number that is taken then, not that of x.
	inner string
}

func takenCases() map[string]takenCase {
	const dir, file, link = metalog.TypeDir, metalog.TypeFile, metalog.TypeSymlink
	x := func(m *machine) uint64 { return m.lookup(root, "x").Ino }
	mode := func(t *testing.T, m *machine) {
		mode := uint32(0o700)
		check(t, m.in.SetAttr(bg, x(m), &mode, nil))
	}
	chain := func(t *testing.T, m *machine) {
		d := x(m)
		for i := range 10 {
			d = m.mkdir(d, fmt.Sprint("d", i))
			m.save(d, "f", []byte(fmt.Sprint("text ", i)))
		}
	}
	return map[string]takenCase{
		"new file in it":      {typ: dir, do: func(t *testing.T, m *machine) { m.save(x(m), "a", []byte("mine")) }},
		"new long file in it": {typ: dir, do: func(t *testing.T, m *machine) { m.save(x(m), "b", noise(1, 1<<20)) }},
		"editor in it": {typ: dir, do: func(t *testing.T, m *machine) {
			m.save(x(m), "tmp", []byte("mine"))
			check(t, m.in.Rename(bg, x(m), "tmp", x(m), "a"))
		}},
		"new folder in it":      {typ: dir, do: func(t *testing.T, m *machine) { m.save(m.mkdir(x(m), "d"), "a", []byte("mine")) }},
		"same folder in it":     {typ: dir, do: func(t *testing.T, m *machine) { m.save(m.mkdir(x(m), "same"), "a", []byte("mine")) }},
		"many folders":          {typ: dir, do: chain},
		"many folders, inner 0": {typ: dir, do: chain, inner: "d0"},
		"many folders, inner 5": {typ: dir, do: chain, inner: "d0/d1/d2/d3/d4/d5"},
		"file moved into it":    {typ: dir, do: func(t *testing.T, m *machine) { check(t, m.in.Rename(bg, root, "old", x(m), "a")) }},
		"folder moved into it":  {typ: dir, do: func(t *testing.T, m *machine) { check(t, m.in.Rename(bg, root, "old dir", x(m), "same")) }},
		"folder renamed":        {typ: dir, do: func(t *testing.T, m *machine) { check(t, m.in.Rename(bg, root, "x", root, "y")) }},
		"folder renamed, moved, used": {typ: dir, do: func(t *testing.T, m *machine) {
			d := x(m)
			check(t, m.in.Rename(bg, root, "x", m.lookup(root, "old dir").Ino, "y"))
			m.save(d, "a", []byte("mine"))
		}},
		"folder replaces another": {typ: dir, do: func(t *testing.T, m *machine) { check(t, m.in.Rename(bg, root, "x", root, "empty")) }},
		"folder is replaced":      {typ: dir, do: func(t *testing.T, m *machine) { check(t, m.in.Rename(bg, root, "old dir", root, "x")) }},
		"folder mode":             {typ: dir, do: mode},
		"folder removed":          {typ: dir, do: func(t *testing.T, m *machine) { check(t, m.in.Remove(bg, root, "x", true)) }},
		"folder made again": {typ: dir, do: func(t *testing.T, m *machine) {
			check(t, m.in.Remove(bg, root, "x", true))
			m.save(m.mkdir(root, "x"), "a", []byte("mine"))
		}},
		"content": {typ: file, do: func(t *testing.T, m *machine) {
			f := m.open(root, "x")
			m.write(f, 0, []byte("mine"))
			check(t, f.Close())
		}},
		"long content": {typ: file, do: func(t *testing.T, m *machine) {
			f := m.open(root, "x")
			m.write(f, 0, noise(2, 1<<20))
			check(t, f.Close())
		}},
		"file mode": {typ: file, do: mode},
		"all of a file": {typ: file, do: func(t *testing.T, m *machine) {
			f := m.open(root, "x")
			m.write(f, 0, noise(2, 200<<10))
			check(t, f.Close())
			mode(t, m)
			check(t, m.in.Rename(bg, root, "x", root, "old"))
		}},
		"file renamed":          {typ: file, do: func(t *testing.T, m *machine) { check(t, m.in.Rename(bg, root, "x", root, "y")) }},
		"file replaces another": {typ: file, do: func(t *testing.T, m *machine) { check(t, m.in.Rename(bg, root, "x", root, "old")) }},
		"file is replaced":      {typ: file, do: func(t *testing.T, m *machine) { check(t, m.in.Rename(bg, root, "old", root, "x")) }},
		"file removed":          {typ: file, do: func(t *testing.T, m *machine) { check(t, m.in.Remove(bg, root, "x", false)) }},
		"link renamed":          {typ: link, do: func(t *testing.T, m *machine) { check(t, m.in.Rename(bg, root, "x", root, "y")) }},
		"link is replaced":      {typ: link, do: func(t *testing.T, m *machine) { check(t, m.in.Rename(bg, root, "old", root, "x")) }},
		"link removed":          {typ: link, do: func(t *testing.T, m *machine) { check(t, m.in.Remove(bg, root, "x", false)) }},
	}
}

// TestTaken: the number of something new is taken, by a copy of the write log say. The
// user has already used what they made. All of that must follow it, and nothing may
// happen to what has the number: no file in it, no other name, mode or content.
func TestTaken(t *testing.T) {
	for name, c := range takenCases() {
		for _, theirs := range []metalog.FileType{metalog.TypeDir, metalog.TypeFile, metalog.TypeSymlink} {
			for _, when := range []string{"together", "on its way", "after a restart"} {
				t.Run(fmt.Sprintf("%s, type %d, %s", name, theirs, when), func(t *testing.T) {
					bubble(t, func(c *Config) { c.InlineBytes = 1000 }, func(t *testing.T, b *netStore, m *machine) { testTaken(t, b, m, c, theirs, when) })
				})
			}
		}
	}
}

func testTaken(t *testing.T, b *netStore, m *machine, c takenCase, theirs metalog.FileType, when string) {
	o := newOther(t, b)
	defer o.log.Close(bg)
	b.latency = 50 * time.Millisecond
	prepare := func(m *machine) {
		m.save(root, "old", []byte("old"))
		m.save(m.mkdir(root, "old dir"), "a", []byte("in old dir"))
		m.mkdir(root, "empty")
		m.flush()
	}
	create := func(m *machine) {
		var err error
		switch c.typ {
		case metalog.TypeDir:
			m.mkdir(root, "x")
		case metalog.TypeFile:
			m.save(root, "x", nil)
		default:
			_, err = m.in.Symlink(bg, root, "x", "target", 1)
		}
		check(t, err)
	}
	prepare(m)
	var want tree
	take := func() {
		ino := m.lookup(root, "x").Ino
		for name := range strings.SplitSeq(c.inner, "/") {
			if name != "" {
				ino = m.lookup(ino, name).Ino
			}
		}
		n := metalog.Inode{Ino: ino, Parent: root, Name: "theirs", Type: theirs, Mode: 0o755}
		switch theirs {
		case metalog.TypeFile:
			n.Ver, n.Content = metalog.NewVersion(), metalog.NewContent(metalog.InlineChunk([]byte("theirs")))
		case metalog.TypeSymlink:
			n.Target = "theirs"
		}
		o.do(&metalog.Create{Inode: n})
		if theirs == metalog.TypeDir {
			same := metalog.NewIno()
			o.do(&metalog.Create{Inode: metalog.Inode{Ino: same, Parent: ino, Name: "same", Type: metalog.TypeDir, Mode: 0o755}})
			o.do(&metalog.Create{Inode: metalog.Inode{Ino: metalog.NewIno(), Parent: ino, Name: "a", Type: metalog.TypeFile, Mode: 0o600, Ver: 7}})
		}
		want = logTree(t, b)
	}

	b.down.Store(true)
	taken := false
	var ready, done atomic.Bool
	if when == "on its way" && c.inner == "" {
		m.onSubmit = func(*metalog.Request) {
			if ready.Load() && !taken {
				taken = true
				take()
				c.do(t, m)
				done.Store(true)
			}
		}
		create(m)
		ready.Store(true)
		b.down.Store(false)
	} else {
		create(m)
		if c.inner != "" {
			c.do(t, m)
			b.down.Store(false)
			take()
		} else {
			b.down.Store(false)
			take()
			c.do(t, m)
		}
		done.Store(true)
		if when == "after a restart" {
			m.crash()
			m.forgetIntents()
			check(t, m.start(&gate{}))
		}
	}
	for !done.Load() {
		time.Sleep(time.Millisecond)
	}
	m.flush()
	check(t, m.log.CatchUp(bg))
	mine := m.seen()
	all := logTree(t, b)
	if s := diff(mine, all); s != "" {
		t.Errorf("the user sees something else: %s", s)
	}
	for name, is := range want {
		if name == "theirs" || strings.HasPrefix(name, "theirs/") {
			if all[name] != is {
				t.Errorf("their %q was %q, is %q", name, is, all[name])
			}
			delete(all, name)
		}
	}
	for name := range all {
		if strings.HasPrefix(name, "theirs") || strings.Contains(name, "conflict") {
			t.Errorf("there is %q", name)
		}
	}
	// The same without anybody else.
	b2 := newStore(t)
	alone := newMachine(t, b2, nil)
	defer func() { alone.stop() }()
	prepare(alone)
	create(alone)
	c.do(t, alone)
	alone.flush()
	if s := diff(all, logTree(t, b2)); s != "" {
		t.Errorf("not as without the other one: %s", s)
	}
	for _, e := range m.takeEvents() {
		if e.Kind != Conflict || e.Op != "create" || e.Ino == e.NewIno {
			t.Errorf("%+v", e)
		}
	}
}

// TestTheirsIsHidden: the State has something of somebody else under the number of
// something new from here. Until the caller hears of another number, theirs must not
// lead to ours.
func TestTheirsIsHidden(t *testing.T) {
	for _, typ := range []metalog.FileType{metalog.TypeFile, metalog.TypeDir} {
		t.Run(fmt.Sprint("type ", typ), func(t *testing.T) {
			bubble(t, func(c *Config) { c.MaxAge = time.Hour }, func(t *testing.T, b *netStore, m *machine) {
				o := newOther(t, b)
				defer o.log.Close(bg)
				n := metalog.Inode{Parent: root, Name: "theirs", Type: typ, Mode: 0o755}
				var f *File
				if typ == metalog.TypeFile {
					f = m.create(root, "x") // is not sent while it is open
					n.Ino, n.Ver, n.Content = f.Ino(), 7, metalog.NewContent(metalog.InlineChunk([]byte("theirs")))
				} else {
					b.down.Store(true)
					n.Ino = m.mkdir(root, "x")
				}
				o.do(&metalog.Create{Inode: n})
				inside := metalog.Inode{Ino: metalog.NewIno(), Parent: n.Ino, Name: "a", Type: metalog.TypeDir, Mode: 0o755}
				if typ == metalog.TypeDir {
					o.do(&metalog.Create{Inode: inside})
					b.down.Store(false)
					b.latency = time.Second
				}
				check(t, m.log.CatchUp(bg))
				hidden, shown := 0, 0
				look := func() {
					t.Helper()
					check(t, m.call(func(ctx context.Context) error {
						s, err := m.in.Lookup(ctx, root, "theirs")
						if errors.Is(err, ErrNotExist) {
							hidden++
							x, err := m.in.Lookup(ctx, root, "x")
							if err != nil {
								return err
							}
							if s, err := m.in.Lookup(ctx, x.Ino, "a"); typ == metalog.TypeDir && !errors.Is(err, ErrNotExist) && !errors.Is(err, ErrNumbers) {
								t.Errorf("our new folder has their %+v, %v", s, err)
							}
							if !x.New {
								t.Errorf("%+v", x)
							}
							return nil
						} else if err != nil {
							return err
						}
						shown++
						if s, err = m.in.Stat(ctx, s.Ino); err != nil {
							return err
						}
						if s.Name != "theirs" || s.New {
							t.Errorf("theirs leads to %+v", s)
						}
						return nil
					}))
				}
				look()
				if hidden != 1 {
					t.Error("their entry is shown")
				}
				if f != nil {
					m.write(f, 0, []byte("ours"))
					check(t, f.Close())
				}
				m.mem.noDone.Store(true) // so that it takes a while until the caller is told
				for i := range 100 {
					if i == 50 {
						m.mem.noDone.Store(false)
					}
					time.Sleep(100 * time.Millisecond)
					look()
				}
				m.flush()
				look()
				if hidden < 40 || shown < 10 {
					t.Errorf("hidden %d times, shown %d times", hidden, shown)
				}
				all := logTree(t, b)
				if all["x"] == "" || all["theirs"] == "" || all["x"] == all["theirs"] && typ == metalog.TypeFile {
					t.Errorf("%v", all)
				}
			})
		})
	}
}

// TestCircle: if changes ever wait for each other, somebody has to hear of it.
func TestCircle(t *testing.T) {
	old := afterStep
	defer func() { afterStep = old }()
	bubble(t, func(c *Config) { c.MaxAge = time.Hour }, func(t *testing.T, b *netStore, m *machine) {
		b.down.Store(true)
		m.mkdir(root, "a")
		m.mkdir(root, "b")
		afterStep = nil // it would panic
		m.running.Store(false)
		m.in.mu.Lock()
		x, y := m.in.steps[0], m.in.steps[1]
		x.need(y)
		y.need(x)
		m.in.mu.Unlock()
		b.down.Store(false)
		time.Sleep(time.Minute)
		if st := m.in.Stats(); !errors.Is(st.LastErr, errCircle) || st.Pending != 2 {
			t.Errorf("%+v", st)
		}
		m.crash()
		check(t, m.start(&gate{}))
		m.flush()
		if st := m.in.Stats(); st.LastErr != nil {
			t.Error(st.LastErr)
		}
	})
}

// TestReplacedNumberTaken: an editor saves twice before anything is uploaded, so the
// second new file replaces the first one, and the number of that one is taken by a file
// with the same bytes and the same name in another folder. A rename does not wait for the
// creation of what it replaces, see makers. Theirs must stay: it has another version.
//
// Our first save then gets the name, and the newest one a conflict name, with an event.
// That is how it is today, not how it should be: T6-D31.
func TestReplacedNumberTaken(t *testing.T) {
	for _, place := range []string{"elsewhere", "same place"} {
		t.Run(place, func(t *testing.T) {
			bubble(t, nil, func(t *testing.T, b *netStore, m *machine) {
				o := newOther(t, b)
				defer o.log.Close(bg)
				b.latency = 50 * time.Millisecond
				m.save(root, "doc", []byte("v0"))
				dir := m.mkdir(root, "dir")
				m.flush()
				b.down.Store(true)
				first := m.save(root, "tmp", []byte("v1"))
				check(t, m.in.Rename(bg, root, "tmp", root, "doc"))
				m.save(root, "tmp", []byte("v2"))
				check(t, m.in.Rename(bg, root, "tmp", root, "doc"))
				n := metalog.Inode{Ino: first, Parent: dir, Name: "doc", Type: metalog.TypeFile, Mode: 0o644, Ver: metalog.NewVersion(), Content: metalog.NewContent(metalog.InlineChunk([]byte("v1")))}
				if place == "same place" { // theirs has replaced the old one under that name
					n.Parent = root
					o.do(&metalog.Remove{Ino: o.at("doc").Ino, Seen: o.at("doc").Ver})
				}
				o.do(&metalog.Create{Inode: n})
				b.down.Store(false)
				m.flush()
				check(t, o.log.CatchUp(bg))
				check(t, o.st.View(bg, func(v metalog.View) error {
					i, err := v.Inode(first)
					if i == nil || i.Ver != n.Ver || i.Parent != n.Parent || i.Name != n.Name {
						t.Errorf("theirs was %+v, is %+v", n, i)
					}
					return err
				}))
				if s := diff(m.seen(), logTree(t, b)); s != "" {
					t.Error(s)
				}
				have := contents(t, b)
				for _, s := range []string{"v1", "v2"} {
					if !slices.Contains(have, s) {
						t.Errorf("%q is lost: %q", s, have)
					}
				}
				all, newest := logTree(t, b), describe(metalog.TypeFile, 0o644, []byte("v2"), "")
				for name, is := range all {
					if is == newest != (name == "doc (conflict me 2000-01-01)") {
						t.Errorf("%s is %s", name, is)
					}
				}
				if place == "elsewhere" && all["doc"] != describe(metalog.TypeFile, 0o644, []byte("v1"), "") {
					t.Errorf("doc is %s", all["doc"])
				}
				if e := m.takeEvents(); !slices.ContainsFunc(e, func(e Event) bool {
					return e.Kind == Conflict && e.Op == "rename" && e.Name == "doc (conflict me 2000-01-01)"
				}) {
					t.Errorf("nobody hears of the conflict copy: %+v", e)
				}
			})
		})
	}
}

// TestReplacedIsNotSentAgain: the creation of a file is on its way when another file
// replaces it, and it is refused, as somebody else has the number. Nobody wants the old
// content any more: it must not come back, and not hide the newer one after a restart.
// "make anew" is not a case of T6-D31, as the first save was not to replace anything.
func TestReplacedIsNotSentAgain(t *testing.T) {
	for _, how := range []string{"", "restart", "lost"} {
		for _, then := range []string{"", "remove", "make anew", "the newer one is refused too", "written on the way"} {
			t.Run(how+" "+then, func(t *testing.T) {
				bubble(t, nil, func(t *testing.T, b *netStore, m *machine) {
					o := newOther(t, b)
					defer o.log.Close(bg)
					if then != "the newer one is refused too" {
						m.save(root, "new", []byte("newer"))
					}
					m.flush()
					b.latency = time.Second
					// The numbers of the next attempts are taken too. After the first refusal the
					// creation would go into one commit with the rename.
					taken := map[uint64]bool{}
					var refused atomic.Bool
					left := map[string]int{"doc": 3}
					if then == "the newer one is refused too" {
						left["new"] = 1
					}
					m.onSubmit = func(q *metalog.Request) {
						for _, op := range q.Ops {
							if c, ok := op.(*metalog.Create); ok && left[c.Inode.Name] > 0 && !taken[c.Inode.Ino] {
								left[c.Inode.Name]--
								taken[c.Inode.Ino] = true
								o.take(c.Inode.Ino)
								refused.Store(true)
							}
						}
					}
					m.save(root, "doc", []byte("older"))
					for !refused.Load() {
						time.Sleep(time.Millisecond)
					}
					if then == "the newer one is refused too" {
						m.save(root, "new", []byte("newer"))
					} else if then == "written on the way" {
						f := m.open(root, "doc")
						m.write(f, 0, []byte("OLD"))
						check(t, f.Close())
					}
					check(t, m.in.Rename(bg, root, "new", root, "doc"))
					want := tree{"doc": describe(metalog.TypeFile, 0o644, []byte("newer"), "")}
					switch then {
					case "remove":
						check(t, m.in.Remove(bg, root, "doc", false))
						delete(want, "doc")
					case "make anew":
						m.save(root, "new", []byte("newest"))
						check(t, m.in.Rename(bg, root, "new", root, "doc"))
						want["doc"] = describe(metalog.TypeFile, 0o644, []byte("newest"), "")
					}
					check(t, m.in.Sync(bg))
					for range 60 { // die at any time between the refusal and the end
						if how == "" {
							break
						}
						time.Sleep(97 * time.Millisecond)
						if how == "restart" {
							m.restart()
						} else if how == "lost" {
							m.crash()
							m.mem.losePower(rand.New(rand.NewPCG(1, 1)))
							check(t, m.start(&gate{}))
						}
						seen := m.seen()
						maps.DeleteFunc(seen, func(name, _ string) bool {
							return strings.HasPrefix(name, "theirs") || strings.HasPrefix(name, "taken")
						})
						if s := diff(seen, want); s != "" {
							t.Fatal(s)
						}
					}
					m.flush()
					all := logTree(t, b)
					maps.DeleteFunc(all, func(name, _ string) bool {
						return strings.HasPrefix(name, "theirs") || strings.HasPrefix(name, "taken")
					})
					if s := diff(all, want); s != "" {
						t.Error(s)
					}
				})
			})
		}
	}
}
