package ingest

import (
	"bytes"
	"fmt"
	"slices"
	"testing"
	"testing/synctest"
	"time"

	"github.com/tejaswankalluri/open-spacefs/internal/metalog"
)

// spoil makes live records unreadable, as if a newer build had written them, and
// returns the way back.
func spoil(t *testing.T, m *machine, pick func(*memRec) bool) (undo func()) {
	t.Helper()
	var bad []*memRec
	for _, r := range m.mem.Live() {
		if x := m.mem.recs[r.Seq]; pick(x) {
			x.data[0]++
			bad = append(bad, x)
		}
	}
	if len(bad) == 0 {
		t.Fatal("no such record")
	}
	return func() {
		for _, x := range bad {
			x.data[0]--
		}
	}
}

func ofType(typ uint16) func(*memRec) bool { return func(r *memRec) bool { return r.Type == typ } }

// lastOf returns the last live record of a type.
func lastOf(t *testing.T, m *machine, typ uint16) *memRec {
	t.Helper()
	for _, r := range slices.Backward(m.mem.Live()) {
		if r.Type == typ {
			return m.mem.recs[r.Seq]
		}
	}
	t.Fatalf("no record of type %d", typ)
	return nil
}

// TestIntentOfCreate: a new file is on its way in two transactions, its creation
// and its content, and only the intent of the first cannot be read.
func TestIntentOfCreate(t *testing.T) {
	for _, landed := range []bool{false, true} {
		t.Run(fmt.Sprint("landed ", landed), func(t *testing.T) {
			bubble(t, func(c *Config) { c.InlineBytes = 1 }, func(t *testing.T, b *netStore, m *machine) {
				data := noise(1, 1000)
				b.latency = time.Second
				m.save(root, "f", data)
				for !m.in.isOpen() {
					time.Sleep(time.Millisecond)
				}
				if landed { // but the answer does not arrive
					m.gate.kill()
					time.Sleep(10 * time.Second)
				}
				m.crash()
				b.latency = 0
				spoil(t, m, func(r *memRec) bool {
					i, err := decodeIntent(r.data)
					return r.Type == recIntent && err == nil && slices.ContainsFunc(i.ops, isCreate)
				})
				check(t, m.start(&gate{}))
				time.Sleep(time.Minute)
				f := m.open(root, "f")
				if !bytes.Equal(m.readFile(f), data) {
					t.Error("another content")
				}
				m.write(f, 1000, []byte("more"))
				check(t, f.Close())
				m.flush()
				_, files := logFiles(t, b)
				for p, c := range files {
					if !bytes.Equal(c, data) && !bytes.Equal(c, append(bytes.Clone(data), "more"...)) {
						t.Errorf("%s has %d bytes that nobody ever wrote", p, len(c))
					}
				}
			})
		})
	}
}

// TestSetAside: an editor has saved doc again, or it was removed, offline. The
// next build cannot read one record of that. The user goes on with doc as it is in
// the log, and that is uploaded or not. Then the first build is back. It must
// not do to the new content what was meant for the old one.
func TestSetAside(t *testing.T) {
	for _, typ := range []uint16{recCreate, recData, recRename, recRemove} {
		for _, then := range []string{"offline", "uploaded", "rename", "chmod"} {
			t.Run(fmt.Sprintf("type %d, %s", typ, then), func(t *testing.T) {
				bubble(t, nil, func(t *testing.T, b *netStore, m *machine) {
					m.save(root, "doc", []byte("v1"))
					m.flush()
					b.down.Store(true)
					if typ == recRemove {
						check(t, m.in.Remove(bg, root, "doc", false))
					} else {
						m.save(root, "tmp", []byte("v2"))
						check(t, m.in.Rename(bg, root, "tmp", root, "doc"))
					}
					m.crash()
					undo := spoil(t, m, ofType(typ))
					b.down.Store(then == "offline")
					check(t, m.start(&gate{}))
					want := 0
					if typ != recRemove && typ != recData { // the data is only read when it is used
						want = 2
					}
					if typ == recRemove {
						want = 1
					}
					if st := m.in.Stats(); st.Parked != want || want > 0 && m.in.Flush(bg) == nil {
						t.Errorf("%d are set aside, want %d", st.Parked, want)
					}
					if typ == recData {
						return // see TestUnreadable
					}
					f := m.open(root, "doc")
					if s := m.readFile(f); string(s) != "v1" {
						t.Fatalf("doc has %q", s)
					}
					m.write(f, 2, []byte(", hours of work"))
					check(t, m.in.Sync(bg))
					time.Sleep(time.Minute)
					b.down.Store(true)
					switch then {
					case "rename":
						check(t, m.in.Rename(bg, root, "doc", root, "report"))
					case "chmod":
						mode := uint32(0o600)
						check(t, m.in.SetAttr(bg, m.lookup(root, "doc").Ino, &mode, nil))
					}
					time.Sleep(time.Minute)
					m.crash()
					undo()
					m.takeEvents()
					b.down.Store(false)
					check(t, m.start(&gate{}))
					m.flush()
					synctest.Wait()
					have := contents(t, b)
					if !slices.Contains(have, "v1, hours of work") || typ != recRemove && !slices.Contains(have, "v2") {
						t.Errorf("the log has %q", have)
					}
					ev := m.takeEvents()
					if len(ev) == 0 && (then != "rename" || typ == recRemove) || slices.ContainsFunc(ev, func(e Event) bool { return e.Kind == Parked }) {
						t.Errorf("events %+v", ev)
					}
					m.restart()
					check(t, m.in.Flush(bg))
					synctest.Wait()
					m.noEvents() // all is told once
				})
			})
		}
	}
}

// TestSetAsideNew: the same with a file that was never in the log. The build in
// between does not know it.
func TestSetAsideNew(t *testing.T) {
	for _, typ := range []uint16{recCreate, recRename, recRemove} {
		t.Run(fmt.Sprint("type ", typ), func(t *testing.T) {
			bubble(t, nil, func(t *testing.T, b *netStore, m *machine) {
				b.down.Store(true)
				m.save(root, "doc", []byte("v1"))
				time.Sleep(time.Second)
				if !m.in.isOpen() { // or else a rename and a removal need no record of their own
					t.Fatal("nothing was sent")
				}
				if typ == recRemove {
					check(t, m.in.Remove(bg, root, "doc", false))
				} else {
					m.save(root, "tmp", []byte("v2"))
					check(t, m.in.Rename(bg, root, "tmp", root, "doc"))
				}
				m.crash()
				undo := spoil(t, m, ofType(typ))
				check(t, m.start(&gate{}))
				m.save(root, "doc", []byte("mine"))
				m.crash()
				undo()
				b.down.Store(false)
				check(t, m.start(&gate{}))
				m.flush()
				have := contents(t, b)
				if !slices.Contains(have, "mine") || slices.Contains(have, "v2") != (typ != recRemove) {
					t.Errorf("the log has %q", have)
				}
			})
		})
	}
}

// TestDoneAndBack: a new file has landed, and more was written to it, when a build
// starts that cannot read the last done record. What it says is finished must
// not become wrong because that build does not know it.
func TestDoneAndBack(t *testing.T) {
	bubble(t, nil, func(t *testing.T, b *netStore, m *machine) {
		b.latency = time.Second
		m.save(root, "f", []byte("one"))
		for !m.in.isOpen() {
			time.Sleep(time.Millisecond)
		}
		f := m.open(root, "f")
		m.write(f, 3, []byte(", two"))
		check(t, m.in.Sync(bg))
		for m.in.isOpen() {
			time.Sleep(time.Millisecond)
		}
		synctest.Wait()
		b.down.Store(true)
		m.crash()
		for seq, r := range m.mem.zombies { // a power loss brings back what was released
			m.mem.recs[seq] = r
		}
		undo := spoil(t, m, ofType(recDone))
		b.latency = 0
		b.down.Store(false)
		check(t, m.start(&gate{}))
		m.save(root, "other", []byte("x"))
		time.Sleep(time.Minute)
		if have := contents(t, b); !slices.Equal(slices.Sorted(slices.Values(have)), []string{"one", "x"}) {
			t.Errorf("the log has %q", have)
		}
		m.crash()
		undo()
		check(t, m.start(&gate{}))
		m.flush()
		if have := contents(t, b); !slices.Contains(have, "one, two") {
			t.Errorf("the log has %q", have)
		}
	})
}

// TestSupersededDone: an old done record that the last one has taken over, and
// that a power loss brings back, does not matter any more.
func TestSupersededDone(t *testing.T) {
	bubble(t, nil, func(t *testing.T, b *netStore, m *machine) {
		m.save(root, "a", []byte("x"))
		m.flush()
		synctest.Wait()
		old := lastOf(t, m, recDone)
		m.save(root, "b", []byte("x"))
		m.flush()
		synctest.Wait()
		b.down.Store(true)
		m.save(root, "c", []byte("x"))
		m.crash()
		m.mem.recs[old.Seq] = old
		old.data[0]++
		b.down.Store(false)
		check(t, m.start(&gate{}))
		m.flush()
		m.noEvents()
		if n := len(contents(t, b)); n != 3 {
			t.Errorf("%d files", n)
		}
	})
}

// TestSetAsideIsStored: what is set aside must be known to the next process, before
// anything else happens, also if an earlier one has stored something newer.
func TestSetAsideIsStored(t *testing.T) {
	bubble(t, nil, func(t *testing.T, b *netStore, m *machine) {
		m.save(root, "doc", []byte("v1"))
		m.flush()
		b.down.Store(true)
		m.save(root, "other", []byte("x"))
		for !m.in.isOpen() {
			time.Sleep(time.Millisecond)
		}
		m.save(root, "tmp", []byte("v2"))
		check(t, m.in.Rename(bg, root, "tmp", root, "doc"))
		m.crash()
		spoil(t, m, ofType(recIntent))
		check(t, m.start(&gate{}))
		m.crash()
		rename := lastOf(t, m, recRename)
		if d, err := decodeDone(lastOf(t, m, recDone).data); err != nil || d.sent < rename.Seq || len(d.late) != 0 {
			t.Fatalf("%+v, %v", d, err)
		}
		rename.data[0]++
		check(t, m.start(&gate{}))
		m.crash()
		rename.data[0]--
		if d, err := decodeDone(lastOf(t, m, recDone).data); err != nil || !slices.Contains(d.late, rename.Seq) {
			t.Errorf("%+v does not have %d, %v", d, rename.Seq, err)
		}
		check(t, m.start(&gate{}))
	})
}

// TestFolderTwice: a new folder has landed, but its intent cannot be read. There
// is only one folder with that number, so there must be no second one that hides
// it, wherever it is now.
func TestFolderTwice(t *testing.T) {
	bubble(t, nil, func(t *testing.T, b *netStore, m *machine) {
		b.latency = time.Second
		dir := m.mkdir(root, "dir")
		for !m.in.isOpen() {
			time.Sleep(time.Millisecond)
		}
		m.save(dir, "f", []byte("x"))
		m.gate.kill()
		time.Sleep(10 * time.Second)
		m.crash()
		o := newOther(t, b)
		o.do(&metalog.Rename{Ino: dir, SeenInLog: true, Parent: root, Name: "theirs"})
		check(t, o.log.Close(bg))
		spoil(t, m, ofType(recIntent))
		check(t, m.start(&gate{}))
		m.flush()
		want := logTree(t, b)
		if len(want) != 2 || want["theirs/f"] == "" {
			t.Errorf("%v", want)
		}
		if s := diff(m.seen(), want); s != "" {
			t.Error(s)
		}
	})
}

// TestBroughtBack: the creation of a file and its content were sent, and it is not
// known what became of the first, but the second is there. An empty file must not
// take its place.
func TestBroughtBack(t *testing.T) {
	for _, elsewhere := range []bool{false, true} {
		bubble(t, func(c *Config) { c.InlineBytes = 1 }, func(t *testing.T, b *netStore, m *machine) {
			b.latency = time.Second
			ino := m.save(root, "f", noise(1, 1000))
			for !m.in.isOpen() {
				time.Sleep(time.Millisecond)
			}
			m.in.mu.Lock()
			n := m.in.nodes[ino]
			var create, write *txn
			for _, x := range m.in.open {
				if isCreate(x.ops[len(x.ops)-1]) {
					create = x
				} else if len(x.steps) > 0 {
					write = x
				}
			}
			lost := *create
			lost.err, lost.shows = metalog.ErrTxnSettled, make([]bool, len(lost.ops))
			m.in.outcome(&lost)
			if n.base.logIno == ino {
				t.Error("the number is used again")
			}
			there := *write
			to := ino
			if elsewhere {
				to = 77
			}
			there.err = nil
			there.effects = make([]metalog.Effect, len(there.ops))
			there.effects[len(there.ops)-1] = metalog.Effect{Ino: to, Parent: root, Name: "f"}
			m.in.outcome(&there)
			if len(n.steps) != 0 || n.base.logIno != to || m.in.logIno(ino) != to || m.in.callerIno(to) != ino || n.base.size != 1000 || m.in.pending != 0 {
				t.Errorf("%d steps, number %d, %d for %d", len(n.steps), n.base.logIno, m.in.callerIno(to), m.in.logIno(ino))
			}
			m.in.mu.Unlock()
			m.gate.kill()
		})
	}
}

// inodeView is a View of a few inodes.
type inodeView struct {
	metalog.View
	inodes []metalog.Inode
}

func (v inodeView) Inode(ino uint64) (*metalog.Inode, error) {
	for _, n := range v.inodes {
		if n.Ino == ino {
			return &n, nil
		}
	}
	return nil, nil
}

func (v inodeView) CopyOf(origin, ver uint64) (uint64, error) {
	for _, n := range v.inodes {
		if n.Origin == origin && n.Ver == ver {
			return n.Ino, nil
		}
	}
	return 0, nil
}

func (v inodeView) Alias(uint64) (uint64, error) { return 0, nil }

// TestWhereIsCreate: a new file is found by its number and version. If a repair
// of the log gave it another number, because the first was used twice, it is not
// taken for the other file.
func TestWhereIsCreate(t *testing.T) {
	const ino, copied, ver, later = 50, 60, 7, 8
	inode := func(ino, ver, origin uint64, name string) metalog.Inode {
		return metalog.Inode{Ino: ino, Parent: root, Name: name, Type: metalog.TypeFile, Ver: ver, Origin: origin}
	}
	for _, c := range []struct {
		name   string
		inodes []metalog.Inode
		want   metalog.Effect
	}{
		{"there", []metalog.Inode{inode(ino, ver, 0, "f")}, metalog.Effect{Ino: ino, Parent: root, Name: "f"}},
		{"changed since", []metalog.Inode{inode(ino, later, 0, "f")}, metalog.Effect{Ino: ino, Parent: root, Name: "f"}},
		{"repaired", []metalog.Inode{inode(ino, later, 0, "f"), inode(copied, ver, ino, "f (conflict)")}, metalog.Effect{Ino: copied, Parent: root, Name: "f (conflict)", Diverted: true}},
		{"gone, but its copy is not", []metalog.Inode{inode(copied, ver, ino, "f")}, metalog.Effect{Ino: copied, Parent: root, Name: "f", Diverted: true}},
		{"gone", nil, metalog.Effect{}},
	} {
		op := &metalog.Create{Inode: inode(ino, ver, 0, "f")}
		e, shows, err := whereIs(inodeView{inodes: c.inodes}, op, false)
		if e != c.want || shows != (c.inodes != nil) || err != nil {
			t.Errorf("%s: %+v, %v, %v", c.name, e, shows, err)
		}
	}

	// The old number is the other file for the caller, too.
	bubble(t, nil, func(t *testing.T, b *netStore, m *machine) {
		b.down.Store(true)
		ino := m.save(root, "f", []byte("x"))
		for !m.in.isOpen() {
			time.Sleep(time.Millisecond)
		}
		m.in.mu.Lock()
		n, x := m.in.nodes[ino], *m.in.open[0]
		x.effects = []metalog.Effect{{Ino: copied, Parent: root, Name: "f (conflict)", Diverted: true}}
		ev := m.in.outcome(&x)
		if len(ev) != 1 || ev[0].Ino != ino || ev[0].NewIno != copied || n.base.logIno != copied || m.in.logIno(ino) != ino {
			t.Errorf("%+v, number %d", ev, n.base.logIno)
		}
		m.in.mu.Unlock()
		m.gate.kill()
	})
}

// TestRemoveDecidedTwice: a removal is refused, so the user has the file again and
// writes more. The process dies before the outcome is stored. By then another
// machine has deleted the file, so the log decides in another way when it gets the
// removal again. That must not take the new text with it.
func TestRemoveDecidedTwice(t *testing.T) {
	bubble(t, nil, func(t *testing.T, b *netStore, m *machine) {
		ino := m.save(root, "doc", []byte("v1"))
		m.flush()
		m.stop()
		m.tune = func(c *Config) {
			c.OnEvent = func(e Event) {
				if e.Kind != Conflict && e.Kind != Refused {
					t.Errorf("%+v", e)
				}
				f, err := m.in.Open(bg, ino)
				check(t, err)
				m.write(f, 2, []byte(", v3"))
				m.gate.kill()
			}
		}
		check(t, m.start(&gate{}))
		f := m.open(root, "doc")
		m.write(f, 0, []byte("v2"))
		check(t, f.Close())
		check(t, m.in.Remove(bg, root, "doc", false))
		o := newOther(t, b)
		defer o.log.Close(bg)
		o.edit(o.at("doc"), "theirs")
		for !m.gate.isDead() {
			time.Sleep(time.Second)
		}
		m.crash()
		n := o.at("doc")
		o.do(&metalog.Remove{Ino: n.Ino, Seen: n.Ver})
		m.tune = nil
		check(t, m.start(&gate{}))
		m.flush()
		if all := contents(t, b); !slices.Contains(all, "v2, v3") {
			t.Errorf("the log has %q", all)
		}
		if s := diff(m.seen(), logTree(t, b)); s != "" {
			t.Error(s)
		}
	})
}
