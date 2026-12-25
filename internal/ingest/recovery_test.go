package ingest

import (
	"bytes"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/tejaswankalluri/open-spacefs/internal/metalog"
	"github.com/tejaswankalluri/open-spacefs/internal/pack"
	"github.com/tejaswankalluri/open-spacefs/internal/wal"
)

// spoil makes live records unreadable, as if a newer build had written them, and
// returns the way back.
func spoil(t *testing.T, m *machine, pick func(*memRec) bool) (undo func()) {
	t.Helper()
	var bad []*memRec
	live := m.mem.Live()
	m.mem.mu.Lock() // the machine may be running
	defer m.mem.mu.Unlock()
	for _, r := range live {
		if x := m.mem.recs[r.Seq]; x != nil && pick(x) {
			x.data[0]++
			bad = append(bad, x)
		}
	}
	if len(bad) == 0 {
		t.Fatal("no such record")
	}
	return func() {
		m.mem.mu.Lock()
		defer m.mem.mu.Unlock()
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
					synctest.Wait()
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
		for _, then := range []string{"offline", "uploaded", "rename", "chmod", "only rename"} {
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
					want1 := "v1"
					if then != "only rename" {
						want1 = "v1, hours of work"
						m.write(f, 2, []byte(", hours of work"))
						check(t, m.in.Sync(bg))
					}
					time.Sleep(time.Minute)
					b.down.Store(true)
					switch then {
					case "rename", "only rename":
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
					if !slices.Contains(have, want1) || typ != recRemove && !slices.Contains(have, "v2") {
						t.Errorf("the log has %q", have)
					}
					ev := m.takeEvents()
					if len(ev) == 0 && (!strings.HasSuffix(then, "rename") || typ == recRemove) || slices.ContainsFunc(ev, func(e Event) bool { return e.Kind == Parked }) {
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
				// Nobody has seen it meanwhile, so all else that was done to it holds.
				if _, files := logFiles(t, b); files["tmp"] != nil || typ == recRemove && len(files) != 1 {
					t.Errorf("the log has %q", files)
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
		mode := uint32(0o700)
		check(t, m.in.SetAttr(bg, dir, &mode, nil))
		synctest.Wait() // until it is on its way
		m.gate.kill()
		time.Sleep(10 * time.Second)
		m.crash()
		o := newOther(t, b)
		o.do(&metalog.Rename{Ino: dir, SeenInLog: true, Parent: root, Name: "theirs"})
		check(t, o.log.Close(bg))
		spoil(t, m, ofType(recIntent))
		b.down.Store(true)
		check(t, m.start(&gate{}))
		m.crash()
		if x, err := decodeBase(lastOf(t, m, recNext).data); err != nil || x.id != dir || x.name != "theirs" {
			t.Errorf("%+v, %v: it is not stored that the folder has landed", x, err)
		}
		b.down.Store(false)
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
			var both *txn
			for _, x := range m.in.open {
				if len(x.steps) == 2 && len(x.ops) == 2 && isCreate(x.ops[0]) {
					both = x
				}
			}
			if both == nil {
				m.in.mu.Unlock()
				t.Fatal("no transaction with the creation and the content")
			}
			// They go into one transaction, so this only happens if that ever changes.
			lost, there := *both, *both
			lost.steps, lost.ops = both.steps[:1:1], both.ops[:1:1]
			there.steps, there.ops = both.steps[1:], both.ops[1:]
			lost.err, lost.shows = metalog.ErrTxnSettled, make([]bool, len(lost.ops))
			m.in.outcome(&lost)
			if n.base.logIno == ino {
				t.Error("the number is used again")
			}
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
		e, shows, err := whereIs(inodeView{inodes: c.inodes}, op, false, nil)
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

// TestMisfits has records that can be read, but do not fit the others. The inode
// they are about is set aside, or the transaction is not submitted again, and all
// else goes on.
func TestMisfits(t *testing.T) {
	add := func(m *machine, typ uint16, id uint64, b []byte) {
		_, err := m.mem.Append(bg, recHeader(typ, id, 0), b)
		check(m.t, err)
	}
	for _, c := range []struct {
		name  string
		spoil func(m *machine, f, dir uint64)
		op    string // of the event
	}{
		{"created twice", func(m *machine, f, dir uint64) {
			x := createRec{id: f, typ: metalog.TypeFile, parent: root, name: "again"}
			add(m, recCreate, f, x.encode())
		}, "unreadable"},
		{"content of a folder", func(m *machine, f, dir uint64) {
			add(m, recTruncate, dir, []byte{recVersion})
		}, "unreadable"},
		{"intent of another log", func(m *machine, f, dir uint64) {
			for _, r := range m.mem.Live() {
				if x := m.mem.recs[r.Seq]; x.Type == recIntent {
					i, err := decodeIntent(x.data)
					check(m.t, err)
					i.wal++
					x.data, err = i.encode()
					check(m.t, err)
				}
			}
		}, "commit"},
		{"intent of a change that is not there", func(m *machine, f, dir uint64) {
			for _, r := range m.mem.Live() {
				if x := m.mem.recs[r.Seq]; x.Type == recIntent {
					i, err := decodeIntent(x.data)
					check(m.t, err)
					i.covers = append(i.covers, x.Seq+1000)
					x.data, err = i.encode()
					check(m.t, err)
				}
			}
		}, "commit"},
	} {
		t.Run(c.name, func(t *testing.T) {
			bubble(t, nil, func(t *testing.T, b *netStore, m *machine) {
				b.down.Store(true)
				f, dir := m.save(root, "f", []byte("text")), m.mkdir(root, "dir")
				for !m.in.isOpen() {
					time.Sleep(time.Millisecond)
				}
				m.save(root, "other", []byte("x"))
				want := m.seen()
				m.crash()
				c.spoil(m, f, dir)
				b.down.Store(false)
				check(t, m.start(&gate{}))
				synctest.Wait()
				if e := m.takeEvents(); len(e) != 1 || e[0].Kind != Parked || e[0].Op != c.op {
					t.Errorf("%+v", e)
				}
				if c.op == "commit" {
					m.flush()
					if s := diff(logTree(t, b), want); s != "" {
						t.Error(s)
					}
					return
				}
				time.Sleep(time.Minute)
				tree := logTree(t, b)
				if _, ok := tree["other"]; !ok || len(tree) != 2 {
					t.Errorf("the log has %q", tree)
				}
				if m.in.Stats().Parked != 1 {
					t.Errorf("%+v", m.in.Stats())
				}
			})
		})
	}
}

// TestSetAsideStops: if something is set aside, no commit that was open is sent
// again, and that is stored, whatever type of record it was.
func TestSetAsideStops(t *testing.T) {
	for _, typ := range []uint16{recCreate, recDone} {
		t.Run(fmt.Sprint("type ", typ), func(t *testing.T) {
			bubble(t, nil, func(t *testing.T, b *netStore, m *machine) {
				m.save(root, "old", []byte("x"))
				m.flush()
				synctest.Wait()
				b.down.Store(true)
				m.save(root, "sent", []byte("x"))
				for !m.in.isOpen() {
					time.Sleep(time.Millisecond)
				}
				id := m.save(root, "f", []byte("x"))
				m.crash()
				last := m.mem.last
				spoil(t, m, func(r *memRec) bool {
					i, _ := parseIDs(r.Header)
					return r.Type == typ && (typ == recDone || i == id)
				})
				check(t, m.start(&gate{}))
				if len(m.in.open) > 0 {
					t.Error("a commit is sent again")
				}
				m.crash()
				if d, err := decodeDone(lastOf(t, m, recDone).data); err != nil || d.sent != last {
					t.Errorf("%+v, %v, want sent %d", d, err, last)
				}
			})
		})
	}
}

// TestTimeIsNoInode: the header of data has a time where others have an inode.
func TestTimeIsNoInode(t *testing.T) {
	bubble(t, nil, func(t *testing.T, b *netStore, m *machine) {
		b.down.Store(true)
		bad := m.save(root, "bad", []byte("x"))
		f := m.create(root, "f")
		_, err := f.WriteAt(bg, []byte("x"), 0, int64(bad))
		check(t, err)
		check(t, f.Close())
		m.crash()
		spoil(t, m, func(r *memRec) bool {
			i, _ := parseIDs(r.Header)
			return r.Type == recCreate && i == bad
		})
		check(t, m.start(&gate{}))
		if st := m.in.Stats(); st.Parked != 1 {
			t.Errorf("%+v", st)
		}
		m.lookup(root, "f")
	})
}

// TestWrittenBeforeDone: a new file has landed, and more is written to it before
// that is stored. Then the process dies. The WAL has the create record of the file
// and a base. It is replayed from the first, and the other must not become content.
func TestWrittenBeforeDone(t *testing.T) {
	first, more := noise(1, 200), noise(2, 50)
	want := append(bytes.Clone(first), more...)
	var f *File
	var self *machine
	bubble(t, func(c *Config) {
		c.OnEvent = func(e Event) { // between the outcome and the done record
			if f != nil {
				self.write(f, 200, more)
				f = nil
				self.gate.kill()
			}
		}
	}, func(t *testing.T, b *netStore, m *machine) {
		o := newOther(t, b)
		defer o.log.Close(bg)
		b.down.Store(true)
		self, f = m, m.create(root, "f")
		ino := f.Ino()
		m.write(f, 0, first)
		o.do(&metalog.Create{Inode: metalog.Inode{Ino: metalog.NewIno(), Parent: root, Name: "f", Type: metalog.TypeFile, Ver: 5}})
		b.down.Store(false)
		time.Sleep(time.Minute)
		m.crash()
		var types []uint16
		for _, r := range m.mem.Live() {
			if id, _ := parseIDs(r.Header); id != 0 {
				types = append(types, r.Type)
			}
		}
		if !slices.Equal(types, []uint16{recCreate, recData, recBase, recData}) {
			t.Fatalf("the write log has records of types %d", types)
		}
		b.down.Store(true)
		check(t, m.start(&gate{}))
		g, err := m.in.Open(bg, ino)
		check(t, err)
		if !bytes.Equal(m.readFile(g), want) {
			t.Error("the file has another content after the restart")
		}
		check(t, g.Close())
		b.down.Store(false)
		m.flush() // for ever, if the base is released and still needed
		if have := contents(t, b); !slices.Contains(have, string(want)) {
			t.Errorf("the log has %.60q", have)
		}
	})
}

// TestReadReleased: a record that is needed is not there any more, which can only
// be a mistake here. To read the file fails, and the upload is parked. Neither
// tries for ever.
func TestReadReleased(t *testing.T) {
	bubble(t, nil, func(t *testing.T, b *netStore, m *machine) {
		b.down.Store(true)
		m.save(root, "f", []byte("text"))
		f := m.open(root, "f")
		seq := lastOf(t, m, recData).Seq
		m.mem.set(func() { delete(m.mem.recs, seq); m.mem.holed = true })
		n, _, _, err := f.ReadAt(make([]byte, 4), 0)
		wantErr(t, err, wal.ErrReleased)
		if n != 0 || !strings.Contains(err.Error(), `"f"`) {
			t.Errorf("%d bytes, %v", n, err)
		}
		check(t, f.Close())
		b.down.Store(false)
		time.Sleep(time.Hour)
		if e := m.takeEvents(); len(e) != 1 || e[0].Kind != Parked || e[0].Name != "f" {
			t.Errorf("%+v", e)
		}
		if err := m.in.Flush(bg); err == nil {
			t.Error("Flush says that all is uploaded")
		}
	})
}

// TestWrongRecord: a change refers to a record that is intact, but not data of its
// file. That can only be a mistake here. It must not be uploaded as content.
func TestWrongRecord(t *testing.T) {
	for _, typ := range []uint16{recData, recBase, recCreate} {
		for _, size := range []int{4, 300 << 10} { // built by commitLoop, and on its own
			t.Run(fmt.Sprintf("type %d, %d bytes", typ, size), func(t *testing.T) {
				bubble(t, nil, func(t *testing.T, b *netStore, m *machine) {
					m.broken = true
					m.save(root, "old", noise(1, size))
					m.flush()
					m.save(root, "f", noise(2, size))
					ino := m.lookup(root, "f").Ino
					old := m.open(root, "old")
					m.write(old, 0, noise(3, size))
					check(t, old.Close())
					wrong := lastOf(t, m, typ).Location // of old, or its own create record
					m.in.mu.Lock()
					for _, s := range m.in.steps {
						if s.node.base.logIno == ino && s.w != nil {
							if s.w.building || s.w.prep != nil {
								t.Error("it is too late")
							}
							s.w.ext[0].loc = wrong
						}
					}
					m.in.mu.Unlock()
					time.Sleep(time.Hour)
					e := m.takeEvents()
					if len(e) != 1 || e[0].Kind != Parked || e[0].Name != "f" || !strings.Contains(e[0].Err.Error(), fmt.Sprintf("has type %d", typ)) {
						t.Errorf("%+v", e)
					}
					if have := contents(t, b); len(have) != 1 || have[0] != string(noise(3, size)) {
						t.Errorf("%d files", len(have))
					}
				})
			})
		}
	}
}

// TestWrittenAfterLanding: a new file has landed, and before that is stored, it is
// changed through a new handle. That is another inode in the write log. After a
// crash, and until the outcome of the first is known again, all ways to look at the
// file must show what the user has written.
func TestWrittenAfterLanding(t *testing.T) {
	for _, stateLost := range []bool{false, true} {
		for _, want := range []string{"abcdef", "a", "", "new"} {
			t.Run(fmt.Sprintf("%q, state lost %v", want, stateLost), func(t *testing.T) {
				bubble(t, nil, func(t *testing.T, b *netStore, m *machine) {
					m.save(root, "f", []byte("abc"))
					m.mem.noDone.Store(true)
					time.Sleep(5 * time.Second)
					f := m.open(root, "f")
					ino := f.Ino()
					switch want {
					case "abcdef":
						m.write(f, 3, []byte("def"))
					case "new":
						check(t, f.Truncate(bg, 0, 7))
						m.write(f, 0, []byte("new"))
					default:
						check(t, f.Truncate(bg, int64(len(want)), 7))
					}
					check(t, f.Close())
					mode := uint32(0o600)
					check(t, m.in.SetAttr(bg, ino, &mode, nil))
					check(t, m.in.Sync(bg))
					m.crash()
					ids := map[uint64]bool{}
					for _, r := range m.mem.Live() {
						if id, _ := parseIDs(r.Header); id != 0 {
							ids[id] = true
						}
					}
					if len(ids) != 2 {
						t.Fatalf("%d inodes in the write log", len(ids))
					}
					m.mem.noDone.Store(false)
					b.down.Store(true)
					if stateLost {
						m.st, m.behind = b.newState(t), true
					}
					check(t, m.start(&gate{}))
					look := func(when string) {
						t.Helper()
						l, err := m.in.Lookup(bg, root, "f")
						check(t, err)
						s, err := m.in.Stat(bg, ino)
						check(t, err)
						if l != s || s.Size != int64(len(want)) || s.Mode != mode || s.Ino != ino {
							t.Errorf("%s: Lookup %+v, Stat %+v", when, l, s)
						}
						// A folder is read as names with inodes, and Stat of each.
						if x, ok := m.in.Overlay(root)["f"]; ok && x != ino {
							t.Errorf("%s: the folder has inode %d", when, x)
						}
						f := m.open(root, "f")
						if have := m.readFile(f); string(have) != want || f.Stat().Size != s.Size {
							t.Errorf("%s: a read returns %q", when, have)
						}
						check(t, f.Close())
					}
					look("offline")
					time.Sleep(time.Hour)
					look("an hour later")
					b.down.Store(false)
					m.flush()
					look("uploaded")
					if have := contents(t, b); !slices.Equal(have, []string{want}) {
						t.Errorf("the log has %q", have)
					}
					m.noEvents()
				})
			})
		}
	}
}

// TestChangedAfterLanding: the same, and then the file is removed, renamed or
// replaced by its name. That is meant for what the user sees, the newer one.
func TestChangedAfterLanding(t *testing.T) {
	for _, stateLost := range []bool{false, true} {
		for _, then := range []string{"remove", "rename", "replace", "rename over another", "rmdir"} {
			t.Run(fmt.Sprintf("%s, state lost %v", then, stateLost), func(t *testing.T) {
				bubble(t, nil, func(t *testing.T, b *netStore, m *machine) {
					dir := m.mkdir(root, "dir")
					m.save(root, "other", []byte("other"))
					m.flush()
					older := b.newState(t)
					l, err := metalog.Open(bg, metalog.Config{Backend: b.Backend, Space: space, Host: "me", State: older})
					check(t, err)
					check(t, l.CatchUp(bg))
					check(t, l.Close(bg))
					m.save(dir, "f", []byte("abc"))
					m.mem.noDone.Store(true)
					time.Sleep(time.Minute)
					f := m.open(dir, "f")
					m.write(f, 3, []byte("def"))
					check(t, f.Close())
					check(t, m.in.Sync(bg))
					m.crash()
					m.mem.noDone.Store(false)
					b.down.Store(true)
					if stateLost {
						m.st, m.behind = older, true
					}
					check(t, m.start(&gate{}))
					var want []string
					switch then {
					case "remove":
						check(t, m.in.Remove(bg, dir, "f", false))
						want = []string{"other"}
					case "rename":
						check(t, m.in.Rename(bg, dir, "f", root, "g"))
						want = []string{"abcdef", "other"}
					case "replace":
						m.save(dir, "tmp", []byte("edited"))
						check(t, m.in.Rename(bg, dir, "tmp", dir, "f"))
						want = []string{"edited", "other"}
					case "rename over another":
						check(t, m.in.Rename(bg, dir, "f", root, "other"))
						want = []string{"abcdef"}
					case "rmdir":
						wantErr(t, m.in.Remove(bg, root, "dir", true), ErrNotEmpty)
						check(t, m.in.Remove(bg, dir, "f", false))
						if o := m.in.Overlay(dir); len(o) != 1 || o["f"] != 0 {
							t.Errorf("the folder has %v", o)
						}
						check(t, m.in.Remove(bg, root, "dir", true))
						want = []string{"other"}
					}
					seen := m.seen()
					m.restart()
					if s := diff(m.seen(), seen); s != "" {
						t.Error("after another restart:", s)
					}
					b.down.Store(false)
					m.flush()
					synctest.Wait()
					m.noEvents()
					if have := slices.Sorted(slices.Values(contents(t, b))); !slices.Equal(have, want) {
						t.Errorf("the log has %q, want %q", have, want)
					}
					if s := diff(logTree(t, b), seen); s != "" {
						t.Error(s)
					}
				})
			})
		}
	}
}

// TestLateBesideNewer: a text is set aside, and the user goes on with the file, which
// does not show it. Later everything can be read. If the text landed in the file, it
// could come between the moment an editor reads the file and the one when it
// replaces it, and would be gone without a word.
func TestLateBesideNewer(t *testing.T) {
	for _, change := range []string{"write", "chmod"} {
		for _, lands := range []string{"first", "before the rename", "after the rename", "before the rename, and is not stored"} {
			t.Run(change+", lands "+lands, func(t *testing.T) {
				bubble(t, nil, func(t *testing.T, b *netStore, m *machine) {
					m.save(root, "a", []byte("old "))
					m.flush()
					f := m.open(root, "a") // it is not sent as long as it is open
					m.write(f, 4, []byte("late "))
					m.save(root, "x", []byte("x"))
					time.Sleep(2 * time.Second)
					b.down.Store(true)
					m.crash()
					mend := spoil(t, m, ofType(recDone))
					check(t, m.start(&gate{}))
					synctest.Wait()
					if e := m.takeEvents(); !slices.ContainsFunc(e, func(e Event) bool { return e.Kind == Parked && e.Parent == root && e.Name == "a" }) {
						t.Errorf("nothing tells about a: %+v", e)
					}
					want := "old "
					if change == "write" {
						want = "old new "
						f = m.open(root, "a")
						m.write(f, 4, []byte("new "))
						check(t, f.Close())
					} else {
						mode := uint32(0o600)
						check(t, m.in.SetAttr(bg, m.lookup(root, "a").Ino, &mode, nil))
					}
					m.crash()
					mend()
					check(t, m.start(&gate{}))
					look := func() {
						t.Helper()
						if have := string(m.readFile(m.open(root, "a"))); have != want {
							t.Errorf("a is %q, want %q", have, want)
						}
					}
					if lands != "first" {
						look()
					}
					switch lands {
					case "after the rename":
					case "before the rename, and is not stored":
						m.mem.noDone.Store(true)
						b.down.Store(false)
						time.Sleep(time.Minute)
						look()
						m.crash()
						m.mem.noDone.Store(false)
						check(t, m.start(&gate{}))
						m.flush()
					default:
						b.down.Store(false)
						m.flush()
					}
					look()
					m.save(root, "tmp", []byte("saved"))
					check(t, m.in.Rename(bg, root, "tmp", root, "a"))
					b.down.Store(false)
					m.flush()
					if have := slices.Sorted(slices.Values(contents(t, b))); !slices.Equal(have, []string{"old late ", "saved", "x"}) {
						t.Errorf("the log has %q", have)
					}
					if e := m.takeEvents(); !slices.ContainsFunc(e, func(e Event) bool { return e.Kind == Conflict && strings.HasPrefix(e.Name, "a (conflict") }) {
						t.Errorf("nothing tells about the copy: %+v", e)
					}
				})
			})
		}
	}
}

// TestStagedBase: a rename has landed while a change of the mode is pending. The new
// base is written, without content, but the done record that puts it in its place is
// not. Meanwhile the user appends to the file, which writes a base with the content.
// It must be the one that counts, also after a restart.
func TestStagedBase(t *testing.T) {
	for _, when := range []string{"after the write", "after the open", "never"} {
		for i := range 4 {
			theirs, opened := i%2 == 1, i > 1
			t.Run(fmt.Sprintf("done record %s, changed by another %v, opened again %v", when, theirs, opened), func(t *testing.T) {
				bubble(t, nil, func(t *testing.T, b *netStore, m *machine) {
					m.save(root, "f", []byte("old\n"))
					m.flush()
					m.restart() // so that no content is known here
					b.latency = 2 * time.Second
					check(t, m.in.Rename(bg, root, "f", root, "g"))
					until := func(cond func() bool) {
						for ok := false; !ok; time.Sleep(10 * time.Millisecond) {
							m.in.mu.Lock()
							ok = cond()
							m.in.mu.Unlock()
						}
					}
					until(func() bool { return len(m.in.open) > 0 })
					m.mem.noDone.Store(true)
					mode := uint32(0o600)
					check(t, m.in.SetAttr(bg, m.lookup(root, "g").Ino, &mode, nil))
					until(func() bool { return m.in.steps[len(m.in.steps)-1].node.staged != 0 })
					b.down.Store(true)
					f := m.open(root, "g")
					if when == "after the open" {
						m.mem.noDone.Store(false)
						time.Sleep(5 * time.Second)
					}
					m.write(f, 4, []byte("new\n")) // it stays open, so the upload waits
					if when == "after the write" {
						m.mem.noDone.Store(false)
						time.Sleep(5 * time.Second)
					}
					check(t, m.in.Sync(bg))
					m.crash()
					m.mem.noDone.Store(false)
					want := []string{"old\nnew\n"}
					if theirs {
						b.down.Store(false)
						o := newOther(t, b)
						o.edit(o.at("g"), "theirs\n")
						check(t, o.log.Close(bg))
						want = append(want, "theirs\n")
					}
					check(t, m.start(&gate{}))
					if opened {
						f := m.open(root, "g")
						if have := string(m.readFile(f)); have != "old\nnew\n" {
							t.Errorf("the file has %q", have)
						}
						check(t, f.Close())
					}
					b.down.Store(false)
					time.Sleep(time.Hour)
					have := contents(t, b)
					slices.Sort(have)
					if st := m.in.Stats(); !slices.Equal(have, want) || st.Pending != 0 || st.Parked != 0 {
						t.Errorf("the log has %q, want %q, %+v", have, want, st)
					}
				})
			})
		}
	}
}

// TestLateThenSent: a new file with a change of the mode is set aside for a while,
// then sent. It is refused, as a pack is not in use any more. The next commit has the
// file, its content and the mode, and the process dies. Or the file has landed alone
// before (solo), and the commit has the other two. It must be sent again as it is,
// although the mode is late.
func TestLateThenSent(t *testing.T) {
	for _, solo := range []bool{false, true} {
		bubble(t, func(c *Config) { c.InlineBytes = 1 }, func(t *testing.T, b *netStore, m *machine) {
			data := noise(1, 100<<10)
			m.save(root, "first", data)
			m.flush()
			b.down.Store(true)
			ino := m.save(root, "f", data) // the chunks are there
			mode := uint32(0o600)
			check(t, m.in.SetAttr(bg, ino, &mode, nil))
			m.crash()
			undo := spoil(t, m, ofType(recCreate))
			check(t, m.start(&gate{}))
			m.crash()
			undo()
			m.takeEvents() // that it is set aside
			b.down.Store(false)
			o := newOther(t, b)
			ids := map[pack.ID]bool{}
			for _, refs := range m.st.chunks {
				for _, ref := range refs {
					ids[ref.Pack] = true
				}
			}
			for id := range ids {
				o.do(&metalog.SetPackState{Pack: id, State: metalog.PackRetiring})
			}
			check(t, o.log.Close(bg))
			m.behind = true
			b.down.Store(true)
			check(t, m.start(&gate{}))
			m.in.mu.Lock()
			for _, n := range m.in.nodes {
				n.solo = solo
			}
			m.in.mu.Unlock()
			b.latency = time.Second
			b.down.Store(false)
			for sent, start := false, time.Now(); !sent; time.Sleep(time.Millisecond) {
				if time.Since(start) > time.Hour {
					t.Fatal("no such commit")
				}
				m.in.mu.Lock()
				for _, x := range m.in.open {
					if len(x.steps) == 0 { // only a pack
						continue
					}
					s := x.steps[0]
					if solo {
						sent = sent || len(x.steps) == 2 && s.kind == stepWrite && !s.node.created()
					} else {
						sent = sent || len(x.steps) == 3 && s.kind == stepCreate && s.tries == 1
					}
				}
				m.in.mu.Unlock()
			}
			m.crash()
			m.behind = false
			check(t, m.start(&gate{}))
			m.flush()
			m.noEvents()
			if have := logTree(t, b)["f"]; have != describe(metalog.TypeFile, mode, data, "") {
				t.Errorf("the log has %s", have)
			}
		})
	}
}

// TestLateName: something new under the name c is set aside. The user, who does not
// see it, does something about the name, and that is pending when all can be read
// again. If the late one landed under c, it could come between the moment an editor
// looks at the name and the one when it renames a file to it.
func TestLateName(t *testing.T) {
	for _, late := range []string{"file", "save over the old one", "folder", "link", "text of a file"} {
		for _, then := range []string{"move", "remove", "remove, make anew"} {
			for _, how := range []string{"on its way", "landed", "landed, and dies again"} {
				landed := how != "on its way"
				t.Run(fmt.Sprintf("%s, %s, %s", late, then, how), func(t *testing.T) {
					bubble(t, nil, func(t *testing.T, b *netStore, m *machine) {
						b.latency = 300 * time.Millisecond
						m.save(root, "keep", nil)
						if late != "file" && late != "folder" && late != "link" {
							m.save(root, "c", []byte("old"))
						}
						m.flush()
						b.down.Store(true)
						pick := ofType(recCreate)
						switch late {
						case "file":
							m.save(root, "c", []byte("LATE"))
						case "save over the old one":
							m.save(root, "tmp", []byte("LATE"))
							check(t, m.in.Rename(bg, root, "tmp", root, "c"))
						case "folder":
							m.save(m.mkdir(root, "c"), "in", []byte("LATE"))
						case "link":
							_, err := m.in.Symlink(bg, root, "c", "LATE", 1)
							check(t, err)
						default:
							f := m.open(root, "c")
							m.write(f, 0, []byte("LATE"))
							check(t, f.Close())
							pick = ofType(recBase)
						}
						m.crash()
						undo := spoil(t, m, pick)
						check(t, m.start(&gate{}))
						if _, err := m.in.Lookup(bg, root, "c"); errors.Is(err, ErrNotExist) {
							m.save(root, "c", []byte("old"))
							b.down.Store(false)
							time.Sleep(time.Minute)
							b.down.Store(true)
						}
						if then == "move" {
							check(t, m.in.Rename(bg, root, "c", root, "d"))
						} else {
							check(t, m.in.Remove(bg, root, "c", false))
						}
						if then == "remove, make anew" {
							m.save(root, "c", []byte("new"))
						}
						m.mem.noDone.Store(true)
						if b.down.Store(!landed); landed {
							time.Sleep(time.Minute)
						}
						m.crash()
						m.mem.noDone.Store(false)
						undo()
						m.takeEvents()
						b.down.Store(false)
						check(t, m.start(&gate{}))
						if how == "landed, and dies again" {
							for n := 0; n < 1; time.Sleep(time.Millisecond) { // until the late one is sent
								m.in.mu.Lock()
								for _, x := range m.in.open {
									for _, s := range x.steps {
										if s.kind == stepCreate && s.name != "c" || s.kind == stepWrite && s.node.hidden {
											n++
										}
									}
								}
								m.in.mu.Unlock()
							}
							m.crash()
							check(t, m.start(&gate{}))
						}
						for range 50 {
							time.Sleep(50 * time.Millisecond)
							s, err := m.in.Lookup(bg, root, "c")
							if then != "remove, make anew" {
								wantErr(t, err, ErrNotExist)
							} else if check(t, err); string(m.readFile(m.open(root, "c"))) != "new" {
								t.Fatalf("c is %+v", s)
							}
						}
						m.save(root, "tmp", []byte("edited"))
						check(t, m.in.Rename(bg, root, "tmp", root, "c"))
						m.flush()
						tree := logTree(t, b)
						at := ""
						for path, x := range tree {
							if strings.HasSuffix(x, fmt.Sprintf("%x", pack.Sum([]byte("LATE")))) || x == "link LATE" || strings.HasSuffix(path, "/in") {
								at, _, _ = strings.Cut(path, "/")
							}
						}
						if !strings.HasPrefix(at, "c (conflict") && !(then == "move" && strings.HasPrefix(at, "d (conflict")) {
							t.Errorf("the late one is at %q: %v", at, tree)
						}
						if e := m.takeEvents(); !slices.ContainsFunc(e, func(e Event) bool { return e.Kind == Conflict && e.Name == at }) {
							t.Errorf("nothing tells about %q: %+v", at, e)
						}
						if s := diff(m.seen(), tree); s != "" {
							t.Error(s)
						}
					})
				})
			}
		}
	}
}

// TestLateNameTaken: the log has a file under the conflict name that a late new file
// would get. It must not hide that one.
func TestLateNameTaken(t *testing.T) {
	bubble(t, nil, func(t *testing.T, b *netStore, m *machine) {
		m.save(root, besideName("c.txt", metalog.TypeFile, 1), []byte("taken"))
		m.flush()
		b.down.Store(true)
		m.save(root, "c.txt", []byte("LATE"))
		m.crash()
		undo := spoil(t, m, ofType(recCreate))
		check(t, m.start(&gate{}))
		m.save(root, "c.txt", []byte("newer"))
		m.crash()
		undo()
		check(t, m.start(&gate{}))
		want := []string{"LATE", "newer", "taken"}
		if n := len(m.seen()); n != len(want) {
			t.Errorf("%d files are shown: %v", n, m.seen())
		}
		b.down.Store(false)
		m.flush()
		have := contents(t, b)
		if slices.Sort(have); !slices.Equal(have, want) || logTree(t, b)[besideName("c.txt", metalog.TypeFile, 2)] == "" {
			t.Errorf("the log has %q", logTree(t, b))
		}
	})
}
