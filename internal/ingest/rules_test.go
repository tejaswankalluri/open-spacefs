package ingest

import (
	"bytes"
	"errors"
	"fmt"
	"math/rand/v2"
	"slices"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/tejaswankalluri/open-spacefs/internal/metalog"
	"github.com/tejaswankalluri/open-spacefs/internal/pack"
	"github.com/tejaswankalluri/open-spacefs/internal/wal"
)

// other is a machine that writes to the log directly.
type other struct {
	t   testing.TB
	st  *testState
	log *metalog.Log
	n   uint64
	id  metalog.ID
}

func newOther(t testing.TB, b *netStore) *other {
	t.Helper()
	o := &other{t: t, st: newState(), id: metalog.NewID()}
	var err error
	o.log, err = metalog.Open(bg, metalog.Config{Backend: b.Backend, Space: space, Host: "other", State: o.st})
	check(t, err)
	check(t, o.log.CatchUp(bg))
	return o
}

func (o *other) do(ops ...metalog.Op) metalog.Result {
	o.t.Helper()
	o.n++
	r, err := o.log.Commit(bg, metalog.Request{ID: metalog.TxnID{Stream: o.id, N: o.n}, Ops: ops})
	check(o.t, err)
	return r
}

// at returns an inode by its path from the top directory.
func (o *other) at(names ...string) (n *metalog.Inode) {
	o.t.Helper()
	check(o.t, o.log.CatchUp(bg))
	check(o.t, o.st.View(bg, func(v metalog.View) (err error) {
		dir := uint64(root)
		for _, name := range names {
			if dir, err = v.Child(dir, name); err != nil || dir == 0 {
				return fmt.Errorf("%v: no %q: %w", names, name, err)
			}
		}
		n, err = v.Inode(dir)
		return err
	}))
	return n
}

func (o *other) edit(n *metalog.Inode, text string) {
	o.t.Helper()
	o.do(&metalog.Write{
		Ino: n.Ino, Base: n.Ver, Ver: metalog.NewVersion(), Mtime: 7, Content: metalog.NewContent(metalog.InlineChunk([]byte(text))),
		Parent: n.Parent, Name: n.Name, Mode: n.Mode,
	})
}

func bubble(t *testing.T, tune func(*Config), fn func(t *testing.T, b *netStore, m *machine)) {
	t.Helper()
	synctest.Test(t, func(t *testing.T) {
		b := newStore(t)
		m := newMachine(t, b, tune)
		defer func() { m.stop() }()
		onlyOneTxn(t, m.mem, func(string) {})
		fn(t, b, m)
	})
}

// TestCreateAgain has numbers that someone else took. The folder and the file are
// created again under fresh ones, and all that was queued follows. The caller is
// told of them, and then the old ones lead to those of the others.
func TestCreateAgain(t *testing.T) {
	for _, restart := range []bool{false, true} {
		t.Run(fmt.Sprint(restart), func(t *testing.T) {
			bubble(t, nil, func(t *testing.T, b *netStore, m *machine) {
				o := newOther(t, b)
				defer o.log.Close(bg)
				b.latency = time.Second
				d := m.mkdir(root, "dir")
				f := m.save(root, "file", []byte("one"))
				o.do(
					&metalog.Create{Inode: metalog.Inode{Ino: d, Parent: root, Name: "x", Type: metalog.TypeDir, Mode: 0o755}},
					&metalog.Create{Inode: metalog.Inode{Ino: f, Parent: root, Name: "y", Type: metalog.TypeDir, Mode: 0o755}},
				)
				for !m.in.isOpen() {
					time.Sleep(time.Millisecond)
				}
				inside := m.save(d, "inside", []byte("two"))
				m.mkdir(d, "sub")
				check(t, m.in.Rename(bg, root, "file", d, "moved"))
				want := m.seen()
				if restart {
					// After the refusal is stored, before the second attempt has landed.
					for moved := false; !moved; {
						time.Sleep(time.Millisecond)
						moved = m.now(d) != d
					}
					time.Sleep(time.Millisecond)
					m.restart()
				}
				m.flush()
				want["x"], want["y"] = "dir 755", "dir 755"
				if s := diff(logTree(t, b), want); s != "" {
					t.Fatal(s)
				}
				if o.at("dir").Ino == d || o.at("dir", "moved").Ino == f {
					t.Error("the number was not replaced")
				}
				if s, err := m.in.Stat(bg, d); err != nil || s.Name != "x" {
					t.Errorf("%d is that of the others, but leads to %+v, %v", d, s, err)
				}
				if d, f := m.now(d), m.now(f); !restart {
					m.save(d, "later", []byte("three"))
					if s, err := m.in.Stat(bg, f); err != nil || s.Parent != d || s.Ino != f || s.Name != "moved" {
						t.Errorf("%+v, %v", s, err)
					}
					if s := m.lookup(root, "dir"); s.Ino != d {
						t.Errorf("dir is %d, was %d", s.Ino, d)
					}
					if s, err := m.in.Stat(bg, inside); err != nil || s.Parent != d {
						t.Errorf("%+v, %v", s, err)
					}
					m.flush()
					o.at("dir", "later")
				}
				told := map[string]bool{}
				for _, e := range m.takeEvents() {
					told[fmt.Sprint(e.Kind, e.Op, e.Name)] = true
				}
				if len(told) != 2 || !told["conflictcreatedir"] || !told["conflictcreatefile"] {
					t.Errorf("events: %v", told)
				}
			})
		})
	}
}

// TestInoIndex tries to store a second transaction that creates an inode. The WAL
// must refuse it as long as it has the first, also after a restart. If a WAL has
// both all the same, only the first is submitted.
func TestInoIndex(t *testing.T) {
	bubble(t, nil, func(t *testing.T, b *netStore, m *machine) {
		b.down.Store(true)
		ino := m.save(root, "f", []byte("x"))
		time.Sleep(time.Second)
		if !m.in.isOpen() {
			t.Fatal("nothing was sent")
		}
		id := metalog.TxnID{Stream: metalog.NewID(), N: 1}
		second := func() *txn {
			return &txn{id: id, ops: []metalog.Op{&metalog.Create{Inode: metalog.Inode{Ino: ino, Parent: root, Name: "g", Type: metalog.TypeDir}}}}
		}
		n := len(m.mem.Live())
		try := func() {
			t.Helper()
			m.in.mu.Lock()
			err := m.in.intend(second(), new(demand))
			m.in.mu.Unlock()
			wantErr(t, err, errInoTwice)
		}
		try()
		if len(m.mem.Live()) != n {
			t.Fatal("it was stored")
		}
		m.crash()
		b.down.Store(false)
		m.st.freeze.Lock() // no outcome yet
		check(t, m.start(&gate{}))
		try()
		m.st.freeze.Unlock()

		// Once the first is finished and gone, only fresh numbers protect. createIno
		// has to give one to whatever was sent before.
		m.flush()
		m.in.mu.Lock()
		if len(m.in.creates) != 0 {
			t.Errorf("%d numbers are still held", len(m.in.creates))
		}
		x := &node{base: info{logIno: 5}}
		if got := m.in.createIno(x); got != 5 {
			t.Error("a number that was not used yet is replaced")
		}
		x.spent = true
		if got := m.in.createIno(x); got == 5 || x.base.logIno != got || m.in.logIno(5) != got {
			t.Error("a spent number is used again")
		}
		m.in.mu.Unlock()

		m.crash()
		for i := range 2 {
			r := intentRec{wal: m.mem.id, id: metalog.TxnID{Stream: metalog.ID{1}, N: uint64(i + 1)}, ops: second().ops}
			data, err := r.encode()
			check(t, err)
			m.mem.onAppend = nil
			_, err = m.mem.Append(bg, wal.Header{Type: recIntent}, data)
			check(t, err)
		}
		m.st.freeze.Lock()
		check(t, m.start(&gate{}))
		synctest.Wait()
		if n := len(m.in.open); n != 0 { // not even the first, as nobody knows which is right
			t.Errorf("%d transactions are open", n)
		}
		m.st.freeze.Unlock()
		if e := m.takeEvents(); len(e) != 1 || !errors.Is(e[0].Err, errInoTwice) {
			t.Errorf("%+v", e)
		}
	})
}

// TestPackRefused retires packs between their upload and the commit that uses
// them. The content has to be uploaded again in a new pack.
func TestPackRefused(t *testing.T) {
	bubble(t, func(c *Config) { c.InlineBytes = 1 }, func(t *testing.T, b *netStore, m *machine) {
		o := newOther(t, b)
		defer o.log.Close(bg)
		barred := 0
		// The collector finds a pack in no segment and takes its number.
		b.onPut = func(key string) {
			if barred >= 2 || len(key) < 32 || !bytes.Contains([]byte(key), []byte("/packs/")) {
				return
			}
			barred++
			id, err := pack.ParseID(key[len(key)-32:])
			check(t, err)
			o.do(&metalog.AddPack{Pack: id, Size: 100, Kind: pack.KindData}, &metalog.SetPackState{Pack: id, State: metalog.PackRetiring},
				&metalog.SetPackState{Pack: id, State: metalog.PackDeleted})
		}
		m.save(root, "small", []byte("small"))
		m.save(root, "big", noise(1, 2<<20))
		f := m.open(root, "small")
		m.write(f, 0, []byte("S"))
		check(t, f.Close())
		want := m.seen()
		m.flush()
		if s := diff(logTree(t, b), want); s != "" {
			t.Fatal(s)
		}
		if barred < 2 {
			t.Error("no pack was refused")
		}
		m.noEvents()
	})
}

// The content of a file is refused and sent again. What was done after it, here a
// new file under the old name, has to wait for that.
func TestRefusedKeepsOrder(t *testing.T) {
	t.Run("name", func(t *testing.T) {
		refusedOnce(t, func(m *machine) {
			check(t, m.in.Rename(bg, m.lookup(root, "dir").Ino, "f", root, "f"))
			_, err := m.in.Mkdir(bg, m.lookup(root, "dir").Ino, "f", 0o755, 1)
			check(t, err)
		})
	})
	t.Run("folders change places", func(t *testing.T) {
		refusedOnce(t, func(m *machine) {
			dir := m.lookup(root, "dir").Ino
			check(t, m.in.Rename(bg, dir, "f", root, "f"))
			a, err := m.in.Mkdir(bg, root, "a", 0o755, 1)
			check(t, err)
			b, err := m.in.Mkdir(bg, a, "b", 0o755, 1)
			check(t, err)
			check(t, m.in.Rename(bg, a, "b", dir, "f"))
			check(t, m.in.Rename(bg, root, "a", b, "a")) // a cycle if it came first
		})
	})
	t.Run("folder", func(t *testing.T) {
		refusedOnce(t, func(m *machine) {
			check(t, m.in.Rename(bg, m.lookup(root, "dir").Ino, "f", root, "f"))
			check(t, m.in.Remove(bg, root, "dir", true))
		})
	})
}

// refusedOnce changes dir/f, whose content is refused once, and then calls next.
func refusedOnce(t *testing.T, next func(m *machine)) {
	bubble(t, func(c *Config) { c.InlineBytes = 1 }, func(t *testing.T, b *netStore, m *machine) {
		o := newOther(t, b)
		defer o.log.Close(bg)
		dir, err := m.in.Mkdir(bg, root, "dir", 0o755, 1)
		check(t, err)
		m.save(dir, "f", []byte("first"))
		m.flush()
		barred := false
		b.onPut = func(key string) {
			if barred || len(key) < 32 || !bytes.Contains([]byte(key), []byte("/packs/")) {
				return
			}
			barred = true
			id, err := pack.ParseID(key[len(key)-32:])
			check(t, err)
			o.do(&metalog.AddPack{Pack: id, Size: 100, Kind: pack.KindData}, &metalog.SetPackState{Pack: id, State: metalog.PackRetiring},
				&metalog.SetPackState{Pack: id, State: metalog.PackDeleted})
		}
		f := m.open(dir, "f")
		m.write(f, 0, []byte("FIRST"))
		check(t, f.Close())
		next(m)
		want := m.seen()
		m.flush()
		if s := diff(logTree(t, b), want); s != "" {
			t.Fatal(s)
		}
		if !barred {
			t.Error("no pack was refused")
		}
		m.noEvents()
	})
}

// A pack that other work still refers to is retired. Content that is refused for
// it must not be put into the same pack again.
func TestRetiredPackIsLeft(t *testing.T) {
	bubble(t, func(c *Config) { c.InlineBytes = 1 }, func(t *testing.T, b *netStore, m *machine) {
		data := noise(1, 1000)
		uses := packSet{}
		ref, err := m.in.data.add(bg, pack.Sum(data), data, uses)
		check(t, err)
		m.save(root, "one", data)
		m.flush()
		o := newOther(t, b)
		defer o.log.Close(bg)
		o.do(&metalog.SetPackState{Pack: ref.Pack, State: metalog.PackRetiring})
		m.save(root, "two", data)
		want := m.seen()
		m.flush()
		if s := diff(logTree(t, b), want); s != "" {
			t.Fatal(s)
		}
		if n := b.packPuts.Load(); n != 2 {
			t.Errorf("%d packs were uploaded, want 2", n)
		}
		m.in.data.release(uses)
		m.noEvents()
	})
}

// The WAL is filled to the brim with tiny changes while the network is down. The
// upload must still find room for its own records, up to the last.
func TestFullOfSmall(t *testing.T) {
	fill := map[string]func(m *machine, i int) error{
		"folders": func(m *machine, i int) error {
			_, err := m.in.Mkdir(bg, root, fmt.Sprint(i), 0o755, 1)
			return err
		},
		"files": func(m *machine, i int) error {
			f, err := m.in.Create(bg, root, fmt.Sprint(i), 0o644, 1)
			if err != nil {
				return err
			}
			defer f.Close()
			_, err = f.WriteAt(bg, []byte("tiny"), 0, 1)
			return err
		},
		"renames": func(m *machine, i int) error {
			if i == 0 {
				_, err := m.in.Mkdir(bg, root, "0", 0o755, 1)
				return err
			}
			return m.in.Rename(bg, root, fmt.Sprint(i-1), root, fmt.Sprint(i))
		},
	}
	run := func(t *testing.T, b *netStore, m *machine, fill func(*machine, int) error) {
		b.down.Store(true)
		n := 0
		for ; ; n++ {
			if err := fill(m, n); err != nil {
				wantErr(t, err, ErrFull)
				break
			}
		}
		t.Logf("%d changes", n)
		if n < 1000 {
			t.Error("the log was full too early")
		}
		want := m.seen()
		if m.mem != nil {
			time.Sleep(time.Minute)
			m.crash() // now also with a group on its way
			b.down.Store(false)
			check(t, m.start(&gate{}))
		}
		b.down.Store(false)
		m.flush()
		if s := diff(logTree(t, b), want); s != "" {
			t.Fatal(s)
		}
	}
	for name, fill := range fill {
		if slow > 1 && name != "files" {
			continue
		}
		t.Run(name, func(t *testing.T) {
			bubble(t, func(c *Config) { c.FullWait = -1 }, func(t *testing.T, b *netStore, m *machine) {
				m.mem.set(func() { m.mem.maxBytes, m.mem.maxPayload = 1<<20, 1<<18 })
				m.restart()
				run(t, b, m, fill)
			})
		})
		t.Run("disk "+name, func(t *testing.T) {
			b := newStore(t)
			m := diskMachine(t, b, t.TempDir(), wal.Options{SegmentSize: 256 << 10, MaxBytes: 1 << 20}, &gate{})
			defer m.stop()
			m.in.mu.Lock()
			m.in.cfg.FullWait = time.Second // the disk may be slow
			m.in.mu.Unlock()
			run(t, b, m, fill)
		})
	}
}

// TestConflictFollows has a file open that someone else changes. What is written
// becomes a conflict copy, and everything after that goes to the same copy.
func TestConflictFollows(t *testing.T) {
	for _, packs := range []bool{false, true} {
		t.Run(fmt.Sprint(packs), func(t *testing.T) {
			bubble(t, func(c *Config) {
				if packs {
					c.InlineBytes = 1
				}
				c.MaxAge = time.Second
			}, func(t *testing.T, b *netStore, m *machine) {
				o := newOther(t, b)
				defer o.log.Close(bg)
				m.save(root, "a.txt", []byte("old"))
				m.flush()
				f := m.open(root, "a.txt")
				first := f.Ino()
				o.edit(o.at("a.txt"), "theirs")
				m.write(f, 0, []byte("mine 1"))
				time.Sleep(5 * time.Second)
				m.write(f, 5, []byte("2"))
				mode := uint32(0o600)
				check(t, m.in.SetAttr(bg, f.Ino(), &mode, nil))
				time.Sleep(5 * time.Second)
				m.write(f, 5, []byte("3"))
				check(t, f.Close())
				m.flush()
				e := m.takeEvents()
				if len(e) != 1 || e[0].Kind != Conflict || e[0].Ino != first || e[0].NewIno == first {
					t.Fatalf("%+v", e)
				}
				_, files := logFiles(t, b)
				if len(files) != 2 || string(files["a.txt"]) != "theirs" || string(files[e[0].Name]) != "mine 3" {
					t.Fatalf("%q", files)
				}
				if s := m.lookup(root, e[0].Name); s.Ino != e[0].NewIno || s.Mode != mode {
					t.Errorf("%+v", s)
				}
				if s := diff(m.seen(), logTree(t, b)); s != "" {
					t.Error(s)
				}
			})
		})
	}
}

// Part of a file is changed, and before a restart sees that, someone else has
// changed the file too. Our version is the old content with our part, so that
// content must be in the WAL, also if the WAL knew the file before.
func TestOldContentIsKept(t *testing.T) {
	bubble(t, nil, func(t *testing.T, b *netStore, m *machine) {
		m.save(root, "f", []byte("old content"))
		m.flush()
		m.restart() // forget what was in memory
		o := newOther(t, b)
		defer o.log.Close(bg)

		b.down.Store(true)
		mode := uint32(0o600)
		check(t, m.in.SetAttr(bg, m.lookup(root, "f").Ino, &mode, nil))
		f := m.open(root, "f")
		m.write(f, 0, []byte("NEW"))
		check(t, f.Close())
		m.crash()
		b.down.Store(false)
		o.edit(o.at("f"), "of the other")
		check(t, m.start(&gate{}))
		m.flush()

		_, files := logFiles(t, b)
		var all []string
		for _, data := range files {
			all = append(all, string(data))
		}
		slices.Sort(all)
		if want := []string{"NEW content", "of the other"}; !slices.Equal(all, want) {
			t.Errorf("the log has %q, want %q", all, want)
		}
	})
}

// TestRemoteDelete deletes what someone else has changed, and changes what
// someone else has deleted.
func TestRemoteDelete(t *testing.T) {
	bubble(t, nil, func(t *testing.T, b *netStore, m *machine) {
		o := newOther(t, b)
		defer o.log.Close(bg)
		m.save(root, "a", []byte("a"))
		m.save(root, "b", []byte("b"))
		m.flush()
		f := m.open(root, "b")
		o.edit(o.at("a"), "changed")
		n := o.at("b")
		o.do(&metalog.Remove{Ino: n.Ino, Seen: n.Ver})
		check(t, m.in.Remove(bg, root, "a", false))
		m.write(f, 1, []byte("!"))
		check(t, f.Close())
		m.flush()
		_, files := logFiles(t, b)
		if len(files) != 2 || string(files["a"]) != "changed" || string(files["b"]) != "b!" {
			t.Fatalf("%q", files)
		}
		e := m.takeEvents()
		if len(e) != 2 {
			t.Fatalf("%+v", e)
		}
		for _, e := range e {
			if e.Op == "remove" && (e.Kind != Refused || !errors.Is(e.Err, metalog.ErrChanged)) || e.Op == "write" && e.Kind != Conflict {
				t.Errorf("%+v", e)
			}
		}
	})
}

// TestMerge makes a folder that someone else has made as well. They become one, and
// the caller is told its number.
func TestMerge(t *testing.T) {
	bubble(t, nil, func(t *testing.T, b *netStore, m *machine) {
		o := newOther(t, b)
		defer o.log.Close(bg)
		o.do(&metalog.Create{Inode: metalog.Inode{Ino: metalog.NewIno(), Parent: root, Name: "d", Type: metalog.TypeDir, Mode: 0o755}})
		d := m.mkdir(root, "d")
		m.save(d, "f", []byte("1"))
		time.Sleep(3 * time.Second)
		if e := m.takeEvents(); len(e) == 0 || e[0].Ino != d {
			t.Errorf("%+v", e)
		}
		if d = m.now(d); d != o.at("d").Ino {
			t.Errorf("the caller was not told, it has %d", d)
		}
		m.save(d, "g", []byte("2"))
		if s := m.lookup(root, "d"); s.Ino != d {
			t.Errorf("d is %d, was %d", s.Ino, d)
		}
		wantErr(t, m.in.Remove(bg, root, "d", true), ErrNotEmpty)
		want := m.seen()
		m.flush()
		if s := diff(logTree(t, b), want); s != "" || len(want) != 3 {
			t.Fatal(s, want)
		}
	})
}

// TestKillAt ends the process at every single call it makes for a fixed list of
// changes, before and after the call has its effect, and with a power loss.
func TestKillAt(t *testing.T) {
	t.Parallel()
	for _, power := range []bool{false, true} {
		for _, after := range []bool{false, true} {
			t.Run(fmt.Sprint(power, after), func(t *testing.T) {
				for at, more := 1, true; more; at += slow {
					synctest.Test(t, func(t *testing.T) { more = killAt(t, at, after, power) })
					if t.Failed() {
						t.Fatalf("killed at call %d", at)
					}
				}
			})
		}
	}
}

func killAt(t *testing.T, at int, after, power bool) (more bool) {
	b := newStore(t)
	m := newMachine(t, b, nil)
	defer func() { m.stop() }()
	onlyOneTxn(t, m.mem, func(string) {})
	d := m.mkdir(root, "d")
	m.save(d, "old", noise(1, 400<<10))
	m.save(d, "gone", []byte("gone"))
	m.flush()

	b.down.Store(true) // nothing is sent until all is saved
	m.save(d, "new", []byte("new"))
	f := m.create(d, "tmp")
	m.write(f, 0, noise(2, 300<<10))
	check(t, f.Close())
	check(t, m.in.Rename(bg, d, "tmp", d, "old"))
	check(t, m.in.Remove(bg, d, "gone", false))
	mode := uint32(0o700)
	check(t, m.in.SetAttr(bg, d, &mode, nil))
	f = m.open(d, "old")
	m.write(f, 100, []byte("edit"))
	check(t, f.Close())
	e := m.mkdir(d, "e")
	check(t, m.in.Rename(bg, d, "new", e, "new"))
	check(t, m.in.Sync(bg))
	want := m.seen()

	m.gate.mu.Lock()
	m.gate.killAt, m.gate.after = m.gate.n+at, after
	m.gate.mu.Unlock()
	b.down.Store(false)
	for i := 0; i < 600 && !m.gate.isDead(); i++ {
		time.Sleep(100 * time.Millisecond)
	}
	more = m.gate.isDead()
	m.crash()
	if power {
		m.mem.losePower(rand.New(rand.NewPCG(uint64(at), 5)))
		m.st = newState()
	}
	check(t, m.start(&gate{}))
	if s := diff(m.seen(), want); s != "" {
		t.Errorf("after the restart:\n%s", s)
	}
	m.flush()
	if s := diff(logTree(t, b), want); s != "" {
		t.Errorf("in the log:\n%s", s)
	}
	m.noEvents()
	return more
}

// Between the look at a file and the read of its bytes, these are uploaded and
// released.
func TestReadDuringRelease(t *testing.T) {
	bubble(t, nil, func(t *testing.T, b *netStore, m *machine) {
		f := m.create(root, "f")
		defer f.Close()
		m.write(f, 0, []byte("content"))
		m.mem.set(func() { m.mem.onRead = m.flush })
		if s := string(m.readFile(f)); s != "content" {
			t.Errorf("read %q", s)
		}
		if m.mem.Stats().LiveRecords > 2 {
			t.Error("nothing was released")
		}
	})
}

// content returns the version and content of a file as the State of m has them.
func (m *machine) content(ino uint64) (ver uint64, c metalog.Content) {
	m.t.Helper()
	check(m.t, m.st.View(bg, func(v metalog.View) error {
		n, err := v.Inode(ino)
		if err != nil {
			return err
		}
		p, err := v.Content(ino)
		ver, c = n.Ver, *p
		return err
	}))
	return ver, c
}

// TestOpenBase: a program has read a file, another machine saves a new version,
// and then the program changes a part of what it has read.
func TestOpenBase(t *testing.T) {
	run := func(name string, fn func(t *testing.T, b *netStore, m *machine, o *other, ino, ver uint64, was metalog.Content)) {
		t.Run(name, func(t *testing.T) {
			bubble(t, nil, func(t *testing.T, b *netStore, m *machine) {
				ino := m.save(root, "f", []byte("version 1"))
				m.flush()
				ver, was := m.content(ino)
				o := newOther(t, b)
				defer o.log.Close(bg)
				fn(t, b, m, o, ino, ver, was)
			})
		})
	}
	// edit writes an X over the first byte.
	edit := func(t *testing.T, m *machine, ino, ver uint64, was metalog.Content) {
		t.Helper()
		f, err := m.in.OpenBase(bg, ino, ver, was)
		check(t, err)
		m.write(f, 0, []byte("X"))
		check(t, f.Close())
	}
	in := func(t *testing.T, b *netStore, want ...string) {
		t.Helper()
		have := slices.Sorted(slices.Values(contents(t, b)))
		if !slices.Equal(have, want) {
			t.Errorf("the log has %q, want %q", have, want)
		}
	}
	for _, crash := range []bool{false, true} {
		run(fmt.Sprint("changed, crash ", crash), func(t *testing.T, b *netStore, m *machine, o *other, ino, ver uint64, was metalog.Content) {
			o.edit(o.at("f"), "VERSION 2")
			check(t, m.log.CatchUp(bg))
			b.down.Store(true)
			edit(t, m, ino, ver, was)
			if crash {
				m.crash()
				check(t, m.start(&gate{}))
			}
			f, err := m.in.Open(bg, ino)
			check(t, err)
			if s := m.readFile(f); string(s) != "Xersion 1" {
				t.Errorf("the program sees %q", s)
			}
			check(t, f.Close())
			b.down.Store(false)
			m.flush()
			in(t, b, "VERSION 2", "Xersion 1")
			if e := m.takeEvents(); len(e) != 1 || e[0].Kind != Conflict || e[0].Ino != ino || e[0].NewIno == ino {
				t.Errorf("%+v", e)
			}
		})
	}
	run("not changed", func(t *testing.T, b *netStore, m *machine, o *other, ino, ver uint64, was metalog.Content) {
		edit(t, m, ino, ver, was)
		m.flush()
		in(t, b, "Xersion 1")
		m.noEvents()
	})
	run("nothing read", func(t *testing.T, b *netStore, m *machine, o *other, ino, ver uint64, was metalog.Content) {
		o.edit(o.at("f"), "VERSION 2")
		check(t, m.log.CatchUp(bg))
		edit(t, m, ino, 0, metalog.Content{})
		m.flush()
		in(t, b, "XERSION 2")
		m.noEvents()
	})
	run("newer than the State", func(t *testing.T, b *netStore, m *machine, o *other, ino, ver uint64, was metalog.Content) {
		o.edit(o.at("f"), "VERSION 2")
		n := o.at("f")
		edit(t, m, ino, n.Ver, metalog.NewContent(metalog.InlineChunk([]byte("VERSION 2"))))
		m.flush()
		in(t, b, "XERSION 2")
		m.noEvents()
	})
	run("open here", func(t *testing.T, b *netStore, m *machine, o *other, ino, ver uint64, was metalog.Content) {
		o.edit(o.at("f"), "VERSION 2")
		check(t, m.log.CatchUp(bg))
		f := m.open(root, "f")
		edit(t, m, ino, ver, was)
		if s := m.readFile(f); string(s) != "XERSION 2" {
			t.Errorf("%q", s)
		}
		check(t, f.Close())
	})
	run("only its mode was changed here", func(t *testing.T, b *netStore, m *machine, o *other, ino, ver uint64, was metalog.Content) {
		o.edit(o.at("f"), "VERSION 2")
		check(t, m.log.CatchUp(bg))
		b.down.Store(true)
		mode := uint32(0o600)
		check(t, m.in.SetAttr(bg, ino, &mode, nil))
		edit(t, m, ino, ver, was)
		m.crash()
		b.down.Store(false)
		check(t, m.start(&gate{}))
		m.flush()
		in(t, b, "VERSION 2", "Xersion 1")
	})
	run("gone", func(t *testing.T, b *netStore, m *machine, o *other, ino, ver uint64, was metalog.Content) {
		n := o.at("f")
		o.do(&metalog.Remove{Ino: ino, Seen: n.Ver})
		o.do(&metalog.Create{Inode: metalog.Inode{Ino: metalog.NewIno(), Parent: root, Name: "f", Type: metalog.TypeFile, Ver: 5}})
		check(t, m.log.CatchUp(bg))
		_, err := m.in.OpenBase(bg, ino, ver, was)
		wantErr(t, err, ErrNotExist)
	})
	run("no content", func(t *testing.T, b *netStore, m *machine, o *other, ino, ver uint64, was metalog.Content) {
		_, err := m.in.OpenBase(bg, ino, ver, metalog.Content{Size: was.Size})
		wantErr(t, err, ErrInvalid)
	})
}

// TestOldPackGone: the old content is in a pack that is deleted before it is needed.
func TestOldPackGone(t *testing.T) {
	for _, how := range []string{"deleted", "barred", "forgotten", "deleted, but not known", "forgotten, but not known"} {
		t.Run(how, func(t *testing.T) {
			bubble(t, nil, func(t *testing.T, b *netStore, m *machine) {
				ino := m.save(root, "f", noise(1, 3<<20))
				m.flush()
				ver, was := m.content(ino)
				o := newOther(t, b)
				defer o.log.Close(bg)
				o.edit(o.at("f"), "VERSION 2")
				packs := map[pack.ID]bool{}
				for _, c := range was.Chunks {
					ref, _ := c.Ref()
					packs[ref.Pack] = true
				}
				for id := range packs {
					o.do(&metalog.SetPackState{Pack: id, State: metalog.PackRetiring})
					o.do(&metalog.SetPackState{Pack: id, State: metalog.PackDeleted})
					check(t, b.Backend.Delete(bg, pack.Key(space, id)))
					if how == "barred" {
						o.do(&metalog.SetPackState{Pack: id, State: metalog.PackBarred})
					}
					if strings.HasPrefix(how, "forgotten") {
						o.do(&metalog.ForgetPack{Pack: id})
					}
				}
				known := !strings.HasSuffix(how, "not known")
				if known {
					check(t, m.log.CatchUp(bg))
				}
				f, err := m.in.OpenBase(bg, ino, ver, was)
				check(t, err)
				m.write(f, 5, []byte("a part"))
				check(t, f.Close())
				if !known { // the State says that the pack is there, so it is tried again
					time.Sleep(10 * time.Second)
					m.noEvents()
					check(t, m.log.CatchUp(bg))
				}
				time.Sleep(time.Minute)
				if e := m.takeEvents(); len(e) != 1 || e[0].Kind != Parked || e[0].Op != "write" || !errors.Is(e[0].Err, errDamaged) {
					t.Errorf("%+v", e)
				}
				n := m.reader.bytes.Load()
				if err := m.in.Flush(bg); err == nil {
					t.Error("Flush says that all is uploaded")
				}
				m.save(root, "other", []byte("x"))
				time.Sleep(time.Hour)
				m.noEvents()
				if m.reader.bytes.Load() != n || m.in.Stats().Pending != 1 {
					t.Errorf("%+v", m.in.Stats())
				}
			})
		})
	}
}

// TestOldPackNotGone: the old content cannot be read for a while, and the State
// does not know its pack, or the store is wrong about one that is there. That must
// not park the change.
func TestOldPackNotGone(t *testing.T) {
	for _, how := range []string{"newer base", "newer base, log away", "state lost", "wrong answer"} {
		for _, notFound := range []bool{false, true} { // what the store says
			if (how == "wrong answer" || how == "newer base, log away") && !notFound {
				continue
			}
			t.Run(fmt.Sprintf("%s, not found %v", how, notFound), func(t *testing.T) {
				bubble(t, nil, func(t *testing.T, b *netStore, m *machine) {
					ino := m.save(root, "f", noise(1, 3<<20))
					m.flush()
					ver, was := m.content(ino)
					fail := func() {
						if notFound {
							m.reader.lie.Store(1)                       // the State knows better after CatchUp
							b.down.Store(how == "newer base, log away") // but that fails too
						} else {
							m.reader.fail.Store(true)
							b.down.Store(true)
						}
					}
					switch how {
					case "newer base", "newer base, log away":
						// Another machine has saved f again, and this one has read that, but its
						// State has not heard of it.
						o := newMachine(t, b, nil)
						f := o.open(root, "f")
						o.write(f, 0, noise(2, 3<<20))
						check(t, f.Close())
						o.flush()
						ver, was = o.content(ino)
						o.stop()
						fail()
					case "state lost":
						b.down.Store(true)
						f := m.open(root, "f")
						m.write(f, 5, []byte("a part"))
						check(t, f.Close())
						check(t, m.in.Sync(bg))
						m.crash()
						m.st, m.behind = b.newState(t), true
						b.down.Store(false)
						m.tune = func(c *Config) { c.Reader.(*chunkReader).lie.Store(1) }
						if !notFound {
							m.tune = func(c *Config) { c.Reader.(*chunkReader).fail.Store(true) }
							b.down.Store(true)
						}
						check(t, m.start(&gate{}))
					default:
						fail()
					}
					if how != "state lost" {
						f, err := m.in.OpenBase(bg, ino, ver, was)
						check(t, err)
						m.write(f, 5, []byte("a part"))
						check(t, f.Close())
					}
					time.Sleep(10 * time.Second)
					b.down.Store(false)
					m.reader.fail.Store(false)
					time.Sleep(3 * time.Minute)
					if n := m.reader.lie.Load(); n != 0 {
						t.Error("nothing was read")
					}
					m.noEvents()
					if st := m.in.Stats(); st.Pending != 0 {
						t.Errorf("%+v", st)
					}
					m.flush()
				})
			})
		}
	}
}
