package metalog

import (
	"bytes"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// openPartial opens a Log with a state that has loaded nothing of what m has.
func openPartial(t *testing.T, m *machine) (*Log, *partial) {
	t.Helper()
	m.sync()
	st := newPartial(t, m.st, func() bool { return false })
	l := must[*Log](t)(open(t.Context(), Config{Backend: m.l.b, Space: testSpace, State: st}, func(l *Log) { l.retry = fastRetry }))
	t.Cleanup(func() { _ = l.Close(t.Context()) })
	return l, st
}

func commit(t *testing.T, l *Log, ops ...Op) (Result, error) {
	return l.Commit(t.Context(), Request{ID: TxnID{NewID(), 1}, Ops: ops})
}

// withIno is a new file with a certain number.
func withIno(ino, dir uint64, name string) *Create {
	op := newFile(dir, name, "x")
	op.Inode.Ino = ino
	return op
}

// replays checks that a machine that starts from nothing can read the whole log.
func replays(t *testing.T, m *machine) {
	t.Helper()
	newMachine(t, m.l.b, "new").sync()
}

// TestOwnNumbers: nothing is looked up for the numbers of the Log itself, also if a
// transaction is submitted again. They are forgotten once they are used.
func TestOwnNumbers(t *testing.T) {
	m := newMachine(t, newSpace(t), "A")
	d := newDir(RootIno, "d")
	m.do(d)
	l, st := openPartial(t, m)
	st.loadDir(RootIno)
	st.loadDir(d.Inode.Ino)
	for i := range 300 {
		op := withIno(l.NewIno(), d.Inode.Ino, fmt.Sprint(i))
		must[Result](t)(l.Commit(t.Context(), Request{ID: TxnID{NewID(), 1}, Ops: []Op{op}, Resubmit: i%2 == 0}))
	}
	if st.loads != 0 {
		t.Errorf("%d loads", st.loads)
	}
	// This one becomes an alias.
	dir := newDir(RootIno, "d")
	dir.Inode.Ino = l.NewIno()
	must[Result](t)(commit(t, l, dir))
	if n := len(l.given.newer) + len(l.given.older); n != 0 {
		t.Errorf("%d numbers are remembered after their use", n)
	}
	must[Result](t)(commit(t, l, newFile(RootIno, "by another way", "x")))
	if st.loads != 1 {
		t.Errorf("%d loads for a number that is not from the Log", st.loads)
	}
	m.sync()
	st.loadAll(m.st)
}

// TestNumbersOfOneTransaction: those that have to be looked up are looked up
// together, and only those.
func TestNumbersOfOneTransaction(t *testing.T) {
	m := newMachine(t, newSpace(t), "A")
	m.do(newDir(RootIno, "d"))
	l, st := openPartial(t, m)
	st.loadDir(RootIno)
	var ops []Op
	for i := range 2 * maxMissing {
		ops = append(ops, newFile(RootIno, fmt.Sprint(i), "x"), withIno(l.NewIno(), RootIno, fmt.Sprint("own ", i)))
	}
	must[Result](t)(commit(t, l, ops...))
	if st.loads != 2 || st.inodes != 2*maxMissing {
		t.Errorf("%d inodes in %d loads", st.inodes, st.loads)
	}
}

// TestOwnNumberTaken: somebody else can use a number of this Log if both have a copy
// of the same state folder. This one sees that in a segment, and knows it also
// after its State has unloaded the inode, or jumped to a checkpoint behind it.
func TestOwnNumberTaken(t *testing.T) {
	for _, how := range []string{"known", "unloaded", "jumped"} {
		t.Run(how, func(t *testing.T) {
			m := newMachine(t, newSpace(t), "A")
			d1, d2 := newDir(RootIno, "d1"), newDir(RootIno, "d2")
			m.do(d1, d2)
			l, st := openPartial(t, m)
			st.loadDir(d1.Inode.Ino)
			ino := l.NewIno()
			m.do(withIno(ino, d2.Inode.Ino, "theirs"))
			if how == "jumped" {
				next := newPartial(t, m.st, func() bool { return false })
				check(t, l.enter(t.Context()))
				*st = *next
				l.leave()
				st.loadDir(d1.Inode.Ino)
			}
			check(t, l.CatchUp(t.Context()))
			if how == "unloaded" {
				st.base = m.st.Clone() // a newer checkpoint
				st.unload(d2.Inode.Ino)
			}
			if st.known(ino) != (how == "known") {
				t.Fatal("nothing is tested")
			}
			_, err := commit(t, l, withIno(ino, d1.Inode.Ino, "mine"))
			wantErr(t, err, ErrInodeExists)
			replays(t, m)
		})
	}
}

// TestNumberOfAlias: the number of a folder that was merged with another one leads
// to that. All states know this without loading anything.
func TestNumberOfAlias(t *testing.T) {
	m := newMachine(t, newSpace(t), "A")
	first, second := newDir(RootIno, "d"), newDir(RootIno, "d")
	m.do(first)
	m.do(second)
	_, err := m.try(withIno(second.Inode.Ino, RootIno, "f"))
	wantErr(t, err, ErrInodeExists)
	l, _ := openPartial(t, m)
	_, err = commit(t, l, withIno(second.Inode.Ino, RootIno, "f"))
	wantErr(t, err, ErrInodeExists)
}

// TestNumberOfRemoved: the number of an inode that is gone is free, whether a state
// has seen the removal or finds nothing in the checkpoint.
func TestNumberOfRemoved(t *testing.T) {
	for _, seen := range []bool{false, true} {
		m := newMachine(t, newSpace(t), "A")
		f, d := newFile(RootIno, "f", "x"), newDir(RootIno, "d")
		m.do(f, d)
		var l *Log
		var st *partial
		remove := func() { m.do(&Remove{Ino: f.Inode.Ino, Seen: f.Inode.Ver}, &Remove{Ino: d.Inode.Ino}) }
		if seen {
			l, st = openPartial(t, m)
			remove()
			check(t, l.CatchUp(t.Context()))
		} else {
			remove()
			l, st = openPartial(t, m)
		}
		if st.known(f.Inode.Ino) != seen {
			t.Fatal("nothing is tested")
		}
		again := newDir(RootIno, "now a folder")
		again.Inode.Ino = f.Inode.Ino
		must[Result](t)(commit(t, l, again, withIno(d.Inode.Ino, f.Inode.Ino, "now a file")))
		replays(t, m)
		m.sync()
		st.loadAll(m.st)
	}
}

// TestNumbersAreLimited: numbers that are never used do not pile up.
func TestNumbersAreLimited(t *testing.T) {
	const keep = 100
	g := numbers{keep: keep}
	for ino := uint64(1); ino < 20*keep; ino++ {
		g.add(ino)
		if n := len(g.newer) + len(g.older); n > 2*keep {
			t.Fatalf("%d numbers", n)
		}
		if old := ino - min(ino, keep) + 1; !g.has(old) || !g.has(ino) {
			t.Fatalf("%d or %d is forgotten", old, ino)
		}
		if g.has(ino + 1) {
			t.Fatalf("%d was not handed out", ino+1)
		}
	}
	g.used(&Segment{Txns: []Txn{{Records: []Record{&CreateRecord{Inode{Ino: 20*keep - 1}}, &AliasRecord{Ino: 19 * keep}}}}})
	if len(g.older) != keep-1 || g.has(20*keep-1) || g.has(19*keep) || !g.has(20*keep-2) {
		t.Error("not only the used numbers are forgotten")
	}
	g.clear()
	if g.has(20*keep - 2) {
		t.Error("not forgotten")
	}
}

// TestWhoMakesNumbers finds code that takes the numbers for its Creates from the
// function NewIno. That works, but on a drive that is not fully loaded each of them
// costs a lookup, which is easy to miss.
func TestWhoMakesNumbers(t *testing.T) {
	fine := map[string]string{
		"internal/importer/importer.go": "its state is always complete",
		"internal/ingest/node.go":       "ids that never get into the log",
		"internal/drive/node.go":        "ids that never get into the log",
		"internal/drive/state.go":       "only while there is no log, which refuses it later if it is taken",
	}
	files := 0
	for _, dir := range []string{"internal", "cmd"} {
		root := filepath.Join("..", "..")
		check(t, filepath.WalkDir(filepath.Join(root, dir), func(path string, d fs.DirEntry, err error) error {
			if err != nil || d.IsDir() || !strings.HasSuffix(path, ".go") || strings.HasSuffix(path, "_test.go") {
				return err
			}
			files++
			name := filepath.ToSlash(must[string](t)(filepath.Rel(root, path)))
			if bytes.Contains(must[[]byte](t)(os.ReadFile(path)), []byte("metalog.NewIno")) && fine[name] == "" {
				t.Errorf("%s uses metalog.NewIno: take the number of a new inode from Log.NewIno", name)
			}
			return nil
		}))
	}
	if files < 50 {
		t.Errorf("only %d files: nothing was tested", files)
	}
}
