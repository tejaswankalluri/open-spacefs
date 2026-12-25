package drive

import (
	"context"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/tejaswankalluri/open-spacefs/internal/ingest"
	"github.com/tejaswankalluri/open-spacefs/internal/metalog"
	"github.com/tejaswankalluri/open-spacefs/internal/store"
)

// justBefore is a store that runs a function once, before it takes the next segment.
type justBefore struct {
	store.Backend
	fn atomic.Pointer[func()]
}

func (j *justBefore) PutIfAbsent(ctx context.Context, key string, body []byte) (string, error) {
	if strings.Contains(key, "/log/") {
		if fn := j.fn.Swap(nil); fn != nil {
			(*fn)()
		}
	}
	return j.Backend.PutIfAbsent(ctx, key, body)
}

// TestNewNumberTaken makes something new and changes it at once, so that both go up
// together. Just before that somebody else takes its number. What refers to it must not
// go into what is theirs.
func TestNewNumberTaken(t *testing.T) {
	type result map[string]string
	for _, c := range []struct {
		name string
		typ  metalog.FileType
		do   func(t *testing.T, m *machine, want result)
	}{
		{"new file in it", metalog.TypeDir, func(t *testing.T, m *machine, want result) {
			ok(t, m.put("x/a", "mine"))
			want["x/a"] = "644 mine"
		}},
		{"new file in it with a name of its own", metalog.TypeDir, func(t *testing.T, m *machine, want result) {
			ok(t, m.put("x/b", "mine"))
			want["x/b"] = "644 mine"
		}},
		{"new folder in it", metalog.TypeDir, func(t *testing.T, m *machine, want result) {
			ok(t, m.mkdir("x/b"))
			ok(t, m.put("x/b/c", "mine"))
			want["x/b/"], want["x/b/c"] = "755", "644 mine"
		}},
		{"rename into it", metalog.TypeDir, func(t *testing.T, m *machine, want result) {
			ok(t, m.rename("other", "x/a"))
			delete(want, "other")
			want["x/a"] = "644 other"
		}},
		{"another name for it", metalog.TypeDir, func(t *testing.T, m *machine, want result) {
			ok(t, m.rename("x", "y"))
			delete(want, "x/")
			want["y/"] = "755"
		}},
		{"content", metalog.TypeFile, func(t *testing.T, m *machine, want result) {
			ok(t, m.put("x", "mine"))
			want["x"] = "644 mine"
		}},
		{"mode", metalog.TypeFile, func(t *testing.T, m *machine, want result) {
			a, err := m.Resolve(bg, "x")
			ok(t, err)
			mode := uint32(0o600)
			_, err = m.SetAttr(bg, a.ID, SetAttr{Mode: &mode})
			ok(t, err)
			want["x"] = "600 "
		}},
		{"rename", metalog.TypeFile, func(t *testing.T, m *machine, want result) {
			ok(t, m.rename("x", "y"))
			delete(want, "x")
			want["y"] = "644 "
		}},
	} {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			b := newStore()
			j := &justBefore{Backend: b}
			f := &noCommit{Backend: j}
			cfg := testConfig(f, t.TempDir())
			cfg.Ingest = func(i *ingest.Config) {
				i.Interval, i.Linger, i.CreditEvery = 300*time.Millisecond, 2*time.Millisecond, -1
			}
			m := boot(t, cfg)
			m.others = true
			ok(t, m.put("other", "other"))
			m.flush()
			m.settled()
			f.down.Store(true) // until they are ready to take the number
			want := result{"other": "644 other", "taken/": "755", "taken/a": "644 theirs"}
			if c.typ == metalog.TypeDir {
				ok(t, m.mkdir("x"))
				want["x/"] = "755"
			} else {
				ok(t, m.put("x", ""))
				want["x"] = "644 "
				want["taken"] = "644 theirs"
				delete(want, "taken/")
				delete(want, "taken/a")
			}
			a, err := m.Resolve(bg, "x")
			ok(t, err)
			file := metalog.Inode{Ino: m.ino(m.ids[a.ID]), Parent: metalog.RootIno, Name: "taken", Type: metalog.TypeFile, Mode: 0o644, Mtime: 1,
				Ver: metalog.NewVersion(), Content: metalog.NewContent(metalog.InlineChunk([]byte("theirs")))}
			ops := []metalog.Op{&metalog.Create{Inode: file}}
			if c.typ == metalog.TypeDir {
				dir := metalog.Inode{Ino: file.Ino, Parent: metalog.RootIno, Name: "taken", Type: metalog.TypeDir, Mode: 0o755, Mtime: 1}
				file.Ino, file.Parent, file.Name = metalog.NewIno(), dir.Ino, "a"
				ops = []metalog.Op{&metalog.Create{Inode: dir}, &metalog.Create{Inode: file}}
			}
			taken := false
			take := func() {
				l, err := metalog.Open(bg, metalog.Config{Backend: b, Space: "s", State: metalog.NewMemState()})
				if err == nil {
					_, err = l.Commit(bg, metalog.Request{ID: metalog.TxnID{Stream: metalog.NewID(), N: 1}, Ops: ops})
				}
				if err != nil {
					t.Error(err)
				}
				_ = l.Close(bg)
				taken = true
			}
			j.fn.Store(&take)
			c.do(t, m, want)
			f.down.Store(false)
			m.flush()
			eq(t, "taken in time", taken, true)
			o := boot(t, testConfig(b, t.TempDir()))
			for _, x := range []*machine{m, o} {
				if d := diffTrees(x.tree(), want); d != "" {
					t.Errorf("%s", d)
				}
			}
			eq(t, "events for the user", len(m.events), 0)
		})
	}
}

// TestNewFolderTaken lists a new folder while another machine has one with its number in the
// log already. Nothing of theirs may show in ours, nor may their name lead to ours.
func TestNewFolderTaken(t *testing.T) {
	b := newStore()
	f := &noCommit{Backend: b}
	m := boot(t, testConfig(f, t.TempDir()))
	m.others = true
	f.down.Store(true)
	ok(t, m.mkdir("x"))
	ok(t, m.put("x/a", "mine"))
	x, err := m.Resolve(bg, "x")
	ok(t, err)
	m.Drive.mu.Lock()
	ino := m.ids[x.ID].ino
	m.Drive.mu.Unlock()
	l, err := metalog.Open(bg, metalog.Config{Backend: b, Space: "s", State: metalog.NewMemState()})
	ok(t, err)
	file := metalog.Inode{
		Ino: metalog.NewIno(), Parent: ino, Name: "theirs", Type: metalog.TypeFile, Mode: 0o644, Mtime: 1,
		Ver: metalog.NewVersion(), Content: metalog.NewContent(metalog.InlineChunk([]byte("theirs"))),
	}
	_, err = l.Commit(bg, metalog.Request{ID: metalog.TxnID{Stream: metalog.NewID(), N: 1}, Ops: []metalog.Op{
		&metalog.Create{Inode: metalog.Inode{Ino: ino, Parent: metalog.RootIno, Name: "taken", Type: metalog.TypeDir, Mode: 0o755, Mtime: 1}},
		&metalog.Create{Inode: file},
	}})
	ok(t, err)
	ok(t, l.Close(bg))
	list := func(id uint64) string {
		var names []string
		_, err := m.ReadDir(bg, id, "", 100, false, func(e *Entry) bool {
			names = append(names, e.Name)
			return true
		})
		ok(t, err)
		return strings.Join(names, " ")
	}
	ok(t, m.ask())
	e := m.engine()
	if _, err := e.names().ns.Stat(bg, ino); err != nil {
		t.Fatalf("theirs did not come: %v", err)
	}
	eq(t, "ours", list(x.ID), "a")
	if a, err := m.Resolve(bg, "taken"); err == nil && a.ID == x.ID {
		t.Error("their name leads to our folder")
	}
	if _, err := m.Resolve(bg, "x/theirs"); !isGone(err) {
		t.Errorf("their file in our folder: %v", err)
	}
	f.down.Store(false)
	m.flush()
	m.settled()
	want := map[string]string{"x/": "755", "x/a": "644 mine", "taken/": "755", "taken/theirs": "644 theirs"}
	for _, m := range []*machine{m, boot(t, testConfig(b, t.TempDir()))} {
		if d := diffTrees(m.tree(), want); d != "" {
			t.Error(d)
		}
	}
}
