package drive

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/tejaswankalluri/open-spacefs/internal/ingest"
	"github.com/tejaswankalluri/open-spacefs/internal/metalog"
)

// TestNumberChanges has the number of a file or a folder change between the moment in
// which the drive looks it up and the one in which it uses it. The old number is that of
// somebody else's by then. Whatever the call is, it must be about ours.
func TestNumberChanges(t *testing.T) {
	mode := uint32(0o600)
	type state struct {
		m    *machine
		a    Attr // of x
		top  uint64
		h    *Handle
		want map[string]string
	}
	type mine struct{} // marks the call
	read := func(ctx context.Context, h *Handle) (string, error) {
		b := make([]byte, 100)
		n, err := h.ReadAt(ctx, b, 0)
		if errors.Is(err, io.EOF) {
			err = nil
		}
		return string(b[:n]), err
	}
	content := func(s string) metalog.Content {
		return metalog.NewContent(metalog.InlineChunk([]byte(s)))
	}
	for _, c := range []struct {
		name string
		typ  metalog.FileType
		do   func(ctx context.Context, t *testing.T, s *state) error
	}{
		{"chmod", metalog.TypeFile, func(ctx context.Context, t *testing.T, s *state) error {
			a, err := s.m.SetAttr(ctx, s.a.ID, SetAttr{Mode: &mode})
			eq(t, "mode", a.Mode, mode)
			s.want["x"] = "600 mine"
			return err
		}},
		{"stat", metalog.TypeFile, func(ctx context.Context, t *testing.T, s *state) error {
			a, err := s.m.Stat(ctx, s.a.ID)
			eq(t, "size", a.Size, 4)
			return err
		}},
		{"open and read", metalog.TypeFile, func(ctx context.Context, t *testing.T, s *state) error {
			h, err := s.m.OpenFile(ctx, s.a.ID, Flags{})
			if err != nil {
				return err
			}
			defer h.Close()
			got, err := read(ctx, h)
			eq(t, "content", got, "mine")
			return err
		}},
		{"open and write", metalog.TypeFile, func(ctx context.Context, t *testing.T, s *state) error {
			h, err := s.m.OpenFile(ctx, s.a.ID, Flags{Write: true, WriteOnly: true})
			if err != nil {
				return err
			}
			_, err = h.WriteAt(ctx, []byte("MY"), 0)
			s.want["x"] = "644 MYne"
			return errors.Join(err, h.Close())
		}},
		{"truncate", metalog.TypeFile, func(ctx context.Context, t *testing.T, s *state) error {
			size := int64(2)
			a, err := s.m.SetAttr(ctx, s.a.ID, SetAttr{Size: &size})
			eq(t, "size", a.Size, 2)
			s.want["x"] = "644 mi"
			return err
		}},
		{"read an open file", metalog.TypeFile, func(ctx context.Context, t *testing.T, s *state) error {
			got, err := read(ctx, s.h)
			eq(t, "content", got, "mine")
			return err
		}},
		{"write to an open file", metalog.TypeFile, func(ctx context.Context, t *testing.T, s *state) error {
			_, err := s.h.WriteAt(ctx, []byte("MY"), 0)
			s.want["x"] = "644 MYne"
			return err
		}},
		{"find by name", metalog.TypeFile, func(ctx context.Context, t *testing.T, s *state) error {
			a, err := s.m.Lookup(ctx, s.top, "x")
			if err != nil {
				return err
			}
			got, err := s.m.content(a.ID)
			eq(t, "content", got, "mine")
			return err
		}},
		{"find in a list", metalog.TypeFile, func(ctx context.Context, t *testing.T, s *state) error {
			var ids []uint64
			_, err := s.m.ReadDir(ctx, s.top, "", 10, true, func(e *Entry) bool {
				if e.Name == "x" {
					ids = append(ids, e.ID)
				}
				return true
			})
			eq(t, "entries with this name", len(ids), 1)
			if err != nil {
				return err
			}
			got, err := s.m.content(ids[0])
			eq(t, "content", got, "mine")
			return err
		}},
		{"readlink", metalog.TypeSymlink, func(ctx context.Context, t *testing.T, s *state) error {
			to, err := s.m.Readlink(ctx, s.a.ID)
			eq(t, "target", to, "mine")
			return err
		}},
		{"lookup", metalog.TypeDir, func(ctx context.Context, t *testing.T, s *state) error {
			a, err := s.m.Lookup(ctx, s.a.ID, "a")
			eq(t, "size", a.Size, 4)
			if err != nil {
				return err
			}
			h, err := s.m.OpenFile(ctx, a.ID, Flags{})
			ok(t, err)
			defer h.Close()
			got, err := read(ctx, h)
			eq(t, "content", got, "mine")
			return err
		}},
		{"list", metalog.TypeDir, func(ctx context.Context, t *testing.T, s *state) error {
			var names []string
			_, err := s.m.ReadDir(ctx, s.a.ID, "", 10, true, func(e *Entry) bool {
				names = append(names, fmt.Sprint(e.Name, " ", e.Attr.Size))
				return true
			})
			eq(t, "entries", strings.Join(names, ", "), "a 4")
			return err
		}},
		{"create", metalog.TypeDir, func(ctx context.Context, t *testing.T, s *state) error {
			_, h, err := s.m.Create(ctx, s.a.ID, "new", 0o644, Flags{Excl: true})
			if err != nil {
				return err
			}
			s.want["x/new"] = "644 new"
			_, err = h.WriteAt(ctx, []byte("new"), 0)
			return errors.Join(err, h.Close())
		}},
		{"mkdir", metalog.TypeDir, func(ctx context.Context, t *testing.T, s *state) error {
			_, err := s.m.Mkdir(ctx, s.a.ID, "new", 0o755)
			s.want["x/new/"] = "755"
			return err
		}},
		{"symlink", metalog.TypeDir, func(ctx context.Context, t *testing.T, s *state) error {
			_, err := s.m.Symlink(ctx, s.a.ID, "new", "to")
			s.want["x/new"] = "link to"
			return err
		}},
		{"remove", metalog.TypeDir, func(ctx context.Context, t *testing.T, s *state) error {
			delete(s.want, "x/a")
			return s.m.Remove(ctx, s.a.ID, "a", false)
		}},
		{"rename from", metalog.TypeDir, func(ctx context.Context, t *testing.T, s *state) error {
			delete(s.want, "x/a")
			s.want["moved"] = "644 mine"
			return s.m.Rename(ctx, s.a.ID, "a", s.top, "moved")
		}},
		{"rename to", metalog.TypeDir, func(ctx context.Context, t *testing.T, s *state) error {
			delete(s.want, "other")
			s.want["x/a"] = "644 other"
			return s.m.Rename(ctx, s.top, "other", s.a.ID, "a")
		}},
	} {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			watchdog(t, time.Minute)
			b := newStore()
			f := &noCommit{Backend: b}
			m := boot(t, testConfig(f, t.TempDir()))
			m.others = true
			s := &state{m: m, top: RootID, want: map[string]string{"other": "644 other"}}
			ok(t, m.put("other", "other"))
			m.flush()
			m.settled()
			f.down.Store(true)
			theirs := metalog.Inode{Parent: metalog.RootIno, Name: "taken", Type: c.typ, Mode: 0o644, Mtime: 1}
			var err error
			switch c.typ {
			case metalog.TypeFile:
				ok(t, m.put("x", "mine"))
				s.want["x"], s.want["taken"] = "644 mine", "644 their file"
				theirs.Ver, theirs.Content = metalog.NewVersion(), content("their file")
			case metalog.TypeSymlink:
				_, err = m.Symlink(bg, RootID, "x", "mine")
				ok(t, err)
				s.want["x"], s.want["taken"] = "link mine", "link their target"
				theirs.Target, theirs.Mode = "their target", 0o777
			case metalog.TypeDir:
				ok(t, m.mkdir("x"))
				ok(t, m.put("x/a", "mine"))
				s.want["x/"], s.want["x/a"] = "755", "644 mine"
				s.want["taken/"], s.want["taken/a"] = "755", "644 their file"
				theirs.Mode = 0o755
			}
			s.a, err = m.Resolve(bg, "x")
			ok(t, err)
			m.Drive.mu.Lock()
			n := m.ids[s.a.ID]
			theirs.Ino = n.ino
			m.Drive.mu.Unlock()
			if strings.Contains(c.name, "an open file") {
				s.h, err = m.OpenFile(bg, s.a.ID, Flags{Write: true, WriteOnly: strings.HasPrefix(c.name, "write")})
				ok(t, err)
				defer s.h.Close()
			}
			m.reopen() // whoever has it open has to look where it is

			ops := []metalog.Op{&metalog.Create{Inode: theirs}}
			if c.typ == metalog.TypeDir {
				ops = append(ops, &metalog.Create{Inode: metalog.Inode{
					Ino: metalog.NewIno(), Parent: theirs.Ino, Name: "a", Type: metalog.TypeFile, Mode: 0o644, Mtime: 1, Ver: metalog.NewVersion(), Content: content("their file"),
				}})
			}

			reads := 0
			change := func(ctx context.Context, of *node) {
				if ctx.Value(mine{}) == nil || of != n && !(of == nil && strings.HasPrefix(c.name, "find")) {
					return
				}
				if reads++; reads > 1 || m.ino(n) != theirs.Ino {
					return
				}
				l, err := metalog.Open(bg, metalog.Config{Backend: b, Space: "s", State: metalog.NewMemState()})
				ok(t, err)
				_, err = l.Commit(bg, metalog.Request{ID: metalog.TxnID{Stream: metalog.NewID(), N: 1}, Ops: ops})
				ok(t, err)
				ok(t, l.Close(bg))
				e := m.engine()
				was := e.ing.Numbers()
				f.down.Store(false)
				ctx, cancel := context.WithTimeout(bg, 20*time.Second)
				defer cancel()
				ok(t, m.Flush(ctx)) // connects, too
				for m.ino(n) == theirs.Ino || e.ing.Numbers() == was {
					if ctx.Err() != nil {
						t.Error("it keeps its number")
						return
					}
					time.Sleep(time.Millisecond)
				}
				if _, err := e.names().ns.Stat(bg, theirs.Ino); err != nil {
					t.Errorf("the old number: %v", err)
				}
			}
			m.numberRead.Store(&change)
			ok(t, c.do(context.WithValue(bg, mine{}, true), t, s))
			m.numberRead.Store(nil)
			if reads < 2 {
				t.Errorf("the number was looked up %d times", reads)
			}
			m.flush()
			o := boot(t, testConfig(b, t.TempDir()))
			for _, x := range []*machine{m, o} {
				if d := diffTrees(x.tree(), s.want); d != "" {
					t.Errorf("%s", d)
				}
			}
			eq(t, "events for the user", len(m.events), 0)
		})
	}
}

func (m *machine) content(id uint64) (string, error) {
	h, err := m.OpenFile(bg, id, Flags{})
	if err != nil {
		return "", err
	}
	defer h.Close()
	return readAll(h)
}

// TestNumbersNeverRest has the number change each time. A call must end all the same.
func TestNumbersNeverRest(t *testing.T) {
	m := boot(t, testConfig(newStore(), t.TempDir()))
	ok(t, m.put("x", "x"))
	calls := 0
	err := m.do(bg, func(ctx context.Context, e *engine) error {
		calls++
		m.moves.Add(1)
		_, err := e.names().Stat(ctx, metalog.RootIno)
		return err
	})
	if !errors.Is(err, ingest.ErrNumbers) || Errno(err) != syscall.ESTALE {
		t.Fatal(err)
	}
	eq(t, "calls", calls, maxMoves+1)
}

// TestNumbersNotForgotten looks for calls that go past the checks, and tries one.
func TestNumbersNotForgotten(t *testing.T) {
	m := boot(t, testConfig(newStore(), t.TempDir()))
	e := m.engine()
	if _, err := e.ing.Stat(bg, metalog.RootIno); !errors.Is(err, ingest.ErrNoNumbers) {
		t.Errorf("ingest: %v", err)
	}
	if _, err := e.names().Stat(bg, metalog.RootIno); !errors.Is(err, ingest.ErrNoNumbers) {
		t.Errorf("namespace: %v", err)
	}
	past := regexp.MustCompile(`\.(ns|db)\.(Lookup|Stat|Inode|ReadDir)\(`)
	files, err := filepath.Glob("*.go")
	ok(t, err)
	for _, f := range files {
		if strings.HasSuffix(f, "_test.go") || f == "numbers.go" {
			continue
		}
		b, err := os.ReadFile(f)
		ok(t, err)
		if s := past.Find(b); s != nil {
			t.Errorf("%s calls %s) and not names()", f, s)
		}
	}
}
