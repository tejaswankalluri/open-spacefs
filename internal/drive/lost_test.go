package drive

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"math/rand/v2"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/tejaswankalluri/open-spacefs/internal/ingest"
)

func TestFormat(t *testing.T) {
	c := testConfig(newStore(), t.TempDir())
	m := boot(t, c)
	ok(t, m.put("a", "a"))
	m.halt(time.Second)
	m = boot(t, c)
	eq(t, "a", m.mustGet("a"), "a")
	m.halt(time.Second)

	file := filepath.Join(c.Dir, formatFile)
	all := func() string {
		var s strings.Builder
		ok(t, filepath.WalkDir(c.Dir, func(p string, e os.DirEntry, err error) error {
			if err != nil || e.IsDir() {
				return err
			}
			b, err := os.ReadFile(p)
			i, _ := e.Info()
			fmt.Fprintf(&s, "%s %v %x\n", p, i.ModTime(), sha256.Sum256(b))
			return err
		}))
		return s.String()
	}
	for _, x := range []struct{ mark, says string }{
		{formatPrefix + "99\n", "use a newer build"},
		{"", "not readable"},
		{"junk", "not readable"},
		{formatPrefix + "1\n", "until all is uploaded"},
		{"none", "until all is uploaded"}, // as the first build left it
	} {
		if x.mark == "none" {
			ok(t, os.Remove(file))
		} else {
			ok(t, os.WriteFile(file, []byte(x.mark), 0o600))
		}
		before := all()
		_, err := Open(bg, c)
		if !errors.Is(err, ErrOtherVersion) || !strings.Contains(err.Error(), c.Dir) || !strings.Contains(err.Error(), x.says) {
			t.Fatalf("%q: %v", x.mark, err)
		}
		if all() != before {
			t.Fatalf("%q: the folder was changed", x.mark)
		}
	}
	ok(t, checkFormat(t.TempDir(), 3, 3))
}

// TestNothingLost lets machines append words to the same files, make them, and move
// them to new names, while they lose their network, restart and forget what they
// know. Nobody removes or replaces anything, so in the end each word must be
// somewhere.
func TestNothingLost(t *testing.T) {
	rounds := few(6, 2)
	for seed := range uint64(few(6, 3)) {
		t.Run(fmt.Sprint(seed), func(t *testing.T) {
			t.Parallel()
			b := newStore()
			nets := make([]*flaky, 3)
			ms := make([]*machine, 3)
			for i := range ms {
				nets[i] = &flaky{Backend: b}
				c := testConfig(nets[i], t.TempDir())
				c.Host = fmt.Sprint("host", i)
				if seed%2 == 1 {
					c = often(c)
				}
				ms[i] = boot(t, c)
			}
			ok(t, ms[0].mkdir("sub"))
			ms[0].flush()
			for _, m := range ms {
				ok(t, m.ask())
			}
			var mu sync.Mutex
			var words []string
			act := func(i, round int) error {
				r := rand.New(rand.NewPCG(seed, uint64(round*10+i)))
				m := ms[i]
				var open []*Handle
				defer func() {
					for _, h := range open {
						_ = h.Close()
					}
				}()
				for n := range 40 {
					p := string(rune('a' + r.IntN(4)))
					if r.IntN(2) == 0 {
						p = "sub/" + p
					}
					word := fmt.Sprintf("<%d.%d.%d>", round, i, n)
					var err error
					switch r.IntN(10) {
					case 0:
						nets[i].down.Store(!nets[i].down.Load())
					case 1:
						err = m.rename(p, p+word)
					case 2:
						if r.IntN(2) == 0 {
							m = m.again()
							ms[i] = m
							open = nil
						}
					default:
						var h *Handle
						if len(open) > 0 && r.IntN(3) == 0 {
							h = open[r.IntN(len(open))]
						} else {
							err = m.dir(p, func(dir uint64, name string) error {
								a, x, err := m.Create(bg, dir, name, 0o644, Flags{Append: true})
								if err == nil {
									h = x
									m.Forget(a.ID, 1)
									open = append(open, h)
								}
								return err
							})
						}
						if err == nil {
							m.Drive.mu.Lock()
							// As the kernel does it, which may have ignored an answer.
							ends := append([]int64{h.f.n.told}, h.f.n.olds...)
							end := ends[r.IntN(len(ends))]
							m.Drive.mu.Unlock()
							if _, err = h.WriteAt(bg, []byte(word), end); err == nil {
								mu.Lock()
								words = append(words, word)
								mu.Unlock()
							}
						}
					}
					if err != nil && Errno(err) != syscall.ENOENT && !(nets[i].down.Load() && Errno(err) == syscall.EIO) {
						return fmt.Errorf("machine %d, %s: %w", i, word, err)
					}
					if r.IntN(8) == 0 {
						time.Sleep(time.Duration(r.IntN(40)) * time.Millisecond)
					}
				}
				return nil
			}
			for round := range rounds {
				var wg sync.WaitGroup
				for i := range ms {
					wg.Go(func() {
						if err := act(i, round); err != nil {
							t.Error(err)
						}
					})
				}
				wg.Wait()
				if t.Failed() {
					return
				}
				for i := range ms {
					nets[i].down.Store(false)
				}
				for range 2 {
					for _, m := range ms {
						eventually(t, "connected", func() error {
							if !m.Status(bg).Connected {
								return errors.New("no")
							}
							return nil
						})
						m.flush()
					}
				}
				var first map[string]string
				for i, m := range ms {
					ok(t, m.ask())
					tree := m.tree()
					if i == 0 {
						first = tree
					} else if d := diffTrees(first, tree); d != "" {
						t.Fatalf("round %d: machines 0 and %d differ:\n%s", round, i, d)
					}
				}
				var all strings.Builder
				for _, s := range first {
					all.WriteString(s)
				}
				lost := 0
				for _, w := range words {
					if !strings.Contains(all.String(), w) {
						if lost++; lost < 5 {
							t.Errorf("round %d: %s is lost", round, w)
						}
					}
				}
				if lost > 0 {
					t.Fatalf("%d of %d words are lost", lost, len(words))
				}
			}
		})
	}
}

// TestWriteOverUnseen has a program that has read a file, does not notice that
// another machine saves a new version, and writes. Its write must become a conflict
// copy that is based on what it has read, unless it has read something since.
func TestWriteOverUnseen(t *testing.T) {
	t.Parallel()
	const theirs = "644 VERSION 2"
	write := func(t *testing.T, h *Handle, s string, off int64) {
		t.Helper()
		_, err := h.WriteAt(bg, []byte(s), off)
		ok(t, err)
	}
	sees := func(t *testing.T, h *Handle, want string) {
		t.Helper()
		s, err := readAll(h)
		ok(t, err)
		eq(t, "the program sees", s, want)
	}
	rw, app := Flags{Write: true}, Flags{Write: true, Append: true}
	for _, c := range []struct {
		name   string
		flags  Flags // of the second handle; the first is for reading and writing
		do     func(t *testing.T, m *machine, a, b *Handle)
		x      string // what is in the file in the end
		copied string // and in the copy, "" for none
	}{
		{"write", rw, func(t *testing.T, m *machine, a, b *Handle) {
			write(t, a, "X", 0)
			sees(t, a, "Xersion 1")
		}, theirs, "644 Xersion 1"},
		{"read again", rw, func(t *testing.T, m *machine, a, b *Handle) {
			sees(t, a, "VERSION 2")
			write(t, a, "X", 0)
			sees(t, a, "XERSION 2")
		}, "644 XERSION 2", ""},
		{"goes on with the copy", rw, func(t *testing.T, m *machine, a, b *Handle) {
			write(t, a, "X", 0)
			ok(t, a.Sync(bg))
			sees(t, a, "Xersion 1")
			m.flush()
			m.settled() // nothing is local any more
			sees(t, a, "Xersion 1")
			write(t, a, "Y", 1)
			ok(t, a.Sync(bg))
			sees(t, a, "XYrsion 1")
			m.flush()
			write(t, a, "Z", 2)
			sees(t, a, "XYZsion 1")
			m.flush()
			m.settled()
			write(t, a, "!", 9)
			sees(t, a, "XYZsion 1!")
		}, theirs, "644 XYZsion 1!"},
		{"open twice", rw, func(t *testing.T, m *machine, a, b *Handle) {
			write(t, a, "X", 0)
			write(t, b, "Y", 1)
			m.flush()
			m.settled()
			sees(t, b, "XYrsion 1")
			write(t, b, "Z", 2)
			m.flush()
			write(t, a, "A", 3)
			sees(t, a, "XYZAion 1")
			sees(t, b, "XYZAion 1")
		}, theirs, "644 XYZAion 1"},
		{"append", app, func(t *testing.T, m *machine, a, b *Handle) {
			write(t, b, " more", 9)
		}, theirs + " more", ""},
		{"write only", Flags{Write: true, WriteOnly: true}, func(t *testing.T, m *machine, a, b *Handle) {
			write(t, b, "X", 0)
		}, "644 XERSION 2", ""},
		{"a page through write only", Flags{Write: true, WriteOnly: true}, func(t *testing.T, m *machine, a, b *Handle) {
			_, err := b.WriteBack(bg, []byte("X"), 0)
			ok(t, err)
			sees(t, a, "Xersion 1")
		}, theirs, "644 Xersion 1"},
		{"append, then write", app, func(t *testing.T, m *machine, a, b *Handle) {
			write(t, b, " more", 9)
			_, err := a.WriteAt(bg, []byte("X"), 0) // the file is based on theirs now
			eq(t, "write", Errno(err), syscall.ESTALE)
			m.flush()
			m.settled()
			write(t, a, "X", 0)
		}, theirs + " more", "644 Xersion 1"},
		{"truncate by name, then write", rw, func(t *testing.T, m *machine, a, b *Handle) {
			n := int64(0)
			_, err := m.SetAttr(bg, a.ID(), SetAttr{Size: &n})
			ok(t, err)
			write(t, a, "X", 0) // nothing is left that could be mixed
		}, "644 X", ""},
		{"truncate", rw, func(t *testing.T, m *machine, a, b *Handle) {
			ok(t, a.Truncate(bg, 3))
			sees(t, a, "ver")
		}, theirs, "644 ver"},
		{"truncate by name", rw, func(t *testing.T, m *machine, a, b *Handle) {
			n := int64(3)
			_, err := m.SetAttr(bg, a.ID(), SetAttr{Size: &n})
			ok(t, err)
			sees(t, a, "VER")
		}, "644 VER", ""},
	} {
		t.Run(c.name, func(t *testing.T) {
			b := newStore()
			o, m := boot(t, testConfig(b, t.TempDir())), boot(t, testConfig(b, t.TempDir()))
			ok(t, o.put("x", "version 1"))
			o.flush()
			ok(t, m.ask())
			h, err := m.open("x", rw)
			ok(t, err)
			h2, err := m.open("x", c.flags)
			ok(t, err)
			sees(t, h, "version 1")
			if !c.flags.WriteOnly {
				sees(t, h2, "version 1")
			}
			ok(t, o.put("x", "VERSION 2"))
			o.flush()
			ok(t, m.ask())
			c.do(t, m, h, h2)
			ok(t, h.Close())
			ok(t, h2.Close())
			m.flush()
			m.atRest()
			ok(t, o.ask())
			for _, m := range []*machine{m, o} {
				tree, copied := m.tree(), ""
				eq(t, "x", tree["x"], c.x)
				delete(tree, "x")
				for _, s := range tree {
					copied = s
				}
				if copied != c.copied || len(tree) > 1 {
					t.Fatalf("copies: %v, want %q", tree, c.copied)
				}
			}
			n := 0
			for _, ev := range m.events {
				if ev.Kind == ingest.Conflict {
					n++
				}
			}
			if n > 1 || (n == 1) != (c.copied != "") {
				t.Errorf("%d events of a conflict", n)
			}
		})
	}
}

// TestCloseUploads closes the drive right after a small change of a file whose
// content is only in the store: Close needs the rest of the changed chunk.
func TestCloseUploads(t *testing.T) {
	t.Parallel()
	b := newStore()
	m := boot(t, testConfig(b, t.TempDir()))
	old := strings.Repeat("0123456789abcdef", 1<<16)
	ok(t, m.put("f", old))
	m.flush()
	m.halt(10 * time.Second)
	for i := range 5 { // each has another state, in which nothing is cached
		m = boot(t, testConfig(b, t.TempDir()))
		h, err := m.open("f", Flags{Write: true})
		ok(t, err)
		at := 1000 * (i + 1)
		_, err = h.WriteAt(context.Background(), []byte("new"), int64(at))
		ok(t, err)
		ok(t, h.Close())
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		ok(t, m.Close(ctx))
		cancel()
		old = old[:at] + "new" + old[at+3:]
	}
	eq(t, "f", boot(t, testConfig(b, t.TempDir())).mustGet("f") == old, true)
}
