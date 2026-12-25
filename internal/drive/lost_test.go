package drive

import (
	"context"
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
)

func TestFormat(t *testing.T) {
	c := testConfig(newStore(), t.TempDir())
	m := boot(t, c)
	ok(t, m.put("a", "a"))
	m.halt(time.Second)
	file := filepath.Join(c.Dir, formatFile)
	set := func(s string) { ok(t, os.WriteFile(file, []byte(s), 0o600)) }
	set(formatPrefix + "99\n")
	for _, s := range []string{formatPrefix + "99\n", "", "junk"} {
		set(s)
		if _, err := Open(bg, c); !errors.Is(err, ErrOtherVersion) {
			t.Fatalf("%q: %v", s, err)
		}
	}
	ok(t, os.Remove(file)) // as the first build left it
	if err := checkFormat(c.Dir, 2, 2); !errors.Is(err, ErrOtherVersion) || !strings.Contains(err.Error(), "until all is uploaded") {
		t.Fatalf("too old: %v", err)
	}
	m = boot(t, c)
	eq(t, "a", m.mustGet("a"), "a")
	if err := checkFormat(c.Dir, 2, 2); !errors.Is(err, ErrOtherVersion) {
		t.Fatalf("too old, with a mark: %v", err)
	}
	ok(t, checkFormat(t.TempDir(), 2, 2))
}

// TestNothingLost lets machines append words to the same files, make them, and move
// them to new names, while they lose their network, restart and forget what they
// know. Nobody removes or replaces anything, so in the end each word must be
// somewhere.
func TestNothingLost(t *testing.T) {
	rounds := 6
	if testing.Short() {
		rounds = 2
	}
	for seed := range uint64(6) {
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
							end := h.f.n.told // as the kernel does it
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

// TestWriteOverUnseen shows what happens to a program that has read a file, does
// not notice that another machine saves a new version, and writes. Today its write
// is put on top of the new version. It should become a conflict copy that is based
// on what the program has read, unless it has read something since.
func TestWriteOverUnseen(t *testing.T) {
	t.Skip("needs ingest.OpenBase, see the package doc")
	b := newStore()
	o, m := boot(t, testConfig(b, t.TempDir())), boot(t, testConfig(b, t.TempDir()))
	for _, again := range []bool{false, true} {
		name := fmt.Sprint(again)
		ok(t, o.put(name, "version 1"))
		o.flush()
		ok(t, m.ask())
		h, err := m.open(name, Flags{Write: true})
		ok(t, err)
		_, err = readAll(h)
		ok(t, err)
		ok(t, o.put(name, "VERSION 2"))
		o.flush()
		ok(t, m.ask())
		want := "Xersion 1"
		if again {
			s, err := readAll(h)
			ok(t, err)
			eq(t, "read again", s, "VERSION 2")
			want = "XERSION 2"
		}
		_, err = h.WriteAt(bg, []byte("X"), 0)
		ok(t, err)
		s, err := readAll(h)
		ok(t, err)
		eq(t, "the program sees", s, want)
		ok(t, h.Close())
		m.flush()
		n := 0
		for p, s := range m.tree() {
			if strings.HasPrefix(p, name) {
				n++
				if p == name && !again {
					eq(t, p, s, "644 VERSION 2")
				} else {
					eq(t, p, s, "644 "+want)
				}
			}
		}
		if (n == 2) == again {
			t.Fatalf("%d files", n)
		}
	}
}

// TestCloseUploads closes the drive right after a small change of a file whose
// content is only in the store: Close needs the rest of the changed chunk.
func TestCloseUploads(t *testing.T) {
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
