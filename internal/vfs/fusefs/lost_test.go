//go:build linux

package fusefs

import (
	"errors"
	"fmt"
	"io/fs"
	"math/rand/v2"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/tejaswankalluri/open-spacefs/internal/checkpoint"
	"github.com/tejaswankalluri/open-spacefs/internal/drive"
)

// contents returns all files with their content.
func (m *mount) contents() (map[string]string, error) {
	out := map[string]string{}
	err := filepath.WalkDir(m.dir, func(p string, e fs.DirEntry, err error) error {
		if err != nil || e.IsDir() {
			return err
		}
		b, err := os.ReadFile(p)
		out[strings.TrimPrefix(p, m.dir)] = string(b)
		return err
	})
	return out, err
}

// TestNothingLost is like the one in package drive, but with real programs' calls:
// three mounts append words to the same files, also through files that stay open,
// and rename them, while the network of each comes and goes.
func TestNothingLost(t *testing.T) {
	rounds := few(4, 1)
	b := newStore()
	var ms []*mount
	var nets []*cable
	for i := range 3 {
		c := &cable{Backend: b}
		nets = append(nets, c)
		ms = append(ms, start(t, c, t.TempDir(), tune{drive: func(c *drive.Config) {
			c.Host = fmt.Sprint("host", i)
			c.StartWait = time.Second
			c.Policy = checkpoint.Policy{Segments: 8, Backlog: 8, Records: 1 << 30, IdleSegments: 4, Spread: 20 * time.Millisecond}
			c.Upkeep = 50 * time.Millisecond
		}}))
	}
	ok(t, os.Mkdir(ms[0].path("sub"), 0o755))
	ms[0].flush()
	for _, m := range ms {
		within(t, "sub", func() error { _, err := os.Stat(m.path("sub")); return err })
	}
	var mu sync.Mutex
	var words []string
	act := func(i, round int) error {
		r := rand.New(rand.NewPCG(uint64(i), uint64(round)))
		m := ms[i]
		var open []*os.File
		defer func() {
			for _, f := range open {
				_ = f.Close()
			}
		}()
		for n := range 80 {
			p := string(rune('a' + r.IntN(4)))
			if r.IntN(2) == 0 {
				p = "sub/" + p
			}
			word := fmt.Sprintf("<%d.%d.%d>", round, i, n)
			var err error
			switch r.IntN(10) {
			case 0:
				nets[i].cut.Store(!nets[i].cut.Load())
			case 1:
				err = os.Rename(m.path(p), m.path(p+word))
			default:
				var f *os.File
				if len(open) > 0 && r.IntN(3) == 0 {
					f = open[r.IntN(len(open))]
				} else if f, err = os.OpenFile(m.path(p), os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0o644); err == nil {
					open = append(open, f)
				}
				if err == nil {
					if _, err = f.WriteString(word); err == nil {
						mu.Lock()
						words = append(words, word)
						mu.Unlock()
					}
				}
			}
			offline := nets[i].cut.Load() && errors.Is(err, syscall.EIO)
			if err != nil && !errors.Is(err, os.ErrNotExist) && !errors.Is(err, syscall.ESTALE) && !offline {
				return fmt.Errorf("mount %d, %s: %w", i, word, err)
			}
			if r.IntN(6) == 0 {
				time.Sleep(time.Duration(r.IntN(60)) * time.Millisecond)
			}
		}
		return nil
	}
	for round := range rounds {
		var stop []func()
		for _, m := range ms {
			stop = append(stop, m.lister("."), m.lister("sub"))
		}
		var wg sync.WaitGroup
		for i := range ms {
			wg.Go(func() {
				if err := act(i, round); err != nil {
					t.Error(err)
				}
			})
		}
		wg.Wait()
		for _, s := range stop {
			s()
		}
		if t.Failed() {
			return
		}
		for _, n := range nets {
			n.cut.Store(false)
		}
		for range 2 {
			for _, m := range ms {
				m.flush()
			}
		}
		// All kernels have to show the same, without any further help.
		within(t, fmt.Sprint("round ", round), func() error {
			first, err := ms[0].contents()
			if err != nil {
				return err
			}
			for i, m := range ms[1:] {
				tree, err := m.contents()
				if err != nil {
					return err
				}
				if len(tree) != len(first) {
					return fmt.Errorf("mount 0 has %d files, %d has %d", len(first), i+1, len(tree))
				}
				for p, s := range first {
					if tree[p] != s {
						return fmt.Errorf("%s: mount 0 has %.200q, %d has %.200q", p, s, i+1, tree[p])
					}
				}
			}
			all := ""
			for _, s := range first {
				if strings.Contains(s, "\x00") {
					return fmt.Errorf("zeros in %.200q", s)
				}
				all += s
			}
			for _, w := range words {
				if !strings.Contains(all, w) {
					return fmt.Errorf("%s is lost", w)
				}
			}
			return nil
		})
	}
	t.Logf("%d words", len(words))
}
