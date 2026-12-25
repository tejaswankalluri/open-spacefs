package drive

import (
	"errors"
	"fmt"
	"math/rand/v2"
	"os"
	"path"
	"path/filepath"
	"slices"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/tejaswankalluri/open-spacefs/internal/metalog"
)

// modelFile is a file of the simple file system that the drive is compared with.
type modelFile struct {
	data []byte
	mode uint32
	dir  bool
}

type modelHandle struct {
	f *modelFile
	h *Handle
	w bool
}

type model struct {
	t     testing.TB
	r     *rand.Rand
	files map[string]*modelFile // by path
	open  []modelHandle
	trace []string
}

func newModel(t testing.TB, seed uint64) *model {
	return &model{t: t, r: rand.New(rand.NewPCG(seed, 1)), files: map[string]*modelFile{"": {dir: true}}}
}

func (w *model) fail(format string, args ...any) {
	w.t.Helper()
	w.t.Fatalf("%s\nlast operations:\n%s", fmt.Sprintf(format, args...), strings.Join(w.trace[max(0, len(w.trace)-40):], "\n"))
}

func (w *model) path() string {
	p := ""
	for range w.r.IntN(3) { // the names of folders and files are the same
		p += string(rune('a'+w.r.IntN(4))) + "/"
	}
	return p + string(rune('a'+w.r.IntN(5)))
}

// reachable reports whether all folders above p are there.
func (w *model) reachable(p string) bool {
	for p = parentOf(p); p != ""; p = parentOf(p) {
		if f := w.files[p]; f == nil || !f.dir {
			return false
		}
	}
	return true
}

// any returns the path of something, or a new one.
func (w *model) any() string {
	if w.r.IntN(5) == 0 || len(w.files) == 1 {
		return w.path()
	}
	var ps []string
	for p := range w.files {
		if p != "" {
			ps = append(ps, p)
		}
	}
	slices.Sort(ps)
	return ps[w.r.IntN(len(ps))]
}

func parentOf(p string) string {
	if d := path.Dir(p); d != "." {
		return d
	}
	return ""
}

func (w *model) children(p string) (out []string) {
	for q := range w.files {
		if strings.HasPrefix(q, p+"/") {
			out = append(out, q)
		}
	}
	return out
}

func (w *model) bytes() []byte {
	n := w.r.IntN(50)
	switch w.r.IntN(10) {
	case 0:
		n = w.r.IntN(400_000)
	case 1:
		n = w.r.IntN(5000)
	}
	b := make([]byte, n)
	c := byte('a' + w.r.IntN(26))
	for i := range b {
		b[i] = c
		if n > 1000 && i%7 == 0 {
			b[i] = byte(w.r.Uint32())
		}
	}
	return b
}

func overwrite(data, p []byte, off int) []byte {
	if len(p) == 0 {
		return data
	}
	for len(data) < off+len(p) {
		data = append(data, make([]byte, off+len(p)-len(data))...)
	}
	copy(data[off:], p)
	return data
}

func resize(data []byte, n int) []byte {
	if n <= len(data) {
		return slices.Clone(data[:n])
	}
	return append(slices.Clone(data), make([]byte, n-len(data))...)
}

func (w *model) same(what string, err error, want syscall.Errno) bool {
	w.t.Helper()
	if got := Errno(err); got != want {
		w.fail("%s: got %v (%v), want %v", what, got, err, want)
	}
	return err == nil
}

func (w *model) lookup(p string) (*modelFile, syscall.Errno) {
	at := ""
	for part := range strings.SplitSeq(p, "/") {
		f := w.files[at]
		if f == nil {
			return nil, syscall.ENOENT
		}
		if !f.dir {
			return nil, syscall.ENOENT // Lookup in a file is not possible through a kernel
		}
		if at != "" {
			at += "/"
		}
		at += part
	}
	if f := w.files[at]; f != nil {
		return f, 0
	}
	return nil, syscall.ENOENT
}

// step does one random operation on both.
func (w *model) step(m *machine) {
	w.t.Helper()
	log := func(format string, args ...any) { w.trace = append(w.trace, fmt.Sprintf(format, args...)) }
	p := w.any()
	parent, perr := w.lookup(parentOf(p))
	if parentOf(p) == "" {
		parent, perr = w.files[""], 0
	}
	if perr != 0 || !parent.dir || !w.reachable(p) {
		return
	}
	f := w.files[p]
	switch op := w.r.IntN(17); op {
	case 0, 1, 2: // like open(O_CREAT|O_TRUNC), write, close
		b := w.bytes()
		log("put %s %d", p, len(b))
		err := m.put(p, string(b))
		if f != nil && f.dir {
			w.same("put over a folder", err, syscall.EISDIR)
			return
		}
		w.same("put", err, 0)
		if f == nil {
			f = &modelFile{mode: 0o644}
			w.files[p] = f
		}
		f.data = b
	case 3:
		log("mkdir %s", p)
		var want syscall.Errno
		if f != nil {
			want = syscall.EEXIST
		}
		if w.same("mkdir "+p, m.mkdir(p), want) {
			w.files[p] = &modelFile{dir: true, mode: 0o755}
		}
	case 4, 5:
		rmdir := w.r.IntN(3) == 0
		if f != nil && f.dir && w.r.IntN(4) > 0 {
			rmdir = true
		}
		log("remove %s %t", p, rmdir)
		var want syscall.Errno
		switch {
		case f == nil:
			want = syscall.ENOENT
		case f.dir && !rmdir:
			want = syscall.EISDIR
		case !f.dir && rmdir:
			want = syscall.ENOTDIR
		case f.dir && len(w.children(p)) > 0:
			want = syscall.ENOTEMPTY
		}
		if w.same("remove "+p, m.remove(p, rmdir), want) {
			delete(w.files, p)
		}
	case 6, 7, 8:
		q := w.any()
		qp := parentOf(q)
		if d := w.files[qp]; d == nil || !d.dir || !w.reachable(q) {
			return
		}
		log("rename %s %s", p, q)
		g := w.files[q]
		var want syscall.Errno
		switch {
		case f == nil:
			want = syscall.ENOENT
		case p == q:
		case f.dir && strings.HasPrefix(q, p+"/"):
			want = syscall.EINVAL
		case g != nil && f.dir && !g.dir:
			want = syscall.ENOTDIR
		case g != nil && !f.dir && g.dir:
			want = syscall.EISDIR
		case g != nil && g.dir && len(w.children(q)) > 0:
			want = syscall.ENOTEMPTY
		}
		if w.same("rename "+p+" "+q, m.rename(p, q), want) && p != q {
			delete(w.files, q)
			for _, c := range append(w.children(p), p) {
				w.files[q+c[len(p):]] = w.files[c]
				delete(w.files, c)
			}
		}
	case 9, 10: // open and keep it open
		if f == nil || f.dir || len(w.open) > 8 {
			return
		}
		wr := w.r.IntN(3) > 0
		log("open %s %t", p, wr)
		h, err := m.open(p, Flags{Write: wr})
		if w.same("open "+p, err, 0) {
			w.open = append(w.open, modelHandle{f, h, wr})
		}
	case 11:
		if f == nil {
			return
		}
		mode := uint32(w.r.IntN(0o1000))
		log("chmod %s %o", p, mode)
		a, err := m.Resolve(bg, p)
		w.same("find", err, 0)
		a2, err := m.SetAttr(bg, a.ID, SetAttr{Mode: &mode})
		w.same("chmod", err, 0)
		if a2.Mode != mode {
			w.fail("mode is %o, not %o", a2.Mode, mode)
		}
		m.Forget(a.ID, 1)
		f.mode = mode
	default: // something with an open file
		if len(w.open) == 0 {
			return
		}
		i := w.r.IntN(len(w.open))
		x := w.open[i]
		switch w.r.IntN(6) {
		case 0:
			log("close %d", i)
			w.same("close", x.h.Close(), 0)
			w.open = slices.Delete(w.open, i, i+1)
		case 1, 2:
			b := w.bytes()
			off := w.r.IntN(len(x.f.data) + 20)
			log("write %d at %d, %d bytes", i, off, len(b))
			_, err := x.h.WriteAt(bg, b, int64(off))
			if !x.w {
				w.same("write", err, syscall.EBADF)
				return
			}
			w.same("write", err, 0)
			x.f.data = overwrite(x.f.data, b, off)
		case 3:
			n := w.r.IntN(len(x.f.data) + 20)
			log("truncate %d to %d", i, n)
			size := int64(n)
			_, err := m.SetAttr(bg, x.h.ID(), SetAttr{Size: &size})
			w.same("truncate", err, 0)
			x.f.data = resize(x.f.data, n)
		case 4:
			log("read %d", i)
			w.compare(m, x)
		case 5:
			mode := uint32(w.r.IntN(0o1000))
			log("fchmod %d %o", i, mode)
			_, err := m.SetAttr(bg, x.h.ID(), SetAttr{Mode: &mode})
			w.same("fchmod", err, 0)
			x.f.mode = mode
		}
	}
}

func (w *model) compare(m *machine, x modelHandle) {
	w.t.Helper()
	s, err := readAll(x.h)
	w.same("read", err, 0)
	if s != string(x.f.data) {
		i := 0
		for i < len(s) && i < len(x.f.data) && s[i] == x.f.data[i] {
			i++
		}
		w.fail("an open file has %d bytes, want %d; they differ at %d", len(s), len(x.f.data), i)
	}
	a, err := m.Stat(bg, x.h.ID())
	w.same("stat", err, 0)
	if a.Size != int64(len(s)) || a.Mode != x.f.mode {
		w.fail("an open file is %d %o, want %d %o", a.Size, a.Mode, len(s), x.f.mode)
	}
}

func (w *model) tree() map[string]string {
	out := map[string]string{}
	for p, f := range w.files {
		if p == "" {
			continue
		}
		if f.dir {
			out[p+"/"] = fmt.Sprintf("%o", f.mode)
		} else {
			out[p] = fmt.Sprintf("%o ", f.mode) + string(f.data)
		}
	}
	return out
}

func (w *model) check(m *machine) {
	w.t.Helper()
	got, err := m.walk()
	if err != nil {
		w.fail("%v", err)
	}
	if d := diffTrees(got, w.tree()); d != "" {
		w.fail("the drive (first) differs from the model:\n%s", d)
	}
	for _, x := range w.open {
		w.compare(m, x)
	}
}

func (w *model) closeAll() {
	for _, x := range w.open {
		w.same("close", x.h.Close(), 0)
	}
	w.open = nil
}

// TestModel compares a drive with a simple file system. Now and then all is
// uploaded, the engine is replaced, the drive is opened again or another machine
// takes over.
func TestModel(t *testing.T) {
	steps := 1500
	if testing.Short() {
		steps = 300
	}
	for seed := range uint64(6) {
		t.Run(fmt.Sprint(seed), func(t *testing.T) {
			t.Parallel()
			b := newStore()
			c1, c2 := testConfig(b, t.TempDir()), testConfig(b, t.TempDir())
			if seed%2 == 1 {
				c1, c2 = often(c1), often(c2)
			}
			ms := []*machine{boot(t, c1), boot(t, c2)}
			w := newModel(t, seed)
			m := ms[0]
			for i := range steps {
				w.step(m)
				switch w.r.IntN(60) {
				case 0:
					w.trace = append(w.trace, "flush")
					m.flush()
				case 1:
					w.check(m)
				case 2:
					w.trace = append(w.trace, "wait")
					time.Sleep(time.Duration(w.r.IntN(300)) * time.Millisecond)
				case 3:
					w.trace = append(w.trace, "reopen engine")
					e, err := m.acquire(bg)
					ok(t, err)
					m.repair(e, metalog.ErrWriterReused)
					m.release(e)
				case 4:
					if i%2 == 0 {
						continue
					}
					w.trace = append(w.trace, "restart")
					w.closeAll()
					for j := range ms {
						if ms[j] == m {
							m.halt(50 * time.Millisecond)
							if w.r.IntN(2) == 0 { // so that it starts from the checkpoint, with nothing loaded
								w.trace = append(w.trace, "without namespace")
								ok(t, os.RemoveAll(filepath.Join(m.cfg.Dir, "ns")))
							}
							ms[j] = boot(t, m.cfg)
							m = ms[j]
							break
						}
					}
				case 5:
					w.trace = append(w.trace, "other machine")
					w.closeAll()
					m.flush()
					from := m
					m = ms[w.r.IntN(2)]
					if m == from {
						continue
					}
					ok(t, from.ask())
					ok(t, m.ask())
					w.check(m)
				}
			}
			w.check(m)
			w.closeAll()
			m.flush()
			for _, m := range ms {
				ok(t, m.ask())
				w.check(m)
				m.atRest()
				if len(m.events) > 0 {
					t.Errorf("events without a conflict: %+v", m.events)
				}
			}
		})
	}
}

// TestConverge lets several drives work at the same time. In the end all of them
// show the same, and no content is lost without an event or somebody who removed or
// replaced it.
func TestConverge(t *testing.T) {
	rounds := 12
	if testing.Short() {
		rounds = 3
	}
	for seed := range uint64(4) {
		t.Run(fmt.Sprint(seed), func(t *testing.T) {
			t.Parallel()
			b := newStore()
			var ms []*machine
			for i := range 3 {
				c := testConfig(b, t.TempDir())
				c.Host = fmt.Sprint("host", i)
				if seed%2 == 1 {
					c = often(c)
				}
				ms = append(ms, boot(t, c))
			}
			for round := range rounds {
				done := make(chan error, len(ms))
				for i, m := range ms {
					r := rand.New(rand.NewPCG(seed, uint64(round*10+i)))
					go func() { done <- mess(m, r, fmt.Sprintf("%d-%d", round, i)) }()
				}
				for range ms {
					if err := <-done; err != nil {
						t.Error(err)
					}
				}
				if t.Failed() {
					return
				}
				for range 2 { // what one makes of the changes of another is a change too
					for _, m := range ms {
						m.flush()
					}
				}
				if i := round % (2 * len(ms)); seed%2 == 1 && i < len(ms) {
					ms[i].halt(time.Second)
					ok(t, os.RemoveAll(filepath.Join(ms[i].cfg.Dir, "ns")))
					ms[i] = boot(t, ms[i].cfg)
				}
				var trees []map[string]string
				for _, m := range ms {
					ok(t, m.ask())
					trees = append(trees, m.tree())
				}
				for i := range ms {
					if d := diffTrees(trees[0], trees[i]); d != "" {
						t.Fatalf("round %d: machines 0 and %d differ:\n%s", round, i, d)
					}
				}
			}
			for _, m := range ms {
				m.atRest()
			}
		})
	}
}

// mess does things without looking whether they work, except that nothing may fail
// in a way that no other machine can explain.
func mess(m *machine, r *rand.Rand, tag string) error {
	w := &model{r: r, files: map[string]*modelFile{"": {}}}
	var hs []*Handle
	defer func() {
		for _, h := range hs {
			_ = h.Close()
		}
	}()
	for i := range 60 {
		p, q := w.path(), w.path()
		var err error
		switch r.IntN(8) {
		case 0, 1, 2:
			err = m.put(p, fmt.Sprintf("%s-%d %s", tag, i, p))
		case 3:
			err = m.mkdir(p)
		case 4:
			err = m.remove(p, r.IntN(2) == 0)
		case 5:
			err = m.rename(p, q)
		case 6:
			var h *Handle
			if h, err = m.open(p, Flags{Write: true}); err == nil {
				hs = append(hs, h)
			}
		case 7:
			if len(hs) > 0 {
				h := hs[r.IntN(len(hs))]
				if _, err = h.WriteAt(bg, []byte("+"+tag), int64(r.IntN(30))); err == nil {
					_, err = readAll(h)
				}
			}
		}
		switch Errno(err) {
		case 0, syscall.ENOENT, syscall.EEXIST, syscall.ENOTDIR, syscall.EISDIR, syscall.ENOTEMPTY, syscall.EINVAL, syscall.ESTALE:
		default:
			return fmt.Errorf("%s %d: %w", tag, i, err)
		}
		if errors.Is(err, metalog.ErrDiverged) {
			return err
		}
		if r.IntN(10) == 0 {
			time.Sleep(time.Duration(r.IntN(20)) * time.Millisecond)
		}
	}
	return nil
}
