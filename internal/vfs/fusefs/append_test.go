//go:build linux

package fusefs

import (
	"bytes"
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"testing"

	"github.com/jacobsa/fuse/fuseops"
	"golang.org/x/sys/unix"
)

// all returns every file of the mount, conflict copies too.
func (m *mount) all() (out []string) {
	m.t.Helper()
	ps, err := filepath.Glob(m.path("*"))
	ok(m.t, err)
	for _, p := range ps {
		b, err := os.ReadFile(p)
		ok(m.t, err)
		out = append(out, string(b))
	}
	return out
}

// staleEnd makes name longer on o, in such a way that the kernel of m has asked for the
// size, but ignores the answer, as it is told at the same time that the file changed.
func staleEnd(t *testing.T, h *holder, o, m *mount, name, more string) {
	t.Helper()
	a, err := m.d.Resolve(context.Background(), name)
	ok(t, err)
	seq := m.d.Seq(a.ID)
	f, err := os.OpenFile(o.path(name), os.O_APPEND|os.O_WRONLY, 0)
	ok(t, err)
	_, err = f.WriteString(more)
	ok(t, err)
	ok(t, f.Close())
	o.flush()
	within(t, "the change", func() error {
		if m.d.Seq(a.ID) == seq {
			return fmt.Errorf("not there")
		}
		return nil
	})
	id := fuseops.InodeID(a.ID)
	ok(t, m.fs.inval.kernel.InvalidateInode(id, -1, 0))
	wait, release := h.next(t, func(op any) bool {
		size := uint64(a.Size) + uint64(len(more))
		switch op := op.(type) { // it can ask in either way
		case *fuseops.GetInodeAttributesOp:
			return op.Inode == id && op.Attributes.Size == size
		case *fuseops.LookUpInodeOp:
			return op.Entry.Child == id && op.Entry.Attributes.Size == size
		}
		return false
	})
	done := make(chan error, 1)
	go func() { _, err := os.Lstat(m.path(name)); done <- err }()
	wait()
	ok(t, m.fs.inval.kernel.InvalidateInode(id, -1, 0))
	release()
	ok(t, <-done)
}

// TestAppendStaleEnd appends to a file that is longer than the kernel believes. A large
// append comes in pieces, and somebody asks for the size in between.
func TestAppendStaleEnd(t *testing.T) {
	for _, flags := range []int{os.O_WRONLY, os.O_RDWR} {
		for _, size := range []int{6, 5 << 20} {
			for _, start0 := range []string{"one\n", strings.Repeat("1", 4096)} {
				t.Run(fmt.Sprintf("flags %d/%d/%d", flags, size, len(start0)), func(t *testing.T) {
					h, b := &holder{}, newStore()
					o := start(t, b, t.TempDir(), tune{})
					m := start(t, b, t.TempDir(), tune{fs: func(o *Options) { o.late = h.late }})
					o.write("log", start0)
					o.flush()
					within(t, "log", func() error { _, err := os.Lstat(m.path("log")); return err })
					f, err := os.OpenFile(m.path("log"), flags|os.O_APPEND, 0)
					ok(t, err)
					defer f.Close()
					theirs, mine := strings.Repeat("2", 3<<19)+"\n", strings.Repeat("3", size)+"\n"
					staleEnd(t, h, o, m, "log", theirs)
					first := false
					wait, release := h.next(t, func(op any) bool {
						w, ok := op.(*fuseops.WriteFileOp)
						first = ok && w.Offset == int64(len(start0))
						return ok
					})
					done := make(chan error, 1)
					go func() { _, err := f.WriteString(mine); done <- err }()
					wait()
					if !first {
						t.Error("the kernel knew the new end, so this shows nothing")
					}
					// Not by InvalidateInode: it waits for the pages that are being written.
					st, err := os.Lstat(m.path("log"))
					ok(t, err)
					if st.Size() <= int64(len(start0)+len(theirs)) {
						t.Errorf("a stat gets %d", st.Size())
					}
					release()
					ok(t, <-done)
					m.flush()
					got := strings.Join(m.all(), "|")
					for _, w := range []string{start0, theirs, mine} {
						if !strings.Contains(got, w) {
							t.Errorf("%.5q is lost or torn", w)
						}
					}
				})
			}
		}
	}
}

// TestAppendSwitchedOff writes in the middle through a file that was opened for
// appending. The kernel does not tell when a program switches that off.
func TestAppendSwitchedOff(t *testing.T) {
	m := start(t, newStore(), t.TempDir(), tune{})
	f, err := os.OpenFile(m.path("f"), os.O_CREATE|os.O_RDWR|os.O_APPEND, 0o644)
	ok(t, err)
	defer f.Close()
	for _, s := range []string{"header, ", "one, ", "two"} {
		_, err = f.WriteString(s)
		ok(t, err)
		_, err = f.Stat()
		ok(t, err)
	}
	fl, err := unix.FcntlInt(f.Fd(), unix.F_GETFL, 0)
	ok(t, err)
	_, err = unix.FcntlInt(f.Fd(), unix.F_SETFL, fl&^unix.O_APPEND)
	ok(t, err)
	for at, s := range map[int64]string{0: "HEADER", 8: "ONE"} {
		_, err = syscall.Pwrite(int(f.Fd()), []byte(s), at)
		ok(t, err)
	}
	want(t, "content", m.read("f"), "HEADER, ONE, two")
}

// TestAppendAndMap writes the pages of a mapped file back through handles that append.
// They belong where they were, also the one that begins where this machine believed the
// end to be once.
func TestAppendAndMap(t *testing.T) {
	for _, own := range []bool{false, true} { // mapped by a handle that appends
		t.Run(fmt.Sprintf("own=%v", own), func(t *testing.T) {
			mem := newMapper(t)
			mem.append = own
			b := newStore()
			o, m := start(t, b, t.TempDir(), tune{}), start(t, b, t.TempDir(), tune{})
			for i, at := range []int{10, 5000, 8192, 12288} {
				name := fmt.Sprint("f", i)
				model := bytes.Repeat([]byte("0123456789abcdef"), 512) // 2 pages
				a, err := os.OpenFile(m.path(name), os.O_CREATE|os.O_APPEND|os.O_RDWR, 0o644)
				ok(t, err)
				_, err = a.Write(model)
				ok(t, err)
				m.flush()
				within(t, name, func() error { _, err := os.Lstat(o.path(name)); return err })
				g, err := os.OpenFile(o.path(name), os.O_APPEND|os.O_WRONLY, 0)
				ok(t, err)
				more := bytes.Repeat([]byte("more"), 2048) // 2 pages
				_, err = g.Write(more)
				ok(t, err)
				ok(t, g.Close())
				o.flush()
				model = append(model, more...)
				within(t, "longer", func() error {
					if st, err := os.Lstat(m.path(name)); err != nil || st.Size() != int64(len(model)) {
						return fmt.Errorf("%v %v", st, err)
					}
					return nil
				})
				mem.open(m.path(name), len(model))
				mem.sum()
				mem.write(at, 7, 'P')
				pattern(model[at:at+7], 'P')
				mem.sync()
				_, err = a.WriteString("end")
				ok(t, err)
				ok(t, a.Close())
				mem.close()
				m.flush()
				if got := m.read(name); got != string(model)+"end" {
					t.Errorf("byte %d: %d bytes, want %d, or not the same", at, len(got), len(model)+3)
				}
			}
		})
	}
}

// TestWritesHavePid checks the kernel: writesHavePid must be right.
func TestWritesHavePid(t *testing.T) {
	var mu sync.Mutex
	pages, writes := map[bool]int{}, map[bool]int{}
	seen := pages
	mem := newMapper(t)
	m := start(t, newStore(), t.TempDir(), tune{fs: func(o *Options) {
		o.late = func(op any) {
			if w, ok := op.(*fuseops.WriteFileOp); ok {
				mu.Lock()
				seen[w.OpContext.Pid != 0]++
				mu.Unlock()
			}
		}
	}})
	set := func(to map[bool]int) { mu.Lock(); seen = to; mu.Unlock() }
	set(writes)
	m.write("f", strings.Repeat("x", 1<<20))
	for _, how := range []string{"sync", "close"} {
		set(pages)
		mem.open(m.path("f"), 1<<20)
		for i := 0; i < 1<<20; i += 40960 {
			mem.write(i, 7, 'P')
		}
		if how == "sync" {
			mem.sync()
		}
		mem.close()
	}
	set(writes)
	f, err := os.OpenFile(m.path("f"), os.O_RDWR|os.O_APPEND, 0)
	ok(t, err)
	_, err = f.Write(make([]byte, 5<<20))
	ok(t, err)
	ok(t, f.Close())
	mu.Lock()
	defer mu.Unlock()
	if pages[true] > 0 || writes[false] > 0 || pages[false] == 0 || writes[true] == 0 {
		t.Errorf("with a process number: pages %v, writes %v", pages, writes)
	}
}
