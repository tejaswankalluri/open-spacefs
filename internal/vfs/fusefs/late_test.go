//go:build linux

package fusefs

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/jacobsa/fuse/fuseops"
)

// holder keeps one answer back, as a machine under load does.
type holder struct {
	mu    sync.Mutex
	match func(op any) bool
	got   chan struct{} // closed when there is one
	free  chan struct{}
}

func (h *holder) late(op any) {
	h.mu.Lock()
	if h.match == nil || !h.match(op) {
		h.mu.Unlock()
		return
	}
	h.match = nil
	free := h.free
	close(h.got)
	h.mu.Unlock()
	<-free
}

// next holds the next answer that matches. Call wait to be sure that it is held, and
// release to let it go.
func (h *holder) next(t *testing.T, match func(op any) bool) (wait, release func()) {
	h.mu.Lock()
	defer h.mu.Unlock()
	got, free := make(chan struct{}), make(chan struct{})
	h.match, h.got, h.free = match, got, free
	var once sync.Once
	release = func() { once.Do(func() { close(free) }) }
	t.Cleanup(release)
	return func() {
		t.Helper()
		select {
		case <-got:
		case <-time.After(5 * time.Second):
			release()
			t.Fatal("the kernel has not asked")
		}
	}, release
}

func list(p string) ([]string, error) {
	f, err := os.Open(p)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	return f.Readdirnames(-1)
}

// TestLateAnswer changes a file while an answer about it is on its way to the kernel.
// The answer is old when it arrives. This is about the running kernel as much as about
// this package: nothing here can take back an answer.
func TestLateAnswer(t *testing.T) {
	h := &holder{}
	m := start(t, newStore(), t.TempDir(), tune{fs: func(o *Options) { o.late = h.late }})
	// Not in the top folder: a desktop watches that of every mount for its trash, and
	// looks up what is made there.
	ok(t, os.Mkdir(m.path("d"), 0o755))
	d, err := m.d.Resolve(context.Background(), "d")
	ok(t, err)
	folder := fuseops.InodeID(d.ID)
	// match looks at what is asked about as well, as other programs may ask for something
	// at the same time.
	asks := map[string]struct {
		match func(op any, id fuseops.InodeID, name string) bool
		ask   func(name string) error
	}{
		"listing": {
			func(op any, _ fuseops.InodeID, _ string) bool {
				o, ok := op.(*fuseops.ReadDirPlusOp)
				return ok && o.Inode == folder
			},
			func(string) error { _, err := list(m.path("d")); return err },
		},
		"lookup": {
			func(op any, _ fuseops.InodeID, name string) bool {
				o, ok := op.(*fuseops.LookUpInodeOp)
				return ok && o.Parent == folder && o.Name == name
			},
			func(name string) error { _, err := os.Lstat(m.path(name)); return err },
		},
		"attributes": {
			func(op any, id fuseops.InodeID, name string) bool {
				switch o := op.(type) { // it can ask in either way
				case *fuseops.GetInodeAttributesOp:
					return o.Inode == id
				case *fuseops.LookUpInodeOp:
					return o.Parent == folder && o.Name == name
				}
				return false
			},
			func(name string) error { _, err := os.Lstat(m.path(name)); return err },
		},
		"create": { // for a name of which the kernel believes that it is free
			func(op any, _ fuseops.InodeID, name string) bool {
				o, ok := op.(*fuseops.CreateFileOp)
				return ok && o.Parent == folder && o.Name == name
			},
			func(name string) error {
				f, err := os.OpenFile(m.path(name), os.O_CREATE|os.O_RDWR, 0o644)
				if err == nil {
					err = f.Close()
				}
				return err
			},
		},
	}
	n := 0
	if !checksLateListings() {
		delete(asks, "listing") // then listings have no attributes
	}
	for what, a := range asks {
		for _, open := range []bool{true, false} {
			for _, size := range []int{3, 8192} {
				t.Run(fmt.Sprintf("%s/open=%v/%d", what, open, size), func(t *testing.T) {
					n++
					name := fmt.Sprint("d/f", n)
					old := strings.Repeat("o", size)
					m.write(name, old)
					f, err := os.OpenFile(m.path(name), os.O_APPEND|os.O_RDWR, 0)
					ok(t, err)
					defer f.Close()
					id, err := m.d.Resolve(context.Background(), name)
					ok(t, err)
					switch what {
					case "attributes":
						ok(t, m.fs.inval.kernel.InvalidateInode(fuseops.InodeID(id.ID), -1, 0))
					case "create":
						to := name + "new"
						_, err := os.Lstat(m.path(to))
						want(t, "not there", errors.Is(err, syscall.ENOENT), true)
						ok(t, m.d.Rename(context.Background(), d.ID, path.Base(name), d.ID, path.Base(to)))
						name = to
					default: // so that only the open file knows the inode
						ok(t, m.fs.inval.kernel.InvalidateEntry(fuseops.InodeID(d.ID), path.Base(name)))
					}
					base := path.Base(name)
					wait, release := h.next(t, func(op any) bool { return a.match(op, fuseops.InodeID(id.ID), base) })
					done := make(chan error, 1)
					go func() { done <- a.ask(name) }()
					wait()
					_, err = f.WriteString("+one")
					ok(t, err)
					ok(t, f.Chmod(0o600))
					if !open { // the kernel forgets the inode
						ok(t, f.Close())
						within(t, "to forget it", func() error {
							m.fs.mu.Lock()
							defer m.fs.mu.Unlock()
							if _, there := m.fs.cached[id.ID]; there && what != "attributes" && what != "create" {
								return errors.New("the kernel still knows it")
							}
							return nil
						})
					}
					release()
					ok(t, <-done)
					s, err := os.Lstat(m.path(name))
					ok(t, err)
					if s.Size() != int64(size)+4 || s.Mode() != 0o600 {
						t.Errorf("%d bytes, mode %v", s.Size(), s.Mode())
					}
					if !open {
						f, err = os.OpenFile(m.path(name), os.O_APPEND|os.O_RDWR, 0)
						ok(t, err)
						defer f.Close()
					}
					_, err = f.WriteString("+two")
					ok(t, err)
					all := old + "+one+two"
					if got := m.read(name); got != all {
						t.Errorf("the kernel has %d bytes that end with %q", len(got), got[max(0, len(got)-12):])
					}
					if got := string(direct(t, m.path(name))); got != all {
						t.Errorf("LOST: the drive has %d bytes that end with %q", len(got), got[max(0, len(got)-12):])
					}
				})
			}
		}
	}
}

// direct reads a file past the cache of the kernel.
func direct(t *testing.T, p string) []byte {
	t.Helper()
	f, err := os.OpenFile(p, os.O_RDONLY|syscall.O_DIRECT, 0)
	ok(t, err)
	defer f.Close()
	b := aligned(1 << 16)
	n, _ := f.ReadAt(b, 0)
	return b[:n]
}

// TestLateListing moves and removes files while a listing with their old names is on
// its way.
func TestLateListing(t *testing.T) {
	if !checksLateListings() {
		t.Skip("listings have no attributes with this kernel")
	}
	h := &holder{}
	m := start(t, newStore(), t.TempDir(), tune{fs: func(o *Options) { o.late = h.late }})
	ok(t, os.Mkdir(m.path("d"), 0o755)) // see TestLateAnswer
	for _, n := range []string{"a", "b", "c"} {
		m.write("d/"+n, n)
	}
	wait, release := h.next(t, func(op any) bool { _, ok := op.(*fuseops.ReadDirPlusOp); return ok })
	listed, changed := make(chan error, 1), make(chan error, 1)
	go func() { _, err := list(m.path("d")); listed <- err }()
	wait()
	go func() { changed <- errors.Join(os.Rename(m.path("d/a"), m.path("d/b")), os.Remove(m.path("d/c"))) }()
	select {
	case err := <-changed:
		t.Errorf("a name changed while the folder was read, %v", err)
		changed <- err
	case <-time.After(200 * time.Millisecond):
	}
	release()
	ok(t, <-listed)
	ok(t, <-changed)
	want(t, "b", m.read("d/b"), "a")
	for _, n := range []string{"a", "c"} {
		_, err := os.Lstat(m.path("d/" + n))
		want(t, n+" is gone", errors.Is(err, syscall.ENOENT), true)
	}
	want(t, "all", m.names("d"), "b")
}

// TestListingsMeet has several programs read a folder at different speed, while a
// file is made in it. The kernel makes one copy out of what they get.
func TestListingsMeet(t *testing.T) {
	m := start(t, newStore(), t.TempDir(), tune{})
	const n = 1200
	ok(t, os.Mkdir(m.path("d"), 0o755))
	all := map[string]bool{}
	for i := range n {
		name := fmt.Sprintf("file-with-a-name-%04d", i)
		m.write("d/"+name, "")
		all[name] = true
	}
	open := func() *os.File {
		f, err := os.Open(m.path("d"))
		ok(t, err)
		return f
	}
	check := func(what string, got []string, err error) {
		t.Helper()
		if err != nil {
			t.Errorf("%s: %v", what, err)
		}
		seen := map[string]int{}
		for _, g := range got {
			seen[g]++
		}
		missing, wrong := 0, 0
		for a := range all {
			if seen[a] == 0 {
				missing++
			}
		}
		for g, c := range seen {
			if !all[g] || c != 1 {
				wrong++
			}
		}
		if missing+wrong > 0 {
			t.Errorf("%s: %d of %d missing, %d not there or twice", what, missing, len(all), wrong)
		}
	}
	whole := func(what string) {
		t.Helper()
		got, err := list(m.path("d"))
		check(what, got, err)
	}
	for round := range 3 {
		whole("before") // now the kernel may have a copy
		slow := open()
		first, err := slow.Readdirnames(500)
		ok(t, err)
		name := fmt.Sprintf("a%d", round) // before all others
		m.write("d/"+name, "")
		other := open() // begins anew
		some, err := other.Readdirnames(500)
		ok(t, err)
		rest, err := slow.Readdirnames(-1)
		check("the slow one", append(first, rest...), err)
		all[name] = true
		more, err := other.Readdirnames(-1)
		check("the other one", append(some, more...), err)
		whole("after")
		ok(t, slow.Close())
		ok(t, other.Close())
	}
}
