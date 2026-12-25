//go:build linux

package fusefs

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"syscall"
	"testing"
	"time"
	"unsafe"

	"golang.org/x/sys/unix"

	"github.com/tejaswankalluri/open-spacefs/internal/drive"
	"github.com/tejaswankalluri/open-spacefs/internal/ingest"
	"github.com/tejaswankalluri/open-spacefs/internal/wal"
)

func wantErr(t testing.TB, what string, err, want error) {
	t.Helper()
	if !errors.Is(err, want) {
		t.Errorf("%s: %v, want %v", what, err, want)
	}
}

// aligned returns a buffer that O_DIRECT accepts.
func aligned(n int) []byte {
	b := make([]byte, n+4096)
	skip := 4096 - int(uintptr(unsafe.Pointer(&b[0]))%4096)
	return b[skip : skip+n]
}

func TestCalls(t *testing.T) {
	m := start(t, newStore(), t.TempDir(), tune{})
	p := m.path

	// What there is not.
	m.write("f", "file")
	ok(t, os.Mkdir(p("d"), 0o755))
	m.write("d/x", "x")
	wantErr(t, "hard link", os.Link(p("f"), p("l")), syscall.EPERM)
	wantErr(t, "fifo", syscall.Mkfifo(p("fifo"), 0o644), syscall.EPERM)
	wantErr(t, "chown to another", os.Chown(p("f"), os.Getuid()+1, -1), syscall.EPERM)
	ok(t, os.Chown(p("f"), os.Getuid(), os.Getgid()))
	wantErr(t, "setxattr", syscall.Setxattr(p("f"), "user.a", []byte("b"), 0), syscall.EOPNOTSUPP)
	_, err := syscall.Getxattr(p("f"), "user.a", make([]byte, 10))
	wantErr(t, "getxattr", err, syscall.EOPNOTSUPP)
	want(t, "after all that", m.names("."), "d f")

	// Names.
	wantErr(t, "rmdir of a full folder", syscall.Rmdir(p("d")), syscall.ENOTEMPTY)
	wantErr(t, "rmdir of a file", syscall.Rmdir(p("f")), syscall.ENOTDIR)
	wantErr(t, "unlink of a folder", syscall.Unlink(p("d")), syscall.EISDIR)
	wantErr(t, "mkdir again", os.Mkdir(p("d"), 0o755), syscall.EEXIST)
	wantErr(t, "folder over a file", os.Rename(p("d"), p("f")), syscall.ENOTDIR)
	wantErr(t, "folder into itself", syscall.Rename(p("d"), p("d/y")), syscall.EINVAL)
	wantErr(t, "long name", os.WriteFile(p(strings.Repeat("n", 256)), nil, 0o644), syscall.ENAMETOOLONG)
	ok(t, os.WriteFile(p(strings.Repeat("n", 255)), nil, 0o644))
	ok(t, os.Remove(p(strings.Repeat("n", 255))))
	wantErr(t, "exchange", unix.Renameat2(unix.AT_FDCWD, p("f"), unix.AT_FDCWD, p("d/x"), unix.RENAME_EXCHANGE), syscall.EINVAL)
	wantErr(t, "rename without replacing", unix.Renameat2(unix.AT_FDCWD, p("f"), unix.AT_FDCWD, p("d/x"), unix.RENAME_NOREPLACE), syscall.EEXIST)
	want(t, "d/x", m.read("d/x"), "x")

	// Flags.
	_, err = os.OpenFile(p("f"), os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o644)
	wantErr(t, "O_EXCL", err, syscall.EEXIST)
	f, err := os.OpenFile(p("f"), os.O_TRUNC|os.O_RDWR, 0)
	ok(t, err)
	st, err := f.Stat()
	ok(t, err)
	want(t, "size after O_TRUNC", st.Size(), int64(0))
	_, err = f.WriteString("new")
	ok(t, err)
	ok(t, f.Close())
	a, err := os.OpenFile(p("f"), os.O_APPEND|os.O_WRONLY, 0)
	ok(t, err)
	a2, err := os.OpenFile(p("f"), os.O_APPEND|os.O_WRONLY, 0)
	ok(t, err)
	for range 3 {
		_, err = a.WriteString("1")
		ok(t, err)
		_, err = a2.WriteString("2")
		ok(t, err)
	}
	ok(t, errors.Join(a.Close(), a2.Close()))
	want(t, "two that append", m.read("f"), "new121212")

	// Attributes.
	ok(t, os.Chmod(p("f"), 0o750))
	at := time.Unix(1_600_000_000, 123_456_789)
	ok(t, os.Chtimes(p("f"), at, at))
	check := func(m *mount) {
		t.Helper()
		st, err := os.Stat(m.path("f"))
		ok(t, err)
		want(t, "mode", st.Mode(), os.FileMode(0o750))
		want(t, "mtime", st.ModTime().UnixNano(), at.UnixNano())
	}
	check(m)
	var fsst syscall.Statfs_t
	ok(t, syscall.Statfs(m.dir, &fsst))
	if fsst.Bavail == 0 {
		t.Error("statfs says that it is full")
	}
	m = m.again()
	check(m)
}

func (m *mount) again() *mount {
	m.t.Helper()
	m.stop()
	return start(m.t, m.store, m.state, m.tune)
}

// TestContent has everything that is not a plain read or write.
func TestContent(t *testing.T) {
	mem := newMapper(t)
	m := start(t, newStore(), t.TempDir(), tune{})
	model := make([]byte, 40<<20) // sparse: 1 MiB somewhere in 40
	f, err := os.Create(m.path("sparse"))
	ok(t, err)
	ok(t, f.Truncate(int64(len(model))))
	some := bytes.Repeat([]byte("sparse! "), 1<<17)
	copy(model[30<<20+5:], some)
	_, err = f.WriteAt(some, 30<<20+5)
	ok(t, err)
	ok(t, f.Close())
	same := func(what, name string) {
		t.Helper()
		got, err := os.ReadFile(m.path(name))
		ok(t, err)
		if !bytes.Equal(got, model) {
			t.Fatalf("%s: %d bytes, want %d, or not the same", what, len(got), len(model))
		}
	}
	same("sparse", "sparse")
	m = m.again()
	same("sparse after a restart", "sparse")
	for _, n := range []int{30<<20 + 100, 30 << 20, 35 << 20, 0, 3} {
		ok(t, os.Truncate(m.path("sparse"), int64(n)))
		if n < len(model) {
			model = model[:n:n]
		}
		model = append(model, make([]byte, n-len(model))...)
		same(fmt.Sprint("truncated to ", n), "sparse")
	}

	// A mapped file: written through memory, read through memory and by read.
	model = bytes.Repeat([]byte("0123456789abcdef"), 3<<16) // 3 MiB
	ok(t, os.WriteFile(m.path("map"), model, 0o644))
	mem.open(m.path("map"), len(model))
	want(t, "through memory", mem.sum(), sum(model))
	for i := 0; i < len(model)-10; i += 70_001 {
		mem.write(i, 10, '!')
		pattern(model[i:i+10], '!')
	}
	mem.sync()
	same("after msync", "map")
	mem.write(9, 1, '?')
	model[9] = '?'
	mem.close()
	same("after unmapping", "map")
	m = m.again()
	same("mapped, after a restart", "map")

	// O_DIRECT, together with a normal file.
	fd, err := syscall.Open(m.path("map"), syscall.O_RDWR|syscall.O_DIRECT, 0)
	ok(t, err)
	buf := aligned(1 << 20)
	n, err := syscall.Pread(fd, buf, 1<<20)
	ok(t, err)
	want(t, "direct read", bytes.Equal(buf[:n], model[1<<20:2<<20]), true)
	for i := range buf {
		buf[i] = byte(i % 251)
	}
	_, err = syscall.Pwrite(fd, buf, 1<<20)
	ok(t, err)
	copy(model[1<<20:], buf)
	same("after a direct write", "map")
	ok(t, syscall.Close(fd))

	// A large write goes to us in parts.
	big := make([]byte, 5<<20+77)
	for i := range big {
		big[i] = byte(rand.Uint32())
	}
	model = big
	ok(t, os.WriteFile(m.path("big"), big, 0o644))
	same("large write", "big")
}

// TestFullMount checks that a program learns that nothing more fits.
func TestFullMount(t *testing.T) {
	c := &cable{Backend: newStore()}
	m := start(t, c, t.TempDir(), tune{drive: func(c *drive.Config) {
		old := c.Ingest
		c.Ingest = func(i *ingest.Config) { old(i); i.FullWait = 200 * time.Millisecond }
		c.WAL = wal.Options{SegmentSize: 16 << 20, MaxBytes: 64 << 20}
	}})
	c.cut.Store(true)
	data := make([]byte, 4<<20)
	n := 0
	var err error
	for ; n < 40 && err == nil; n++ {
		err = os.WriteFile(m.path(fmt.Sprint(n)), data, 0o644)
	}
	wantErr(t, "when it is full", err, syscall.ENOSPC)
	for i := range n - 1 {
		b, err := os.ReadFile(m.path(fmt.Sprint(i)))
		ok(t, err)
		want(t, "saved before", len(b), len(data))
	}
	c.cut.Store(false)
	within(t, "room again", func() error { return os.WriteFile(m.path("late"), data, 0o644) })
	m.flush()
}

// TestListing lists a large folder while others change it: whatever stays must come
// exactly once.
func TestListing(t *testing.T) {
	m := start(t, newStore(), t.TempDir(), tune{})
	ok(t, os.Mkdir(m.path("d"), 0o755))
	n := few(3000, 1000)
	for i := range n {
		f, err := os.Create(m.path(fmt.Sprintf("d/stay%05d", i)))
		ok(t, err)
		ok(t, f.Close())
	}
	stop, done := make(chan struct{}), make(chan struct{})
	go func() {
		defer close(done)
		for i := 0; ; i++ {
			select {
			case <-stop:
				return
			default:
			}
			p := m.path(fmt.Sprintf("d/%c%d", 'a'+rune(i%26), i%50))
			_ = os.WriteFile(p, nil, 0o644)
			_ = os.Remove(m.path(fmt.Sprintf("d/%c%d", 'a'+rune((i+7)%26), (i+7)%50)))
		}
	}()
	for round := range 15 {
		f, err := os.Open(m.path("d"))
		ok(t, err)
		seen := map[string]int{}
		for {
			names, err := f.Readdirnames(100)
			for _, s := range names {
				seen[s]++
			}
			if err == io.EOF {
				break
			}
			ok(t, err)
		}
		ok(t, f.Close())
		for i := range n {
			if s := fmt.Sprintf("stay%05d", i); seen[s] != 1 {
				t.Fatalf("round %d: %s came %d times", round, s, seen[s])
			}
		}
	}
	close(stop)
	<-done
}

// TestFsx does random things to one file in all the ways there are, and compares
// each with a plain file in memory. Now and then all is uploaded or started again.
func TestFsx(t *testing.T) {
	steps := few(3000, 500)
	for seed := range uint64(few(3, 2)) {
		t.Run(fmt.Sprint(seed), func(t *testing.T) {
			const most = 3 << 20
			r := rand.New(rand.NewPCG(seed, 9))
			mem := newMapper(t)
			m := start(t, newStore(), t.TempDir(), tune{})
			var model []byte
			var f, a *os.File
			for i := range 100 { // so that a listing takes many requests
				m.write(fmt.Sprintf("another file %03d", i), "")
			}
			var quiet func()
			open := func() {
				var err error
				f, err = os.OpenFile(m.path("f"), os.O_RDWR|os.O_CREATE, 0o644)
				ok(t, err)
				a, err = os.OpenFile(m.path("f"), os.O_WRONLY|os.O_APPEND, 0)
				ok(t, err)
				quiet = m.lister(".")
			}
			unmap := func() {
				if mem.size > 0 {
					mem.close()
				}
			}
			shut := func() { quiet(); unmap(); ok(t, errors.Join(f.Close(), a.Close())) }
			open()
			var log []string
			fail := func(format string, args ...any) {
				t.Helper()
				t.Fatalf("%s\nlast steps:\n%s", fmt.Sprintf(format, args...), strings.Join(log[max(0, len(log)-25):], "\n"))
			}
			put := func(at int, p []byte) {
				if n := at + len(p); n > len(model) {
					model = append(model, make([]byte, n-len(model))...)
				}
				copy(model[at:], p)
			}
			rnd := func() []byte {
				p := make([]byte, 1+r.IntN([]int{10, 5000, 300_000}[r.IntN(3)]))
				pattern(p, byte(r.IntN(256)))
				return p
			}
			for i := range steps {
				size := len(model)
				at := r.IntN(size + 1)
				note := func(s string, args ...any) { log = append(log, fmt.Sprintf("%d: ", i)+fmt.Sprintf(s, args...)) }
				switch op := r.IntN(100); {
				case op < 25:
					p := rnd()
					if at+len(p) > most {
						continue
					}
					if r.IntN(8) == 0 {
						at = min(at+r.IntN(100_000), most-len(p)) // may leave a hole
					}
					note("write %d at %d of %d", len(p), at, size)
					if _, err := f.WriteAt(p, int64(at)); err != nil {
						fail("write: %v", err)
					}
					put(at, p)
				case op < 32:
					p := rnd()
					if size+len(p) > most {
						continue
					}
					note("append %d to %d", len(p), size)
					if _, err := a.Write(p); err != nil {
						fail("append: %v", err)
					}
					put(size, p)
				case op < 60:
					p := make([]byte, r.IntN(200_000))
					note("read %d at %d of %d", len(p), at, size)
					n, err := f.ReadAt(p, int64(at))
					if err != nil && err != io.EOF || n != min(len(p), size-at) || !bytes.Equal(p[:n], model[at:at+n]) {
						fail("read %d at %d of %d: %d, %v, or other bytes", len(p), at, size, n, err)
					}
				case op < 68:
					n := r.IntN(most)
					if r.IntN(2) == 0 {
						n = at
					}
					note("truncate %d to %d", size, n)
					unmap() // touching a page behind the end is a signal
					if err := f.Truncate(int64(n)); err != nil {
						fail("truncate: %v", err)
					}
					model = append(model[:min(n, size):min(n, size)], make([]byte, max(0, n-size))...)
				case op < 78:
					if size == 0 {
						continue
					}
					if mem.size == 0 {
						mem.open(m.path("f"), size)
					}
					at = r.IntN(mem.size)
					p := rnd()
					p = p[:min(len(p), mem.size-at)]
					note("write %d at %d of %d through memory", len(p), at, size)
					mem.write(at, len(p), p[0])
					put(at, p)
				case op < 84:
					if mem.size > 0 {
						note("compare memory")
						if mem.sum() != sum(model[:mem.size]) {
							fail("mapped memory differs")
						}
					}
				case op < 88:
					note("fsync")
					ok(t, f.Sync())
				case op < 92:
					note("stat")
					st, err := os.Stat(m.path("f"))
					if err != nil || st.Size() != int64(size) {
						fail("size %d, want %d, %v", st.Size(), size, err)
					}
				case op < 95:
					note("open again")
					shut()
					open()
				case op < 97:
					note("flush")
					m.flush()
				case op < 98:
					note("rename a copy over it")
					shut()
					ok(t, os.WriteFile(m.path("g"), model, 0o644))
					ok(t, os.Rename(m.path("g"), m.path("f")))
					open()
				case op < 99 && i%4 == 0:
					note("restart")
					shut()
					m = m.again()
					open()
				}
			}
			shut()
			got, err := os.ReadFile(m.path("f"))
			if err != nil || !bytes.Equal(got, model) {
				fail("in the end: %d bytes, want %d, %v", len(got), len(model), err)
			}
			m = m.again()
			m.flush()
			o := start(t, m.store, t.TempDir(), tune{})
			got, err = os.ReadFile(o.path("f"))
			if err != nil || !bytes.Equal(got, model) {
				t.Fatalf("on another machine: %d bytes, want %d, %v", len(got), len(model), err)
			}
		})
	}
}

// TestPrograms uses real programs, those that are there.
func TestPrograms(t *testing.T) {
	have := func(t *testing.T, name string) {
		if _, err := exec.LookPath(name); err != nil {
			t.Skip(name, " is not there")
		}
	}
	src := t.TempDir()
	for i := range few(300, 100) {
		p := filepath.Join(src, fmt.Sprintf("d%d/e%d/f%d", i%7, i%3, i))
		ok(t, os.MkdirAll(filepath.Dir(p), 0o755))
		ok(t, os.WriteFile(p, bytes.Repeat(fmt.Appendf(nil, "%d,", i), i*10), 0o644))
	}
	ok(t, os.Symlink("d1/e1", filepath.Join(src, "link")))
	c := newStore()
	var ev events
	m := start(t, c, t.TempDir(), tune{drive: func(c *drive.Config) { c.OnEvent = ev.add }})
	same := func(t *testing.T, a, b string) {
		t.Helper()
		out, err := exec.Command("diff", "-r", "--no-dereference", a, b).CombinedOutput()
		if err != nil {
			t.Fatalf("diff: %v\n%.1000s", err, out)
		}
	}
	t.Run("git", func(t *testing.T) {
		have(t, "git")
		repo := t.TempDir()
		sh(t, src, "cp", "-r", ".", repo)
		id := []string{"-c", "user.name=t", "-c", "user.email=t@example.com"}
		sh(t, repo, "git", "init", "-q")
		sh(t, repo, "git", "add", ".")
		sh(t, repo, "git", append(id, "commit", "-qm", "one")...)
		sh(t, m.dir, "git", "clone", "-q", "--no-hardlinks", repo, "clone")
		in := m.path("clone")
		if out, _ := sh(t, in, "git", "status", "--short"); out != "" {
			t.Fatalf("status after the clone: %s", out)
		}
		ok(t, os.WriteFile(filepath.Join(in, "new"), []byte("new"), 0o644))
		sh(t, in, "git", "add", ".")
		sh(t, in, "git", append(id, "commit", "-qm", "two")...)
		sh(t, in, "git", "checkout", "-q", "HEAD~1")
		sh(t, in, "git", "checkout", "-q", "-")
		sh(t, in, "git", "gc", "-q")
		sh(t, in, "git", "fsck", "--strict")
		want(t, "new", m.read("clone/new"), "new")
	})
	t.Run("tar", func(t *testing.T) {
		have(t, "tar")
		sh(t, src, "tar", "cf", m.path("a.tar"), ".")
		ok(t, os.Mkdir(m.path("tar"), 0o755))
		sh(t, m.path("tar"), "tar", "xf", "../a.tar")
		same(t, src, m.path("tar"))
	})
	t.Run("rsync", func(t *testing.T) {
		have(t, "rsync")
		sh(t, src, "rsync", "-a", src+"/", m.path("rsync"))
		same(t, src, m.path("rsync"))
		if out, _ := sh(t, src, "rsync", "-ai", src+"/", m.path("rsync")); out != "" {
			t.Fatalf("a second run copies again:\n%.500s", out)
		}
	})
	t.Run("sqlite3", func(t *testing.T) {
		have(t, "sqlite3")
		for _, mode := range []string{"DELETE", "WAL"} {
			db, plain := m.path(mode+".db"), filepath.Join(t.TempDir(), "db")
			for _, db := range []string{db, plain} {
				sh(t, m.dir, "sqlite3", db, "PRAGMA journal_mode="+mode+"; CREATE TABLE t(a INTEGER PRIMARY KEY, b TEXT);")
				for i := range 10 {
					sh(t, m.dir, "sqlite3", db, fmt.Sprintf("BEGIN; WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i+1 FROM n WHERE i<200) INSERT INTO t(b) SELECT 'row %d.'||i FROM n; COMMIT; DELETE FROM t WHERE a %% 10 = %d;", i, i))
				}
			}
			out, _ := sh(t, m.dir, "sqlite3", db, "PRAGMA integrity_check; SELECT * FROM t;")
			should, _ := sh(t, m.dir, "sqlite3", plain, "PRAGMA integrity_check; SELECT * FROM t;")
			if out != should || len(out) < 5000 {
				t.Fatalf("%s: other content than on the local disk:\n%.300s", mode, out)
			}
		}
	})
	t.Run("vim", func(t *testing.T) {
		vim := "vim"
		if _, err := exec.LookPath(vim); err != nil {
			vim = "vim.tiny"
		}
		have(t, vim)
		m.write("text", "one\ntwo\n")
		for i := range 3 {
			sh(t, m.dir, vim, "-es", "-u", "NONE", "-c", "set backup writebackup backupcopy="+[]string{"no", "yes", "auto"}[i], "-c", "normal Goline", "-c", "wq", m.path("text"))
		}
		want(t, "text", m.read("text"), "one\ntwo\nline\nline\nline\n")
	})
	m.flush()
	want(t, "events", len(ev.es), 0)
	o := start(t, c, t.TempDir(), tune{})
	es, err := os.ReadDir(m.dir)
	ok(t, err)
	names := []string{}
	for _, e := range es {
		names = append(names, e.Name())
	}
	slices.Sort(names)
	want(t, "names on another machine", o.names("."), strings.Join(names, " "))
	same(t, m.dir, o.dir)
}
