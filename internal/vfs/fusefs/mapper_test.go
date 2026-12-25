//go:build linux

package fusefs

import (
	"bufio"
	"crypto/sha256"
	"fmt"
	"io"
	"os"
	"os/exec"
	"strings"
	"syscall"
	"testing"

	"golang.org/x/sys/unix"
)

// mapper is another process that maps files into its memory. This one must not touch
// such memory, nor start a process while a file of the mount is open, see "Programs
// that use their own mount" in the package doc. So start it before all that.
type mapper struct {
	t      testing.TB
	in     io.Writer
	out    *bufio.Reader
	size   int  // 0: nothing is mapped
	append bool // open files for appending
}

const mapperEnv = "FUSEFS_TEST_MAP"

func newMapper(t testing.TB) *mapper {
	t.Helper()
	c := exec.Command(os.Args[0])
	c.Env = append(os.Environ(), mapperEnv+"=1")
	c.Stderr = os.Stderr
	in, err := c.StdinPipe()
	ok(t, err)
	out, err := c.StdoutPipe()
	ok(t, err)
	ok(t, c.Start())
	t.Cleanup(func() { _ = in.Close(); _ = c.Wait() })
	return &mapper{t: t, in: in, out: bufio.NewReader(out)}
}

func (m *mapper) ask(format string, args ...any) string {
	m.t.Helper()
	fmt.Fprintf(m.in, format+"\n", args...)
	s, err := m.out.ReadString('\n')
	if err != nil || strings.HasPrefix(s, "error") {
		m.t.Fatalf("mapped file: %s: %v %s", fmt.Sprintf(format, args...), err, s)
	}
	return strings.TrimSpace(s)
}

func pattern(p []byte, c byte) {
	for i := range p {
		p[i] = c + byte(i%7)
	}
}

func sum(p []byte) string { return fmt.Sprintf("%x", sha256.Sum256(p)) }

func (m *mapper) open(path string, size int) {
	m.t.Helper()
	if m.append {
		m.ask("mapappend %d %s", size, path)
	} else {
		m.ask("map %d %s", size, path)
	}
	m.size = size
}
func (m *mapper) write(at, n int, c byte) { m.t.Helper(); m.ask("write %d %d %d", at, n, c) }
func (m *mapper) sum() string             { m.t.Helper(); return m.ask("sum") }
func (m *mapper) sync()                   { m.t.Helper(); m.ask("sync") }

// close unmaps the file, which does not write anything back by itself.
func (m *mapper) close() {
	m.t.Helper()
	m.ask("unmap")
	m.size = 0
}

func runMapper() {
	var f *os.File
	var err error
	var mem []byte
	r := bufio.NewReader(os.Stdin)
	for {
		line, rerr := r.ReadString('\n')
		if rerr != nil {
			return
		}
		out := "ok"
		var at, n, c int
		switch {
		case strings.HasPrefix(line, "map"):
			var how, path string
			fmt.Sscanf(line, "%s %d %s", &how, &n, &path)
			flags := os.O_RDWR
			if how == "mapappend" {
				flags |= os.O_APPEND
			}
			if f, err = os.OpenFile(path, flags, 0); err != nil {
				break
			}
			mem, err = syscall.Mmap(int(f.Fd()), 0, n, syscall.PROT_READ|syscall.PROT_WRITE, syscall.MAP_SHARED)
		case strings.HasPrefix(line, "write"):
			fmt.Sscanf(line, "write %d %d %d", &at, &n, &c)
			pattern(mem[at:at+n], byte(c))
		case strings.HasPrefix(line, "sync"):
			err = unix.Msync(mem, unix.MS_SYNC)
		case strings.HasPrefix(line, "sum"):
			out = sum(mem)
		case strings.HasPrefix(line, "unmap"):
			if err = syscall.Munmap(mem); err == nil {
				err = f.Close()
			}
		}
		if err != nil {
			out = "error " + err.Error()
		}
		fmt.Println(out)
	}
}
