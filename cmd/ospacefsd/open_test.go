//go:build linux

package main

import (
	"bytes"
	"io"
	"os"
	"runtime"
	"strings"
	"syscall"
	"testing"
	"time"

	"golang.org/x/sys/unix"

	"github.com/tejaswankalluri/open-spacefs/internal/daemonctl"
)

// These tests are about files that a program has open.

func open(t *testing.T, path string, flag int) *os.File {
	t.Helper()
	f, err := os.OpenFile(path, flag, 0)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { f.Close() })
	return f
}

func must(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func (r *rig) wantEnd(e *daemonctl.Entry, limit time.Duration) {
	r.t.Helper()
	for end := time.Now().Add(limit); e.Running(); time.Sleep(20 * time.Millisecond) {
		if time.Now().After(end) {
			r.t.Fatalf("the daemon still runs\n%s", r.log())
		}
	}
}

// The daemon knows of a write at once. If the kernel kept it, status would not show it,
// and after the next burst of writes the file would be stored half changed.
func TestWriteIsKnownAtOnce(t *testing.T) {
	r := newRig(t)
	r.mount()
	must(t, write(r.path("a"), noise(5000), false))
	f := open(t, r.path("a"), os.O_RDWR)
	_, err := f.WriteAt([]byte("changed"), 100)
	must(t, err)
	r.wantRun(0, []string{"status"}, "not uploaded: 1 file, ", ": a")
}

// The size and the time of an open file, and what others read of it.
func TestOpenFileIsShown(t *testing.T) {
	r := newRig(t)
	r.mount()
	must(t, write(r.path("log"), []byte("start\n"), false))
	a, b := open(t, r.path("log"), os.O_WRONLY|os.O_APPEND), open(t, r.path("log"), os.O_WRONLY|os.O_APPEND)
	tail := open(t, r.path("log"), os.O_RDONLY)
	want := "start\n"
	seen, err := io.ReadAll(tail)
	must(t, err)
	last := time.Now().Add(-time.Second)
	for i := range 20 {
		for _, f := range []*os.File{a, b} {
			line := strings.Repeat("x", i) + "\n"
			_, err := f.WriteString(line)
			must(t, err)
			want += line
			info, err := os.Stat(r.path("log"))
			must(t, err)
			if info.Size() != int64(len(want)) || info.ModTime().Before(last) {
				t.Errorf("size %d, want %d; time %v, before %v", info.Size(), len(want), info.ModTime(), last)
			}
			last = info.ModTime()
			more, err := io.ReadAll(tail)
			must(t, err)
			seen = append(seen, more...)
		}
	}
	if string(seen) != want {
		t.Errorf("tail has seen\n%q, want\n%q", seen, want)
	}
	must(t, a.Truncate(10))
	if info, err := os.Stat(r.path("log")); err != nil || info.Size() != 10 {
		t.Errorf("after truncate: %d, %v", info.Size(), err)
	}
	_, err = b.WriteString("end\n")
	must(t, err)
	must(t, a.Close())
	must(t, b.Close())
	r.wantStored("log", []byte(want[:10]+"end\n"))
}

// close does not change the time that programs like make and git remember, and cp -p sets.
func TestTimeStays(t *testing.T) {
	r := newRig(t)
	_, e := r.mount()
	f, err := os.Create(r.path("a"))
	must(t, err)
	_, err = f.Write(noise(10))
	must(t, err)
	before, err := f.Stat()
	must(t, err)
	time.Sleep(1100 * time.Millisecond) // the bucket has only seconds
	must(t, f.Close())
	if after, err := os.Stat(r.path("a")); err != nil || !after.ModTime().Equal(before.ModTime()) {
		t.Errorf("%v before close, %v after it, %v", before.ModTime(), after.ModTime(), err)
	}

	set := time.Unix(1e9, 0)
	f = open(t, r.path("a"), os.O_RDWR)
	_, err = f.Write(noise(11))
	must(t, err)
	must(t, unix.Futimes(int(f.Fd()), []unix.Timeval{{Sec: 1e9}, {Sec: 1e9}}))
	must(t, f.Close())
	for range 2 {
		if info, err := os.Stat(r.path("a")); err != nil || !info.ModTime().Equal(set) {
			t.Errorf("time %v, %v, want %v", info.ModTime(), err, set)
		}
		r.wantRun(0, []string{"unmount", testSpace}, "unmounted")
		r.wantEnd(e, time.Second)
		_, e = r.mount()
	}
}

// The system stops the daemon while a program has written to a file and has it open.
func TestStopWithOpenFile(t *testing.T) {
	r := newRig(t)
	_, e := r.mount()
	written, mapped := noise(5<<20), noise(3<<20)
	must(t, write(r.path("mapped"), mapped, false))
	m := open(t, r.path("mapped"), os.O_RDWR)
	mem, err := unix.Mmap(int(m.Fd()), 0, len(mapped), unix.PROT_READ|unix.PROT_WRITE, unix.MAP_SHARED)
	must(t, err)
	defer unix.Munmap(mem)
	f, err := os.Create(r.path("written"))
	must(t, err)
	defer f.Close()
	_, err = f.Write(written)
	must(t, err)
	for i := 0; i < len(mem); i += 1000 { // and no msync
		mem[i]++
		mapped[i]++
	}
	must(t, syscall.Kill(e.PID, syscall.SIGTERM))
	r.wantEnd(e, 20*time.Second)
	got := r.unsaved()
	for name, want := range map[string][]byte{"written": written, "mapped": mapped} {
		if !bytes.Equal(got[name+".incomplete"], want) {
			t.Errorf("%s: %d bytes are kept, or others\n%s", name, len(got[name+".incomplete"]), r.log())
		}
	}
}

// A signal to a program does not make its close fail.
func TestSignalDuringClose(t *testing.T) {
	r := newRig(t)
	r.mount()
	r.b.set(false, 400*time.Millisecond)
	f, err := os.Create(r.path("a"))
	must(t, err)
	_, err = f.Write(noise(3000))
	must(t, err)
	thread, done := make(chan int), make(chan error)
	go func() {
		runtime.LockOSThread()
		defer runtime.UnlockOSThread()
		thread <- unix.Gettid()
		done <- f.Close()
	}()
	id := <-thread
	time.Sleep(100 * time.Millisecond)
	must(t, unix.Tgkill(os.Getpid(), id, unix.SIGURG)) // the one that Go sends to itself
	if err := <-done; err != nil {
		t.Error(err)
	}
	r.wantStored("a", noise(3000))
}

// A program has its file open while it gets another name.
func TestRenameOfOpenFile(t *testing.T) {
	r := newRig(t)
	r.mount()
	must(t, write(r.path("doc"), noise(3000), false))
	f, err := os.Create(r.path("tmp"))
	must(t, err)
	defer f.Close()
	early := open(t, r.path("tmp"), os.O_WRONLY|os.O_APPEND)
	_, err = f.WriteString("one, ")
	must(t, err)
	must(t, os.Rename(r.path("tmp"), r.path("doc")))
	r.wantStored("doc", []byte("one, ")) // from now on, or the kill of the daemon would lose both
	_, err = f.WriteString("two, ")
	must(t, err)
	_, err = early.WriteString("three")
	must(t, err)
	if info, err := f.Stat(); err != nil || info.Size() != 15 {
		t.Errorf("fstat: %v", err)
	}
	must(t, f.Truncate(14))
	must(t, f.Close())
	must(t, early.Close())
	r.wantStored("doc", []byte("one, two, thre"))
	if _, ok := r.b.file(t, "tmp"); ok {
		t.Error("the old name is in the bucket")
	}
}

// A program that has a file open reads and writes that file, also when another one has its
// name since.
func TestOpenFileStaysTheSame(t *testing.T) {
	r := newRig(t)
	r.mount()
	must(t, write(r.path("a"), []byte("first"), false))
	must(t, write(r.path("b"), []byte("second"), false))
	r.wantRun(0, []string{"unmount", testSpace}, "unmounted")
	r.mount()
	first := open(t, r.path("a"), os.O_RDWR)
	must(t, os.Rename(r.path("a"), r.path("c")))
	must(t, os.Rename(r.path("b"), r.path("a")))
	if got, err := io.ReadAll(first); err != nil || string(got) != "first" {
		t.Errorf("read: %q, %v", got, err)
	}
	_, err := first.WriteString("!")
	must(t, err)
	must(t, first.Close())
	r.wantStored("c", []byte("first!"))
	r.wantStored("a", []byte("second"))
	r.wantFile(r.path("a"), []byte("second"))
}

// fsync means the file, not the handle.
func TestSyncOfAnotherHandle(t *testing.T) {
	r := newRig(t)
	r.mount()
	must(t, write(r.path("a"), noise(3000), false))
	r.wantRun(0, []string{"unmount", testSpace}, "unmounted")
	r.mount()
	early := open(t, r.path("a"), os.O_RDONLY)
	f := open(t, r.path("a"), os.O_RDWR)
	defer f.Close()
	data := noise(3001)
	_, err := f.Write(data)
	must(t, err)
	r.b.set(true, 0)
	if early.Sync() == nil {
		t.Error("fsync reports success without a network")
	}
	r.b.set(false, 0)
	must(t, early.Sync())
	r.wantStored("a", data)
}

// rm and mv fail without a network. What another program has written to the file is still
// there, and it hears the truth from fsync.
func TestFailedRemoveOfOpenFile(t *testing.T) {
	r := newRig(t)
	r.mount()
	for _, name := range []string{"doc", "tmp"} {
		must(t, write(r.path(name), noise(3000), false))
	}
	data := noise(3001)
	f, g := open(t, r.path("doc"), os.O_RDWR), open(t, r.path("tmp"), os.O_RDWR)
	_, err := f.Write(data)
	must(t, err)
	_, err = g.WriteString("changed")
	must(t, err)
	r.b.set(true, 0)
	if os.Remove(r.path("doc")) == nil || os.Rename(r.path("tmp"), r.path("doc")) == nil {
		t.Error("rm or mv reports success")
	}
	if f.Sync() == nil {
		t.Error("fsync reports success")
	}
	r.b.set(false, 0)
	must(t, f.Sync())
	r.wantStored("doc", data)
}

// A stored file grows with a gap, and others read it and add to it before it is uploaded.
func TestGapInOpenFile(t *testing.T) {
	r := newRig(t)
	r.mount()
	old := noise(10000)
	must(t, write(r.path("a"), old, false))
	r.wantRun(0, []string{"unmount", testSpace}, "unmounted")
	r.mount()
	f, log := open(t, r.path("a"), os.O_RDWR), open(t, r.path("a"), os.O_WRONLY|os.O_APPEND)
	const end = 1 << 20
	_, err := f.WriteAt([]byte("end"), end)
	must(t, err)
	want := make([]byte, end+3)
	copy(want, old)
	copy(want[end:], "end")
	r.wantFile(r.path("a"), want)
	_, err = log.WriteString("more")
	must(t, err)
	must(t, f.Close())
	must(t, log.Close())
	r.wantStored("a", append(want, "more"...))
}
