//go:build linux

package main

import (
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/jacobsa/fuse"
	"github.com/jacobsa/fuse/fuseutil"

	"github.com/tejaswankalluri/open-spacefs/internal/control"
	"github.com/tejaswankalluri/open-spacefs/internal/daemonctl"
	"github.com/tejaswankalluri/open-spacefs/internal/fence"
	"github.com/tejaswankalluri/open-spacefs/internal/metalog"
	"github.com/tejaswankalluri/open-spacefs/internal/store/s3test"
)

// These tests are about the ways in which a daemon ends or cannot start.

// newMounted returns a computer with a new drive that is mounted.
func newMounted(t *testing.T) (*s3test.Server, *computer) {
	t.Helper()
	b := s3test.New(t, "")
	c := newComputer(t, b)
	c.run(0, []string{"create", testSpace})
	c.mount()
	return b, c
}

func (c *computer) wantEnd(limit time.Duration) {
	c.t.Helper()
	e := c.entry()
	if e == nil {
		c.t.Fatal("no entry")
	}
	eventually(c.t, "the end of the daemon", limit, func() bool { return !e.Running() })
}

// lastPending is what the daemon has noted at its end.
func (c *computer) lastPending() string {
	c.t.Helper()
	data, err := os.ReadFile(filepath.Join(c.folder(), "last-status.json"))
	must(c.t, err)
	var st control.Status
	must(c.t, json.Unmarshal(data, &st))
	return st.Pending.String()
}

func TestV3UnmountOffline(t *testing.T) {
	b, c := newMounted(t)
	must(t, write(c.path("a"), []byte("before"), false))
	c.run(0, []string{"sync", testSpace})
	b.SetDown(true)
	must(t, write(c.path("a"), []byte("after"), false))
	must(t, write(c.path("b"), []byte("new"), false))
	c.run(1, []string{"sync", testSpace, "--wait", "1s"}, "cannot be reached", "not uploaded yet")
	c.run(0, []string{"unmount", testSpace, "--wait", "1s"}, "not uploaded yet", "Mount the space again")
	if !c.has("unsent") || c.lastPending() == "0" {
		t.Errorf("the mark is gone, or %s changes are left", c.lastPending())
	}
	c.run(0, []string{"status"}, "not mounted", "are saved on this computer")
	c.run(1, []string{"forget", testSpace}, "nothing was removed")

	c.mount() // without a network
	c.want("a", []byte("after"))
	c.want("b", []byte("new"))
	if st := c.status(); st.Online || !st.Looked.IsZero() || st.Pending.None() {
		t.Errorf("status without a network: %+v", st)
	}
	b.SetDown(false)
	c.run(0, []string{"sync", testSpace, "--wait", "1m"}, "Everything is uploaded.")
	c.unmount()
	if c.has("unsent") || c.lastPending() != "0" {
		t.Error("the mark is there, or changes are left")
	}
	c.run(0, []string{"forget", testSpace}, "still in the bucket")
	other := newComputer(t, b)
	other.mount()
	other.want("a", []byte("after"))
	other.want("b", []byte("new"))
}

func TestV3FirstMountOffline(t *testing.T) {
	b := s3test.New(t, "")
	c := newComputer(t, b)
	c.run(0, []string{"create", testSpace})
	b.SetDown(true)
	c.run(6, []string{"mount", testSpace, "--at", c.mnt}, "needs the internet")
	c.run(0, []string{"status"}, "no mounts")
	b.SetDown(false)
	c.mount()
}

func TestV3UnmountInUse(t *testing.T) {
	_, c := newMounted(t)
	must(t, os.Mkdir(c.path("d"), 0o755))
	sleep := exec.Command("sleep", "60")
	sleep.Dir = c.path("d")
	must(t, sleep.Start())
	defer func() { _ = sleep.Process.Kill(); _ = sleep.Wait() }()
	c.run(1, []string{"unmount", testSpace}, "still in use", fmt.Sprintf("sleep (%d)", sleep.Process.Pid))
	must(t, write(c.path("d/a"), []byte("goes on"), false))
	must(t, sleep.Process.Kill())
	_ = sleep.Wait()
	c.unmount()
}

func TestV3Signals(t *testing.T) {
	for _, busy := range []bool{false, true} {
		t.Run(fmt.Sprint("busy ", busy), func(t *testing.T) {
			_, c := newMounted(t)
			must(t, write(c.path("a"), noise(3<<20), false))
			var f *os.File
			if busy {
				f = open(t, c.path("a"), os.O_RDWR)
				_, err := f.WriteAt([]byte("changed"), 5)
				must(t, err)
			}
			must(t, syscall.Kill(c.entry().PID, syscall.SIGTERM))
			c.wantEnd(15 * time.Second)
			if c.has("unsent") {
				t.Error("not everything is uploaded")
			}
			c.run(0, []string{"status"}, "has ended")
			if busy {
				if _, err := f.WriteAt([]byte("x"), 0); err == nil {
					t.Error("a write after the end was taken")
				}
				f.Close()
			}
			c.mount()
			want := noise(3 << 20)
			if busy {
				copy(want[5:], "changed")
			}
			c.want("a", want)
			c.unmount()
		})
	}
	t.Run("twice", func(t *testing.T) { // the second one means: now
		b, c := newMounted(t)
		b.SetDown(true)
		must(t, write(c.path("a"), []byte("a"), false))
		pid := c.entry().PID
		must(t, syscall.Kill(pid, syscall.SIGTERM))
		time.Sleep(time.Second)
		must(t, syscall.Kill(pid, syscall.SIGTERM))
		c.wantEnd(5 * time.Second)
		if !c.has("unsent") || c.lastPending() == "0" {
			t.Error("it forgets what is not uploaded")
		}
		b.SetDown(false)
		c.mount()
		c.want("a", []byte("a"))
	})
}

func TestV3UnmountedByOthers(t *testing.T) {
	_, c := newMounted(t)
	must(t, write(c.path("a"), []byte("a"), false))
	if out, err := exec.Command("fusermount3", "-u", c.mnt).CombinedOutput(); err != nil {
		t.Fatalf("%v %s", err, out)
	}
	c.wantEnd(15 * time.Second)
	if c.has("unsent") {
		t.Error("not everything is uploaded")
	}
	c.run(0, []string{"unmount", testSpace}, "unmounted", "Everything is uploaded.")
}

// After SIGKILL the dead mount goes away, and what was saved is there.
func TestV3Killed(t *testing.T) {
	b, c := newMounted(t)
	b.SetDown(true)
	must(t, write(c.path("a"), []byte("a"), true))
	must(t, syscall.Kill(c.entry().PID, syscall.SIGKILL))
	c.wantEnd(5 * time.Second)
	b.SetDown(false)
	c.run(0, []string{"status"}, "has ended", "There may be changes")
	c.mount()
	c.want("a", []byte("a"))
	c.unmount()
}

// After a crash all commands say the same, and what they advise works. The kernel knows the
// whole tree here, so it could answer without the daemon.
func TestV3AdviceAfterCrash(t *testing.T) {
	for _, how := range []string{"mount again", "unmount FOLDER", "unmount NAME"} {
		t.Run(how, func(t *testing.T) {
			_, c := newMounted(t)
			must(t, os.Mkdir(c.path("d"), 0o755))
			for i := range 30 {
				must(t, write(c.path(fmt.Sprintf("d/%d", i)), noise(1000+i), true))
			}
			must(t, os.Rename(c.path("d/1"), c.path("moved")))
			must(t, os.Remove(c.path("d/2")))
			for range 2 {
				if out, err := exec.Command("ls", "-lR", c.mnt).CombinedOutput(); err != nil {
					t.Fatalf("%v %s", err, out)
				}
			}
			must(t, syscall.Kill(c.entry().PID, syscall.SIGKILL))
			c.wantEnd(5 * time.Second)
			if !c.isMounted() {
				t.Fatal("no dead mount, so this tests nothing")
			}
			if text := c.run(0, []string{"status"}, "has ended", "ospacefs mount "+testSpace); strings.Contains(text, "not mounted.") {
				t.Errorf("two entries: %s", text)
			}
			switch how {
			case "unmount FOLDER":
				c.run(0, []string{"unmount", c.mnt}, "unmounted")
			case "unmount NAME":
				c.run(0, []string{"unmount", testSpace}, "unmounted")
			}
			if how != "mount again" && c.isMounted() {
				t.Error("it says unmounted, and the dead mount is still there")
			}
			c.mount()
			c.want("moved", noise(1001))
			c.want("d/3", noise(1003))
			c.run(0, []string{"sync", testSpace}, "Everything is uploaded.")
			c.unmount()
			c.run(0, []string{"status"}, "no mounts")
			c.run(0, []string{"forget", testSpace}, "still in the bucket")
		})
	}
}

func TestV3CreateAgain(t *testing.T) {
	b := s3test.New(t, "")
	c := newComputer(t, b)
	c.run(0, []string{"create", testSpace}, "is ready")
	if text := c.run(0, []string{"create", testSpace}, "already, so none was made", "Nothing was saved in it yet", "ospacefs mount "+testSpace); strings.Contains(text, "is ready") {
		t.Error(text)
	}
	c.mount()
	must(t, write(c.path("a"), []byte("a"), false))
	c.unmount()
	c.run(1, []string{"create", testSpace}, "already", "ospacefs mount "+testSpace)
}

// The daemon can be reached although the ospacefs that has started it was killed.
func TestV3CommandKilled(t *testing.T) {
	b := s3test.New(t, "")
	c := newComputer(t, b)
	c.run(0, []string{"create", testSpace})
	b.Set(func(s *s3test.Server) { s.Latency = 100 * time.Millisecond })
	cmd := c.cmd("mount", testSpace, "--at", c.mnt)
	must(t, cmd.Start())
	eventually(t, "an entry", 10*time.Second, func() bool { return c.entry() != nil })
	must(t, cmd.Process.Kill())
	_ = cmd.Wait()
	eventually(t, "a socket in the entry", 20*time.Second, func() bool { return c.entry().Socket != "" })
	must(t, write(c.path("a"), []byte("a"), false))
	c.unmount()
}

func TestV3RefusedDrives(t *testing.T) {
	b, c := newMounted(t)
	must(t, write(c.path("a"), []byte("a"), false))
	c.unmount()

	b.Delete(fence.Key(testSpace)) // it comes back
	c.run(0, []string{"mount", testSpace, "--at", c.mnt}, "was made again")
	if _, _, ok := b.Get(fence.Key(testSpace)); !ok {
		t.Error("no fence")
	}
	c.run(0, []string{"status"}, "Needs you: Somebody has deleted")
	c.unmount()

	b.Delete(metalog.RootKey(testSpace))
	c.run(6, []string{"mount", testSpace, "--at", c.mnt}, "missing or damaged")
	b.Put(metalog.RootKey(testSpace), []byte("damaged"))
	c.run(6, []string{"mount", testSpace, "--at", c.mnt}, "missing or damaged")

	// Another drive of the same name. Nothing may be sent to it.
	for _, k := range b.Keys("spaces/" + testSpace + "/v3/") {
		b.Delete(k)
	}
	c.run(6, []string{"mount", testSpace, "--at", c.mnt}, "Check the settings first")
	c.run(1, []string{"create", testSpace}, "Check the settings first")
	other := newComputer(t, b)
	other.run(0, []string{"create", testSpace})
	before := b.Counts()["PUT"]
	c.run(6, []string{"mount", testSpace, "--at", c.mnt}, "deleted and made again")
	if n := b.Counts()["PUT"]; n != before {
		t.Errorf("%d PUTs", n-before)
	}
	c.run(0, []string{"forget", testSpace, "--keep-copy"}, "forgotten")
	c.mount()
	c.unmount()

	// The same drive at another address, as if the bucket was renamed or copied.
	conf := c.dir + "/config.yaml"
	data, err := os.ReadFile(conf)
	must(t, err)
	must(t, os.WriteFile(conf, []byte(strings.Replace(string(data), "127.0.0.1", "localhost", 1)), 0o600))
	c.run(6, []string{"mount", testSpace, "--at", c.mnt}, "or a copy of it", "--folder")
}

// One folder, two daemons.
func TestV3Twice(t *testing.T) {
	_, c := newMounted(t)
	must(t, os.Remove(filepath.Join(c.dir, "state", "open-spacefs", "mounts", testSpace+".json")))
	second := c.mnt + "2"
	out, err := c.cmd("mount", testSpace, "--at", second).CombinedOutput()
	if err == nil || !strings.Contains(string(out), "in use by another ospacefs") {
		t.Errorf("%v: %s", err, out)
	}
	must(t, write(c.path("a"), []byte("a"), false))
	if out, err := exec.Command("fusermount3", "-u", c.mnt).CombinedOutput(); err != nil {
		t.Fatalf("fusermount3: %v: %s", err, out)
	}
	eventually(t, "the end", 20*time.Second, func() bool { return !c.has("unsent") })
}

// mapped maps the first bytes of a file, as programs with a database do.
func mapped(t *testing.T, path string, n int) (m []byte, end func()) {
	t.Helper()
	f := open(t, path, os.O_RDWR)
	m, err := syscall.Mmap(int(f.Fd()), 0, n, syscall.PROT_READ|syscall.PROT_WRITE, syscall.MAP_SHARED)
	must(t, err)
	return m, sync.OnceFunc(func() { _ = syscall.Munmap(m); f.Close() })
}

// isMounted looks whether something is mounted, without asking it.
func (c *computer) isMounted() bool {
	data, err := os.ReadFile("/proc/self/mountinfo")
	must(c.t, err)
	return strings.Contains(string(data), " "+c.mnt+" ")
}

// The kernel keeps what was written through a memory map, and only gives it if asked.
func TestV3MemoryMap(t *testing.T) {
	setUp := func(t *testing.T) (b *s3test.Server, c *computer, m []byte, end func()) {
		b, c = newMounted(t)
		must(t, write(c.path("a"), []byte("before"), false))
		c.run(0, []string{"sync", testSpace})
		m, end = mapped(t, c.path("a"), 6)
		t.Cleanup(end)
		copy(m, "second")
		return b, c, m, end
	}
	again := func(t *testing.T, c *computer, want string) {
		if c.has("unsent") || c.lastPending() != "0" {
			t.Errorf("the mark is there, or %s changes", c.lastPending())
		}
		c.mount()
		c.want("a", []byte(want))
		c.unmount()
	}
	t.Run("sync", func(t *testing.T) {
		b, c, _, end := setUp(t)
		c.run(0, []string{"sync", testSpace}, "Everything is uploaded.")
		other := newComputer(t, b)
		other.mount()
		other.want("a", []byte("second"))
		end()
		c.unmount()
	})
	t.Run("unmount", func(t *testing.T) {
		_, c, _, end := setUp(t)
		end()
		c.unmount()
		again(t, c, "second")
	})
	t.Run("signal", func(t *testing.T) {
		_, c, _, end := setUp(t)
		must(t, syscall.Kill(c.entry().PID, syscall.SIGTERM))
		c.wantEnd(20 * time.Second)
		end()
		again(t, c, "second")
	})
	// The program goes on while the daemon uploads.
	t.Run("later", func(t *testing.T) {
		b, c, m, end := setUp(t)
		b.SetDown(true)
		must(t, syscall.Kill(c.entry().PID, syscall.SIGTERM))
		eventually(t, "the unmount", 10*time.Second, func() bool { return !c.isMounted() })
		for i := range 40 { // for longer than the daemon needs to ask the kernel once
			copy(m, fmt.Sprintf("no. %2d", i))
			time.Sleep(100 * time.Millisecond)
		}
		b.SetDown(false)
		c.wantEnd(25 * time.Second)
		end()
		again(t, c, "no. 39")
	})
}

// While the daemon uploads after the unmount, no command says that the drive is mounted.
func TestV3Finishing(t *testing.T) {
	b, c := newMounted(t)
	b.SetDown(true)
	must(t, write(c.path("a"), []byte("a"), false))
	must(t, syscall.Kill(c.entry().PID, syscall.SIGTERM))
	eventually(t, "the unmount", 10*time.Second, func() bool { return !c.isMounted() })
	c.run(1, []string{"forget", testSpace}, "still uploads what is left")
	c.run(6, []string{"mount", testSpace, "--at", c.mnt}, "still uploads what is left")
	c.run(0, []string{"status"}, "Unmounted.", "Uploading: ")
	b.SetDown(false)
	c.run(0, []string{"unmount", testSpace}, "Everything is uploaded.")
	c.run(0, []string{"forget", testSpace}, "still in the bucket")
}

// A command for one drive never takes away the mount of another one, also not of a drive of
// the old format or one that does not exist.
func TestV3OthersMountStays(t *testing.T) {
	_, c := newMounted(t)
	must(t, write(c.path("a"), []byte("first"), false))
	f := open(t, c.path("a"), os.O_RDWR)
	defer f.Close()
	id, err := daemonctl.MountID(c.mnt)
	must(t, err)
	c.run(6, []string{"mount", "photo", "--at", c.mnt}, "Something else is mounted at "+c.mnt)
	// An old drive that was mounted here before a crash.
	mounts := filepath.Join(c.dir, "state", "open-spacefs", "mounts")
	must(t, os.WriteFile(filepath.Join(mounts, "older.json"), fmt.Appendf(nil, `{"space":"older","pid":4194304,"proc_start":"x","mountpoint":%q,"admin_addr":""}`, c.mnt), 0o600))
	_ = c.cmd("unmount", "older").Run()
	if now, err := daemonctl.MountID(c.mnt); err != nil || now != id {
		t.Fatalf("%q is mounted there now, not %q; %v", now, id, err)
	}
	_, err = f.WriteString("second")
	must(t, err)
	f.Close()
	c.want("a", []byte("second"))
	c.unmount()
}

// The same for a mount that is not from ospacefs, and for files in the folder.
func TestV3FolderInUse(t *testing.T) {
	b := s3test.New(t, "")
	c := newComputer(t, b)
	c.run(0, []string{"create", testSpace})
	refused := func(why string) {
		t.Helper()
		for _, name := range []string{testSpace, "photo"} { // a new drive, and one that does not exist
			c.run(6, []string{"mount", name, "--at", c.mnt}, why)
		}
	}
	must(t, os.Mkdir(c.mnt, 0o755))
	must(t, os.WriteFile(c.path("mine"), []byte("x"), 0o600))
	refused("There are files in the folder " + c.mnt)
	c.want("mine", []byte("x"))
	must(t, os.Remove(c.path("mine")))

	m, err := fuse.Mount(c.mnt, fuseutil.NewFileSystemServer(&fuseutil.NotImplementedFileSystem{}), &fuse.MountConfig{FSName: "other", Subtype: "other"})
	must(t, err)
	id, err := daemonctl.MountID(c.mnt)
	must(t, err)
	refused("Something else is mounted at " + c.mnt)
	if now, err := daemonctl.MountID(c.mnt); err != nil || now != id || id == "" {
		t.Errorf("%q is mounted there now, not %q; %v", now, id, err)
	}
	must(t, fuse.Unmount(c.mnt))
	must(t, m.Join(t.Context()))
	c.mount()
	c.unmount()
}

// status names a file that two computers have changed with its whole path, also after the
// next mount.
func TestV3Conflict(t *testing.T) {
	b, c := newMounted(t)
	must(t, os.MkdirAll(c.path("Taxes/old"), 0o755))
	must(t, write(c.path("Taxes/old/a.ods"), []byte("first"), false))
	c.run(0, []string{"sync", testSpace})
	other := newComputer(t, b)
	other.mount()
	other.want("Taxes/old/a.ods", []byte("first"))
	other.run(0, []string{"unmount", testSpace})
	b.SetDown(true)
	other.mount()
	must(t, write(other.path("Taxes/old/a.ods"), []byte("of the other"), false))
	other.run(0, []string{"unmount", testSpace, "--wait", "10ms"}, "not uploaded yet")
	b.SetDown(false)
	must(t, write(c.path("Taxes/old/a.ods"), []byte("of this one"), false))
	c.run(0, []string{"sync", testSpace, "--wait", "1m"}, "Everything is uploaded.")
	other.mount()
	other.run(0, []string{"sync", testSpace, "--wait", "1m"}, "Everything is uploaded.")
	other.want("Taxes/old/a.ods", []byte("of this one"))
	entries, err := os.ReadDir(other.path("Taxes/old"))
	must(t, err)
	if len(entries) != 2 {
		t.Fatalf("%d files", len(entries))
	}
	text := other.run(0, []string{"status"}, "Taxes/old/", "conflict", "Another computer has changed it too")
	other.unmount()
	other.mount()
	if again := other.run(0, []string{"status"}, "Taxes/old/"); strings.Count(again, "Taxes/old/") != strings.Count(text, "Taxes/old/") {
		t.Errorf("before:\n%s\nafter the next mount:\n%s", text, again)
	}
	t.Log(text)
	other.unmount()
	c.unmount()
}

// The folder of the user in /run goes away at the last logout, and comes back later.
func TestV3SocketGone(t *testing.T) {
	_, c := newMounted(t)
	must(t, write(c.path("a"), []byte("a"), false))
	run := filepath.Join(c.dir, "run")
	must(t, os.RemoveAll(run))
	must(t, os.WriteFile(run, nil, 0o600)) // the daemon cannot make a folder here
	time.Sleep(6 * time.Second)
	must(t, os.Remove(run))
	must(t, os.Mkdir(run, 0o700))
	eventually(t, "the socket", 15*time.Second, func() bool { _, err := os.Stat(c.entry().Socket); return err == nil })
	c.run(0, []string{"status"}, "Everything is uploaded")
	c.run(0, []string{"sync", testSpace}, "Everything is uploaded.")
	c.unmount()
}

// Two folders for the state are two computers, also with one folder for the sockets.
func TestV3TwoStates(t *testing.T) {
	b, c := newMounted(t)
	two := newComputer(t, b)
	for i, kv := range two.env {
		if strings.HasPrefix(kv, "XDG_RUNTIME_DIR=") {
			two.env[i] = "XDG_RUNTIME_DIR=" + c.dir + "/run"
		}
	}
	two.mount()
	c.unmount()
	if c.isMounted() || !two.isMounted() || !two.entry().Running() {
		t.Error("the wrong drive was unmounted")
	}
	two.unmount()
}

// The own mount has left its folder, but a program still uses it. What is mounted there
// now is not to be touched.
func TestV3OtherMountAtFolder(t *testing.T) {
	b, c := newMounted(t)
	must(t, write(c.path("a"), []byte("a"), false))
	f := open(t, c.path("a"), os.O_RDWR)
	defer f.Close()
	if out, err := exec.Command("fusermount3", "-u", "-z", c.mnt).CombinedOutput(); err != nil {
		t.Fatalf("%v %s", err, out)
	}
	two := newComputer(t, b)
	two.mnt = c.mnt
	two.mount()
	_, err := f.WriteAt([]byte("b"), 0)
	must(t, err)
	must(t, syscall.Kill(c.entry().PID, syscall.SIGTERM))
	c.wantEnd(40 * time.Second)
	if !two.isMounted() {
		t.Fatal("the daemon has unmounted what somebody else has mounted")
	}
	eventually(t, "what the first has saved", 20*time.Second, func() bool {
		data, _ := os.ReadFile(two.path("a"))
		return string(data) == "b"
	})
	two.unmount()
}

// If the mount fails, and there are changes of earlier although the mark is missing, it is
// there afterwards.
func TestV3MountFails(t *testing.T) {
	b, c := newMounted(t)
	b.SetDown(true)
	must(t, write(c.path("a"), []byte("a"), false))
	c.run(0, []string{"unmount", testSpace, "--wait", "1s"}, "not uploaded yet")
	must(t, os.Remove(filepath.Join(c.folder(), "unsent")))
	env, broken := c.env, filepath.Join(c.dir, "broken")
	must(t, os.Mkdir(broken, 0o700))
	must(t, os.WriteFile(filepath.Join(broken, "fusermount3"), []byte("#!/bin/sh\nexit 1\n"), 0o700))
	for i, kv := range c.env {
		if strings.HasPrefix(kv, "PATH=") {
			c.env = append(append(append([]string{}, env[:i]...), "PATH="+broken), env[i+1:]...)
		}
	}
	c.run(6, []string{"mount", testSpace, "--at", c.mnt}, "ospacefs logs "+testSpace)
	c.env = env
	if !c.has("unsent") {
		t.Error("the mark is gone, and there are changes")
	}
	b.SetDown(false)
	c.mount()
	c.want("a", []byte("a"))
	c.unmount()
}

func TestV3Socket(t *testing.T) {
	_, c := newMounted(t)
	e := c.entry()
	for path, want := range map[string]os.FileMode{e.Socket: 0o600, filepath.Dir(e.Socket): 0o700} {
		if st, err := os.Stat(path); err != nil || st.Mode().Perm() != want {
			t.Errorf("%s: %v, %v", path, st.Mode(), err)
		}
	}
	ask := func(request string) string {
		conn, err := net.Dial("unix", e.Socket)
		must(t, err)
		defer conn.Close()
		_, err = io.WriteString(conn, request)
		must(t, err)
		_ = conn.SetReadDeadline(time.Now().Add(5 * time.Second))
		out, _ := io.ReadAll(conn)
		return string(out)
	}
	for request, want := range map[string]string{
		`{"call":"stop","gently":true}`:  "other-version",
		`{"call":"dance"}`:               "other-version",
		`{"call":"changes"}`:             `"result":[]`,
		`{"call":"discard","ids":["1"]}`: "no-such-change",
		`{"call":"discard","id":"1"}`:    "other-version",
		`{"call":"status"}`:              `"end":true`,
		`{"call":"sync","wait":1000000}`: `"end":true`,
	} {
		if got := ask(request); !strings.Contains(got, want) {
			t.Errorf("%s: %s", request, got)
		}
	}
	// Whoever knows only the address must not take it for an old drive.
	resp, err := http.Get("http://" + e.AdminAddr + "/readyz")
	must(t, err)
	defer resp.Body.Close()
	var ready struct{ Format, Socket string }
	if err := json.NewDecoder(resp.Body).Decode(&ready); err != nil || ready.Format != "v3" || ready.Socket != e.Socket {
		t.Errorf("readyz: %+v, %v", ready, err)
	}
	c.unmount()
	if _, err := os.Stat(e.Socket); err == nil {
		t.Error("the socket is still there")
	}
}
