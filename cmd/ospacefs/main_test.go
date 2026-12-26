//go:build linux

package main

import (
	"bytes"
	"crypto/rand"
	"encoding/json"
	"fmt"
	"io/fs"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/tejaswankalluri/open-spacefs/internal/daemonctl"
	"github.com/tejaswankalluri/open-spacefs/internal/drive"
	"github.com/tejaswankalluri/open-spacefs/internal/metalog"
	"github.com/tejaswankalluri/open-spacefs/internal/pack"
	"github.com/tejaswankalluri/open-spacefs/internal/store"
	"github.com/tejaswankalluri/open-spacefs/internal/store/s3test"
	"github.com/tejaswankalluri/open-spacefs/internal/testenv"
)

// These tests use the program as people do: one file in a folder, with a real mount and the
// S3 server for tests.

const testVersion = "v9.8.7-test"

// TestMain also is the program, if it has its name or that of the daemon.
func TestMain(m *testing.M) {
	switch filepath.Base(os.Args[0]) {
	case "ospacefs", daemonctl.DaemonName:
		version = testVersion
		main()
		return
	}
	os.Exit(testenv.Run(m))
}

func must(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

// computer has its own programs, settings, state and mount point.
type computer struct {
	t   *testing.T
	b   *s3test.Server
	dir string
	mnt string
	env []string
}

func newComputer(t *testing.T) *computer {
	t.Helper()
	dir, err := os.MkdirTemp("", "t618-") // the path of a socket must be short
	must(t, err)
	c := &computer{t: t, b: s3test.New(t, ""), dir: dir, mnt: filepath.Join(dir, "mnt")}
	for _, sub := range []string{"bin", "home", "state", "run", "tools"} {
		must(t, os.Mkdir(filepath.Join(dir, sub), 0o700))
	}
	for _, kv := range os.Environ() { // nothing of a real setup
		switch name, _, _ := strings.Cut(kv, "="); {
		case strings.HasPrefix(name, "SPACEFS_"), strings.HasPrefix(name, "AWS_"), strings.HasPrefix(name, "R2_"), strings.HasPrefix(name, "XDG_"), name == "HOME", name == "PATH":
		default:
			c.env = append(c.env, kv)
		}
	}
	c.env = append(c.env, "HOME="+dir+"/home", "XDG_STATE_HOME="+dir+"/state", "XDG_RUNTIME_DIR="+dir+"/run", "PATH="+dir+"/tools:/usr/bin:/bin:/usr/sbin:/sbin")
	t.Cleanup(func() {
		entries, _ := filepath.Glob(filepath.Join(c.state(), "mounts", "*.json"))
		for _, path := range entries {
			if e := c.entry(strings.TrimSuffix(filepath.Base(path), ".json")); e != nil && e.Running() {
				_ = syscall.Kill(e.PID, syscall.SIGKILL)
			}
		}
		_ = exec.Command("fusermount3", "-u", "-z", c.mnt).Run()
		if t.Failed() {
			logs, _ := filepath.Glob(filepath.Join(c.state(), "logs", "*"))
			for _, path := range logs {
				data, _ := os.ReadFile(path)
				t.Logf("%s:\n%s", path, data)
			}
		}
		os.RemoveAll(dir)
	})
	self, err := os.Executable()
	must(t, err)
	c.install(self, "ospacefs")
	return c
}

func needFUSE(t *testing.T) {
	t.Helper()
	if _, err := exec.LookPath("fusermount3"); err != nil {
		t.Skip("no FUSE on this computer")
	}
	if _, err := os.Stat("/dev/fuse"); err != nil {
		t.Skip("no FUSE on this computer")
	}
}

// install puts a copy of a program in place of what is there, as an update does.
func (c *computer) install(from, name string) {
	c.t.Helper()
	to := filepath.Join(c.dir, "bin", name)
	data, err := os.ReadFile(from)
	must(c.t, err)
	must(c.t, os.WriteFile(to+".new", data, 0o700))
	must(c.t, os.Rename(to+".new", to))
}

// trap puts a program there that must not be started.
func (c *computer) trap(paths ...string) (sprung func() bool) {
	mark := filepath.Join(c.dir, "started")
	for _, path := range paths {
		must(c.t, os.MkdirAll(filepath.Dir(filepath.Join(c.dir, path)), 0o700))
		must(c.t, os.WriteFile(filepath.Join(c.dir, path), []byte("#!/bin/sh\necho x > "+mark+"\n"), 0o700))
	}
	return func() bool { _, err := os.Stat(mark); return err == nil }
}

func (c *computer) state() string { return filepath.Join(c.dir, "state", "open-spacefs") }

func (c *computer) config() string {
	return filepath.Join(c.dir, "home", ".config", "open-spacefs", "config.yaml")
}

func (c *computer) configure() {
	c.t.Helper()
	must(c.t, os.MkdirAll(filepath.Dir(c.config()), 0o700))
	s := c.b.Storage("")
	must(c.t, os.WriteFile(c.config(), fmt.Appendf(nil, `storage: {endpoint: %q, bucket: %s, region: %s, access_key_id: %s, secret_access_key: %s}
cache: {dir: %q}
`, s.Endpoint, s.Bucket, s.Region, s.AccessKeyID, s.SecretAccessKey, c.dir+"/cache"), 0o600))
}

func (c *computer) cmd(args ...string) *exec.Cmd {
	cmd := exec.Command(filepath.Join(c.dir, "bin", "ospacefs"), args...)
	cmd.Env, cmd.Dir = c.env, c.dir
	return cmd
}

// run runs ospacefs, and checks its exit code and that its output has all of wants.
func (c *computer) run(code int, args []string, wants ...string) string {
	c.t.Helper()
	return c.check(c.cmd(args...), code, wants...)
}

func (c *computer) check(cmd *exec.Cmd, code int, wants ...string) string {
	c.t.Helper()
	out, err := cmd.CombinedOutput()
	if cmd.ProcessState == nil {
		c.t.Fatal(err)
	}
	if got := cmd.ProcessState.ExitCode(); got != code {
		c.t.Fatalf("%v: code %d, want %d: %s", cmd.Args, got, code, out)
	}
	for _, want := range wants {
		if !strings.Contains(string(out), want) {
			c.t.Errorf("%v: nothing about %q in: %s", cmd.Args, want, out)
		}
	}
	return string(out)
}

func (c *computer) entry(drive string) *daemonctl.Entry {
	data, err := os.ReadFile(filepath.Join(c.state(), "mounts", drive+".json"))
	if err != nil {
		return nil
	}
	e := new(daemonctl.Entry)
	if err := json.Unmarshal(data, e); err != nil {
		c.t.Error(err)
	}
	return e
}

func (c *computer) proc(e *daemonctl.Entry, name string) string {
	c.t.Helper()
	data, err := os.ReadFile(fmt.Sprintf("/proc/%d/%s", e.PID, name))
	must(c.t, err)
	return string(data)
}

func (c *computer) write(name, data string) {
	c.t.Helper()
	must(c.t, os.WriteFile(filepath.Join(c.mnt, name), []byte(data), 0o600))
}

func (c *computer) want(name, data string) {
	c.t.Helper()
	if got, err := os.ReadFile(filepath.Join(c.mnt, name)); err != nil || string(got) != data {
		c.t.Errorf("%s: %q, %v, want %q", name, got, err, data)
	}
}

// makeDrive makes a drive of either format. An old one needs an object that says so.
func (c *computer) makeDrive(name string, old bool) {
	c.t.Helper()
	if old {
		c.b.Put("spaces/"+name+"/files/.keep", nil)
		return
	}
	c.run(0, []string{"create", name}, "is ready")
}

func formats(t *testing.T, test func(t *testing.T, old bool)) {
	t.Run("new", func(t *testing.T) { test(t, false) })
	t.Run("old", func(t *testing.T) { test(t, true) })
}

// The program alone in a folder does everything. An ospacefsd that lies around is of another
// version, and is not started.
func TestAlone(t *testing.T) {
	needFUSE(t)
	formats(t, func(t *testing.T, old bool) {
		c := newComputer(t)
		c.configure()
		if files, err := os.ReadDir(filepath.Join(c.dir, "bin")); err != nil || len(files) != 1 {
			t.Fatal(files, err)
		}
		if _, err := os.Stat("/usr/bin/ospacefsd"); err == nil {
			t.Fatal("this computer has an ospacefsd in its PATH")
		}
		c.makeDrive("photos", old)
		mount := []string{"mount", "photos", "--at", c.mnt}
		c.run(0, mount, "mounted photos at "+c.mnt)
		e := c.entry("photos")
		if got, want := c.proc(e, "cmdline"), filepath.Join(c.dir, "bin", "ospacefsd")+"\x00-mount\x00"+c.mnt+"\x00-space\x00photos\x00-admin-addr\x00"; !strings.HasPrefix(got, want) {
			t.Errorf("command line %q, want %q", got, want)
		}
		if got := c.proc(e, "comm"); got != "ospacefsd\n" {
			t.Errorf("the process is called %q", got)
		}
		c.run(0, []string{"logs", "photos"}, `msg="ospacefsd starting" version=`+testVersion)
		c.run(5, mount, "already mounted")
		c.write("a", "one")
		c.run(0, []string{"status"}, "photos", c.mnt)
		if !old {
			c.run(0, []string{"sync", "photos"}, "Everything is uploaded.")
		}
		c.run(0, []string{"unmount", "photos"}, "unmounted photos")

		sprung := c.trap("bin/ospacefsd", "tools/ospacefsd", "bin/bin/ospacefsd")
		c.run(0, mount)
		c.want("a", "one")
		c.write("b", "two")
		e = c.entry("photos")
		must(t, syscall.Kill(e.PID, syscall.SIGKILL))
		for end := time.Now().Add(10 * time.Second); e.Running(); time.Sleep(20 * time.Millisecond) {
			if time.Now().After(end) {
				t.Fatal("the daemon does not end")
			}
		}
		c.run(0, mount)
		c.want("a", "one")
		c.want("b", "two")
		c.run(0, []string{"unmount", "photos"})
		if sprung() {
			t.Error("another ospacefsd was started")
		}
	})
}

// An update has replaced the file while ospacefs runs.
func TestReplacedWhileRunning(t *testing.T) {
	needFUSE(t)
	c := newComputer(t)
	c.configure()
	c.makeDrive("photos", false)
	f, err := os.Open(filepath.Join(c.dir, "bin", "ospacefs"))
	must(t, err)
	defer f.Close()
	must(t, os.Remove(f.Name()))
	sprung := c.trap("bin/ospacefs", "bin/ospacefsd")
	for _, args := range [][]string{{"mount", "photos", "--at", c.mnt}, {"status"}, {"unmount", "photos"}} {
		cmd := exec.Command("/proc/self/fd/3")
		cmd.Args = append([]string{"ospacefs"}, args...)
		cmd.Env, cmd.Dir, cmd.ExtraFiles = c.env, c.dir, []*os.File{f}
		c.check(cmd, 0, "photos")
		if e := c.entry("photos"); e != nil && !strings.HasPrefix(c.proc(e, "cmdline"), c.dir+"/bin/ospacefsd\x00") {
			t.Errorf("command line %q", c.proc(e, "cmdline"))
		}
	}
	if sprung() {
		t.Error("the new file was started")
	}
}

// An update while a drive is mounted, and the way back. It needs the two programs of a
// version from before they became one, in the folder OLD_PROGRAMS. Versions before
// ospacefs create know only old drives: -run TestUpdate/old for them.
//
//	git archive c0c2a44 | tar x -C DIR && cd DIR && go build -buildvcs=false -o bin/ ./cmd/...
func TestUpdate(t *testing.T) {
	needFUSE(t)
	before := os.Getenv("OLD_PROGRAMS")
	if before == "" {
		t.Skip("OLD_PROGRAMS is not set")
	}
	self, err := os.Executable()
	must(t, err)
	formats(t, func(t *testing.T, old bool) {
		c := newComputer(t)
		c.configure()
		c.makeDrive("photos", old)
		single := func() { c.install(self, "ospacefs") }
		two := func() {
			c.install(filepath.Join(before, "ospacefs"), "ospacefs")
			c.install(filepath.Join(before, "ospacefsd"), "ospacefsd")
		}
		mount := []string{"mount", "photos", "--at", c.mnt}
		files := map[string]string{}
		// Each step is an update with a mounted drive: the version after it works with the
		// daemon of the one before it.
		for i, step := range []struct {
			from, to func()
			program  string // of the daemon after the next mount
		}{
			{two, single, "ospacefs"}, // and the old ospacefsd stays there
			{single, two, "ospacefsd"},
		} {
			step.from()
			c.run(0, mount)
			e := c.entry("photos")
			step.to()
			name := fmt.Sprint("file", i)
			files[name] = strings.Repeat(name, 1000)
			c.write(name, files[name])
			if out, err := c.cmd(mount...).CombinedOutput(); err == nil || !strings.Contains(string(out), "already mounted") {
				t.Errorf("a second mount: %v, %s", err, out) // the exit code was 1 in early versions
			}
			if text := c.run(0, []string{"status"}, "photos", c.mnt); strings.Contains(text, "dead") || strings.Contains(text, "has ended") {
				t.Errorf("status: %s", text)
			}
			if !old {
				c.run(0, []string{"sync", "photos"}, "Everything is uploaded.")
			}
			if !e.Running() || c.entry("photos").PID != e.PID {
				t.Fatal("the daemon has not survived that")
			}
			c.run(0, []string{"unmount", "photos"}, "unmounted photos")
			if e.Running() || c.entry("photos") != nil {
				t.Error("something is left")
			}
			c.run(0, mount)
			for name, data := range files {
				c.want(name, data)
			}
			program, err := os.Readlink(fmt.Sprintf("/proc/%d/exe", c.entry("photos").PID))
			if want := filepath.Join(c.dir, "bin", step.program); err != nil || program != want {
				t.Errorf("the daemon is %s, %v, want %s", program, err, want)
			}
			c.run(0, []string{"unmount", "photos"})
		}
	})
}

// written returns how often something was changed in the bucket.
func (c *computer) written() int {
	n := c.b.Counts()
	return n["PUT"] + n["DELETE"] + n["POST"]
}

// mount of a name that is not there makes nothing.
func TestMountUnknown(t *testing.T) {
	needFUSE(t)
	c := newComputer(t)
	c.configure()
	c.b.Put("spaces/other/files/.keep", nil)
	mount := []string{"mount", "phtos", "--at", c.mnt}
	c.run(6, mount, `no space with the name "phtos" in the bucket "bkt"`, "ospacefs create phtos")
	if n, keys := c.written(), c.b.Keys(""); n != 0 || !slices.Equal(keys, []string{"spaces/other/files/.keep"}) {
		t.Errorf("%d changes in the bucket, which has %q", n, keys)
	}
	if _, err := os.Lstat(c.mnt); err == nil {
		t.Error("the folder for the mount is left")
	}
	must(t, os.Mkdir(c.mnt, 0o700))
	c.run(6, mount)
	if _, err := os.Lstat(c.mnt); err != nil {
		t.Error("a folder that was there is gone")
	}
}

// That the bucket does not answer does not mean that there is no drive.
func TestMountUnsure(t *testing.T) {
	needFUSE(t)
	for name, broken := range map[string]func(b *s3test.Server){
		"no answer": func(b *s3test.Server) { b.SetDown(true) },
		"refused": func(b *s3test.Server) {
			b.Set(func(b *s3test.Server) {
				b.Before = func(w http.ResponseWriter, r *http.Request, key string) bool {
					if key == "" {
						s3test.Error(w, http.StatusForbidden, "AccessDenied")
					}
					return key == ""
				}
			})
		},
	} {
		t.Run(name, func(t *testing.T) {
			c := newComputer(t)
			c.configure()
			c.makeDrive("photos", true)
			broken(c.b)
			text := c.run(6, []string{"mount", "photos", "--at", c.mnt})
			if strings.Contains(text, "no space with") || strings.Contains(text, "create") {
				t.Errorf("%s", text)
			}
			if n := c.written(); n != 0 {
				t.Errorf("%d changes in the bucket", n)
			}
		})
	}
}

// An old drive that never uploaded anything is not in the bucket, but files that it has left
// on this computer must be found.
func TestMountOldWithoutUploads(t *testing.T) {
	needFUSE(t)
	c := newComputer(t)
	c.configure()
	staged := filepath.Join(c.dir, "cache", "staging", "spaces", "photos")
	must(t, os.MkdirAll(staged, 0o700))
	must(t, os.WriteFile(filepath.Join(staged, "4c1a52f5-6b8e-4d39-9c39-111111111111.staging"), []byte("the only copy"), 0o600))
	c.run(0, []string{"mount", "photos", "--at", c.mnt}, "1 file that did not get into the bucket")
	c.run(0, []string{"unmount", "photos"})
	found := false
	must(t, filepath.WalkDir(filepath.Join(c.dir, "cache", "unsaved"), func(path string, d fs.DirEntry, err error) error {
		if err == nil && !d.IsDir() {
			data, _ := os.ReadFile(path)
			found = found || bytes.Contains(data, []byte("the only copy"))
		}
		return err
	}))
	if !found {
		t.Error("the file is not in the folder unsaved")
	}
}

func TestNoFUSE(t *testing.T) {
	c := newComputer(t) // also without settings
	for i, kv := range c.env {
		if strings.HasPrefix(kv, "PATH=") {
			c.env[i] = "PATH=" + c.dir + "/tools"
		}
	}
	if os.Geteuid() == 0 {
		t.Skip("root does not need fusermount3")
	}
	c.run(1, []string{"mount", "photos"}, "fusermount3 is missing", "fuse3")
}

func TestVersion(t *testing.T) {
	c := newComputer(t)
	for _, arg := range []string{"version", "--version"} {
		if got := c.run(0, []string{arg}); got != "ospacefs "+testVersion+"\n" {
			t.Errorf("%s: %q", arg, got)
		}
	}
}

// A look at the bucket, while the space is mounted and also without that.
func TestCleanup(t *testing.T) {
	needFUSE(t)
	c := newComputer(t)
	c.configure()
	c.run(0, []string{"create", "photos"})
	c.run(0, []string{"mount", "photos", "--at", c.mnt})
	c.run(0, []string{"cleanup", "photos"}, "photos is empty")
	random := make([]byte, 4<<20)
	_, _ = rand.Read(random)
	for _, name := range []string{"stays", "goes"} {
		c.write(name, string(random))
		c.run(0, []string{"sync", "photos"})
		random[0]++
		random = random[:3<<20]
	}
	must(t, os.Remove(filepath.Join(c.mnt, "goes")))
	c.run(0, []string{"sync", "photos"})
	const left = "MB  left over from deleted"
	c.run(0, []string{"cleanup", "photos"}, "photos takes ", "used by files", left, "as the cleanup is off")

	// Once more, with nothing new, and with something so soon after.
	same := func(what string, args []string, wants ...string) {
		t.Helper()
		before := c.b.Keys("")
		c.run(0, args, wants...)
		if after := c.b.Keys(""); !slices.Equal(before, after) {
			t.Errorf("%s: the bucket has %v, and before %v", what, after, before)
		}
	}
	same("again", []string{"cleanup", "photos"}, left)
	must(t, os.Remove(filepath.Join(c.mnt, "stays")))
	c.run(0, []string{"sync", "photos"})
	same("too soon", []string{"cleanup", "photos"}, "still counts as used here. Run this again in ", " s to see it")
	c.run(0, []string{"unmount", "photos"})
	same("not mounted", []string{"cleanup", "photos"}, "or by files that were deleted or changed since ", "still counts as used here. To see it, mount the space")
	c.run(0, []string{"cleanup", "photos", "--on"}, "The cleanup of photos is on")
	same("switched on", []string{"cleanup", "photos"}, "Cleanup of the bucket: on, while the space is mounted")
	c.run(0, []string{"mount", "photos", "--at", c.mnt})
	c.run(0, []string{"status", "photos"}, "Cleanup of the bucket: on, ")
	c.run(0, []string{"cleanup", "photos", "--take"}, "This computer cleans up photos")
	c.run(0, []string{"status", "photos"}, "Cleanup of the bucket: on. At the last look, on ", "Storage: ", " MB, seen ")
	c.run(1, []string{"cleanup", "photos", "--clear-alarm", "x"}, "There is no such alarm")
	c.run(0, []string{"cleanup", "photos", "--seen", "1"})
	c.run(2, []string{"cleanup", "photos", "--now"}, "nobody can be asked here")
	for answer, code := range map[string]int{"n\n": 1, "\n": 1} {
		x := c.terminal("cleanup", "photos", "--now")
		x.expect("It cannot be undone.")
		x.expect("Delete it from photos now? [y/N] ")
		x.send(answer)
		x.expect("Nothing was deleted.")
		x.end(code)
	}
	c.run(0, []string{"cleanup", "photos", "--now", "--yes"}, "Nothing was freed now.", " MB are left over and will be deleted within about 16 days.")
	c.run(0, []string{"cleanup", "photos", "--off"}, "is off")
	c.run(1, []string{"cleanup", "photos", "--take"}, "is switched off")
	c.run(0, []string{"unmount", "photos"})
	same("JSON", []string{"--json", "cleanup", "photos"}, `"deletes": false`, `"on": false`)
}

// overwriteAndDelete is another computer that writes a file anew, and cleans up the bucket
// much later.
func (c *computer) overwriteAndDelete(name string) {
	t := c.t
	ctx := t.Context()
	b, err := store.OpenS3(c.b.Storage(""))
	must(t, err)
	defer b.Close()
	packs := c.b.Keys("spaces/photos/v3/packs/")
	d, err := drive.Open(ctx, drive.Config{Backend: b, Space: "photos", Dir: t.TempDir(), CacheDir: t.TempDir()})
	must(t, err)
	_, h, err := d.Create(ctx, drive.RootID, name, 0o600, drive.Flags{Write: true, Trunc: true})
	must(t, err)
	_, err = h.WriteAt(ctx, []byte("theirs"), 0)
	must(t, err)
	must(t, h.Close())
	must(t, d.Flush(ctx))
	must(t, d.Close(ctx))
	log, err := metalog.Open(ctx, metalog.Config{Backend: b, Space: "photos", Host: "collector", State: metalog.NewMemState()})
	must(t, err)
	defer log.Close(ctx)
	stream, n := metalog.NewID(), uint64(0)
	for _, k := range packs {
		id, err := pack.ParseID(k[strings.LastIndex(k, "/")+1:])
		must(t, err)
		for _, state := range []metalog.PackState{metalog.PackRetiring, metalog.PackDeleted} {
			n++
			_, err := log.Commit(ctx, metalog.Request{ID: metalog.TxnID{Stream: stream, N: n}, Ops: []metalog.Op{&metalog.SetPackState{Pack: id, State: state}}})
			must(t, err)
		}
		c.b.Delete(k)
	}
}

// Without a network a part of a large file is changed. Meanwhile another computer has
// written the file anew, and the rest of the old one is gone. The change is listed, also while
// the space is not mounted, saved elsewhere and given up.
func TestChanges(t *testing.T) {
	needFUSE(t)
	c := newComputer(t)
	c.configure()
	conf, err := os.ReadFile(c.config()) // by its name the server can tell this computer from the other one
	must(t, err)
	must(t, os.WriteFile(c.config(), bytes.Replace(conf, []byte("127.0.0.1"), []byte("localhost"), 1), 0o600))
	var offline atomic.Bool
	c.b.Set(func(s *s3test.Server) {
		s.Before = func(w http.ResponseWriter, r *http.Request, _ string) bool {
			if !offline.Load() || !strings.HasPrefix(r.Host, "localhost") {
				return false
			}
			s3test.Error(w, http.StatusServiceUnavailable, "ServiceUnavailable")
			return true
		}
	})
	c.run(0, []string{"create", "photos"})
	c.run(0, []string{"mount", "photos", "--at", c.mnt})
	c.run(0, []string{"changes", "list", "photos"}, "There is no change of photos that cannot be uploaded")
	c.run(0, []string{"changes", "save", "photos", c.dir}, "There is no file to save")
	random := make([]byte, 3<<20)
	_, _ = rand.Read(random)
	c.write("large", string(random))
	c.run(0, []string{"sync", "photos"})
	c.run(0, []string{"unmount", "photos"})
	must(t, os.RemoveAll(c.dir+"/cache"))
	c.run(0, []string{"mount", "photos", "--at", c.mnt})
	offline.Store(true)
	f, err := os.OpenFile(filepath.Join(c.mnt, "large"), os.O_WRONLY, 0)
	must(t, err)
	_, err = f.WriteAt([]byte("changed"), 5000)
	must(t, err)
	must(t, f.Close())
	c.overwriteAndDelete("large")
	offline.Store(false)

	var l struct {
		Mounted bool
		Changes []struct {
			ID, Path    string
			Has_content bool
		}
	}
	list := func() {
		t.Helper()
		l.Changes = nil
		out, err := c.cmd("--json", "changes", "list", "photos").Output()
		must(t, err)
		must(t, json.Unmarshal(out, &l))
	}
	for end := time.Now().Add(time.Minute); len(l.Changes) == 0 && time.Now().Before(end); time.Sleep(200 * time.Millisecond) {
		list()
	}
	if len(l.Changes) != 1 || !l.Mounted || l.Changes[0].Path != "large" || !l.Changes[0].Has_content {
		t.Fatalf("%+v", l)
	}
	id := l.Changes[0].ID
	c.run(0, []string{"status", "photos"}, `A change of "large" cannot be uploaded`, "ospacefs changes list photos")
	c.run(0, []string{"changes", "list", "photos"}, id+`  "large", changed, 3.1 MB`, "the rest of it is not in the bucket any more", "ospacefs changes save photos FOLDER")

	must(t, os.Mkdir(filepath.Join(c.mnt, "sub"), 0o700))
	must(t, os.Symlink(filepath.Join(c.mnt, "sub"), c.dir+"/link"))
	c.run(2, []string{"changes", "save", "photos", c.dir + "/link"}, "is in the space photos itself")
	c.run(1, []string{"changes", "save", "photos", c.dir, "--id", "all"}, "has this ID")
	to := filepath.Join(c.dir, "copies")
	must(t, os.Mkdir(to, 0o500))
	if os.Getuid() != 0 {
		c.run(1, []string{"changes", "save", "photos", to}, "The copy could not be written to")
	}
	must(t, os.Chmod(to, 0o700))
	c.run(1, []string{"changes", "save", "photos", "copies"}, `"large" was saved as "`+to+`/large"`, "NOT COMPLETE: only 7 B of 3.1 MB could be read", `What is missing: "`+to)
	got, err := os.ReadFile(to + "/large")
	must(t, err)
	if len(got) != len(random) || string(got[5000:5007]) != "changed" {
		t.Errorf("the copy has %d bytes, and %q", len(got), got[5000:5007])
	}
	if out := c.run(1, []string{"--json", "changes", "save", "photos", to, "--id", id}, `"complete": false`, `large (2)`, `"failed": []`); !json.Valid([]byte(out)) {
		t.Errorf("not one JSON value: %s", out)
	}

	// While it still uploads after the unmount, the mountpoint is a folder like any other.
	offline.Store(true)
	c.write("waits", "x")
	unmount := c.cmd("unmount", "photos", "--wait", "8s")
	must(t, unmount.Start())
	for e := c.entry("photos"); !e.Finishing(); time.Sleep(20 * time.Millisecond) {
		if !e.Running() {
			t.Fatal("it has ended")
		}
	}
	c.run(2, []string{"changes", "save", "photos", c.mnt}, "is in the space photos itself")
	if out := c.run(1, []string{"changes", "save", "photos", to}); !strings.Contains(out, "NOT COMPLETE") && !strings.Contains(out, "is unmounted") {
		t.Errorf("save while it uploads: %s", out)
	}
	must(t, unmount.Wait())
	offline.Store(false)
	c.run(0, []string{"changes", "list", "photos"}, "photos is not mounted. This is what was known on ", `"large"`, "ospacefs mount photos")
	c.run(4, []string{"changes", "discard", "photos", id, "--yes"}, "is not mounted")
	c.run(0, []string{"mount", "photos", "--at", c.mnt})
	for l.Changes = nil; len(l.Changes) == 0; time.Sleep(200 * time.Millisecond) {
		list()
	}
	if l.Changes[0].ID != id {
		t.Errorf("another ID after a mount: %s, before %s", l.Changes[0].ID, id)
	}
	for _, answer := range []string{"n\n", "\n", "y\n"} {
		known := "NO COMPLETE COPY"
		if answer == "y\n" { // the parts that are missing are written after all, so there can be a complete copy
			f, err := os.OpenFile(filepath.Join(c.mnt, "large"), os.O_WRONLY, 0)
			must(t, err)
			_, err = f.WriteAt(random[:5000], 0)
			must(t, err)
			_, err = f.WriteAt(random[5007:], 5007)
			must(t, err)
			must(t, f.Close())
			c.run(0, []string{"changes", "save", "photos", to})
			list()
			if len(l.Changes) != 1 || l.Changes[0].ID == id {
				t.Fatalf("after another change: %+v", l)
			}
			id, known = l.Changes[0].ID, "A complete copy was saved as"
		}
		x := c.terminal("changes", "discard", "photos", id)
		x.expect("it cannot be undone")
		x.expect(`"large", changed, 3.1 MB`)
		x.expect("Afterwards it is as in the bucket, without this change.")
		x.expect(known)
		x.expect("Give up 1 change of photos? [y/N] ")
		x.send(answer)
		if answer == "y\n" {
			x.expect(`Given up: "large"`)
			x.end(0)
		} else {
			x.expect("Nothing was given up.")
			x.end(1)
		}
	}
	c.run(1, []string{"changes", "discard", "photos", id, "--yes"}, "has this ID")
	c.run(0, []string{"changes", "list", "photos"}, "There is no change of photos")
	c.run(0, []string{"sync", "photos"}, "Everything is uploaded.")
	c.run(0, []string{"unmount", "photos"})
}
