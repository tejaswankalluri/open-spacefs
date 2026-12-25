//go:build linux

package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/tejaswankalluri/open-spacefs/internal/control"
	"github.com/tejaswankalluri/open-spacefs/internal/daemonctl"
	"github.com/tejaswankalluri/open-spacefs/internal/store/s3test"
)

// These tests use drives of the new format with the real programs, a real mount and the
// S3 server for tests.

// computer has its own state, cache and mount point.
type computer struct {
	t   *testing.T
	b   *s3test.Server
	dir string
	mnt string
	env []string
}

func newComputer(t *testing.T, b *s3test.Server) *computer {
	t.Helper()
	if _, err := exec.LookPath("fusermount3"); err != nil {
		t.Skip("no FUSE on this computer")
	}
	if f, err := os.OpenFile("/dev/fuse", os.O_RDWR, 0); err != nil {
		t.Skip("no FUSE on this computer")
	} else {
		f.Close()
	}
	dir, err := os.MkdirTemp("", "t616-") // the path of a socket must be short
	must(t, err)
	cleanLater(t, dir)
	c := &computer{t: t, b: b, dir: dir, mnt: filepath.Join(dir, "mnt")}
	exe, err := os.Executable()
	must(t, err)
	// A real file, so that cleanUp finds its daemon by the folder.
	must(t, os.Link(exe, filepath.Join(dir, "ospacefs")))
	for _, kv := range os.Environ() { // nothing of a real setup
		switch name, _, _ := strings.Cut(kv, "="); {
		case strings.HasPrefix(name, "SPACEFS_"), strings.HasPrefix(name, "AWS_"), strings.HasPrefix(name, "R2_"), strings.HasPrefix(name, "XDG_"), name == "HOME", name == "PATH":
		default:
			c.env = append(c.env, kv)
		}
	}
	for _, sub := range []string{"home", "state", "run"} {
		must(t, os.Mkdir(filepath.Join(dir, sub), 0o700))
	}
	c.env = append(c.env, "HOME="+dir+"/home", "XDG_STATE_HOME="+dir+"/state", "XDG_RUNTIME_DIR="+dir+"/run", "PATH="+dir+":"+os.Getenv("PATH"))
	s := b.Storage("")
	must(t, os.WriteFile(dir+"/config.yaml", fmt.Appendf(nil, `storage: {endpoint: %q, bucket: %s, region: %s, access_key_id: %s, secret_access_key: %s}
cache: {dir: %q}
`, s.Endpoint, s.Bucket, s.Region, s.AccessKeyID, s.SecretAccessKey, dir+"/cache"), 0o600))
	t.Cleanup(func() {
		if e := c.entry(); e != nil && e.Running() {
			_ = syscall.Kill(e.PID, syscall.SIGKILL)
		}
		_ = exec.Command("fusermount3", "-u", "-z", c.mnt).Run()
		if t.Failed() {
			t.Logf("log of the daemon:\n%s", c.log())
		}
		os.RemoveAll(dir)
	})
	return c
}

func (c *computer) cmd(args ...string) *exec.Cmd {
	cmd := exec.Command(filepath.Join(c.dir, "ospacefs"), append([]string{"--config", c.dir + "/config.yaml"}, args...)...)
	cmd.Env, cmd.Dir = c.env, c.dir
	return cmd
}

// run runs ospacefs, and checks its exit code and that its output has all of wants.
func (c *computer) run(code int, args []string, wants ...string) string {
	c.t.Helper()
	cmd := c.cmd(args...)
	out, err := cmd.CombinedOutput()
	if cmd.ProcessState == nil {
		c.t.Fatal(err)
	}
	if got := cmd.ProcessState.ExitCode(); got != code {
		c.t.Fatalf("%v: code %d, want %d: %s", args, got, code, out)
	}
	for _, want := range wants {
		if !strings.Contains(string(out), want) {
			c.t.Errorf("%v: nothing about %q in: %s", args, want, out)
		}
	}
	return string(out)
}

func (c *computer) mount() {
	c.t.Helper()
	c.run(0, []string{"mount", testSpace, "--at", c.mnt}, "mounted "+testSpace)
}

func (c *computer) unmount() {
	c.t.Helper()
	c.run(0, []string{"unmount", testSpace}, "Everything is uploaded.")
}

func (c *computer) entry() *daemonctl.Entry {
	data, err := os.ReadFile(filepath.Join(c.dir, "state", "open-spacefs", "mounts", testSpace+".json"))
	if err != nil {
		return nil
	}
	e := new(daemonctl.Entry)
	if err := json.Unmarshal(data, e); err != nil {
		c.t.Error(err)
	}
	return e
}

func (c *computer) log() string {
	data, _ := os.ReadFile(filepath.Join(c.dir, "state", "open-spacefs", "logs", testSpace+".log"))
	return string(data)
}

// folder is what the computer keeps of the drive.
func (c *computer) folder() string {
	c.t.Helper()
	dirs, _ := filepath.Glob(filepath.Join(c.dir, "state", "open-spacefs", "drives", testSpace+"-*"))
	if len(dirs) != 1 {
		c.t.Fatalf("folders: %v", dirs)
	}
	return dirs[0]
}

func (c *computer) has(file string) bool {
	_, err := os.Lstat(filepath.Join(c.folder(), file))
	return err == nil
}

func (c *computer) path(name string) string { return filepath.Join(c.mnt, name) }

func (c *computer) want(name string, want []byte) {
	c.t.Helper()
	if got, err := os.ReadFile(c.path(name)); err != nil || !bytes.Equal(got, want) {
		c.t.Errorf("%s: %d bytes, %v, want %d", name, len(got), err, len(want))
	}
}

func (c *computer) status() control.Status {
	c.t.Helper()
	cmd := c.cmd("--json", "status")
	out, err := cmd.Output()
	must(c.t, err)
	var all struct {
		Mounts []struct {
			Status *control.Status `json:"status"`
		} `json:"mounts"`
	}
	if err := json.Unmarshal(out, &all); err != nil || len(all.Mounts) != 1 || all.Mounts[0].Status == nil {
		c.t.Fatalf("status: %v %s", err, out)
	}
	return *all.Mounts[0].Status
}

func eventually(t *testing.T, what string, limit time.Duration, ok func() bool) {
	t.Helper()
	for end := time.Now().Add(limit); !ok(); time.Sleep(50 * time.Millisecond) {
		if time.Now().After(end) {
			t.Fatalf("not in time: %s", what)
		}
	}
}

func TestV3Drive(t *testing.T) {
	b := s3test.New(t, "")
	c := newComputer(t, b)
	c.run(0, []string{"create", testSpace}, "is ready", "Keep a copy of your files elsewhere")
	c.mount()
	if !c.has("unsent") || !c.has("admitted") {
		t.Error("the marks are not there")
	}
	big := noise(5 << 20)
	must(t, write(c.path("a"), []byte("hello"), true))
	must(t, os.Mkdir(c.path("sub"), 0o755))
	must(t, write(c.path("sub/big"), big, false))
	c.run(0, []string{"sync", testSpace}, "Everything is uploaded.")
	st := c.status()
	if n, known := st.Pending.Known(); !known || n != 0 || !st.Online || len(st.NeedsYou) != 0 || st.Looked.IsZero() {
		t.Errorf("status: %+v", st)
	}
	c.unmount()
	if c.has("unsent") || !c.has("last-status.json") {
		t.Error("the marks after the end are wrong")
	}
	if _, err := os.Stat(c.path("a")); err == nil {
		t.Error("it is still mounted")
	}

	c.mount()
	c.want("a", []byte("hello"))
	c.want("sub/big", big)
	must(t, write(c.path("b"), []byte("second"), false))
	c.unmount()

	other := newComputer(t, b)
	other.mount()
	other.want("a", []byte("hello"))
	other.want("b", []byte("second"))
	other.want("sub/big", big)
	other.unmount()
}
