//go:build linux

package main

import (
	"bufio"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/tejaswankalluri/open-spacefs/internal/daemonctl"
)

// If the tests are cut off nobody would end their daemons and mounts. So another process
// does: this program again, which learns the folder of each computer and waits until the
// tests have ended, however that happened.

const afterTests = "TEST_CLEAN_UP"

func init() {
	if os.Getenv(afterTests) == "" {
		return
	}
	var dirs []string
	for in := bufio.NewScanner(os.Stdin); in.Scan(); {
		dirs = append(dirs, in.Text())
	}
	for _, dir := range dirs {
		if _, err := os.Lstat(dir); err == nil {
			cleanUp(dir)
		}
	}
	os.Exit(0)
}

var tellCleaner = sync.OnceValues(func() (io.Writer, error) {
	cmd := exec.Command("/proc/self/exe")
	cmd.Env = append(os.Environ(), afterTests+"=1")
	cmd.SysProcAttr = &syscall.SysProcAttr{Setsid: true} // Ctrl-C is not for it
	in, err := cmd.StdinPipe()
	if err != nil {
		return nil, err
	}
	return in, cmd.Start()
})

func cleanLater(t *testing.T, dir string) {
	t.Helper()
	w, err := tellCleaner()
	must(t, err)
	_, err = fmt.Fprintln(w, dir)
	must(t, err)
}

// cleanUp ends what runs with a program in dir, and the mount there.
func cleanUp(dir string) {
	mnt := filepath.Join(dir, "mnt")
	if id, err := daemonctl.MountID(mnt); err == nil && id != "" {
		if f, err := daemonctl.OpenAbort(id); err == nil {
			_, _ = f.WriteString("1") // or its daemon may not end, see TestV3KilledWhileAsked
			f.Close()
		}
	}
	procs, _ := filepath.Glob("/proc/[0-9]*/cmdline")
	for _, p := range procs {
		data, _ := os.ReadFile(p)
		if strings.HasPrefix(string(data), dir+"/ospacefs") {
			var pid int
			if _, err := fmt.Sscanf(p, "/proc/%d/", &pid); err == nil {
				_ = syscall.Kill(pid, syscall.SIGKILL)
			}
		}
	}
	_ = exec.Command("fusermount3", "-u", "-z", mnt).Run()
	for range 20 {
		if os.RemoveAll(dir) == nil {
			return
		}
		time.Sleep(100 * time.Millisecond)
	}
}

// The tests are killed, and nothing of them is left.
func TestV3CutOff(t *testing.T) {
	if os.Getenv("TEST_CUT_OFF") != "" {
		_, c := newMounted(t)
		fmt.Println("DIR " + c.dir)
		_ = syscall.Kill(os.Getpid(), syscall.SIGKILL)
		select {}
	}
	cmd := exec.Command("/proc/self/exe", "-test.run=^TestV3CutOff$")
	cmd.Env = append(os.Environ(), "TEST_CUT_OFF=1")
	out, _ := cmd.Output()
	_, rest, ok := strings.Cut(string(out), "DIR ")
	if !ok {
		t.Fatalf("%s", out)
	}
	dir, _, _ := strings.Cut(rest, "\n")
	eventually(t, "the end of everything", 20*time.Second, func() bool {
		id, err := daemonctl.MountID(filepath.Join(dir, "mnt"))
		_, gone := os.Lstat(dir)
		return err == nil && id == "" && os.IsNotExist(gone)
	})
}
