package daemonctl

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"syscall"
	"testing"
	"time"
)

const headlessEnv = "DAEMONCTL_TEST_HEADLESS"

// Only during init is this surely the first thread of the process.
func init() {
	if os.Getenv(headlessEnv) == "" {
		return
	}
	go func() {
		time.Sleep(time.Minute)
		os.Exit(3)
	}()
	_, _, _ = syscall.Syscall(syscall.SYS_EXIT, 0, 0, 0) // ends this thread only
}

// A process whose first thread has ended is not gone before the others are.
func TestFirstThreadEnds(t *testing.T) {
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	p, err := os.StartProcess(exe, []string{DaemonName}, &os.ProcAttr{Env: append(os.Environ(), headlessEnv+"=1")})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = p.Kill(); _, _ = p.Wait() })
	until := func(what string, is func() bool) {
		t.Helper()
		for end := time.Now().Add(20 * time.Second); !is(); time.Sleep(time.Millisecond) {
			if time.Now().After(end) {
				t.Fatal("never ", what)
			}
		}
	}
	until("without its first thread", func() bool {
		return stateOf(t, p.Pid) == "Z"
	})
	start, err := procStart(p.Pid)
	if err != nil {
		t.Fatal(err)
	}
	for range 1000 {
		if s, err := procStart(p.Pid); err != nil || s != start {
			t.Fatalf("%q, %v", s, err)
		}
	}
	if err := p.Kill(); err != nil {
		t.Fatal(err)
	}
	gone := func() bool { _, err := procStart(p.Pid); return errors.Is(err, errGone) }
	until("gone", gone)
	for range 1000 {
		if !gone() {
			t.Fatal("it is there again")
		}
	}
}

func stateOf(t *testing.T, pid int) string {
	t.Helper()
	var n int
	var name, state string
	s, err := readProc(pid, "stat")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := fmt.Sscan(s, &n, &name, &state); err != nil {
		t.Fatal(err)
	}
	return state
}

// What the kernel says while a process ends. The list of its threads can lack some.
func TestLooksWhileItEnds(t *testing.T) {
	defer func(s string) { procDir = s }(procDir)
	procDir = t.TempDir()
	const pid = 4711
	if err := os.MkdirAll(filepath.Join(procDir, "4711/task/4711"), 0o700); err != nil {
		t.Fatal(err)
	}
	for _, c := range []struct {
		state   string
		threads int
		gone    bool
	}{
		{"S", 12, false}, {"R", 1, false}, {"D", 1, false},
		{"Z", 12, false}, {"Z", 2, false}, // another one may still save something
		{"Z", 1, true}, {"Z", 0, true}, {"X", 0, true},
	} {
		stat := fmt.Sprintf("%d (a) Z 1 (b)) %s 1 1 1 0 -1 4 0 0 0 0 0 0 0 0 20 0 %d 0 98765 0 0 0", pid, c.state, c.threads)
		if err := os.WriteFile(filepath.Join(procDir, "4711/stat"), []byte(stat), 0o600); err != nil {
			t.Fatal(err)
		}
		s, err := procStart(pid)
		if c.gone != errors.Is(err, errGone) || !c.gone && err != nil {
			t.Errorf("%s with %d threads: %q, %v", c.state, c.threads, s, err)
		}
		if c.gone {
			continue
		}
		// The number belongs to another process if it began at another time.
		for start, want := range map[string]bool{s: true, s + "0": false} {
			e := Entry{PID: pid, ProcStart: start, Format: FormatNew, Space: "photos"}
			if ok, err := e.running(); ok != want || err != nil {
				t.Errorf("%s with %d threads, began at %s: %v, %v", c.state, c.threads, start, ok, err)
			}
		}
	}
}
