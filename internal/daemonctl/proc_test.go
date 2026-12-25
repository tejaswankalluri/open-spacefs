package daemonctl

import (
	"errors"
	"flag"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"runtime"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/tejaswankalluri/open-spacefs/internal/messages"
	"github.com/tejaswankalluri/open-spacefs/internal/testenv"
)

const (
	childEnv = "DAEMONCTL_TEST_CHILD"
	readyEnv = "DAEMONCTL_TEST_READY" // a file that says that the child has begun
)

// TestMain also plays the daemon and other programs.
func TestMain(m *testing.M) {
	mode := os.Getenv(childEnv)
	if mode == "" {
		if filepath.Base(os.Args[0]) == DaemonName {
			os.Exit(5) // SpawnAndWait of a test that does not say what the daemon does
		}
		os.Exit(testenv.Run(m))
	}
	if mode == "stubborn" {
		signal.Ignore(syscall.SIGTERM)
	}
	if act := acts[mode]; act != nil {
		act()
	}
	fs := flag.NewFlagSet("child", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	addr := fs.String("admin-addr", "", "")
	for _, name := range []string{"mount", "space", "config"} {
		fs.String(name, "", "")
	}
	if fs.Parse(os.Args[1:]) == nil && *addr != "" && mode == "serve" {
		go func() { _ = http.ListenAndServe(*addr, http.HandlerFunc(func(http.ResponseWriter, *http.Request) {})) }()
	}
	if ready := os.Getenv(readyEnv); ready != "" {
		_ = os.WriteFile(ready, nil, 0o600)
	}
	time.Sleep(time.Minute)
	os.Exit(3)
}

type program struct {
	pid  int
	done chan struct{} // closed when it has ended and how is set
	how  string
}

// child runs this test binary under another name.
func child(t *testing.T, mode, name string, args ...string) *program {
	t.Helper()
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	ready := filepath.Join(t.TempDir(), "ready")
	c := exec.Command(exe)
	c.Args = append([]string{name}, args...)
	c.Env = append(os.Environ(), childEnv+"="+mode, readyEnv+"="+ready)
	if err := c.Start(); err != nil {
		t.Fatal(err)
	}
	p := &program{pid: c.Process.Pid, done: make(chan struct{})}
	go func() {
		_ = c.Wait()
		p.how = c.ProcessState.String()
		close(p.done)
	}()
	t.Cleanup(func() { _ = c.Process.Kill(); <-p.done })
	for range 600 {
		if _, err := os.Stat(ready); err == nil {
			return p
		}
		time.Sleep(50 * time.Millisecond)
	}
	t.Fatal("the child does not begin")
	return nil
}

// ended says how a child ended, or "" if it is still there.
func (p *program) ended(wait time.Duration) string {
	select {
	case <-p.done:
		return p.how
	case <-time.After(wait):
		return ""
	}
}

func startOf(t *testing.T, pid int) string {
	t.Helper()
	s, err := procStart(pid)
	if err != nil || s == "" {
		t.Fatalf("start time of %d: %q, %v", pid, s, err)
	}
	return s
}

func saved(t *testing.T, e *Entry) *Entry {
	t.Helper()
	t.Setenv("XDG_STATE_HOME", t.TempDir())
	if err := SaveEntry(e); err != nil {
		t.Fatal(err)
	}
	got, err := LoadEntry(e.Space)
	if err != nil || got == nil || *got != *e {
		t.Fatalf("saved %+v, read %+v, %v", e, got, err)
	}
	return got
}

// The process with the number of a daemon that is long gone must not even get a
// signal that it could ignore.
func TestUnmountSparesOthers(t *testing.T) {
	const at, addr = "/nowhere/photos", "127.0.0.1:4711"
	daemon := []string{"-mount", at, "-space", "photos", "-admin-addr", addr}
	old := Entry{Space: "photos", MountPoint: at, AdminAddr: addr}
	for _, c := range []struct {
		name    string
		program string
		args    []string
		change  func(t *testing.T, e *Entry)
	}{
		{"another start time", "/bin/ospacefsd", daemon, func(t *testing.T, e *Entry) { e.ProcStart = startOf(t, os.Getpid()) }},
		{"the same ticks after another boot", "/bin/ospacefsd", daemon, func(t *testing.T, e *Entry) {
			_, ticks, _ := strings.Cut(startOf(t, e.PID), "/")
			e.ProcStart = "00000000-0000-0000-0000-000000000000/" + ticks
		}},
		{"old entry, another program", "/usr/bin/editor", daemon, nil},
		{"old entry, another program that mentions it", "/usr/bin/tail", []string{"-f", "/bin/ospacefsd", "-mount", at, "-space", "photos"}, nil},
		{"old entry, another space", "/bin/ospacefsd", []string{"-mount", at, "-space", "photos2", "-admin-addr", addr}, nil},
		{"old entry, another folder", "/bin/ospacefsd", []string{"-mount", at + "2", "-space", "photos", "-admin-addr", addr}, nil},
		{"old entry, another start", "/bin/ospacefsd", []string{"-mount", at, "-space", "photos", "-admin-addr", addr + "1"}, nil},
		{"old entry, no arguments", "/bin/ospacefsd", nil, nil},
		{"old entry without an address", "/bin/ospacefsd", daemon, func(_ *testing.T, e *Entry) { e.AdminAddr = "" }},
	} {
		t.Run(c.name, func(t *testing.T) {
			p := child(t, "sleep", c.program, c.args...)
			e := old
			e.PID = p.pid
			if c.change != nil {
				c.change(t, &e)
			}
			got := saved(t, &e)
			if got.Running() {
				t.Error("it counts as the daemon")
			}
			if err := Unmount(got); err != nil {
				t.Error(err)
			}
			if how := p.ended(300 * time.Millisecond); how != "" {
				t.Fatalf("Unmount has stopped another program: %s", how)
			}
			if left, _ := LoadEntry("photos"); left != nil {
				t.Error("the entry is still there")
			}
		})
	}
}

func TestUnmountStopsDaemon(t *testing.T) {
	defer func(d time.Duration) { stopWait = d }(stopWait)
	const at = "/nowhere/my photos"
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		fmt.Fprint(w, `{"pending": {"files": 0}}`)
	}))
	defer srv.Close()
	addr := strings.TrimPrefix(srv.URL, "http://")
	for _, c := range []struct {
		name, mode, how string
		old             bool
	}{
		{"by its start time", "sleep", "signal: terminated", false},
		{"old entry", "sleep", "signal: terminated", true},
		{"one that does not end", "stubborn", "signal: killed", false},
		{"old entry of one that does not end", "stubborn", "signal: killed", true},
	} {
		t.Run(c.name, func(t *testing.T) {
			stopWait = 20 * time.Second
			if c.mode == "stubborn" {
				stopWait = 500 * time.Millisecond
			}
			p := child(t, c.mode, "/opt/x y/ospacefsd", "-mount", at, "-space", "photos", "-admin-addr", addr, "-config", "/c")
			e := Entry{Space: "photos", MountPoint: at, AdminAddr: addr, PID: p.pid, Format: FormatOld}
			if !c.old {
				e.ProcStart = startOf(t, e.PID)
			}
			got := saved(t, &e)
			if err := ScrubStale(); err != nil {
				t.Fatal(err)
			}
			if left, _ := LoadEntry("photos"); left == nil || !left.Running() {
				t.Fatal("a daemon that runs was forgotten")
			}
			if err := Unmount(got); err != nil {
				t.Fatal(err)
			}
			if how := p.ended(10 * time.Second); how != c.how {
				t.Errorf("ended with %q, want %q", how, c.how)
			}
			if left, _ := LoadEntry("photos"); left != nil {
				t.Error("the entry is still there")
			}
		})
	}
}

// An old drive's daemon that still has something, or does not say, is not killed either.
// While it uploads, nobody gives up.
func TestUnmountDoesNotKillWhatIsPending(t *testing.T) {
	defer func(d, p time.Duration) { stopWait, Patience = d, p }(stopWait, Patience)
	stopWait, Patience = 200*time.Millisecond, 600*time.Millisecond
	const slow = 1500 * time.Millisecond
	for name, c := range map[string]struct {
		body    func(since time.Duration) string
		atLeast time.Duration
		killed  bool
	}{
		"older daemon": {body: func(time.Duration) string { return `{"pid": 1}` }},
		"stalled":      {body: func(time.Duration) string { return `{"pending": {"files": 1}}` }, atLeast: 600 * time.Millisecond},
		"uploads, then hangs": {func(since time.Duration) string {
			if since > slow {
				return `{"pending": {"files": 0}}`
			}
			return fmt.Sprintf(`{"pending": {"files": 1, "moved": %q}}`, time.Now().Format(time.RFC3339Nano))
		}, slow, true},
	} {
		t.Run(name, func(t *testing.T) {
			at := fakeSystem(t)
			began := time.Now()
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				fmt.Fprint(w, c.body(time.Since(began)))
			}))
			defer srv.Close()
			p := child(t, "stubborn", "/opt/ospacefsd")
			got := saved(t, &Entry{Space: "photos", MountPoint: at, AdminAddr: strings.TrimPrefix(srv.URL, "http://"), PID: p.pid, ProcStart: startOf(t, p.pid), Format: FormatOld})
			began = time.Now()
			err := Unmount(got)
			if took := time.Since(began); took < c.atLeast {
				t.Errorf("gave up after %v", took)
			}
			var said *messages.Error
			if c.killed {
				if how := p.ended(5 * time.Second); err != nil || how != "signal: killed" {
					t.Errorf("%v, ended with %q", err, how)
				}
			} else if !errors.As(err, &said) || said.Code != "still-running" || p.ended(100*time.Millisecond) != "" {
				t.Errorf("%v, ended with %q", err, p.ended(0))
			}
		})
	}
}

// Only the daemon of an old drive is ever killed. Any other may be uploading.
func TestUnmountNeverKills(t *testing.T) {
	defer func(d time.Duration) { stopWait = d }(stopWait)
	stopWait = 500 * time.Millisecond
	for _, format := range []string{"", FormatNew, "of the future"} {
		at := fakeSystem(t)
		p := child(t, "stubborn", "/opt/ospacefsd")
		got := saved(t, &Entry{Space: "photos", MountPoint: at, PID: p.pid, ProcStart: startOf(t, p.pid), Format: format})
		var e *messages.Error
		if err := Unmount(got); !errors.As(err, &e) || e.Code != "still-running" {
			t.Errorf("%q: %v", format, err)
		}
		if left, _ := LoadEntry("photos"); left == nil || !left.Running() {
			t.Errorf("%q: killed or forgotten", format)
		}
	}
}

// If the system does not say what a process is, it is neither stopped nor forgotten.
func TestUnmountInDoubt(t *testing.T) {
	broken := errors.New("broken")
	fail := func(int) (string, error) { return "", broken }
	for name, part := range map[string]*func(int) (string, error){"start": &procStart, "command": &procCommand} {
		t.Run(name, func(t *testing.T) {
			p := child(t, "sleep", "/bin/ospacefsd")
			got := saved(t, &Entry{Space: "photos", MountPoint: "/nowhere", AdminAddr: "127.0.0.1:1", PID: p.pid})
			defer func(was func(int) (string, error)) { *part = was }(*part)
			*part = fail
			if err := Unmount(got); !errors.Is(err, broken) {
				t.Errorf("Unmount: %v", err)
			}
			if how := p.ended(300 * time.Millisecond); how != "" {
				t.Errorf("Unmount has stopped it: %s", how)
			}
			if err := ScrubStale(); err != nil {
				t.Error(err)
			}
			if left, _ := LoadEntry("photos"); left == nil || !left.Running() {
				t.Error("it was forgotten")
			}
		})
	}
}

func TestProcStart(t *testing.T) {
	a, b := child(t, "sleep", "/bin/a"), child(t, "sleep", "/bin/b")
	first := startOf(t, a.pid)
	if first == startOf(t, b.pid) {
		t.Error("two processes began at the same time")
	}
	if again := startOf(t, a.pid); again != first {
		t.Errorf("it changed from %s to %s", first, again)
	}
	if boot, err := os.ReadFile("/proc/sys/kernel/random/boot_id"); err == nil {
		if !strings.HasPrefix(first, strings.TrimSpace(string(boot))+"/") {
			t.Errorf("%s does not begin with the id of this boot", first)
		}
	}
	_ = syscall.Kill(a.pid, syscall.SIGKILL)
	<-a.done
	for _, f := range []func(int) (string, error){procStart, procCommand} {
		if s, err := f(a.pid); !errors.Is(err, errGone) {
			t.Errorf("after the end: %q, %v", s, err)
		}
	}

	// One that has ended while nobody has waited for it still has its number.
	c := exec.Command("true")
	if err := c.Start(); err != nil {
		t.Fatal(err)
	}
	defer c.Wait()
	for deadline := time.Now().Add(10 * time.Second); ; time.Sleep(10 * time.Millisecond) {
		if _, err := procStart(c.Process.Pid); errors.Is(err, errGone) {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("a process that has ended counts as running")
		}
	}
}

// fakeSystem lets SpawnAndWait start this test binary, and returns a folder that is
// always mounted.
func fakeSystem(t *testing.T) (at string) {
	bin, at := t.TempDir(), filepath.Join(t.TempDir(), "photos")
	for name, script := range map[string]string{
		"mount": "echo x on " + at + " type fuse", "umount": "", "fusermount3": "", "diskutil": "",
		DaemonName: "echo ospacefsd: of another version >&2; exit 1", // it is never started
	} {
		if err := os.WriteFile(filepath.Join(bin, name), []byte("#!/bin/sh\n"+script+"\n"), 0o700); err != nil {
			t.Fatal(err)
		}
	}
	t.Setenv("PATH", bin+":"+os.Getenv("PATH"))
	t.Setenv("XDG_STATE_HOME", t.TempDir())
	return at
}

// A mount from the start to its end, with a daemon and a mount table that are not
// real.
func TestSpawnAndUnmount(t *testing.T) {
	at := fakeSystem(t)
	t.Setenv(childEnv, "serve")
	opts := MountOpts{Space: "photos", MountPoint: at, Timeout: 30 * time.Second}

	// What is left from before a restart of the computer: the number is ours now.
	if err := SaveEntry(&Entry{Space: "photos", MountPoint: at, AdminAddr: "127.0.0.1:1", PID: os.Getpid()}); err != nil {
		t.Fatal(err)
	}
	e, err := SpawnAndWait(t.Context(), opts)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = syscall.Kill(e.PID, syscall.SIGKILL) })
	if e.ProcStart != startOf(t, e.PID) {
		t.Errorf("start time in the entry: %q", e.ProcStart)
	}
	if exe, _ := os.Executable(); runtime.GOOS == "linux" {
		cmd, err := procCommand(e.PID)
		if want := filepath.Join(filepath.Dir(exe), DaemonName) + " -mount " + at + " "; err != nil || !strings.HasPrefix(cmd, want) {
			t.Errorf("command line %q, %v, want %q", cmd, err, want)
		}
	}
	if ok, err := (&Entry{Space: e.Space, PID: e.PID, MountPoint: e.MountPoint, AdminAddr: e.AdminAddr}).running(); !ok || err != nil {
		t.Errorf("as an entry of an older build: %v, %v", ok, err)
	}
	if _, err := SpawnAndWait(t.Context(), opts); err == nil || !strings.Contains(err.Error(), "already mounted") {
		t.Errorf("a second mount: %v", err)
	}
	if err := Unmount(e); err != nil {
		t.Fatal(err)
	}
	if e.Running() {
		t.Error("the daemon still runs")
	}
}

// Entries of builds that knew only the old format do not name it.
func TestFormatOfOldEntries(t *testing.T) {
	for data, want := range map[string]string{
		`{"space":"photos","pid":1}`:            FormatOld,
		`{"space":"photos","format":"old"}`:     FormatOld,
		`{"space":"photos","format":"v3"}`:      FormatNew,
		`{"space":"photos","format":"unknown"}`: "",
	} {
		var e Entry
		if err := e.decode([]byte(data)); err != nil || e.Format != want {
			t.Errorf("%s: %q, %v", data, e.Format, err)
		}
	}
}
