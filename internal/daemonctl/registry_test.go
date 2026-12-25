package daemonctl

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/tejaswankalluri/open-spacefs/internal/messages"
)

// Several mounts of one drive at once: one of them starts a daemon, and that one is known.
func TestMountsAtOnce(t *testing.T) {
	at := fakeSystem(t)
	t.Setenv(childEnv, "serve")
	// Between the look at the entry and the start of the daemon there is time for others.
	slowMount(t, at)
	type result struct {
		e   *Entry
		err error
	}
	const n = 6
	results := make(chan result, n)
	for range n {
		go func() {
			e, err := SpawnAndWait(t.Context(), MountOpts{Space: "photos", MountPoint: at})
			results <- result{e, err}
		}()
	}
	var mounted *Entry
	for range n {
		r := <-results
		switch {
		case r.err != nil:
			var e *messages.Error // anything else means that it has started a daemon, too
			if !strings.Contains(r.err.Error(), "already mounted") && !(errors.As(r.err, &e) && e.Code == "not-ready") {
				t.Error(r.err)
			}
		case mounted != nil:
			t.Errorf("daemons %d and %d", mounted.PID, r.e.PID)
			_ = syscall.Kill(r.e.PID, syscall.SIGKILL)
		default:
			mounted = r.e
		}
	}
	if mounted == nil {
		t.Fatal("none has mounted it")
	}
	defer syscall.Kill(mounted.PID, syscall.SIGKILL)
	if left, err := LoadEntry("photos"); err != nil || left == nil || *left != *mounted || !left.Running() {
		t.Errorf("mounted by %+v, registered %+v, %v", mounted, left, err)
	}
	if err := Unmount(mounted); err != nil || mounted.Running() {
		t.Errorf("unmount: %v", err)
	}
}

// Whoever is late must not touch the entry or the mount of the next daemon.
func TestEntryOfAnotherDaemon(t *testing.T) {
	t.Setenv("XDG_STATE_HOME", t.TempDir())
	old := &Entry{Space: "photos", PID: 1 << 30, ProcStart: "1", Format: FormatOld}
	next := &Entry{Space: "photos", PID: 1 << 30, ProcStart: "2", Format: FormatOld}
	if err := SaveEntry(next); err != nil {
		t.Fatal(err)
	}
	if err := old.update(); !errors.Is(err, errReplaced) {
		t.Errorf("update: %v", err)
	}
	if err := old.remove(func() error { t.Error("cleaned up"); return nil }); err != nil {
		t.Error(err)
	}
	if left, err := LoadEntry("photos"); err != nil || left == nil || *left != *next {
		t.Errorf("left %+v, %v", left, err)
	}

	// Without an entry the mount may still be there: somebody has only scrubbed.
	if err := next.remove(nil); err != nil {
		t.Fatal(err)
	}
	cleaned := false
	if err := old.remove(func() error { cleaned = true; return nil }); err != nil || !cleaned {
		t.Errorf("cleaned %v, %v", cleaned, err)
	}
	if err := old.update(); !errors.Is(err, errReplaced) {
		t.Errorf("update without an entry: %v", err)
	}
	if left, _ := LoadEntry("photos"); left != nil {
		t.Error("a late update has brought the entry back")
	}
}

// An entry that cannot be read is not the same as none.
func TestDamagedEntry(t *testing.T) {
	at := fakeSystem(t)
	t.Setenv(childEnv, "serve")
	state, err := EnsureDirs()
	if err != nil {
		t.Fatal(err)
	}
	path := entryPath(state, "photos")
	for _, data := range []string{"", "{", `{"pid":"x"}`} {
		if err := os.WriteFile(path, []byte(data), 0o600); err != nil {
			t.Fatal(err)
		}
		_, find := FindByMountOrSpace("photos")
		_, findAt := FindByMountOrSpace(at)
		e, mount := SpawnAndWait(t.Context(), MountOpts{Space: "photos", MountPoint: at})
		if mount == nil {
			_ = syscall.Kill(e.PID, syscall.SIGKILL)
		}
		for name, err := range map[string]error{"find": find, "find by folder": findAt, "mount": mount, "scrub, then remove": (&Entry{Space: "photos"}).remove(nil)} {
			var said *messages.Error
			if !errors.As(err, &said) || said.Code != "damaged-entry" {
				t.Errorf("%q, %s: %v", data, name, err)
			}
		}
		if err := ScrubStale(); err != nil {
			t.Error(err)
		}
		if got, err := os.ReadFile(path); err != nil || string(got) != data {
			t.Errorf("%q became %q, %v", data, got, err)
		}
		if _, err := FindByMountOrSpace("music"); err == nil || errors.As(err, new(*messages.Error)) {
			t.Errorf("another drive: %v", err)
		}
	}
}

func TestSaveEntryLeavesNothing(t *testing.T) {
	t.Setenv("XDG_STATE_HOME", t.TempDir())
	state, err := EnsureDirs()
	if err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(entryPath(state, "photos"), 0o700); err != nil { // it cannot be replaced
		t.Fatal(err)
	}
	if err := SaveEntry(&Entry{Space: "photos"}); err == nil {
		t.Error("no error")
	}
	if err := SaveEntry(&Entry{Space: "music"}); err != nil {
		t.Error(err)
	}
	if left, _ := filepath.Glob(filepath.Join(mountsDir(state), "*.new")); len(left) > 0 {
		t.Errorf("left %v", left)
	}
}

func TestLockEntry(t *testing.T) {
	defer func(d time.Duration) { lockWait = d }(lockWait)
	lockWait = 100 * time.Millisecond
	t.Setenv("XDG_STATE_HOME", t.TempDir())
	unlock, err := lockEntry(t.Context(), "photos")
	if err != nil {
		t.Fatal(err)
	}
	var said *messages.Error
	if _, err := lockEntry(t.Context(), "photos"); !errors.As(err, &said) || said.Code != "busy" {
		t.Errorf("locked twice: %v", err)
	}
	if _, err := WhileUnmounted(t.Context(), "photos", func() error { t.Error("called"); return nil }); err == nil {
		t.Error("WhileUnmounted does not lock")
	}
	lockWait = time.Minute
	ctx, cancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
	defer cancel()
	if _, err := SpawnAndWait(ctx, MountOpts{Space: "photos", MountPoint: t.TempDir()}); !errors.Is(err, context.DeadlineExceeded) {
		t.Errorf("mount given up: %v", err)
	}
	other, err := lockEntry(t.Context(), "music")
	if err != nil {
		t.Fatal(err)
	}
	other()
	defer copyOfLock(t, "photos")() // as a program has that is being started
	unlock()
	again, err := lockEntry(t.Context(), "photos")
	if err != nil {
		t.Fatal(err)
	}
	again()
}

// A drive that has crashed keeps its entry, while another one can be mounted at its folder.
func TestFindRunningFirst(t *testing.T) {
	t.Setenv("XDG_STATE_HOME", t.TempDir())
	at := t.TempDir()
	start, err := procStart(os.Getpid())
	if err != nil {
		t.Fatal(err)
	}
	crashed := Entry{MountPoint: at, PID: 1 << 30, ProcStart: "1", Format: FormatNew}
	runs := Entry{MountPoint: at, PID: os.Getpid(), ProcStart: start, Format: FormatOld}
	for name, e := range map[string]Entry{"films": crashed, "music": runs, "photos": crashed} {
		e.Space = name
		if err := SaveEntry(&e); err != nil {
			t.Fatal(err)
		}
	}
	for ref, want := range map[string]string{at: "music", "films": "films", "photos": "photos"} {
		if e, err := FindByMountOrSpace(ref); err != nil || e.Space != want {
			t.Errorf("%s: %+v, %v, want %s", ref, e, err, want)
		}
	}
	if err := os.Remove(filepath.Join(os.Getenv("XDG_STATE_HOME"), appName, "mounts", "music.json")); err != nil {
		t.Fatal(err)
	}
	if e, err := FindByMountOrSpace(at); err != nil || e.Running() {
		t.Errorf("crashed: %+v, %v", e, err)
	}
}

// copyOfLock returns what closes a copy of the open lock file of a space.
func copyOfLock(t *testing.T, space string) func() {
	t.Helper()
	fds, err := os.ReadDir("/proc/self/fd")
	if err != nil {
		return func() {} // not on a Mac
	}
	for _, fd := range fds {
		if at, _ := os.Readlink("/proc/self/fd/" + fd.Name()); strings.HasSuffix(at, "/mounts/"+space+".lock") {
			n, _ := strconv.Atoi(fd.Name())
			copied, err := syscall.Dup(n)
			if err != nil {
				t.Fatal(err)
			}
			return func() { syscall.Close(copied) }
		}
	}
	t.Fatal("the lock file is not open")
	return nil
}
