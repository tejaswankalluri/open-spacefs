// Package daemonctl supervises detached ospacefsd processes and the mount registry (ADR-018).
package daemonctl

import (
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"syscall"
	"time"
)

const appName = "open-spacefs"

// Entry is one mounted space in the local registry.
type Entry struct {
	Space string `json:"space"`
	PID   int    `json:"pid"`
	// ProcStart tells the daemon from a later process with the same number. It is
	// empty in entries of older builds.
	ProcStart  string    `json:"proc_start,omitempty"`
	MountPoint string    `json:"mountpoint"`
	AdminAddr  string    `json:"admin_addr"`
	Socket     string    `json:"socket,omitempty"` // only for FormatNew
	Device     string    `json:"device,omitempty"` // of the mount, see release
	Folder     string    `json:"folder,omitempty"` // the ID of localstate; two buckets can have drives of one name
	LogPath    string    `json:"log_path"`
	StartedAt  time.Time `json:"started_at"`
	// Format is empty until the daemon has said what it is. Only one with FormatOld
	// may be killed, and only if it says that everything is uploaded.
	Format string `json:"format,omitempty"`
}

// What a daemon can be.
const (
	FormatOld = "old"
	FormatNew = "v3"

	formatUnknown = "unknown" // only in the file
)

func (e *Entry) decode(data []byte) error {
	if err := json.Unmarshal(data, e); err != nil {
		return err
	}
	switch e.Format {
	case "":
		e.Format = FormatOld
	case formatUnknown:
		e.Format = ""
	}
	return nil
}

// StateDir returns ~/.local/state/open-spacefs (XDG-style).
func StateDir() (string, error) {
	if v := os.Getenv("XDG_STATE_HOME"); v != "" {
		return filepath.Join(v, appName), nil
	}
	home, err := os.UserHomeDir()
	if err != nil {
		return "", err
	}
	return filepath.Join(home, ".local", "state", appName), nil
}

func mountsDir(state string) string { return filepath.Join(state, "mounts") }
func logsDir(state string) string   { return filepath.Join(state, "logs") }

func entryPath(state, space string) string {
	return filepath.Join(mountsDir(state), space+".json")
}

// LogPath returns where the daemon of a space writes its log.
func LogPath(space string) (string, error) {
	state, err := StateDir()
	return filepath.Join(logsDir(state), space+".log"), err
}

// DefaultMountPoint returns ~/OpenSpaceFS/<space>.
func DefaultMountPoint(space string) (string, error) {
	home, err := os.UserHomeDir()
	if err != nil {
		return "", err
	}
	return filepath.Join(home, "OpenSpaceFS", space), nil
}

// EnsureDirs creates state/mounts/logs directories.
func EnsureDirs() (state string, err error) {
	state, err = StateDir()
	if err != nil {
		return "", err
	}
	for _, d := range []string{state, mountsDir(state), logsDir(state)} {
		if err := os.MkdirAll(d, 0o700); err != nil {
			return "", err
		}
	}
	return state, nil
}

// FreePort binds 127.0.0.1:0 and returns the allocated address string.
func FreePort() (string, error) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return "", err
	}
	addr := ln.Addr().String()
	_ = ln.Close()
	return addr, nil
}

// FindDaemon returns the path to ospacefsd (sibling of current binary, then PATH).
func FindDaemon() (string, error) {
	exe, err := os.Executable()
	if err == nil {
		sibling := filepath.Join(filepath.Dir(exe), "ospacefsd")
		if st, err := os.Stat(sibling); err == nil && !st.IsDir() {
			return sibling, nil
		}
		// When running via go run / tests, prefer bin/ next to module if present.
	}
	if p, err := exec.LookPath("ospacefsd"); err == nil {
		return p, nil
	}
	// Dev convenience: ./bin/ospacefsd from cwd.
	if st, err := os.Stat("bin/ospacefsd"); err == nil && !st.IsDir() {
		abs, _ := filepath.Abs("bin/ospacefsd")
		return abs, nil
	}
	return "", fmt.Errorf("ospacefsd not found (place it next to ospacefs or on PATH)")
}

// FetchStatus GETs /v1/status JSON into dest (map or struct via json).
func FetchStatus(adminAddr string, dest any) error {
	client := &http.Client{Timeout: 2 * time.Second}
	resp, err := client.Get("http://" + adminAddr + "/v1/status")
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("status HTTP %d", resp.StatusCode)
	}
	return json.NewDecoder(resp.Body).Decode(dest)
}

// Unmount stops the daemon for an entry and cleans up. If it cannot tell whether
// the process is the daemon, it does nothing.
func Unmount(e *Entry) error { return e.unmount() }

// UnmountNow is for an old drive. Its daemon uploads nothing more, and puts what is left
// into a folder on this computer: two signals say so.
func UnmountNow(e *Entry) error { return e.unmount(syscall.SIGINT) }

func (e *Entry) unmount(first ...syscall.Signal) error {
	if e == nil {
		return fmt.Errorf("nil entry")
	}
	if err := e.stop(first...); err != nil {
		return err
	}
	// Somebody may have mounted the drive again since the daemon has ended.
	return e.remove(func() error {
		if runtime.GOOS == "linux" {
			return clearOwn(e.MountPoint)
		}
		if IsMountPoint(e.MountPoint) {
			_ = ForceUnmount(e.MountPoint)
		}
		return nil
	})
}

// PrepareMountPoint creates the directory. On Linux it unmounts only what a dead ospacefsd
// has left there, whatever is to be mounted. On a Mac it also recovers poisoned NFS mounts.
func PrepareMountPoint(dir string) error {
	if runtime.GOOS == "linux" {
		return prepareCarefully(dir)
	}
	if IsMountPoint(dir) {
		if err := ForceUnmount(dir); err != nil {
			return fmt.Errorf("unmount existing %s: %w", dir, err)
		}
	}
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return err
	}
	// If the directory is non-empty and not a mount, try force-unmount then recreate.
	ents, err := os.ReadDir(dir)
	if err != nil {
		return err
	}
	if len(ents) > 0 {
		_ = ForceUnmount(dir)
		// Re-check; if still cluttered with non-mount residue, refuse rather than rm -rf user data.
		ents, err = os.ReadDir(dir)
		if err != nil {
			return err
		}
		if len(ents) > 0 && !IsMountPoint(dir) {
			return fmt.Errorf("mountpoint %s is not empty; clear it or pass --at elsewhere", dir)
		}
	}
	return nil
}

// ForceUnmount attempts platform unmount.
func ForceUnmount(dir string) error {
	if runtime.GOOS == "darwin" {
		cmd := exec.Command("diskutil", "unmount", "force", dir)
		_ = cmd.Run()
		cmd = exec.Command("umount", "-f", dir)
		_ = cmd.Run()
	} else {
		cmd := exec.Command("fusermount3", "-u", dir)
		_ = cmd.Run()
		cmd = exec.Command("umount", "-l", dir)
		_ = cmd.Run()
	}
	return nil
}

// IsMountPoint reports whether path appears in the mount table.
func IsMountPoint(dir string) bool {
	abs, err := filepath.Abs(dir)
	if err != nil {
		abs = dir
	}
	data, err := exec.Command("mount").Output()
	if err != nil {
		return false
	}
	return isMountPointIn(abs, string(data))
}

// isMountPointIn is the pure core of IsMountPoint (unit-tested): the kernel
// records the mountpoint with symlinks resolved (macOS mounts under /tmp
// appear as /private/tmp/...), while callers typically pass the unresolved
// path — so both spellings are accepted. Before this, a healthy loopback
// mount under /tmp read as "externally unmounted" and the daemon unmounted
// its own mount ~2 s after startup (T5-D2).
func isMountPointIn(abs, mountOutput string) bool {
	if strings.Contains(mountOutput, " on "+abs+" ") {
		return true
	}
	// Not EvalSymlinks: it asks the folder itself, and a dead mount may never answer. What
	// is not in the list can be asked.
	for range 10 {
		abs = resolved(abs)
		if strings.Contains(mountOutput, " on "+abs+" ") {
			return true
		}
		to, err := os.Readlink(abs)
		if err != nil {
			return false
		}
		if !filepath.IsAbs(to) {
			to = filepath.Join(filepath.Dir(abs), to)
		}
		abs = to
	}
	return false
}

// LogPathFor returns the log file path for a space.
func LogPathFor(space string) (string, error) {
	state, err := EnsureDirs()
	if err != nil {
		return "", err
	}
	return filepath.Join(logsDir(state), space+".log"), nil
}

// ParsePID is a tiny helper for tests.
func ParsePID(s string) (int, error) { return strconv.Atoi(s) }
