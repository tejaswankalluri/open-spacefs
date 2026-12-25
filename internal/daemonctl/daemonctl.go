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
	LogPath    string    `json:"log_path"`
	StartedAt  time.Time `json:"started_at"`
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

// LoadEntry reads a registry entry; missing file returns (nil, nil).
func LoadEntry(space string) (*Entry, error) {
	state, err := StateDir()
	if err != nil {
		return nil, err
	}
	data, err := os.ReadFile(entryPath(state, space))
	if err != nil {
		if os.IsNotExist(err) {
			return nil, nil
		}
		return nil, err
	}
	var e Entry
	if err := json.Unmarshal(data, &e); err != nil {
		return nil, err
	}
	return &e, nil
}

// SaveEntry writes a registry entry.
func SaveEntry(e *Entry) error {
	state, err := EnsureDirs()
	if err != nil {
		return err
	}
	data, err := json.MarshalIndent(e, "", "  ")
	if err != nil {
		return err
	}
	return os.WriteFile(entryPath(state, e.Space), data, 0o600)
}

// DeleteEntry removes a registry entry.
func DeleteEntry(space string) error {
	state, err := StateDir()
	if err != nil {
		return err
	}
	err = os.Remove(entryPath(state, space))
	if err != nil && !os.IsNotExist(err) {
		return err
	}
	return nil
}

// ListEntries returns all registry entries (including stale).
func ListEntries() ([]Entry, error) {
	state, err := StateDir()
	if err != nil {
		return nil, err
	}
	dir := mountsDir(state)
	ents, err := os.ReadDir(dir)
	if err != nil {
		if os.IsNotExist(err) {
			return nil, nil
		}
		return nil, err
	}
	var out []Entry
	for _, de := range ents {
		if de.IsDir() || !strings.HasSuffix(de.Name(), ".json") {
			continue
		}
		data, err := os.ReadFile(filepath.Join(dir, de.Name()))
		if err != nil {
			continue
		}
		var e Entry
		if json.Unmarshal(data, &e) != nil {
			continue
		}
		out = append(out, e)
	}
	return out, nil
}

// Alive reports whether there is a process with this number, whichever it is. Use
// Entry.Running for a daemon.
func Alive(pid int) bool {
	if pid <= 0 {
		return false
	}
	p, err := os.FindProcess(pid)
	if err != nil {
		return false
	}
	err = p.Signal(syscall.Signal(0))
	return err == nil
}

// ScrubStale deletes registry entries whose daemon is not running any more.
func ScrubStale() error {
	ents, err := ListEntries()
	if err != nil {
		return err
	}
	for _, e := range ents {
		if !e.Running() {
			_ = DeleteEntry(e.Space)
		}
	}
	return nil
}

// FindByMountOrSpace resolves a registry entry by space name or mountpoint path.
func FindByMountOrSpace(ref string) (*Entry, error) {
	ents, err := ListEntries()
	if err != nil {
		return nil, err
	}
	abs, _ := filepath.Abs(ref)
	for i := range ents {
		e := &ents[i]
		if e.Space == ref {
			return e, nil
		}
		mp, _ := filepath.Abs(e.MountPoint)
		if mp == abs || e.MountPoint == ref {
			return e, nil
		}
	}
	return nil, fmt.Errorf("not mounted: %s", ref)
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

// MountOpts controls SpawnAndWait.
type MountOpts struct {
	Space      string
	MountPoint string
	ConfigPath string // optional; empty = daemon defaults + env
	Timeout    time.Duration
}

// SpawnAndWait launches a detached ospacefsd and waits until /readyz succeeds.
func SpawnAndWait(opts MountOpts) (*Entry, error) {
	if opts.Timeout <= 0 {
		opts.Timeout = 60 * time.Second
	}
	if err := ScrubStale(); err != nil {
		return nil, err
	}
	if existing, _ := LoadEntry(opts.Space); existing != nil && existing.Running() {
		return nil, fmt.Errorf("already mounted: space %q (pid %d at %s)",
			opts.Space, existing.PID, existing.MountPoint)
	}
	_ = DeleteEntry(opts.Space)

	if err := PrepareMountPoint(opts.MountPoint); err != nil {
		return nil, err
	}

	adminAddr, err := FreePort()
	if err != nil {
		return nil, err
	}
	state, err := EnsureDirs()
	if err != nil {
		return nil, err
	}
	logPath := filepath.Join(logsDir(state), opts.Space+".log")
	logFile, err := os.OpenFile(logPath, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o600)
	if err != nil {
		return nil, err
	}

	daemon, err := FindDaemon()
	if err != nil {
		_ = logFile.Close()
		return nil, err
	}
	args := []string{
		"-mount", opts.MountPoint,
		"-space", opts.Space,
		"-admin-addr", adminAddr,
	}
	if opts.ConfigPath != "" {
		args = append(args, "-config", opts.ConfigPath)
	}
	cmd := exec.Command(daemon, args...)
	cmd.Stdout = logFile
	cmd.Stderr = logFile
	cmd.SysProcAttr = detachSysProcAttr()
	if err := cmd.Start(); err != nil {
		_ = logFile.Close()
		return nil, fmt.Errorf("spawn ospacefsd: %w", err)
	}
	pid := cmd.Process.Pid
	// Nobody has waited for it, so the number is still its own.
	started, _ := procStart(pid) // without it, Entry.running looks at the command line
	_ = cmd.Process.Release()
	_ = logFile.Close()

	if err := WaitReady(adminAddr, opts.Timeout, pid); err != nil {
		_ = SignalStop(pid)
		return nil, err
	}
	if !IsMountPoint(opts.MountPoint) {
		_ = SignalStop(pid)
		return nil, fmt.Errorf("daemon ready but %s is not a mountpoint", opts.MountPoint)
	}

	e := &Entry{
		Space:      opts.Space,
		PID:        pid,
		ProcStart:  started,
		MountPoint: opts.MountPoint,
		AdminAddr:  adminAddr,
		LogPath:    logPath,
		StartedAt:  time.Now().UTC(),
	}
	if err := SaveEntry(e); err != nil {
		_ = SignalStop(pid)
		return nil, err
	}
	return e, nil
}

// WaitReady polls GET /readyz until 200 or timeout.
func WaitReady(adminAddr string, timeout time.Duration, pid int) error {
	deadline := time.Now().Add(timeout)
	url := "http://" + adminAddr + "/readyz"
	client := &http.Client{Timeout: 500 * time.Millisecond}
	for time.Now().Before(deadline) {
		if pid > 0 && !Alive(pid) {
			return fmt.Errorf("daemon pid %d died during startup", pid)
		}
		resp, err := client.Get(url)
		if err == nil {
			_ = resp.Body.Close()
			if resp.StatusCode == http.StatusOK {
				return nil
			}
		}
		time.Sleep(100 * time.Millisecond)
	}
	return fmt.Errorf("timeout waiting for daemon ready at %s", adminAddr)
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
func Unmount(e *Entry) error {
	if e == nil {
		return fmt.Errorf("nil entry")
	}
	if err := e.stop(); err != nil {
		return err
	}
	if IsMountPoint(e.MountPoint) {
		_ = ForceUnmount(e.MountPoint)
	}
	return DeleteEntry(e.Space)
}

// SignalStop sends SIGTERM. Only for a process that this one has started.
func SignalStop(pid int) error {
	p, err := os.FindProcess(pid)
	if err != nil {
		return err
	}
	return p.Signal(syscall.SIGTERM)
}

// PrepareMountPoint creates the directory and recovers poisoned NFS mountpoints.
func PrepareMountPoint(dir string) error {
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
	if resolved, err := filepath.EvalSymlinks(abs); err == nil && resolved != abs {
		return strings.Contains(mountOutput, " on "+resolved+" ")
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
