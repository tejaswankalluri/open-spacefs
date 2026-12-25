package daemonctl

import (
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"syscall"

	"github.com/tejaswankalluri/open-spacefs/internal/messages"
)

// Tests replace these.
var (
	mountInfo = "/proc/self/mountinfo"
	statMount = lookAt
)

// Occupied reports whether something is mounted at dir, or in it, or may be.
func Occupied(dir string) bool {
	if IsMountPoint(dir) { // first, as a mount can hang
		return true
	}
	entries, err := os.ReadDir(dir)
	return len(entries) > 0 || err != nil && !errors.Is(err, fs.ErrNotExist)
}

// UnmountUnknown is for a daemon that has not said how to reach it, for example because
// ospacefs was killed while it started. Its drive may be new, and in use. So the daemon is
// only asked to stop, and nothing is unmounted but a dead mount of ospacefs.
func UnmountUnknown(e *Entry) error {
	if runtime.GOOS != "linux" { // there are only old drives
		return Unmount(e)
	}
	if err := e.stop(); err != nil {
		var said *messages.Error
		if errors.As(err, &said) && said.Code == "still-running" && IsMountPoint(e.MountPoint) {
			return messages.StillRunning(e.Space, e.PID, true) // do not advise to kill it
		}
		return err
	}
	return e.CleanUp()
}

// Finishing reports whether the daemon of a drive of the new format still runs while the
// drive is not mounted any more: it uploads what is left.
func (e *Entry) Finishing() bool {
	return e.Format == FormatNew && e.wasReady() && e.Running() && !IsMountPoint(e.MountPoint)
}

// CleanUp removes what a daemon that has ended leaves: its entry, and its mount if that
// is still there. It is for drives of the new format, and for daemons that nobody knows.
func (e *Entry) CleanUp() error {
	if ok, err := e.running(); err != nil {
		return err
	} else if ok {
		if err := e.Stuck(); err != nil {
			return err
		}
		return messages.StillRunning(e.Space, e.PID, e.wasReady())
	}
	return e.remove(func() error {
		err := clearDead(e.MountPoint)
		if errors.As(err, new(*messages.Error)) && !errors.Is(err, errSilent) {
			return nil // a mount of somebody else is no reason to keep the entry
		}
		return err
	})
}

// prepareCarefully is PrepareMountPoint for drives of the new format.
func prepareCarefully(dir string) error {
	if err := clearDead(dir); err != nil {
		return err
	}
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return err
	}
	entries, err := os.ReadDir(dir)
	if err != nil {
		return err
	}
	if len(entries) > 0 {
		return messages.FolderInUse(dir, false)
	}
	return nil
}

// errSilent: there is a mount of an ospacefs, and it is neither dead nor does it answer. So
// it may be the one that should go.
var errSilent = errors.New("the mount does not answer")

// clearDead unmounts what a dead daemon has left at dir. Anything else that is mounted
// there is an error.
func clearDead(dir string) error {
	ours, mounted, err := mountedAt(dir)
	if err != nil || !mounted {
		return err
	}
	if !ours {
		return messages.FolderInUse(dir, true)
	}
	switch err := statMount(dir); {
	case err == nil: // the daemon of this one is alive
		return messages.FolderInUse(dir, true)
	case !errors.Is(err, syscall.ENOTCONN):
		return fmt.Errorf("%w\n%w: %w", messages.FolderInUse(dir, true), errSilent, err)
	}
	_ = ForceUnmount(dir)
	if _, mounted, err = mountedAt(dir); err == nil && mounted {
		err = fmt.Errorf("cannot unmount what is left of an earlier mount at %s", dir)
	}
	return err
}

// mountedAt says whether something is mounted at dir, and whether it is from ospacefs.
func mountedAt(dir string) (ours, mounted bool, err error) {
	at, from, err := topMount(dir)
	if err != nil || at == nil {
		return false, false, err
	}
	return isOurs(from), true, nil
}

// isOurs looks at the type and the source of a mount.
func isOurs(from []string) bool {
	return len(from) >= 2 && (from[0] == "fuse.ospacefs" || from[0] == "fuse" && from[1] == "ospacefs")
}

// MountID names what is mounted at dir now. Another mount there has another name, as
// long as this one exists. It is "" if nothing is mounted there.
func MountID(dir string) (string, error) {
	at, _, err := topMount(dir)
	if err != nil || at == nil {
		return "", err
	}
	return at[0] + " " + at[2], nil // the number of the mount and that of its device
}

// resolved returns the name of dir in the list of mounts.
func resolved(dir string) string {
	abs, err := filepath.Abs(dir)
	if err != nil {
		return dir
	}
	// The folder itself may not answer any more, but the one above it does.
	if parent, err := filepath.EvalSymlinks(filepath.Dir(abs)); err == nil {
		abs = filepath.Join(parent, filepath.Base(abs))
	}
	return abs
}

// topMount looks for the last mount at dir, which is the one that can be seen. It returns
// the two parts of its line, or nil.
func topMount(dir string) (at, from []string, err error) {
	abs := resolved(dir)
	data, err := os.ReadFile(mountInfo)
	if err != nil {
		return nil, nil, fmt.Errorf("cannot tell what is mounted at %s: %w", dir, err)
	}
	for line := range strings.Lines(string(data)) {
		place, source, ok := strings.Cut(line, " - ")
		a, f := strings.Fields(place), strings.Fields(source)
		if ok && len(a) >= 5 && len(f) >= 2 && unescape(a[4]) == abs {
			at, from = a, f
		}
	}
	return at, from, nil
}

// unescape undoes what the kernel does to spaces and the like: \040.
func unescape(s string) string {
	var b strings.Builder
	for i := 0; i < len(s); i++ {
		if s[i] == '\\' && i+3 < len(s) {
			if n, err := strconv.ParseUint(s[i+1:i+4], 8, 8); err == nil {
				b.WriteByte(byte(n))
				i += 3
				continue
			}
		}
		b.WriteByte(s[i])
	}
	return b.String()
}
