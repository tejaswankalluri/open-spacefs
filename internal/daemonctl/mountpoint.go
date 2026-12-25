package daemonctl

import (
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"

	"github.com/tejaswankalluri/open-spacefs/internal/messages"
)

// Tests replace these.
var (
	mountInfo = "/proc/self/mountinfo"
	statMount = func(dir string) error { _, err := os.Stat(dir); return err }
)

// Occupied reports whether something is mounted at dir, or in it, or may be.
func Occupied(dir string) bool {
	entries, err := os.ReadDir(dir)
	return len(entries) > 0 || err != nil && !errors.Is(err, fs.ErrNotExist) || IsMountPoint(dir)
}

// CleanUp removes what a daemon that has ended leaves: its entry, and its mount if that
// is still there. It is for drives of the new format, and for daemons that nobody knows.
func (e *Entry) CleanUp() error {
	if ok, err := e.running(); err != nil {
		return err
	} else if ok {
		return messages.StillRunning(e.Space, e.PID, e.wasReady())
	}
	return e.remove(func() error {
		err := clearDead(e.MountPoint)
		if errors.As(err, new(*messages.Error)) { // a mount of somebody else is no reason to keep the entry
			return nil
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

// clearDead unmounts what a dead daemon has left at dir. Anything else that is mounted
// there is an error.
func clearDead(dir string) error {
	ours, mounted, err := mountedAt(dir)
	if err != nil || !mounted {
		return err
	}
	if !ours || !errors.Is(statMount(dir), syscall.ENOTCONN) {
		return messages.FolderInUse(dir, true)
	}
	_ = ForceUnmount(dir)
	if _, mounted, err = mountedAt(dir); err == nil && mounted {
		err = fmt.Errorf("cannot unmount what is left of an earlier mount at %s", dir)
	}
	return err
}

// mountedAt looks for the last mount at dir, which is the one that can be seen.
func mountedAt(dir string) (ours, mounted bool, err error) {
	abs, err := filepath.Abs(dir)
	if err != nil {
		return false, false, err
	}
	// The folder itself may not answer any more, but the one above it does.
	if parent, err := filepath.EvalSymlinks(filepath.Dir(abs)); err == nil {
		abs = filepath.Join(parent, filepath.Base(abs))
	}
	data, err := os.ReadFile(mountInfo)
	if err != nil {
		return false, false, fmt.Errorf("cannot tell what is mounted at %s: %w", dir, err)
	}
	for line := range strings.Lines(string(data)) {
		place, source, ok := strings.Cut(line, " - ")
		at, from := strings.Fields(place), strings.Fields(source)
		if !ok || len(at) < 5 || len(from) < 2 || unescape(at[4]) != abs {
			continue
		}
		mounted = true
		ours = from[0] == "fuse.ospacefs" || from[0] == "fuse" && from[1] == "ospacefs"
	}
	return ours, mounted, nil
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
