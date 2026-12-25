package daemonctl

import (
	"errors"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/tejaswankalluri/open-spacefs/internal/messages"
)

// A daemon asks the kernel for what programs have written through a memory map, and the
// kernel then writes it to the daemon and waits. If the daemon is killed at that moment, its
// thread waits for an answer that only the daemon could give: neither SIGKILL nor an unmount
// ends that, and the thread keeps the locks of the daemon, and the program with the map
// hangs too. Only the file "abort" of the connection ends it. Linux only.

var connections = "/sys/fs/fuse/connections" // tests replace it

// OpenAbort opens the file that ends the connection of a mount as soon as something is
// written to it. mountID is from MountID. The file stays with this connection: later it
// does nothing, also if another one has the same number by then.
func OpenAbort(mountID string) (*os.File, error) {
	_, device, _ := strings.Cut(mountID, " ")
	return openAbort(device)
}

func openAbort(device string) (*os.File, error) {
	_, minor, ok := strings.Cut(device, ":")
	if !ok || strings.ContainsAny(minor, "/.") {
		return nil, os.ErrNotExist
	}
	return os.OpenFile(filepath.Join(connections, minor, "abort"), os.O_WRONLY, 0)
}

// release reports whether the daemon of e, which somebody has killed, has ended. If it
// cannot end, release ends its connection. Nobody will ever answer on that.
func (e *Entry) release() bool {
	for i := range 60 {
		// Not killed: a process that is ending may not look like that for a moment.
		if start, err := procStart(e.PID); errors.Is(err, errGone) || err == nil && start != e.ProcStart {
			return true
		}
		if i == 10 {
			e.disconnect()
		}
		time.Sleep(20 * time.Millisecond)
	}
	return false
}

// killed reports whether the daemon of e was killed and is still there.
func (e *Entry) killed() bool {
	start, err := procStart(e.PID)
	return err == nil && start == e.ProcStart && procKilled(e.PID)
}

func (e *Entry) disconnect() {
	device := e.device()
	f, err := openAbort(device)
	if err != nil {
		return
	}
	defer f.Close()
	if e.killed() && e.device() == device { // now f is surely the one of that mount
		_, _ = f.WriteString("1")
	}
}

// device returns the number of the mount that the daemon of e has made, or "" if that is
// not sure. The number of a mount that is gone is used again.
func (e *Entry) device() string {
	device := e.Device
	at := resolved(e.MountPoint)
	if device == "" { // it did not come as far as Announce
		if ours, _, err := mountedAt(e.MountPoint); err != nil || !ours {
			return ""
		}
		entries, damaged, err := ListEntries()
		if err != nil || len(damaged) > 0 {
			return ""
		}
		for _, o := range entries {
			if o.Space == e.Space || resolved(o.MountPoint) != at {
				continue
			}
			if start, err := procStart(o.PID); !errors.Is(err, errGone) && (err != nil || start == o.ProcStart) {
				return "" // it can be the mount of that one
			}
		}
		top, _, err := topMount(e.MountPoint)
		if err != nil || top == nil {
			return ""
		}
		device = top[2]
	}
	data, err := os.ReadFile(mountInfo)
	if err != nil {
		return ""
	}
	// It is not in the list if it was taken away while programs still used it.
	for line := range strings.Lines(string(data)) {
		place, source, _ := strings.Cut(line, " - ")
		a, from := strings.Fields(place), strings.Fields(source)
		if len(a) >= 5 && a[2] == device && (unescape(a[4]) != at || !isOurs(from)) {
			return ""
		}
	}
	return device
}

// Stuck returns an error that says what to do if the daemon of e was killed and cannot end,
// or nil.
func (e *Entry) Stuck() error {
	if e == nil || !e.killed() || e.release() {
		return nil
	}
	path := ""
	if _, minor, ok := strings.Cut(e.device(), ":"); ok {
		path = filepath.Join(connections, minor, "abort")
	}
	return messages.Stuck(e.Space, e.PID, path)
}
