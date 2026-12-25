package daemonctl

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"time"

	"github.com/tejaswankalluri/open-spacefs/internal/messages"
)

// The registry has a file for each space that is mounted, or is being mounted. Several
// ospacefs can run at once, so whoever changes the entry of a space holds its lock:
//
//   - mount from the look whether there is a daemon until the entry of the new one is
//     written. So there are never two daemons of which one is unknown.
//   - Everybody else for a moment, and only after another look whether the entry is
//     still that of the same daemon.
//
// Nobody waits for a daemon while holding it.

// lockWait is how long to wait for another ospacefs. It only has to start a program.
var lockWait = 30 * time.Second

// lockEntry locks the entry of a space until unlock is called. The lock ends with this
// process. A daemon does not inherit it.
func lockEntry(ctx context.Context, space string) (unlock func(), err error) {
	state, err := EnsureDirs()
	if err != nil {
		return nil, err
	}
	// The file stays for good. If it were deleted, two could lock two different ones.
	f, err := os.OpenFile(filepath.Join(mountsDir(state), space+".lock"), os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		return nil, err
	}
	for deadline := time.Now().Add(lockWait); ; {
		err := syscall.Flock(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB)
		if err == nil {
			return func() {
				// A program that is being started has a copy of f for a moment. Closing
				// alone would leave the lock to it.
				_ = syscall.Flock(int(f.Fd()), syscall.LOCK_UN)
				f.Close()
			}, nil
		}
		switch {
		case errors.Is(err, syscall.EINTR):
			continue
		case !errors.Is(err, syscall.EWOULDBLOCK):
			err = messages.NoLocks(f.Name(), err)
		case time.Now().After(deadline):
			err = messages.Busy(space)
		default:
			select {
			case <-time.After(20 * time.Millisecond):
				continue
			case <-ctx.Done():
				err = ctx.Err()
			}
		}
		f.Close()
		return nil, err
	}
}

// LoadEntry reads a registry entry; missing file returns (nil, nil). After an error
// nobody knows whether there is a daemon.
func LoadEntry(space string) (*Entry, error) {
	state, err := StateDir()
	if err != nil {
		return nil, err
	}
	return readEntry(entryPath(state, space), space)
}

func readEntry(path, space string) (*Entry, error) {
	data, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	var e Entry
	if err == nil {
		err = e.decode(data)
	}
	if err != nil {
		return nil, messages.DamagedEntry(space, path, err)
	}
	return &e, nil
}

// SaveEntry writes a registry entry over any other. The caller holds the lock.
func SaveEntry(e *Entry) error {
	if e.Format == "" { // builds that know only the old format leave it out
		unknown := *e
		unknown.Format = formatUnknown
		e = &unknown
	}
	state, err := EnsureDirs()
	if err != nil {
		return err
	}
	data, err := json.MarshalIndent(e, "", "  ")
	if err != nil {
		return err
	}
	// At no time there is half an entry, also not if the disk is full.
	path := entryPath(state, e.Space)
	f, err := os.CreateTemp(filepath.Dir(path), e.Space+".*.new")
	if err != nil {
		return err
	}
	_, err = f.Write(data)
	if err == nil {
		err = f.Sync()
	}
	err = errors.Join(err, f.Close())
	if err == nil {
		err = os.Rename(f.Name(), path)
	}
	if err != nil {
		_ = os.Remove(f.Name())
	}
	return err
}

// deleteEntry removes a registry entry. The caller holds the lock.
func deleteEntry(space string) error {
	state, err := StateDir()
	if err != nil {
		return err
	}
	if err := os.Remove(entryPath(state, space)); !errors.Is(err, os.ErrNotExist) {
		return err
	}
	return nil
}

// sameDaemon reports whether both are about one process.
func (e *Entry) sameDaemon(other *Entry) bool {
	return e.PID == other.PID && e.ProcStart == other.ProcStart
}

// errReplaced means that the entry of a daemon is gone, or is that of another one.
var errReplaced = errors.New("the space was unmounted by another ospacefs meanwhile")

// update writes e if the entry is still that of its daemon.
func (e *Entry) update() error {
	unlock, err := lockEntry(context.Background(), e.Space)
	if err != nil {
		return err
	}
	defer unlock()
	now, err := LoadEntry(e.Space)
	if err != nil {
		return err
	}
	if now == nil || !now.sameDaemon(e) {
		return errReplaced
	}
	if e.Socket == "" { // the daemon may have been faster, see Announce
		e.Socket = now.Socket
	}
	if e.Device == "" {
		e.Device = now.Device
	}
	return SaveEntry(e)
}

// remove ends the entry of a daemon that has ended. Before that it calls cleanUp, if that
// is not nil. If there is another daemon by now it does nothing.
func (e *Entry) remove(cleanUp func() error) error {
	unlock, err := lockEntry(context.Background(), e.Space)
	if err != nil {
		return err
	}
	defer unlock()
	now, err := LoadEntry(e.Space)
	if err != nil {
		return err
	}
	// Without an entry nobody has mounted it again: that needs the lock.
	if now != nil && !now.sameDaemon(e) {
		return nil
	}
	if cleanUp != nil {
		if err := cleanUp(); err != nil {
			return err
		}
	}
	return deleteEntry(e.Space)
}

// WhileUnmounted calls do if the space has no daemon, and nobody can mount it before do
// returns. Otherwise it reports that it is mounted.
func WhileUnmounted(ctx context.Context, space string, do func() error) (mounted bool, err error) {
	unlock, err := lockEntry(ctx, space)
	if err != nil {
		return false, err
	}
	defer unlock()
	e, err := LoadEntry(space)
	if err != nil { // there may be a daemon, with files that are not uploaded
		return false, err
	}
	if e != nil && e.Running() {
		return true, nil
	}
	return false, do()
}

// ListEntries returns all registry entries (including stale), and by space the errors of
// those that cannot be read: nobody knows whether these spaces are mounted.
func ListEntries() (entries []Entry, damaged map[string]error, err error) {
	state, err := StateDir()
	if err != nil {
		return nil, nil, err
	}
	dir := mountsDir(state)
	files, err := os.ReadDir(dir)
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil, nil
	}
	if err != nil {
		return nil, nil, err
	}
	damaged = map[string]error{}
	for _, f := range files {
		space, ok := strings.CutSuffix(f.Name(), ".json")
		if f.IsDir() || !ok {
			continue
		}
		e, err := readEntry(filepath.Join(dir, f.Name()), space)
		if err != nil {
			damaged[space] = err
		} else if e != nil {
			entries = append(entries, *e)
		}
	}
	return entries, damaged, nil
}

// ScrubStale deletes registry entries whose daemon is not running any more. Those of new
// drives stay until the next mount or unmount, which also clears a dead mount.
func ScrubStale() error {
	ents, _, err := ListEntries()
	if err != nil {
		return err
	}
	for _, e := range ents {
		if e.Format != FormatNew && !e.Running() {
			_ = e.remove(nil)
		}
	}
	return nil
}

// FindByMountOrSpace resolves a registry entry by space name or mountpoint path. If there
// are several for one path, the one with a running daemon is mounted there now.
func FindByMountOrSpace(ref string) (*Entry, error) {
	ents, damaged, err := ListEntries()
	if err != nil {
		return nil, err
	}
	abs, _ := filepath.Abs(ref)
	var there *Entry
	for i := range ents {
		e := &ents[i]
		if e.Space == ref {
			return e, nil
		}
		mp, _ := filepath.Abs(e.MountPoint)
		if (mp == abs || e.MountPoint == ref) && (there == nil || !there.Running() && e.Running()) {
			there = e
		}
	}
	if there != nil {
		return there, nil
	}
	for space, err := range damaged {
		// The mount point of a damaged entry is not known.
		if space == ref || strings.ContainsRune(ref, filepath.Separator) {
			return nil, err
		}
	}
	return nil, fmt.Errorf("not mounted: %s", ref)
}

// Announce is for a daemon of the new format: it enters its socket and its mount, see
// MountID, into its own entry. If
// the ospacefs that has started it is killed before it does so, nobody could find the
// daemon otherwise. Without such an entry it does nothing.
func Announce(space, socket, mountID string) error {
	pid := os.Getpid()
	start, err := procStart(pid)
	if err != nil {
		return err
	}
	unlock, err := lockEntry(context.Background(), space)
	if err != nil {
		return err
	}
	defer unlock()
	e, err := LoadEntry(space)
	if err != nil || e == nil || !e.sameDaemon(&Entry{PID: pid, ProcStart: start}) {
		return err
	}
	e.Format, e.Socket = FormatNew, socket
	_, e.Device, _ = strings.Cut(mountID, " ")
	return SaveEntry(e)
}
