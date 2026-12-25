package localstate

import (
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/tejaswankalluri/open-spacefs/internal/maybe"
)

// ErrUnsent means that a folder has, or may have, changes that are not uploaded.
var ErrUnsent = errors.New("localstate: there may be changes that are not uploaded")

// deleting begins the names of folders that are being deleted.
const deleting = ".deleting-"

// Forget deletes the folder of a drive if it is certain that no change is only there.
// Otherwise it returns ErrUnsent and leaves the folder as it is. With keep it never
// deletes, but moves the folder and says where to, also with an error if only the sync
// after it has failed. The caller holds the lock of the folder.
func Forget(state, dir string, keep bool) (moved string, err error) {
	if filepath.Dir(dir) != Drives(state) {
		return "", fmt.Errorf("localstate: %s is not the folder of a space", dir)
	}
	trash := Forgotten(state)
	if err := os.MkdirAll(trash, 0o700); err != nil {
		return "", err
	}
	name := filepath.Base(dir) + "-" + time.Now().UTC().Format("20060102-150405.000000000")
	if keep {
		moved = filepath.Join(trash, name)
		if err := os.Rename(dir, moved); err != nil {
			return "", err
		}
		return moved, syncMove(dir, moved)
	}
	// A newer version may keep its changes elsewhere.
	if _, err := ReadDrive(dir); err != nil && !errors.Is(err, fs.ErrNotExist) {
		return "", fmt.Errorf("%w: %w", ErrUnsent, err)
	}
	// None is trusted alone. While the mark is there, the daemon did not end as it should;
	// and the mark can be gone although the write log or the last status has changes.
	_, err = os.Lstat(filepath.Join(dir, UnsentFile))
	if !errors.Is(err, fs.ErrNotExist) || Changes(dir) != maybe.No {
		return "", ErrUnsent
	}
	var last struct { // of a control.Status
		Pending maybe.Int `json:"pending"`
	}
	if err := Read(dir, StatusFile, &last); !errors.Is(err, fs.ErrNotExist) && (err != nil || !last.Pending.None()) {
		return "", ErrUnsent
	}
	// After a crash there is never half a folder under the real name.
	gone := filepath.Join(trash, deleting+name)
	if err := os.Rename(dir, gone); err != nil {
		return "", err
	}
	if err := syncMove(dir, gone); err != nil {
		return "", err
	}
	return "", sweep(trash)
}

func syncMove(from, to string) error {
	return errors.Join(syncDir(filepath.Dir(to)), syncDir(filepath.Dir(from)))
}

var syncDir = func(dir string) error { // tests replace it
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer d.Close()
	return d.Sync()
}

// sweep also ends what an earlier call has begun.
func sweep(trash string) error {
	entries, err := os.ReadDir(trash)
	for _, e := range entries {
		if strings.HasPrefix(e.Name(), deleting) {
			err = errors.Join(err, os.RemoveAll(filepath.Join(trash, e.Name())))
		}
	}
	return err
}
