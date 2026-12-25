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
// deletes, but moves the folder and says where to. The caller holds the lock of the
// folder.
func Forget(state, dir string, keep bool) (moved string, err error) {
	if filepath.Dir(dir) != Drives(state) {
		return "", fmt.Errorf("localstate: %s is not the folder of a drive", dir)
	}
	trash := Forgotten(state)
	if err := os.MkdirAll(trash, 0o700); err != nil {
		return "", err
	}
	name := filepath.Base(dir) + "-" + time.Now().UTC().Format("20060102-150405.000000000")
	if keep {
		moved = filepath.Join(trash, name)
		return moved, move(dir, moved)
	}
	// Neither is trusted alone. While the mark is there, the daemon did not end as it
	// should; and the mark can be gone although the write log has changes.
	_, err = os.Lstat(filepath.Join(dir, UnsentFile))
	if !errors.Is(err, fs.ErrNotExist) || Changes(dir) != maybe.No {
		return "", ErrUnsent
	}
	// After a crash there is never half a folder under the real name.
	if err := move(dir, filepath.Join(trash, deleting+name)); err != nil {
		return "", err
	}
	return "", sweep(trash)
}

func move(from, to string) error {
	if err := os.Rename(from, to); err != nil {
		return err
	}
	return errors.Join(syncDir(filepath.Dir(to)), syncDir(filepath.Dir(from)))
}

func syncDir(dir string) error {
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
