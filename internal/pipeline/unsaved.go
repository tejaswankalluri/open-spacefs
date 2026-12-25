package pipeline

// Files that did not get into the bucket are put into a folder on this computer, for
// people to look at. Nothing uploads or deletes them by itself.

import (
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/tejaswankalluri/open-spacefs/internal/meta"
)

// Incomplete ends the name of a file of which parts are missing, or may be.
const Incomplete = ".incomplete"

// UnsavedDir is where the files of a space are, in one folder for each time.
func UnsavedDir(cacheDir, space string) string {
	return filepath.Join(cacheDir, "unsaved", space)
}

// Unsaved returns how many files are there.
func Unsaved(cacheDir, space string) (files int, err error) {
	err = filepath.WalkDir(UnsavedDir(cacheDir, space), func(_ string, d fs.DirEntry, err error) error {
		if err == nil && !d.IsDir() {
			files++
		}
		return err
	})
	if errors.Is(err, fs.ErrNotExist) {
		err = nil
	}
	return files, err
}

// UnsavedFolder is one folder for the files of one stop.
type UnsavedFolder struct{ Dir string }

// NewUnsavedFolder creates one below dir with the time as its name.
func NewUnsavedFolder(dir string) (*UnsavedFolder, error) {
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return nil, err
	}
	name := filepath.Join(dir, time.Now().Format("2006-01-02_15-04-05"))
	for i, try := 2, name; ; i++ {
		err := os.Mkdir(try, 0o700)
		if err == nil {
			return &UnsavedFolder{try}, nil
		}
		if !errors.Is(err, fs.ErrExist) {
			return nil, err
		}
		try = fmt.Sprintf("%s-%d", name, i)
	}
}

// Name returns a free name for the file with the given path in the space, and creates
// the folders for it. uuid is for a path that cannot be used here.
func (u *UnsavedFolder) Name(path, uuid, suffix string) (string, error) {
	if !filepath.IsLocal(filepath.FromSlash(path)) {
		path = uuid
	}
	name := filepath.Join(u.Dir, filepath.FromSlash(path))
	if os.MkdirAll(filepath.Dir(name), 0o700) != nil { // such as below a file of that name
		name = filepath.Join(u.Dir, uuid)
	}
	for i, try := 2, name; i < 1000; i++ {
		_, err := os.Lstat(try + suffix)
		if errors.Is(err, fs.ErrNotExist) {
			return try + suffix, nil
		}
		if err != nil {
			return "", err
		}
		try = fmt.Sprintf("%s-%d", name, i)
	}
	return "", fmt.Errorf("pipeline: no free name for %s", name)
}

// Remove deletes a file from the folder, and the folders that are empty then.
func (u *UnsavedFolder) Remove(name string) error {
	if err := os.Remove(name); err != nil && !errors.Is(err, fs.ErrNotExist) {
		return err
	}
	for dir := filepath.Dir(name); strings.HasPrefix(dir, u.Dir); dir = filepath.Dir(dir) {
		if os.Remove(dir) != nil {
			break
		}
	}
	return nil
}

// ErrStaged goes around the reason why the files that a former daemon has left in the
// staging folder could not be moved. A new daemon would get in their way.
var ErrStaged = errors.New("pipeline: files of the last mount that were not uploaded could not be moved aside")

// keepStaged moves what a daemon has left that did not end properly. It had more in
// memory than on the disk, so nothing of that is taken for a whole file. It must run
// before the rows are reconciled, which know the names.
func keepStaged(db *meta.DB, stagingDir, space string) (kept int, dir string, err error) {
	staged := filepath.Join(stagingDir, "spaces", space)
	ents, err := os.ReadDir(staged)
	if errors.Is(err, fs.ErrNotExist) {
		return 0, "", nil
	}
	if err != nil {
		return 0, "", fmt.Errorf("%w: %w", ErrStaged, err)
	}
	rows, err := db.ListFiles(space)
	if err != nil {
		return 0, "", fmt.Errorf("%w: %w", ErrStaged, err)
	}
	paths := map[string]string{}
	for _, r := range rows {
		paths[r.FileUUID] = r.Path
	}
	var folder *UnsavedFolder
	for _, e := range ents {
		if e.IsDir() {
			continue
		}
		old := filepath.Join(staged, e.Name())
		info, err := e.Info()
		if err != nil {
			return kept, dir, fmt.Errorf("%w: %w", ErrStaged, err)
		}
		if strings.HasSuffix(e.Name(), storedSuffix) || info.Size() == 0 {
			if err := os.Remove(old); err != nil {
				return kept, dir, fmt.Errorf("%w: %w", ErrStaged, err)
			}
			continue
		}
		if folder == nil {
			if folder, err = NewUnsavedFolder(UnsavedDir(filepath.Dir(stagingDir), space)); err != nil {
				return kept, dir, fmt.Errorf("%w: %w", ErrStaged, err)
			}
			dir = folder.Dir
		}
		uuid, _, _ := strings.Cut(e.Name(), ".")
		path := paths[uuid]
		if path == "" {
			path = uuid
		}
		name, err := folder.Name(path, uuid, Incomplete)
		if err == nil {
			err = os.Rename(old, name)
		}
		if err != nil {
			return kept, dir, fmt.Errorf("%w: %w", ErrStaged, err)
		}
		kept++
	}
	return kept, dir, nil
}
