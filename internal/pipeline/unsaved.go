package pipeline

// Files that did not get into the bucket are put into a folder on this computer, for
// people to look at. Nothing uploads or deletes them by itself.

import (
	"errors"
	"fmt"
	"io/fs"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"syscall"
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
	err = filepath.WalkDir(UnsavedDir(cacheDir, space), func(name string, d fs.DirEntry, err error) error {
		if err == nil && !d.IsDir() && !isNote(name) {
			files++
		}
		return err
	})
	if errors.Is(err, fs.ErrNotExist) || errors.Is(err, syscall.ENOTDIR) {
		err = nil
	}
	return files, err
}

func isNote(name string) bool {
	of, ok := strings.CutSuffix(name, noteSuffix)
	if ok {
		_, err := os.Lstat(of)
		ok = err == nil
	}
	return ok
}

// Left returns how many files a daemon that did not end properly has left in the staging
// folder, and where that is. While a daemon runs, only those count that could not be moved
// to UnsavedDir, since the others are its own.
func Left(cacheDir, space string, running bool) (files int, dir string, err error) {
	dir = stagedDir(filepath.Join(cacheDir, "staging"), space)
	ents, err := os.ReadDir(dir)
	if errors.Is(err, fs.ErrNotExist) || errors.Is(err, syscall.ENOTDIR) {
		err = nil
	}
	for _, e := range ents {
		if strings.HasSuffix(e.Name(), asideSuffix) || !running && holdsChanges(e) {
			files++
		}
	}
	return files, dir, err
}

// holdsChanges reports whether an entry of a staging folder whose daemon has ended is a
// file with changes that may not be uploaded.
func holdsChanges(e fs.DirEntry) bool {
	if e.IsDir() || strings.HasSuffix(e.Name(), noteSuffix) || strings.HasSuffix(e.Name(), storedSuffix) {
		return false
	}
	info, err := e.Info()
	return err != nil || info.Size() > 0
}

// UnsavedFolder is one folder for the files of one stop.
type UnsavedFolder struct {
	Dir   string
	noted map[string]bool // the files with a note
}

// NewUnsavedFolder creates one below dir with the time as its name.
func NewUnsavedFolder(dir string) (*UnsavedFolder, error) {
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return nil, err
	}
	name := filepath.Join(dir, time.Now().Format("2006-01-02_15-04-05"))
	for i, try := 2, name; ; i++ {
		err := os.Mkdir(try, 0o700)
		if err == nil {
			return &UnsavedFolder{Dir: try}, nil
		}
		if !errors.Is(err, fs.ErrExist) {
			return nil, err
		}
		try = fmt.Sprintf("%s-%d", name, i)
	}
}

// noteSuffix ends the name of a text file that says what the path of the file next to it
// was, if that could not be its name.
const noteSuffix = ".path.txt"

// Name returns a free name for the file with the given path in the space, and creates
// the folders for it. If the path cannot be used here, the name is made of uuid.
func (u *UnsavedFolder) Name(path, uuid, suffix string) (string, error) {
	if filepath.IsLocal(filepath.FromSlash(path)) {
		name, err := u.free(path, suffix)
		if err == nil {
			return name, nil
		}
		// Too long with the ending, or below a file with the name of a folder.
		u.prune(filepath.Join(u.Dir, filepath.Dir(filepath.FromSlash(path))))
	}
	name, err := u.free(uuid, suffix)
	if err != nil {
		u.prune(u.Dir)
		return "", err
	}
	if path != uuid {
		if u.noted == nil {
			u.noted = map[string]bool{}
		}
		u.noted[name] = true
		note(name, path)
	}
	return name, nil
}

func (u *UnsavedFolder) free(path, suffix string) (string, error) {
	name := filepath.Join(u.Dir, filepath.FromSlash(path))
	if err := os.MkdirAll(filepath.Dir(name), 0o700); err != nil {
		return "", err
	}
	return free(name, suffix)
}

// free returns a name that no file has: name and suffix, if need be with a number between.
func free(name, suffix string) (string, error) {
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

// note writes down the path that a file had in the space.
func note(name, path string) {
	if err := os.WriteFile(name+noteSuffix, []byte(path+"\n"), 0o600); err != nil { // the disk may be full
		slog.Warn("pipeline: a file is kept under another name", "file", name, "path", path, "err", err)
	}
}

// Remove deletes a file from the folder, and the folders that are empty then.
func (u *UnsavedFolder) Remove(name string) error {
	if err := os.Remove(name); err != nil && !errors.Is(err, fs.ErrNotExist) {
		return err
	}
	if u.noted[name] {
		_ = os.Remove(name + noteSuffix)
	}
	u.prune(filepath.Dir(name))
	return nil
}

// prune deletes dir and the folders above it, as far as they are empty.
func (u *UnsavedFolder) prune(dir string) {
	for top := filepath.Dir(u.Dir); strings.HasPrefix(dir, top); dir = filepath.Dir(dir) {
		_ = syscall.Rmdir(dir) // os.Remove would also delete a file in its place
	}
}

// ErrStaged goes around the reason why the files that a former daemon has left in the
// staging folder could not get out of the way of a new one.
var ErrStaged = errors.New("pipeline: files of the last mount that were not uploaded could not be moved aside")

// asideSuffix ends the name of a file that had to stay in the staging folder. No daemon
// uses such a name.
const asideSuffix = ".aside"

func stagedDir(stagingDir, space string) string { return filepath.Join(stagingDir, "spaces", space) }

// keepStaged moves what a daemon has left that did not end properly. It had more in
// memory than on the disk, so nothing of that is taken for a whole file. It must run
// before the rows are reconciled, which know the names.
//
// A file that cannot be moved to the folder gets another name where it is, and the next
// call tries again. It must keep neither the other files nor the drive from being used.
func keepStaged(db *meta.DB, stagingDir, space string) (kept int, dir string, err error) {
	staged := stagedDir(stagingDir, space)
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
	var errs []error
	for _, e := range ents {
		old := filepath.Join(staged, e.Name())
		if e.IsDir() || strings.HasSuffix(e.Name(), noteSuffix) {
			continue
		}
		if !holdsChanges(e) {
			_ = os.Remove(old) // a new session takes the name over if that fails
			continue
		}
		uuid, _, _ := strings.Cut(e.Name(), ".")
		path := paths[uuid]
		if path == "" {
			path = uuid
		}
		if was, err := os.ReadFile(old + noteSuffix); err == nil {
			path = strings.TrimSuffix(string(was), "\n")
		}
		var err error
		if folder == nil {
			folder, err = NewUnsavedFolder(UnsavedDir(filepath.Dir(stagingDir), space))
		}
		if err == nil {
			err = moveStaged(folder, old, path, uuid)
		}
		if err == nil {
			kept, dir = kept+1, folder.Dir
			continue
		}
		slog.Error("pipeline: a file that was not uploaded stays in the staging folder", "path", path, "file", old, "err", err)
		if strings.HasSuffix(e.Name(), asideSuffix) {
			continue
		}
		name, err := free(filepath.Join(staged, uuid), asideSuffix)
		if err == nil {
			err = os.Rename(old, name)
		}
		if err != nil {
			errs = append(errs, err)
			continue
		}
		note(name, path)
	}
	if len(errs) > 0 {
		return kept, dir, fmt.Errorf("%w: %w", ErrStaged, errors.Join(errs...))
	}
	return kept, dir, nil
}

func moveStaged(folder *UnsavedFolder, old, path, uuid string) error {
	name, err := folder.Name(path, uuid, Incomplete)
	if err != nil {
		return err
	}
	if err := os.Rename(old, name); err != nil {
		_ = folder.Remove(name)
		return err
	}
	_ = os.Remove(old + noteSuffix)
	return nil
}
