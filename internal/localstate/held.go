package localstate

import (
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"syscall"
	"time"

	"github.com/tejaswankalluri/open-spacefs/internal/metalog"
	"github.com/tejaswankalluri/open-spacefs/internal/wal"
)

// Held is the folder of a drive, locked by this process.
type Held struct {
	Dir  string
	lock *os.File
}

// Lock locks a folder that is there. If somebody else has it, the error is wal.ErrLocked,
// like that of the write log.
func Lock(dir string) (*Held, error) {
	path := filepath.Join(dir, LockFile)
	f, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		return nil, err
	}
	for {
		err = syscall.Flock(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB)
		if !errors.Is(err, syscall.EINTR) {
			break
		}
	}
	if err != nil {
		f.Close()
		if errors.Is(err, syscall.EWOULDBLOCK) {
			err = fmt.Errorf("%w: %s", wal.ErrLocked, path)
		}
		return nil, err
	}
	h := &Held{Dir: dir, lock: f}
	// Forget can have moved the folder since it was opened.
	was, err := f.Stat()
	if err == nil {
		var is os.FileInfo
		if is, err = os.Stat(path); err == nil && !os.SameFile(was, is) {
			err = fmt.Errorf("%w: %s was replaced", wal.ErrLocked, path)
		}
	}
	if err != nil {
		return nil, errors.Join(err, h.Close())
	}
	return h, nil
}

// Close gives the lock back. A program that is being started has a copy of the file for a
// moment, so closing alone would leave the lock to it.
func (h *Held) Close() error {
	return errors.Join(syscall.Flock(int(h.lock.Fd()), syscall.LOCK_UN), h.lock.Close())
}

// Open locks the folder of the drive, and makes it if there is none.
func Open(state string, a Address) (*Held, error) {
	dir := Dir(state, a)
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return nil, err
	}
	h, err := Lock(dir)
	if err != nil {
		return nil, err
	}
	d, err := ReadDrive(dir)
	switch {
	case err == nil && (d.ID() != a.ID() || d.Bucket != a.Bucket || d.Prefix != a.Prefix || d.Space != a.Space):
		err = fmt.Errorf("%w: %s is about the drive %q in the bucket %q", errContent, dir, d.Space, d.Bucket)
	case errors.Is(err, fs.ErrNotExist), errors.Is(err, errContent):
		// The name of the folder says for which address it is, and what package drive has in
		// it says of which log and format it is. So this file can be made again.
		if err = Write(dir, DriveFile, Drive{Format: Format, Address: a}); err == nil {
			err = syncDir(Drives(state))
		}
	}
	if err != nil {
		return nil, errors.Join(err, h.Close())
	}
	return h, nil
}

// MarkUnsent notes that there may be changes that are not uploaded, before there can be
// any. It reports whether that was noted already.
func (h *Held) MarkUnsent() (before bool, err error) {
	path := filepath.Join(h.Dir, UnsentFile)
	if _, err := os.Lstat(path); err == nil {
		return true, nil
	} else if !errors.Is(err, fs.ErrNotExist) {
		return false, err
	}
	f, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY, 0o600)
	if err != nil {
		return false, err
	}
	return false, errors.Join(f.Sync(), f.Close(), syncDir(h.Dir))
}

// AllSent takes the mark away. Only for whoever knows that everything is uploaded.
func (h *Held) AllSent() error { return h.Remove(UnsentFile) }

// Remove deletes one of the small files, which need not be there.
func (h *Held) Remove(name string) error {
	err := os.Remove(filepath.Join(h.Dir, name))
	if errors.Is(err, fs.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	return syncDir(h.Dir)
}

// Admit notes that the drive with this log may be used here, also without a network.
func (h *Held) Admit(log metalog.ID) error {
	d, err := ReadDrive(h.Dir)
	if err != nil {
		return err
	}
	if d.LogID != LogID(log) {
		d.LogID = LogID(log)
		if err := Write(h.Dir, DriveFile, d); err != nil {
			return err
		}
	}
	if a, err := ReadAdmitted(h.Dir); err == nil && a.For(log) {
		return nil
	}
	return Write(h.Dir, AdmittedFile, Admitted{LogID: LogID(log), At: time.Now().UTC()})
}

// Elsewhere returns the folder that this computer has for the same drive at another
// address: the bucket was renamed or copied. It returns nil if there is none.
func (h *Held) Elsewhere(state string, log metalog.ID) (*Folder, error) {
	all, err := List(state)
	if err != nil {
		return nil, err
	}
	for _, f := range all {
		if a, err := ReadAdmitted(f.Dir); f.Dir != h.Dir && err == nil && a.For(log) {
			return &f, nil
		}
	}
	return nil, nil
}

// Write replaces one of the small files. After a crash there is the old one or the new
// one. The caller holds the lock.
func Write(dir, name string, v any) error {
	data, err := json.MarshalIndent(v, "", "  ")
	if err != nil {
		return err
	}
	path := filepath.Join(dir, name)
	f, err := os.OpenFile(path+".new", os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o600)
	if err != nil {
		return err
	}
	_, err = f.Write(append(data, '\n'))
	if err == nil {
		err = f.Sync()
	}
	if err = errors.Join(err, f.Close()); err == nil {
		err = os.Rename(path+".new", path)
	}
	if err != nil {
		_ = os.Remove(path + ".new")
		return err
	}
	return syncDir(dir)
}
