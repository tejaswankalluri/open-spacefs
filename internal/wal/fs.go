package wal

import (
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"

	"golang.org/x/sys/unix"
)

// fsys is the file layer, replaceable in tests to inject faults and power loss.
type fsys interface {
	MkdirAll(dir string) error
	OpenFile(path string, flag int) (file, error)
	ReadDir(dir string) ([]string, error)
	Rename(from, to string) error
	Remove(path string) error
	SyncDir(dir string) error
	// Lock takes an exclusive lock, or fails with ErrLocked. Unless create is
	// set, the lock file must exist and nothing is modified.
	Lock(path string, create bool) (io.Closer, error)
}

type file interface {
	io.ReaderAt
	// WriteVec writes bufs back to back at off. It may write less than asked.
	WriteVec(bufs [][]byte, off int64) (int, error)
	Truncate(size int64) error
	Size() (int64, error)
	// Sync makes the contents and size durable (not the directory entry).
	Sync() error
	Close() error
}

// writeFull writes all of bufs at off, or returns an error.
func writeFull(f file, off int64, bufs ...[]byte) error {
	total := 0
	for _, b := range bufs {
		total += len(b)
	}
	for total > 0 {
		n, err := f.WriteVec(bufs, off)
		if err != nil {
			return err
		}
		if n <= 0 {
			return io.ErrShortWrite
		}
		total -= n
		off += int64(n)
		if total == 0 {
			return nil
		}
		// Short write: retry the rest, which reports the reason if it persists.
		rest := make([][]byte, 0, len(bufs))
		for _, b := range bufs {
			if n >= len(b) {
				n -= len(b)
				continue
			}
			rest = append(rest, b[n:])
			n = 0
		}
		bufs = rest
	}
	return nil
}

type osFS struct{}

// MkdirAll creates dir and makes every directory entry it adds durable.
func (o osFS) MkdirAll(dir string) error {
	parent := filepath.Dir(dir)
	st, err := os.Stat(dir)
	if err == nil {
		if !st.IsDir() {
			return fmt.Errorf("%s: %w", dir, unix.ENOTDIR)
		}
		// An earlier run may have died before syncing the parent. Parents we
		// may not read were not created by us.
		if err := o.SyncDir(parent); err != nil && !errors.Is(err, os.ErrPermission) {
			return err
		}
		return nil
	}
	if !errors.Is(err, os.ErrNotExist) {
		return err
	}
	if parent != dir {
		if err := o.MkdirAll(parent); err != nil {
			return err
		}
	}
	if err := os.Mkdir(dir, 0o700); err != nil && !errors.Is(err, os.ErrExist) {
		return err
	}
	return o.SyncDir(parent)
}

func (osFS) OpenFile(path string, flag int) (file, error) {
	f, err := os.OpenFile(path, flag, 0o600)
	if err != nil {
		return nil, err
	}
	return osFile{f}, nil
}

func (osFS) ReadDir(dir string) ([]string, error) {
	ents, err := os.ReadDir(dir)
	if err != nil {
		return nil, err
	}
	names := make([]string, 0, len(ents))
	for _, e := range ents {
		names = append(names, e.Name())
	}
	return names, nil
}

func (osFS) Rename(from, to string) error { return os.Rename(from, to) }
func (osFS) Remove(path string) error     { return os.Remove(path) }

func (osFS) SyncDir(dir string) error {
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer d.Close()
	return d.Sync() // F_FULLFSYNC on darwin
}

func (osFS) Lock(path string, create bool) (io.Closer, error) {
	flag := os.O_RDONLY
	if create {
		flag = os.O_RDWR | os.O_CREATE
	}
	f, err := os.OpenFile(path, flag, 0o600)
	if err != nil {
		return nil, err
	}
	err = retryEINTR(func() error { return unix.Flock(int(f.Fd()), unix.LOCK_EX|unix.LOCK_NB) })
	if err != nil {
		f.Close()
		if errors.Is(err, unix.EWOULDBLOCK) {
			return nil, fmt.Errorf("%w: %s", ErrLocked, path)
		}
		return nil, fmt.Errorf("lock %s: %w", path, err)
	}
	return f, nil
}

type osFile struct{ *os.File }

const maxIOV = 1024 // IOV_MAX on Linux and darwin

func (f osFile) WriteVec(bufs [][]byte, off int64) (n int, err error) {
	if len(bufs) > maxIOV {
		bufs = bufs[:maxIOV]
	}
	err = retryEINTR(func() error {
		n, err = unix.Pwritev(int(f.Fd()), bufs, off)
		return err
	})
	if err != nil {
		return 0, &os.PathError{Op: "pwritev", Path: f.Name(), Err: err}
	}
	return n, nil
}

func (f osFile) Size() (int64, error) {
	st, err := f.Stat()
	if err != nil {
		return 0, err
	}
	return st.Size(), nil
}

func (f osFile) Sync() error {
	if err := retryEINTR(func() error { return syncData(int(f.Fd())) }); err != nil {
		return &os.PathError{Op: "sync", Path: f.Name(), Err: err}
	}
	return nil
}

func retryEINTR(fn func() error) error {
	for {
		if err := fn(); err != unix.EINTR {
			return err
		}
	}
}
