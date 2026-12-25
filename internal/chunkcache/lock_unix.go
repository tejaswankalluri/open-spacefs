//go:build linux || darwin

package chunkcache

import (
	"errors"
	"fmt"
	"io"
	"os"
	"syscall"
)

// lockDir takes an exclusive flock on path. The kernel drops it when the
// process dies, so a crash leaves nothing to clean up.
func lockDir(path string) (io.Closer, error) {
	f, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE, 0o600)
	if err != nil {
		return nil, fmt.Errorf("chunkcache: open lock file: %w", err)
	}
	for {
		err = syscall.Flock(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB)
		if err != syscall.EINTR {
			break
		}
	}
	if err != nil {
		f.Close()
		if errors.Is(err, syscall.EWOULDBLOCK) {
			return nil, fmt.Errorf("%w: %s", ErrLocked, path)
		}
		return nil, fmt.Errorf("chunkcache: lock %s: %w", path, err)
	}
	return dirLock{f}, nil
}

// dirLock gives the lock back when it is closed. Closing the file alone is not enough: a
// program that is being started holds a copy of it for a moment, and the lock with it.
type dirLock struct{ f *os.File }

func (l dirLock) Close() error {
	return errors.Join(syscall.Flock(int(l.f.Fd()), syscall.LOCK_UN), l.f.Close())
}
