//go:build linux

package cache

import (
	"fmt"
	"os"

	"golang.org/x/sys/unix"
)

// punchHole deallocates [off, off+len) via fallocate(PUNCH_HOLE|KEEP_SIZE).
func punchHole(f *os.File, off, length int64) error {
	if err := unix.Fallocate(int(f.Fd()),
		unix.FALLOC_FL_PUNCH_HOLE|unix.FALLOC_FL_KEEP_SIZE, off, length); err != nil {
		// Unsupported filesystems are fine: bytes linger, bookkeeping is truth.
		if err == unix.EOPNOTSUPP || err == unix.ENOSYS || err == unix.EINVAL {
			return nil
		}
		return fmt.Errorf("fallocate punch: %w", err)
	}
	return nil
}
