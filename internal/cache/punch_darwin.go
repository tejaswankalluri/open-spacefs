//go:build darwin

package cache

import (
	"fmt"
	"os"
	"syscall"
	"unsafe"
)

// fpunchhole_t mirrors struct fpunchhole in <sys/fcntl.h>.
type fpunchhole_t struct {
	fp_flags  uint32
	reserved  uint32
	fp_offset uint64
	fp_length uint64
}

// fcntlPunch issues F_PUNCHHOLE. The constant and call are stable Darwin ABI;
// x/sys/unix deprecates raw SYS_FCNTL constants, so the command number is
// declared locally (0x63, matching sys/fcntl.h) to keep staticcheck quiet.
const fPunchHoleCmd = 0x63

func fcntlPunch(fd int, off, length int64) syscall.Errno {
	arg := fpunchhole_t{fp_offset: uint64(off), fp_length: uint64(length)}
	_, _, errno := syscall.Syscall(syscall.SYS_FCNTL, uintptr(fd),
		uintptr(fPunchHoleCmd), uintptr(unsafe.Pointer(&arg)))
	return errno
}

// punchHole deallocates [off, off+len) in a sparse file without changing its
// logical size (F_PUNCHHOLE). Unsupported filesystems are tolerated: bytes
// linger physically while SQLite bookkeeping remains the source of truth.
func punchHole(f *os.File, off, length int64) error {
	if errno := fcntlPunch(int(f.Fd()), off, length); errno != 0 {
		if errno == syscall.ENOTTY || errno == syscall.EOPNOTSUPP || errno == syscall.EPERM {
			return nil
		}
		return fmt.Errorf("F_PUNCHHOLE: %w", errno)
	}
	return nil
}
