package wal

import "golang.org/x/sys/unix"

func syncData(fd int) error { return unix.Fdatasync(fd) }

func exchange(a, b string) error {
	return unix.Renameat2(unix.AT_FDCWD, a, unix.AT_FDCWD, b, unix.RENAME_EXCHANGE)
}
