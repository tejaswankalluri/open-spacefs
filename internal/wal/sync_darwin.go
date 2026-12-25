package wal

import "golang.org/x/sys/unix"

// syncData uses F_FULLFSYNC: plain fsync on darwin leaves data in the drive's
// volatile cache. There is deliberately no fallback for filesystems that lack
// it, since falling back would claim durability that does not exist.
func syncData(fd int) error {
	_, err := unix.FcntlInt(uintptr(fd), unix.F_FULLFSYNC, 0)
	return err
}

func exchange(a, b string) error { return unix.RenamexNp(a, b, unix.RENAME_SWAP) }
