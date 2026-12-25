package vfs

import (
	"os"

	"golang.org/x/sys/unix"
)

// syncfs has the kernel write out what it holds of the files below dir.
func syncfs(dir string) error {
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer d.Close()
	return unix.Syncfs(int(d.Fd()))
}
