package fusefs

import (
	"context"
	"errors"
	"fmt"
	"syscall"

	"github.com/jacobsa/fuse/fuseops"
)

// writes notes that a handle can write.
func (fs *FS) writes(h fuseops.HandleID, id fuseops.InodeID, flags uint32) {
	if flags&syscall.O_ACCMODE == syscall.O_RDONLY {
		return
	}
	fs.mu.Lock()
	defer fs.mu.Unlock()
	fs.writers[h] = id
}

func (fs *FS) lose(id uint64, err error) {
	fs.mu.Lock()
	defer fs.mu.Unlock()
	if fs.lost[id] == nil {
		fs.lost[id] = err
	}
}

// Lost returns the files, by ID, for which something was not saved that programs have
// written through a memory map, since the last call. The kernel does not send it again,
// and tells the program only if that asks, with msync, fsync or close.
func (fs *FS) Lost() map[uint64]error {
	fs.mu.Lock()
	defer fs.mu.Unlock()
	out := fs.lost
	fs.lost = map[uint64]error{}
	return out
}

// WriteBack makes the kernel send what programs have written through a memory map until
// now. The Drive has it when WriteBack returns nil. It works also after the mount was taken
// away from its folder while programs still use it.
//
// Such data can only be in files that are open for writing: when the last map of a file
// ends the kernel sends it by itself. Telling the kernel that its copy of a file is old
// makes it send what has changed there first, and it waits for the answers. syncfs(2) does
// not wait for them on a FUSE mount.
//
// WriteBack does not know whether the Drive could save all of it: that says Lost.
//
// If ctx ends, the kernel may still be at it. A process must not end then without
// ending the connection too: its thread would wait for good in the kernel, with all files
// and locks of the process. The same is true for the notifier.
//
// Tested with Linux 7.0. Before about 6.15 the kernel copied such pages before it sent them,
// and may not wait here for those that it was already sending.
func (fs *FS) WriteBack(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	fs.mu.Lock()
	ids := map[fuseops.InodeID]bool{}
	for _, id := range fs.writers {
		ids[id] = true
	}
	fs.mu.Unlock()
	done := make(chan error, 1)
	go func() {
		var errs []error
		for id := range ids {
			if ctx.Err() != nil {
				break
			}
			if err := fs.inval.kernel.InvalidateInode(id, 0, 0); err != nil && !errors.Is(err, syscall.ENOENT) {
				errs = append(errs, fmt.Errorf("fuse: get what was written to file %d: %w", id, err))
			}
		}
		done <- errors.Join(errs...)
	}()
	select {
	case err := <-done:
		return errors.Join(err, ctx.Err())
	case <-ctx.Done():
		return ctx.Err()
	}
}
