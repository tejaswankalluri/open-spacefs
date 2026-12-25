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

// WriteBack makes the kernel send what programs have written through a memory map until
// now. The Drive has it when WriteBack returns nil. It works also after the mount was taken
// away from its folder while programs still use it.
//
// Such data can only be in files that are open for writing: when the last map of a file
// ends the kernel sends it by itself. Telling the kernel that its copy of a file is old
// makes it send what has changed there first, and it waits for the answers. syncfs(2) does
// not wait for them on a FUSE mount.
//
// If ctx ends, the kernel may still be at it.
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
