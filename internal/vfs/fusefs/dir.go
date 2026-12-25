package fusefs

import (
	"context"
	"fmt"
	"sync"
	"syscall"

	"github.com/jacobsa/fuse/fuseops"
	"github.com/jacobsa/fuse/fuseutil"

	"github.com/tejaswankalluri/open-spacefs/internal/drive"
	"github.com/tejaswankalluri/open-spacefs/internal/metalog"
)

// dirPage is how many entries are asked for at once.
const dirPage = 512

// dirHandle is an open folder. The kernel reads from numbered positions, but a
// listing goes on after a name. So it remembers which name came before each
// position it gave out.
type dirHandle struct {
	fs *FS
	id uint64

	mu sync.Mutex
	// names[i] is the name before position i+3; 1 and 2 are after "." and "..".
	names []string
	// buf has entries that follow after, asked for at version.
	buf     []drive.Entry
	after   string
	version uint64
	plus    bool // the entries in buf come with references
}

func (h *dirHandle) drop() {
	if h.plus {
		for i := range h.buf {
			h.fs.d.Forget(h.buf[i].ID, 1)
		}
	}
	h.buf = nil
}

func (h *dirHandle) close() {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.drop()
}

// at returns the position after name, which follows the one at i.
func (h *dirHandle) at(i int, name string) int {
	if i < len(h.names) && h.names[i] == name { // read before
		return i + 1
	}
	h.names = append(h.names, name)
	return len(h.names)
}

func (fs *FS) readDir(ctx context.Context, op *fuseops.ReadDirOp, plus bool) error {
	fs.mu.Lock()
	h, _ := fs.handles[op.Handle].(*dirHandle)
	fs.mu.Unlock()
	if h == nil {
		return syscall.EBADF
	}
	h.mu.Lock()
	defer h.mu.Unlock()

	put := func(e fuseutil.Dirent, entry *fuseops.ChildInodeEntry) bool {
		var n int
		if plus {
			if entry == nil {
				entry = &fuseops.ChildInodeEntry{} // no inode for the kernel to keep
			}
			n = fuseutil.WriteDirentPlus(op.Dst[op.BytesRead:], fuseutil.DirentPlus{Dirent: e, Entry: *entry})
		} else {
			n = fuseutil.WriteDirent(op.Dst[op.BytesRead:], e)
		}
		op.BytesRead += n
		return n > 0
	}
	pos := op.Offset
	for i, name := range []string{".", ".."} {
		if pos == fuseops.DirOffset(i) {
			id := h.id
			if i == 1 {
				id = drive.RootID
			}
			if !put(fuseutil.Dirent{Offset: pos + 1, Inode: fuseops.InodeID(id), Name: name, Type: fuseutil.DT_Directory}, nil) {
				return nil
			}
			pos++
		}
	}
	i, after := int(pos)-2, ""
	if i > len(h.names) || i < 0 {
		return syscall.EINVAL
	}
	if i > 0 {
		after = h.names[i-1]
	}
	if h.after != after || h.plus != plus {
		h.drop()
	}
	for {
		if len(h.buf) == 0 {
			v := fs.d.Version()
			es, err := fs.d.ReadDir(ctx, h.id, after, dirPage, plus)
			if err != nil {
				if op.BytesRead > 0 {
					return nil // the next request gets the error
				}
				return err
			}
			if len(es) == 0 {
				return nil
			}
			h.buf, h.after, h.version, h.plus = es, after, v, plus
		}
		e := &h.buf[0]
		next := h.at(i, e.Name)
		var entry *fuseops.ChildInodeEntry
		if plus {
			entry = &fuseops.ChildInodeEntry{}
			fs.entry(entry, &e.Attr, h.version)
		}
		if !put(fuseutil.Dirent{Offset: fuseops.DirOffset(next + 2), Inode: fuseops.InodeID(e.Ino), Name: e.Name, Type: direntType(e.Type)}, entry) {
			return nil
		}
		i, after = next, e.Name
		h.buf, h.after = h.buf[1:], after
	}
}

func direntType(t metalog.FileType) fuseutil.DirentType {
	switch t {
	case metalog.TypeDir:
		return fuseutil.DT_Directory
	case metalog.TypeSymlink:
		return fuseutil.DT_Link
	}
	return fuseutil.DT_File
}

func opName(op any) string { return fmt.Sprintf("%T", op) }
