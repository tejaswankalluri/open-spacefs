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

// dirHandle is an open folder. The kernel reads from numbered positions, but a
// listing goes on after a name. So it remembers which name came before each
// position it gave out. The numbers mean nothing for another handle.
//
// It keeps nothing else: what is read for one request must not be in the answer to a
// later one. The kernel would take it for new, as it asked just now, although
// programs may have changed the file since.
type dirHandle struct {
	id uint64

	mu   sync.Mutex
	list *drive.Listing
	// names[i] is the name before position i+3; 1 and 2 are after "." and "..".
	names []string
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
	for {
		// About as many as fit, with short names. More would be read for nothing.
		size := 24
		if plus {
			size = 152
		}
		limit := (len(op.Dst)-op.BytesRead)/(size+16) + 1
		full := false
		v := fs.d.Version()
		n, err := h.list.Read(ctx, after, limit, plus, func(e *drive.Entry) bool {
			var entry *fuseops.ChildInodeEntry
			if plus {
				entry = &fuseops.ChildInodeEntry{}
				fs.entry(entry, &e.Attr, v)
			}
			next := h.at(i, e.Name)
			if !put(fuseutil.Dirent{Offset: fuseops.DirOffset(next + 2), Inode: fuseops.InodeID(e.Ino), Name: e.Name, Type: direntType(e.Type)}, entry) {
				full = true
				return false
			}
			i, after = next, e.Name
			return true
		})
		if err != nil && op.BytesRead == 0 {
			return err
		}
		if err != nil || n == 0 || full { // the next request gets the error
			return nil
		}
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
