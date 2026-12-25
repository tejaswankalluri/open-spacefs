package fusefs

import (
	"fmt"
	"path/filepath"
	"syscall"

	"golang.org/x/sys/unix"
)

// refuseXattr makes the kernel learn that there are no extended attributes. It then
// answers all such calls itself. That also keeps away a request of a certain form
// that the library cannot parse, and to which it would never answer.
func refuseXattr(dir string) {
	_ = syscall.Setxattr(dir, "user.ospacefs", []byte("probe"), 0)
}

// refusePoll makes the kernel learn that files cannot be polled. It must not learn
// that later from this process: when a Go program opens a file the runtime adds it
// to an epoll set, without telling its scheduler that this can block. The kernel asks
// us and waits. If a garbage collection begins just then, it waits for that thread,
// and we wait for the end of the collection, for ever.
//
// name is a file that only exists for this. os.Open would do what has to be avoided.
func refusePoll(dir, name string) error {
	fd, err := syscall.Open(filepath.Join(dir, name), syscall.O_RDONLY|syscall.O_CLOEXEC, 0)
	if err != nil {
		return err
	}
	_, err = unix.Poll([]unix.PollFd{{Fd: int32(fd), Events: unix.POLLIN}}, 0)
	if cerr := syscall.Close(fd); err == nil {
		err = cerr
	}
	return err
}

// writesHavePid says that a write by a program has the number of its process. A page of
// a mapped file that is written back has 0, as nobody in particular does that. So does a
// program that our PID namespace does not see; its writes are taken for pages.
const writesHavePid = true

// checksLateListings reports whether this kernel ignores the attributes in a listing
// if they are older than what it knows, also about an inode that it has dropped from
// memory since it asked. It learned that ("fuse: check attributes staleness on
// fuse_iget()") in 6.14 at the earliest; before, a file could get back its old size.
// There listings come without attributes.
func checksLateListings() bool {
	var u unix.Utsname
	if unix.Uname(&u) != nil {
		return false
	}
	var major, minor int
	if n, _ := fmt.Sscanf(unix.ByteSliceToString(u.Release[:]), "%d.%d", &major, &minor); n != 2 {
		return false
	}
	return major > 6 || major == 6 && minor >= 15
}
