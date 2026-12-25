package fusefs

import (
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
