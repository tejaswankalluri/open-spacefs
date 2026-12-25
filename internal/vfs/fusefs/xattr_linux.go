package fusefs

import "syscall"

// refuseXattr makes the kernel learn that there are no extended attributes. It then
// answers all such calls itself. That also keeps away a request of a certain form
// that the library cannot parse, and to which it would never answer.
func refuseXattr(dir string) {
	_ = syscall.Setxattr(dir, "user.ospacefs", []byte("probe"), 0)
}
