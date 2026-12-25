package daemon

import (
	"fmt"
	"net"
	"os"
	"path/filepath"
	"slices"
	"strings"

	"golang.org/x/sys/unix"
)

// peer returns the user at the other end of a connection.
func peer(c net.Conn) (uid int, err error) {
	u, ok := c.(*net.UnixConn)
	if !ok {
		return -1, fmt.Errorf("a connection of type %T", c)
	}
	raw, err := u.SyscallConn()
	if err != nil {
		return -1, err
	}
	var cred *unix.Ucred
	cerr := raw.Control(func(fd uintptr) { cred, err = unix.GetsockoptUcred(int(fd), unix.SOL_SOCKET, unix.SO_PEERCRED) })
	if cerr != nil {
		return -1, cerr
	}
	if err != nil {
		return -1, err
	}
	return int(cred.Uid), nil
}

// programsAt names the programs that have something open below dir. It only reads where
// links lead to, and does not ask the mount.
func programsAt(dir string) (names []string) {
	if parent, err := filepath.EvalSymlinks(filepath.Dir(dir)); err == nil {
		dir = filepath.Join(parent, filepath.Base(dir))
	}
	procs, _ := filepath.Glob("/proc/[0-9]*")
	for _, p := range procs {
		links := []string{p + "/cwd", p + "/root"}
		for _, sub := range []string{"/fd", "/map_files"} {
			files, _ := os.ReadDir(p + sub)
			for _, f := range files {
				links = append(links, p+sub+"/"+f.Name())
			}
		}
		if !slices.ContainsFunc(links, func(l string) bool {
			to, err := os.Readlink(l)
			return err == nil && (to == dir || strings.HasPrefix(to, dir+"/"))
		}) {
			continue
		}
		name, _ := os.ReadFile(p + "/comm")
		names = append(names, fmt.Sprintf("%s (%s)", strings.TrimSpace(string(name)), filepath.Base(p)))
	}
	slices.Sort(names)
	return names
}
