package daemonctl

import (
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"syscall"
	"time"
)

// A look at a mount can hang for as long as its daemon does not answer. The kernel then
// keeps the whole process, even from SIGKILL. So a child looks, which can be left behind.
// It is this program again under another name.

const (
	lookName = "ospacefs-look"

	lookedDead  = 3 // its exit codes, next to 0
	lookedError = 4
)

func init() { // in every program that has this package, before anything else is done
	if len(os.Args) != 2 || os.Args[0] != lookName {
		return
	}
	// The kernel may still know what stat asks for. How much space is free it never does.
	_, err := os.Stat(os.Args[1])
	if err == nil {
		err = syscall.Statfs(os.Args[1], new(syscall.Statfs_t))
	}
	switch {
	case err == nil:
		os.Exit(0)
	case errors.Is(err, syscall.ENOTCONN):
		os.Exit(lookedDead)
	}
	os.Exit(lookedError)
}

// selfOnLinux is this program, also if its file was replaced by an update.
const selfOnLinux = "/proc/self/exe"

// Tests replace these.
var (
	lookProgram = selfOnLinux
	lookWait    = 5 * time.Second
)

// lookAt returns syscall.ENOTCONN if the daemon of the mount at dir is dead, and
// os.ErrDeadlineExceeded if the mount does not answer.
func lookAt(dir string) error {
	dir, err := filepath.Abs(dir)
	if err != nil {
		return err
	}
	// It gets no file of ours, neither the terminal nor the lock of the registry.
	cmd := &exec.Cmd{Path: lookProgram, Args: []string{lookName, dir}, Dir: "/", SysProcAttr: detachSysProcAttr()}
	if err := cmd.Start(); err != nil {
		return err
	}
	ended := make(chan error, 1)
	go func() { ended <- cmd.Wait() }()
	select {
	case err := <-ended:
		if cmd.ProcessState.ExitCode() == lookedDead {
			return syscall.ENOTCONN
		}
		return err
	case <-time.After(lookWait):
		_ = cmd.Process.Kill() // it ends when the mount answers
		return os.ErrDeadlineExceeded
	}
}
