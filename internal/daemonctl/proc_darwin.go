package daemonctl

import (
	"errors"
	"fmt"
	"os/exec"
	"strings"
	"syscall"

	"golang.org/x/sys/unix"
)

// Not tested on a Mac yet. If something here does not work, a daemon is not
// stopped and the user is told so.

const zombie = 5 // SZOMB in sys/proc.h

// systemProcStart returns the time at which the process began.
func systemProcStart(pid int) (string, error) {
	// With a signal, as the answer of the sysctl for a missing process is just empty.
	if err := syscall.Kill(pid, 0); errors.Is(err, syscall.ESRCH) {
		return "", errGone
	}
	p, err := unix.SysctlKinfoProc("kern.proc.pid", pid)
	if err != nil {
		return "", fmt.Errorf("sysctl kern.proc.pid: %w", err)
	}
	if int(p.Proc.P_pid) != pid {
		return "", fmt.Errorf("sysctl kern.proc.pid: got process %d", p.Proc.P_pid)
	}
	if p.Proc.P_stat == zombie {
		return "", errGone
	}
	return fmt.Sprintf("%d.%06d", p.Proc.P_starttime.Sec, p.Proc.P_starttime.Usec), nil
}

func systemProcCommand(pid int) (string, error) {
	out, err := exec.Command("ps", "-ww", "-o", "command=", "-p", fmt.Sprint(pid)).Output()
	if err != nil {
		if errors.Is(syscall.Kill(pid, 0), syscall.ESRCH) {
			return "", errGone
		}
		return "", fmt.Errorf("ps: %w", err)
	}
	return strings.TrimSpace(string(out)), nil
}

func systemProcKilled(int) bool { return false }
