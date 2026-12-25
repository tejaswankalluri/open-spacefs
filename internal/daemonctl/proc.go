package daemonctl

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"time"

	"github.com/tejaswankalluri/open-spacefs/internal/messages"
)

// A process number says little by itself: after a restart of the computer, or just
// after a while, it belongs to another program. So an Entry also has the start time
// of its daemon, and nothing is ever sent to a process that does not match.

// errGone means that there is no process with this number, or that it has ended.
var errGone = errors.New("no such process")

// These depend on the system. Tests replace them.
var (
	// procStart returns something that no two processes with one number have in
	// common, also across restarts of the computer.
	procStart  = systemProcStart
	procKilled = systemProcKilled
	// procCommand returns the command line with a space between the arguments.
	procCommand = systemProcCommand
)

// running reports whether the daemon of e is running. The error means that nobody
// can tell. Then it must be neither stopped nor forgotten.
func (e *Entry) running() (bool, error) {
	if e.PID <= 0 {
		return false, nil
	}
	start, err := procStart(e.PID)
	if err == nil && e.ProcStart != "" {
		if start != e.ProcStart {
			return false, nil
		}
		return !(e.Format != FormatOld && procKilled(e.PID) && e.release()), nil
	}
	var cmd string
	if err == nil {
		cmd, err = procCommand(e.PID)
	}
	if errors.Is(err, errGone) {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("cannot tell whether process %d is the daemon of %s: %w", e.PID, e.Space, err)
	}
	return e.startedAs(cmd), nil
}

// startedAs is for entries of builds that did not store the start time. They have
// always started the daemon with these arguments, in this order. The address has a
// port that was chosen for this one start.
func (e *Entry) startedAs(cmd string) bool {
	program, args, ok := strings.Cut(cmd, " -mount ")
	want := fmt.Sprintf("%s -space %s -admin-addr %s ", e.MountPoint, e.Space, e.AdminAddr)
	return ok && filepath.Base(program) == "ospacefsd" && strings.HasPrefix(args+" ", want)
}

// Running reports whether the daemon of e is running, or may be.
func (e *Entry) Running() bool {
	ok, err := e.running()
	return ok || err != nil
}

// wasReady reports whether the daemon has ever said that the drive is mounted.
func (e *Entry) wasReady() bool { return e.Format == FormatOld || e.Socket != "" }

// stopWait is how long a daemon may take to end. What comes then says afterStopWait.
var stopWait = 15 * time.Second

// stop ends the daemon of e if it is running, and no other process. It sends SIGTERM, and
// before that what is in first.
func (e *Entry) stop(first ...syscall.Signal) error {
	if e.PID <= 0 {
		return nil
	}
	// Take hold of the process first and look at it then. On Linux p stays with this
	// process, even if it ends now and its number is used again.
	p, err := os.FindProcess(e.PID)
	if err != nil {
		return err
	}
	defer p.Release()
	if ok, err := e.running(); err != nil {
		return fmt.Errorf("%w; nothing was stopped or unmounted", err)
	} else if !ok {
		return nil
	}
	if err := e.Stuck(); err != nil {
		return err
	}
	for _, s := range append(first, syscall.SIGTERM) {
		err = p.Signal(s)
		if err != nil && !errors.Is(err, os.ErrProcessDone) && !errors.Is(err, syscall.ESRCH) {
			return fmt.Errorf("stop process %d: %w", e.PID, err)
		}
	}
	told := time.Now()
	for deadline := time.Now().Add(stopWait); ; time.Sleep(100 * time.Millisecond) {
		ok, err := e.running()
		if err == nil && !ok {
			return nil
		}
		if time.Now().Before(deadline) {
			continue
		}
		if err != nil { // a second signal could hit something else on a Mac
			return err
		}
		kill, wait := e.afterStopWait(told)
		if wait {
			continue
		}
		if !kill {
			return messages.StillRunning(e.Space, e.PID, e.wasReady())
		}
		_ = p.Signal(syscall.SIGKILL)
		time.Sleep(200 * time.Millisecond)
		return nil
	}
}
