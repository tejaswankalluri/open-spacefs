package daemonctl

import (
	"errors"
	"fmt"
	"io/fs"
	"os"
	"strconv"
	"strings"
	"syscall"
)

// systemProcStart returns the id of this boot, and when the process began in ticks
// since then. That does not change if somebody sets the clock.
func systemProcStart(pid int) (string, error) {
	stat, err := readProc(pid, "stat")
	if err != nil {
		return "", err
	}
	// pid (name) state ppid ... and the name can have spaces and brackets in it.
	i := strings.LastIndexByte(stat, ')')
	f := strings.Fields(stat[i+1:])
	if i < 0 || len(f) < 20 {
		return "", fmt.Errorf("unknown format of /proc/%d/stat", pid)
	}
	if f[0] == "Z" || f[0] == "X" { // ended, but its parent has not asked yet
		// This is about its first thread. As long as there are others, its files are open,
		// and so its mount answers and its locks hold.
		if threads, err := os.ReadDir(fmt.Sprintf("/proc/%d/task", pid)); err != nil || len(threads) < 2 {
			return "", errGone
		}
	}
	boot, err := os.ReadFile("/proc/sys/kernel/random/boot_id")
	if err != nil {
		return "", err
	}
	return strings.TrimSpace(string(boot)) + "/" + f[19], nil
}

func systemProcCommand(pid int) (string, error) {
	s, err := readProc(pid, "cmdline")
	return strings.ReplaceAll(strings.TrimSuffix(s, "\x00"), "\x00", " "), err
}

func readProc(pid int, name string) (string, error) {
	b, err := os.ReadFile(fmt.Sprintf("/proc/%d/%s", pid, name))
	if errors.Is(err, syscall.ESRCH) {
		return "", errGone
	}
	if errors.Is(err, fs.ErrNotExist) {
		if _, err := os.Stat("/proc/self/stat"); err != nil {
			return "", err // there is no /proc
		}
		return "", errGone
	}
	return string(b), err
}

// systemProcKilled reports whether the process has been killed, or ends, and still has a
// thread that did not notice. Nothing can keep it from ending then.
func systemProcKilled(pid int) bool {
	threads, err := os.ReadDir(fmt.Sprintf("/proc/%d/task", pid))
	if err != nil {
		return false
	}
	for _, t := range threads {
		status, err := readProc(pid, "task/"+t.Name()+"/status")
		if err != nil {
			continue
		}
		for line := range strings.Lines(status) {
			name, value, _ := strings.Cut(line, ":")
			if name != "SigPnd" && name != "ShdPnd" {
				continue
			}
			set, err := strconv.ParseUint(strings.TrimSpace(value), 16, 64)
			if err == nil && set&(1<<(syscall.SIGKILL-1)) != 0 {
				return true
			}
		}
	}
	return false
}
