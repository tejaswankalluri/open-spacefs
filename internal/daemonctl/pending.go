package daemonctl

import (
	"errors"
	"fmt"
	"os"
	"os/exec"
	"runtime"
	"strings"
	"time"

	"github.com/tejaswankalluri/open-spacefs/internal/pipeline"
)

// Pending asks the daemon of an old drive what is not uploaded yet. It returns nil if
// the daemon is older than the question.
func (e *Entry) Pending() (*pipeline.Pending, error) {
	var snap struct {
		Pending *pipeline.Pending `json:"pending"`
	}
	err := FetchStatus(e.AdminAddr, &snap)
	return snap.Pending, err
}

// Patience is how long uploads may make no progress before nobody waits any longer. The
// daemon itself waits less at its end.
var Patience = 30 * time.Second

// afterStopWait says what to do with a daemon that was told to stop at the given time
// and is still running after stopWait. It is only killed if it says that there is nothing
// to lose, and not left alone while it uploads.
func (e *Entry) afterStopWait(told time.Time) (kill, wait bool) {
	if e.Format != FormatOld {
		return false, false
	}
	p, err := e.Pending()
	if err != nil || p == nil {
		return false, false
	}
	return p.Files == 0, p.Files > 0 && !p.Stalled(told, Patience)
}

// ErrInUse means that a program has a file or a folder of the drive open.
var ErrInUse = errors.New("the drive is in use")

// Detach unmounts a drive if nobody uses it, and never by force.
func Detach(dir string) error {
	ways := [][]string{{"fusermount3", "-u"}, {"fusermount", "-u"}, {"umount"}}
	if runtime.GOOS == "darwin" {
		ways = [][]string{{"umount"}, {"diskutil", "unmount"}}
	}
	var errs []error
	for _, way := range ways {
		cmd := exec.Command(way[0], append(way[1:], dir)...)
		cmd.Env = append(os.Environ(), "LC_ALL=C")
		out, err := cmd.CombinedOutput()
		if err == nil || !IsMountPoint(dir) {
			return nil
		}
		text := strings.TrimSpace(string(out))
		if strings.Contains(text, "busy") {
			return fmt.Errorf("%w: %s", ErrInUse, text)
		}
		errs = append(errs, fmt.Errorf("%s: %w: %s", way[0], err, text))
	}
	return errors.Join(errs...)
}
