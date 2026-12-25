package drive

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
)

// stateFormat is the version of what is in Config.Dir, above all the records in the
// write log. Raise it with each change that an older or this build would misread.
// oldestFormat is the oldest that this build can read.
//
//	1  the first; folders without a file with the number are of this
const (
	stateFormat  = 1
	oldestFormat = 1
)

const (
	formatFile   = "format"
	formatPrefix = "open-spacefs drive state "
)

// ErrOtherVersion means that the local state was written by a build with another
// format. Nothing was touched.
var ErrOtherVersion = errors.New("drive: local state of another version")

// checkFormat refuses a directory that this build cannot read, and marks a new one.
func checkFormat(dir string, oldest, current int) error {
	path := filepath.Join(dir, formatFile)
	b, err := os.ReadFile(path)
	have := 1
	switch {
	case err == nil:
		s, ok := strings.CutPrefix(strings.TrimSpace(string(b)), formatPrefix)
		if have, err = strconv.Atoi(s); !ok || err != nil {
			return fmt.Errorf("%w: %s is not readable", ErrOtherVersion, path)
		}
	case !errors.Is(err, os.ErrNotExist):
		return err
	default:
		if _, err := os.Stat(filepath.Join(dir, "wal")); errors.Is(err, os.ErrNotExist) {
			have = current
		} else if err != nil {
			return err
		}
	}
	if have > current {
		return fmt.Errorf("%w: %s has version %d, this build knows up to %d; use a newer build", ErrOtherVersion, dir, have, current)
	}
	if have < oldest {
		return fmt.Errorf("%w: %s has version %d, this build needs %d; open it with the build that made it until all is uploaded, then remove the directory",
			ErrOtherVersion, dir, have, oldest)
	}
	if err == nil && have == current {
		return nil
	}
	tmp := path + ".new"
	f, err := os.OpenFile(tmp, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0o600)
	if err != nil {
		return err
	}
	_, err = fmt.Fprintf(f, "%s%d\n", formatPrefix, current)
	if err = errors.Join(err, f.Sync(), f.Close()); err != nil {
		return err
	}
	return os.Rename(tmp, path)
}
