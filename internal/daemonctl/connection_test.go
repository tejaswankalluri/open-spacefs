package daemonctl

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/tejaswankalluri/open-spacefs/internal/messages"
)

// A killed daemon that cannot end loses its connection to the kernel, and nobody else does.
func TestDisconnect(t *testing.T) {
	dir := t.TempDir()
	mnt := filepath.Join(dir, "mnt")
	const ours, other = "fuse.ospacefs ospacefs rw", "fuse.sshfs host: rw"
	line := func(device, at, source string) string {
		return fmt.Sprintf("70 33 %s / %s rw,nosuid shared:1 - %s\n", device, at, source)
	}
	defer func(a, b string, c func(int) (string, error), d func(int) bool) {
		mountInfo, connections, procStart, procKilled = a, b, c, d
	}(mountInfo, connections, procStart, procKilled)
	mountInfo, connections = filepath.Join(dir, "mountinfo"), filepath.Join(dir, "connections")
	for _, c := range []struct {
		name, device, mounts string
		alive, neighbour     bool // the daemon was not killed; another one is mounted there
		want                 string
	}{
		{"as entered", "0:92", line("0:92", mnt, ours), false, false, "92"},
		{"taken away while in use", "0:92", "", false, false, "92"},
		{"not entered yet", "", line("0:93", mnt, ours), false, false, "93"},
		{"alive", "0:92", line("0:92", mnt, ours), true, false, ""},
		{"the number is used by another drive", "0:92", line("0:92", mnt+"2", ours), false, false, ""},
		{"the number is used by another program", "0:92", line("0:92", mnt, other), false, false, ""},
		{"another program is mounted there", "", line("0:93", mnt, other), false, false, ""},
		{"nothing is mounted there", "", "", false, false, ""},
		{"it can be the mount of another daemon", "", line("0:93", mnt, ours), false, true, ""},
		{"no number", "../92", "", false, false, ""},
	} {
		t.Setenv("XDG_STATE_HOME", t.TempDir())
		for _, n := range []string{"92", "93"} {
			if err := errors.Join(os.MkdirAll(filepath.Join(connections, n), 0o700), os.WriteFile(filepath.Join(connections, n, "abort"), nil, 0o600)); err != nil {
				t.Fatal(err)
			}
		}
		if err := os.WriteFile(mountInfo, []byte(c.mounts), 0o600); err != nil {
			t.Fatal(err)
		}
		if _, err := EnsureDirs(); err != nil {
			t.Fatal(err)
		}
		if c.neighbour {
			if err := SaveEntry(&Entry{Space: "b", PID: 2, ProcStart: "2", MountPoint: mnt, Format: FormatNew}); err != nil {
				t.Fatal(err)
			}
		}
		aborted := func() (out []string) {
			for _, n := range []string{"92", "93"} {
				if data, _ := os.ReadFile(filepath.Join(connections, n, "abort")); len(data) > 0 {
					out = append(out, n)
				}
			}
			return out
		}
		procKilled = func(int) bool { return !c.alive }
		procStart = func(pid int) (string, error) {
			if len(aborted()) > 0 {
				return "", errGone
			}
			return fmt.Sprint(pid), nil
		}
		e := &Entry{Space: "a", PID: 1, ProcStart: "1", MountPoint: mnt, Format: FormatNew, Device: c.device}
		running, err := e.running()
		if got := strings.Join(aborted(), " "); got != c.want || running != (c.want == "") || err != nil {
			t.Errorf("%s: aborted %q, want %q; running %v %v", c.name, got, c.want, running, err)
		}
		var said *messages.Error
		if err := e.Stuck(); (err != nil) != (c.want == "" && !c.alive) || err != nil && (!errors.As(err, &said) || said.Code != "stuck") {
			t.Errorf("%s: %v", c.name, err)
		}
	}
}
