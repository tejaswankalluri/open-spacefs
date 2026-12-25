package daemonctl

import (
	"errors"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"

	"github.com/tejaswankalluri/open-spacefs/internal/messages"
)

func TestPrepareCarefully(t *testing.T) {
	oldInfo, oldStat := mountInfo, statMount
	defer func() { mountInfo, statMount = oldInfo, oldStat }()
	const old = "36 25 0:32 / DIR rw,relatime shared:1 - ext4 /dev/sda1 rw\n"
	for _, c := range []struct {
		name    string
		mounts  string // DIR is the folder
		dead    bool
		file    bool   // the folder has one
		fails   string // code
		unmount bool
	}{
		{"nothing there", "", false, false, "", false},
		{"files", "", false, true, "folder-in-use", false},
		{"a disk", old, false, false, "folder-in-use", false},
		{"a dead network drive", "36 25 0:32 / DIR rw - fuse.sshfs me@host: rw\n", true, false, "folder-in-use", false},
		{"a drive in use", "36 25 0:32 / DIR rw - fuse.ospacefs ospacefs rw\n", false, false, "folder-in-use", false},
		{"a dead one", "36 25 0:32 / DIR rw - fuse.ospacefs ospacefs rw\n", true, false, "", true},
		{"a dead one of today", "36 25 0:32 / DIR rw - fuse ospacefs rw\n", true, false, "", true},
		{"a disk over a dead one", "36 25 0:32 / DIR rw - fuse ospacefs rw\n" + old, true, false, "folder-in-use", false},
		{"a mount beside it", strings.Replace(old, "DIR", "DIR2", 1), false, false, "", false},
	} {
		t.Run(c.name, func(t *testing.T) {
			tmp := t.TempDir()
			dir := filepath.Join(tmp, "my photos")
			if c.file {
				if err := os.MkdirAll(filepath.Join(dir, "x"), 0o700); err != nil {
					t.Fatal(err)
				}
			}
			mountInfo = filepath.Join(tmp, "info")
			text := strings.ReplaceAll(c.mounts, "DIR", strings.ReplaceAll(dir, " ", `\040`))
			if err := os.WriteFile(mountInfo, []byte(text), 0o600); err != nil {
				t.Fatal(err)
			}
			statMount = func(string) error {
				if c.dead {
					return &os.PathError{Op: "stat", Path: dir, Err: syscall.ENOTCONN}
				}
				return nil
			}
			// These unmount whatever they are asked to.
			bin := t.TempDir()
			for _, name := range []string{"fusermount3", "umount", "diskutil"} {
				script := "#!/bin/sh\necho >> " + filepath.Join(tmp, "unmounted") + "\n: > " + mountInfo + "\n"
				if err := os.WriteFile(filepath.Join(bin, name), []byte(script), 0o700); err != nil {
					t.Fatal(err)
				}
			}
			t.Setenv("PATH", bin)

			err := prepareCarefully(dir)
			var e *messages.Error
			if errors.As(err, &e); (e == nil) != (c.fails == "") || e != nil && e.Code != c.fails || e == nil && err != nil {
				t.Errorf("%v, want %q", err, c.fails)
			}
			if _, err := os.Stat(filepath.Join(tmp, "unmounted")); (err == nil) != c.unmount {
				t.Errorf("unmounted: %v, want %v", err == nil, c.unmount)
			}
		})
	}
	mountInfo = filepath.Join(t.TempDir(), "none")
	if err := prepareCarefully(t.TempDir()); err == nil {
		t.Error("goes on although nobody can tell what is mounted")
	}
}
