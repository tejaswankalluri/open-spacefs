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

	// One that hangs is not dead.
	dir := t.TempDir()
	mountInfo = filepath.Join(t.TempDir(), "info")
	if err := os.WriteFile(mountInfo, []byte("36 25 0:32 / "+dir+" rw - fuse.ospacefs ospacefs rw\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	statMount = func(string) error { return os.ErrDeadlineExceeded }
	var e *messages.Error
	if err := prepareCarefully(dir); !errors.As(err, &e) || e.Code != "folder-in-use" {
		t.Errorf("a mount that hangs: %v", err)
	}
	fakeSystem(t)
	hangs := &Entry{Space: "photos", MountPoint: dir, PID: 1 << 30, ProcStart: "1", Format: FormatNew}
	if err := SaveEntry(hangs); err != nil {
		t.Fatal(err)
	}
	if err := hangs.CleanUp(); !errors.Is(err, errSilent) {
		t.Errorf("a mount that hangs is said to be gone: %v", err)
	}
	if left, err := LoadEntry("photos"); left == nil {
		t.Errorf("the entry of a mount that is still there is gone, %v", err)
	}

	mountInfo = filepath.Join(t.TempDir(), "none")
	if err := prepareCarefully(t.TempDir()); err == nil {
		t.Error("goes on although nobody can tell what is mounted")
	}
}

// What is left of a daemon that has ended goes, and a mount of somebody else stays.
func TestCleanUp(t *testing.T) {
	oldInfo, oldStat := mountInfo, statMount
	defer func() { mountInfo, statMount = oldInfo, oldStat }()
	for _, c := range []struct {
		name, kind string
		dead       bool
		unmounts   bool
	}{
		{"its own", "fuse.ospacefs ospacefs", true, true},
		{"a drive that is alive", "fuse.ospacefs ospacefs", false, false},
		{"a disk", "ext4 /dev/sda1", false, false},
		{"a dead network drive", "fuse.sshfs me@host:", true, false},
	} {
		t.Run(c.name, func(t *testing.T) {
			at := fakeSystem(t)
			tmp := t.TempDir()
			mountInfo = filepath.Join(tmp, "info")
			if err := os.WriteFile(mountInfo, []byte("36 25 0:32 / "+at+" rw - "+c.kind+" rw\n"), 0o600); err != nil {
				t.Fatal(err)
			}
			statMount = func(string) error {
				if c.dead {
					return syscall.ENOTCONN
				}
				return nil
			}
			bin, _, _ := strings.Cut(os.Getenv("PATH"), ":")
			for _, name := range []string{"fusermount3", "umount", "diskutil"} {
				script := "#!/bin/sh\necho >> " + filepath.Join(tmp, "unmounted") + "\n: > " + mountInfo + "\n"
				if err := os.WriteFile(filepath.Join(bin, name), []byte(script), 0o700); err != nil {
					t.Fatal(err)
				}
			}
			e := &Entry{Space: "photos", MountPoint: at, PID: 1 << 30, ProcStart: "1", Format: FormatNew}
			if err := SaveEntry(e); err != nil {
				t.Fatal(err)
			}
			if err := ScrubStale(); err != nil {
				t.Fatal(err)
			}
			if left, err := LoadEntry("photos"); left == nil { // or nobody would find the dead mount
				t.Fatalf("scrubbed, %v", err)
			}
			if err := e.CleanUp(); err != nil {
				t.Error(err)
			}
			if left, err := LoadEntry("photos"); left != nil || err != nil {
				t.Errorf("left %+v, %v", left, err)
			}
			if _, err := os.Stat(filepath.Join(tmp, "unmounted")); (err == nil) != c.unmounts {
				t.Errorf("unmounted: %v, want %v", err == nil, c.unmounts)
			}
		})
	}
}

func TestCleanUpOfARunningOne(t *testing.T) {
	fakeSystem(t)
	start, err := procStart(os.Getpid())
	if err != nil {
		t.Fatal(err)
	}
	e := &Entry{Space: "photos", MountPoint: t.TempDir(), PID: os.Getpid(), ProcStart: start, Format: FormatNew}
	if err := SaveEntry(e); err != nil {
		t.Fatal(err)
	}
	var said *messages.Error
	if err := e.CleanUp(); !errors.As(err, &said) || said.Code != "still-running" {
		t.Error(err)
	}
	if left, _ := LoadEntry("photos"); left == nil {
		t.Error("the entry is gone")
	}
}

// If a daemon is stuck, every look at its mount hangs. So nobody looks while there is one.
func TestMountDoesNotLookAtMounted(t *testing.T) {
	at := fakeSystem(t)
	t.Setenv(childEnv, "serve")
	opts := MountOpts{Space: "photos", MountPoint: at, Folder: "1a2b3c4d"}
	e, err := SpawnAndWait(t.Context(), opts)
	if err != nil {
		t.Fatal(err)
	}
	defer Unmount(e)
	if saved, _ := LoadEntry("photos"); saved == nil || saved.Folder != "1a2b3c4d" {
		t.Errorf("saved %+v", saved)
	}
	old := statMount
	statMount = func(string) error { t.Error("asked"); return nil }
	defer func() { statMount = old }()
	if _, err := SpawnAndWait(t.Context(), opts); err == nil || !strings.Contains(err.Error(), "already mounted") {
		t.Error(err)
	}
}
