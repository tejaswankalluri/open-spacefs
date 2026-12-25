//go:build linux

package daemonctl

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/jacobsa/fuse"
	"github.com/jacobsa/fuse/fuseops"
	"github.com/jacobsa/fuse/fuseutil"
)

func init() {
	acts["silent mount"] = func() {
		cfg := &fuse.MountConfig{FSName: "ospacefs", Subtype: "ospacefs"}
		if _, err := fuse.Mount(os.Getenv("LOOK_AT"), fuseutil.NewFileSystemServer(&silentFS{}), cfg); err != nil {
			fmt.Fprintln(os.Stderr, err)
		}
	}
	acts["look"] = func() {
		lookWait = 500 * time.Millisecond
		err := lookAt(os.Getenv("LOOK_AT"))
		_ = os.WriteFile(os.Getenv(readyEnv), nil, 0o600)
		if errors.Is(err, os.ErrDeadlineExceeded) {
			os.Exit(0)
		}
		os.Exit(1)
	}
}

// silentFS never says what its root is.
type silentFS struct {
	fuseutil.NotImplementedFileSystem
}

func (*silentFS) StatFS(context.Context, *fuseops.StatFSOp) error { return nil }
func (*silentFS) GetInodeAttributes(context.Context, *fuseops.GetInodeAttributesOp) error {
	time.Sleep(time.Minute)
	return nil
}

func TestLookAt(t *testing.T) {
	dir := t.TempDir()
	if err := lookAt(dir); err != nil {
		t.Errorf("a folder: %v", err)
	}
	if err := lookAt(filepath.Join(dir, "none")); err == nil || errors.Is(err, syscall.ENOTCONN) {
		t.Errorf("nothing: %v", err)
	}

	defer func(p string, d time.Duration) { lookProgram, lookWait = p, d }(lookProgram, lookWait)
	lookProgram, lookWait = filepath.Join(dir, "program"), time.Second
	t.Setenv("XDG_STATE_HOME", t.TempDir())
	unlock, err := lockEntry(t.Context(), "photos")
	if err != nil {
		t.Fatal(err)
	}
	defer unlock()
	if err := os.WriteFile(lookProgram, []byte("#!/bin/sh\nls -l /proc/$$/fd > "+dir+"/files\nexec sleep 20\n"), 0o700); err != nil {
		t.Fatal(err)
	}
	begin := time.Now()
	if err := lookAt(dir); !errors.Is(err, os.ErrDeadlineExceeded) || time.Since(begin) > 10*time.Second {
		t.Errorf("one that hangs: %v after %v", err, time.Since(begin))
	}
	files, err := os.ReadFile(filepath.Join(dir, "files"))
	if err != nil {
		t.Fatal(err)
	}
	if text := string(files); strings.Contains(text, ".lock") || strings.Count(text, "/dev/null") < 3 {
		t.Errorf("the child has these files:\n%s", text)
	}
}

// The command must end although the mount does not answer, and a dead mount is known.
func TestLookAtRealMount(t *testing.T) {
	dir := t.TempDir()
	t.Setenv("LOOK_AT", dir)
	daemon := child(t, "silent mount", "ospacefsd")
	defer exec.Command("fusermount3", "-u", "-z", dir).Run()
	for begin := time.Now(); ; time.Sleep(20 * time.Millisecond) {
		if _, mounted, err := mountedAt(dir); err != nil {
			t.Fatal(err)
		} else if mounted {
			break
		}
		if time.Since(begin) > 10*time.Second {
			t.Skip("cannot mount here")
		}
	}
	look := child(t, "look", "ospacefs")
	if how := look.ended(20 * time.Second); how != "exit status 0" {
		t.Errorf("the command has ended: %q", how)
	}
	_ = syscall.Kill(daemon.pid, syscall.SIGKILL)
	<-daemon.done
	if err := lookAt(dir); !errors.Is(err, syscall.ENOTCONN) {
		t.Errorf("dead: %v", err)
	}
}
