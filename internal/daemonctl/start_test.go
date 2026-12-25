package daemonctl

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/tejaswankalluri/open-spacefs/internal/control"
	"github.com/tejaswankalluri/open-spacefs/internal/messages"
)

func say(events ...control.StartEvent) {
	fd, _ := strconv.Atoi(os.Getenv(control.StartFD))
	out := json.NewEncoder(os.NewFile(uintptr(fd), "start"))
	for _, ev := range events {
		if err := out.Encode(ev); err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(4)
		}
	}
}

func step(name string, n int64) control.StartEvent {
	return control.StartEvent{Progress: &control.Progress{Phase: name, Done: n, Total: 9}}
}

// acts are what a daemon in a process of its own does at the start.
var acts = map[string]func(){
	"dies": func() {
		fmt.Fprintln(os.Stderr, "something else")
		fmt.Fprintln(os.Stderr, "ospacefsd: the disk is on fire")
		os.Exit(1)
	},
	"dies without a word": func() { os.Exit(1) },
	"says why and dies": func() {
		say(step("open", 1), control.StartEvent{Error: &messages.Message{Code: "newer", Text: "Update it."}})
		os.Exit(1)
	},
	// A program that it has started keeps the pipe open.
	"dies with a child": func() {
		c := exec.Command("sleep", "20")
		c.ExtraFiles = []*os.File{os.NewFile(3, "start")}
		if err := c.Start(); err != nil {
			os.Exit(5)
		}
		fmt.Fprintln(os.Stderr, "ospacefsd: gone")
		os.Exit(1)
	},
	"talks": func() {
		say(step("open", 1))
		for i := range int64(4) {
			time.Sleep(300 * time.Millisecond)
			say(step("check", i))
		}
		say(control.StartEvent{Warning: &messages.Message{Code: "old-files"}}, control.StartEvent{},
			control.StartEvent{Ready: &control.Ready{Socket: "/run/x.sock"}})
	},
	"ready without a socket": func() { say(control.StartEvent{Ready: &control.Ready{}}) },
	"talks, then nothing":    func() { say(step("open", 1)) },
	"stubborn and silent":    func() { signal.Ignore(syscall.SIGTERM) },
}

func TestStartFails(t *testing.T) {
	defer func(d time.Duration) { stopWait = d }(stopWait)
	for _, c := range []struct {
		mode, code, text string
		within           time.Duration
		left             bool // the daemon still runs
	}{
		{"dies", "daemon-died", "message: the disk is on fire", 10 * time.Second, false},
		{"dies without a word", "daemon-died", "", 10 * time.Second, false},
		{"says why and dies", "newer", "Update it.", 10 * time.Second, false},
		{"dies with a child", "daemon-died", "gone", 10 * time.Second, false},
		{"talks, then nothing", "start-timeout", "It was stopped", 20 * time.Second, false},
		{"stubborn and silent", "start-timeout", "still running", 20 * time.Second, true},
	} {
		t.Run(c.mode, func(t *testing.T) {
			at := fakeSystem(t)
			t.Setenv(childEnv, c.mode)
			opts := MountOpts{Space: "photos", MountPoint: at}
			stopWait = 10 * time.Second
			if strings.HasPrefix(c.code, "start-") {
				opts.Timeout = 2 * time.Second
			}
			if c.left {
				stopWait = 500 * time.Millisecond
			}
			// What an earlier daemon wrote is not the reason.
			state, err := EnsureDirs()
			if err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(filepath.Join(logsDir(state), "photos.log"), []byte("ospacefsd: long ago\n"), 0o600); err != nil {
				t.Fatal(err)
			}
			begin := time.Now()
			_, err = SpawnAndWait(t.Context(), opts)
			var e *messages.Error
			if !errors.As(err, &e) || e.Code != c.code || !strings.Contains(e.Text, c.text) || strings.Contains(e.Text, "long ago") {
				t.Errorf("error %v", err)
			}
			if d := time.Since(begin); d > c.within {
				t.Errorf("took %v", d)
			}
			left, _ := LoadEntry("photos")
			if left != nil {
				defer syscall.Kill(left.PID, syscall.SIGKILL)
			}
			if (left != nil && left.Running()) != c.left || !c.left && left != nil {
				t.Errorf("entry %+v, want one: %v", left, c.left)
			}
		})
	}
}

// Each sign of life begins the time anew, and what the daemon says is passed on.
func TestStartTalks(t *testing.T) {
	at := fakeSystem(t)
	t.Setenv(childEnv, "talks")
	var got []string
	e, err := SpawnAndWait(t.Context(), MountOpts{Space: "photos", MountPoint: at, Timeout: 1100 * time.Millisecond, OnEvent: func(ev control.StartEvent) {
		if ev.Warning != nil {
			got = append(got, ev.Warning.Code)
		} else {
			got = append(got, fmt.Sprint(ev.Progress.Phase, ev.Progress.Done))
		}
	}})
	if err != nil {
		t.Fatal(err)
	}
	defer Unmount(e)
	if want := "[open1 check0 check1 check2 check3 old-files]"; fmt.Sprint(got) != want {
		t.Errorf("events %v, want %s", got, want)
	}
	if saved, _ := LoadEntry("photos"); saved == nil || saved.Socket != "/run/x.sock" || saved.Format != FormatNew || *saved != *e {
		t.Errorf("saved %+v", saved)
	}
}

func TestStartIsCancelled(t *testing.T) {
	at := fakeSystem(t)
	t.Setenv(childEnv, "talks, then nothing")
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	pid := 0
	_, err := SpawnAndWait(ctx, MountOpts{Space: "photos", MountPoint: at, OnEvent: func(control.StartEvent) {
		if e, _ := LoadEntry("photos"); e != nil { // it is known from the beginning
			pid = e.PID
			if e.Format != FormatNew {
				t.Errorf("format %q while it starts", e.Format)
			}
		}
		cancel()
	}})
	if !errors.Is(err, context.Canceled) {
		t.Error(err)
	}
	if pid == 0 {
		t.Fatal("no entry while the daemon starts")
	}
	if _, err := procStart(pid); !errors.Is(err, errGone) {
		t.Errorf("the daemon still runs: %v", err)
	}
	if left, _ := LoadEntry("photos"); left != nil {
		t.Error("the entry is still there")
	}
}

func TestReadyWithoutSocket(t *testing.T) {
	at := fakeSystem(t)
	t.Setenv(childEnv, "ready without a socket")
	if e, err := SpawnAndWait(t.Context(), MountOpts{Space: "photos", MountPoint: at}); err == nil {
		defer Unmount(e)
		t.Error("mounted a drive that nobody can reach")
	}
}
