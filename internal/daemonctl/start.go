package daemonctl

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"syscall"
	"time"

	"github.com/tejaswankalluri/open-spacefs/internal/control"
	"github.com/tejaswankalluri/open-spacefs/internal/messages"
)

// MountOpts controls SpawnAndWait.
type MountOpts struct {
	Space      string
	MountPoint string
	ConfigPath string   // optional; empty = daemon defaults + env
	Args       []string // more arguments for the daemon
	// Timeout is how long the daemon may take without a word. The default is
	// control.Silence.
	Timeout time.Duration
	// Folder is the ID of the folder of the drive, for Entry.Folder.
	Folder string
	// OnEvent, if set, is told what the daemon does and warns about.
	OnEvent func(control.StartEvent)
}

// SpawnAndWait launches a detached ospacefsd and waits until the drive is mounted. If
// ctx ends before that, the daemon is told to stop.
func SpawnAndWait(ctx context.Context, opts MountOpts) (*Entry, error) {
	if opts.Timeout <= 0 {
		opts.Timeout = control.Silence
	}
	if err := ScrubStale(); err != nil {
		return nil, err
	}
	_, err := os.Lstat(opts.MountPoint)
	newFolder := errors.Is(err, os.ErrNotExist)
	c, err := startNew(ctx, opts)
	if err != nil {
		return nil, err
	}
	err = c.wait(ctx, opts)
	if err == nil && !IsMountPoint(c.entry.MountPoint) {
		err = fmt.Errorf("daemon ready but %s is not a mountpoint", c.entry.MountPoint)
	}
	if err == nil {
		// It can have died right after it was ready, and its mount can still be there. The
		// end of a process takes a moment.
		select {
		case <-c.ended:
			err = c.died()
		case <-time.After(100 * time.Millisecond):
		}
	}
	if err == nil {
		err = c.entry.update()
	}
	if err == nil {
		return &c.entry, nil
	}
	switch stopped := c.stop(func() {
		if opts.OnEvent != nil {
			opts.OnEvent(control.StartEvent{Progress: &control.Progress{Phase: control.PhaseStop}})
		}
	}); {
	case !stopped: // the most important thing now, and err may be why
		return nil, messages.StartNotStopped(opts.Space, c.entry.PID, err)
	case err == errTimeout:
		err = messages.StartTimeout(opts.Space)
	}
	_ = c.entry.remove(func() error {
		if newFolder { // it was made for this mount
			_ = os.Remove(opts.MountPoint) // only if it is empty, and nothing is mounted there
		}
		return nil
	})
	return nil, err
}

// noDaemon returns an error if the space has a daemon, or may have one.
func noDaemon(space string) error {
	e, err := LoadEntry(space)
	switch {
	case err != nil:
		return err
	case e == nil || !e.Running():
		return nil
	}
	if err := e.Stuck(); err != nil {
		return err
	}
	switch {
	case !e.wasReady():
		return messages.NotReady(space, e.PID)
	case e.Finishing():
		return messages.Finishing(space)
	}
	return fmt.Errorf("already mounted: space %q (pid %d at %s)", space, e.PID, e.MountPoint)
}

// startNew starts a daemon if there is none for the space, and enters it into the
// registry, so that unmount finds it whatever happens later.
func startNew(ctx context.Context, opts MountOpts) (*starting, error) {
	unlock, err := lockEntry(ctx, opts.Space)
	if err != nil {
		return nil, err
	}
	defer unlock()
	if err := noDaemon(opts.Space); err != nil {
		return nil, err
	}
	if err := deleteEntry(opts.Space); err != nil {
		return nil, err
	}
	if err := PrepareMountPoint(opts.MountPoint); err != nil {
		return nil, err
	}
	c, err := start(opts)
	if err != nil {
		return nil, err
	}
	if err := SaveEntry(&c.entry); err != nil {
		unlock() // stopping can take a while
		if !c.stop(func() {}) {
			err = messages.StartNotStopped(opts.Space, c.entry.PID, err)
		}
		return nil, err
	}
	return c, nil
}

var errTimeout = errors.New("the daemon is not ready in time")

// starting is a daemon that this process has started.
type starting struct {
	entry   Entry
	process *os.Process
	ended   chan struct{}           // closed when it has ended
	events  chan control.StartEvent // closed when there are no more
	logFrom int64                   // where its log begins
}

// DaemonName is the name under which ospacefs starts itself to be the daemon. Whoever has
// this package and mounts drives must look at the name of the program in os.Args first, and
// run daemonmain if it is this one.
//
// All versions know a daemon by it, see Entry.startedAs, so it must stay.
const DaemonName = "ospacefsd"

// self returns this program, and the name to start it with. No other file is ever used: an
// ospacefsd that lies around can be of another version.
func self() (program, name string, err error) {
	if program, err = os.Executable(); err != nil {
		return "", "", fmt.Errorf("ospacefs cannot find its own program: %w", err)
	}
	// With the folder, so that people see which one it is.
	name = filepath.Join(filepath.Dir(program), DaemonName)
	if runtime.GOOS == "linux" {
		program = selfOnLinux
	}
	return program, name, nil
}

// NameProcess gives this process the name of the daemon for ps, top and killall. They would
// show "exe" on Linux.
func NameProcess() {
	if runtime.GOOS == "linux" {
		_ = os.WriteFile("/proc/self/comm", []byte(DaemonName), 0)
	}
}

func start(opts MountOpts) (*starting, error) {
	adminAddr, err := FreePort()
	if err != nil {
		return nil, err
	}
	if _, err := EnsureDirs(); err != nil {
		return nil, err
	}
	logPath, err := LogPath(opts.Space)
	if err != nil {
		return nil, err
	}
	logFile, err := os.OpenFile(logPath, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o600)
	if err != nil {
		return nil, err
	}
	defer logFile.Close()
	logFrom, err := logFile.Seek(0, io.SeekEnd)
	if err != nil {
		return nil, err
	}
	program, name, err := self()
	if err != nil {
		return nil, err
	}
	r, w, err := os.Pipe()
	if err != nil {
		return nil, err
	}
	defer w.Close() // ours; the daemon has its own

	// The first three must stay as they are, see Entry.startedAs.
	args := []string{"-mount", opts.MountPoint, "-space", opts.Space, "-admin-addr", adminAddr}
	if opts.ConfigPath != "" {
		args = append(args, "-config", opts.ConfigPath)
	}
	cmd := &exec.Cmd{
		Path: program, Args: append(append([]string{name}, args...), opts.Args...),
		Env:    append(os.Environ(), control.StartFD+"=3"),
		Stdout: logFile, Stderr: logFile,
		ExtraFiles:  []*os.File{w}, // this is number 3
		SysProcAttr: detachSysProcAttr(),
	}
	if err := cmd.Start(); err != nil {
		r.Close()
		return nil, fmt.Errorf("spawn ospacefsd: %w", err)
	}
	c := &starting{
		process: cmd.Process, ended: make(chan struct{}), events: make(chan control.StartEvent), logFrom: logFrom,
		entry: Entry{
			Space: opts.Space, Folder: opts.Folder, PID: cmd.Process.Pid, MountPoint: opts.MountPoint,
			AdminAddr: adminAddr, LogPath: logPath, StartedAt: time.Now().UTC(),
		},
	}
	// Nobody has waited for it, so the number is still its own.
	c.entry.ProcStart, _ = procStart(c.entry.PID) // without it, Entry.running looks at the command line
	go func() {
		_ = cmd.Wait()
		close(c.ended)
	}()
	go func() {
		defer close(c.events)
		defer r.Close()
		for in := json.NewDecoder(r); ; {
			var ev control.StartEvent
			if in.Decode(&ev) != nil {
				return
			}
			c.events <- ev
		}
	}()
	return c, nil
}

// wait returns nil when the daemon says that it is ready. Until it has said anything
// at all, it may also be one that only answers on its address.
func (c *starting) wait(ctx context.Context, opts MountOpts) error {
	silence := time.NewTimer(opts.Timeout)
	defer silence.Stop()
	ask := time.NewTicker(100 * time.Millisecond)
	defer ask.Stop()
	client := &http.Client{Timeout: 500 * time.Millisecond}
	events, ended, talks := c.events, c.ended, false
	var last <-chan time.Time // when to give up reading what a dead one has left
	take := func(ev control.StartEvent) (ready bool, err error) {
		talks = true
		silence.Reset(opts.Timeout)
		if c.entry.Format == "" { // unmount must know it, whatever happens here
			c.entry.Format = FormatNew
			if err := c.entry.update(); err != nil {
				return false, err
			}
		}
		switch {
		case ev.Error != nil:
			return false, &messages.Error{Message: *ev.Error}
		case ev.Ready != nil && ev.Ready.Socket == "":
			return false, errors.New("the daemon is ready, but it does not say how to reach it")
		case ev.Ready != nil:
			c.entry.Socket = ev.Ready.Socket
			if ev.Ready.MountPoint != "" {
				c.entry.MountPoint = ev.Ready.MountPoint
			}
			return true, nil
		case opts.OnEvent != nil && (ev.Progress != nil || ev.Warning != nil):
			opts.OnEvent(ev)
		}
		return false, nil
	}
	for {
		select {
		case ev, ok := <-events:
			if !ok {
				if events = nil; ended == nil {
					return c.died()
				}
				continue
			}
			if ready, err := take(ev); ready || err != nil {
				return err
			}
		case <-ended:
			// It may have said why. A program that it has started can keep the pipe open.
			if ended = nil; events == nil {
				return c.died()
			}
			last = time.After(time.Second)
		case <-last:
			return c.died()
		case <-silence.C:
			return errTimeout
		case <-ctx.Done():
			return ctx.Err()
		case <-ask.C:
			if talks || ended == nil || !isReady(client, c.entry.AdminAddr) {
				continue
			}
			// One that talks has done so before. Its words may be on their way.
			select {
			case ev, ok := <-events:
				if ok {
					if ready, err := take(ev); ready || err != nil {
						return err
					}
					continue
				}
				events = nil
			case <-time.After(100 * time.Millisecond):
			}
			c.entry.Format = FormatOld
			return nil
		}
	}
}

func isReady(client *http.Client, addr string) bool {
	resp, err := client.Get("http://" + addr + "/readyz")
	if err != nil {
		return false
	}
	_ = resp.Body.Close()
	return resp.StatusCode == http.StatusOK
}

// stop tells the daemon to stop and reports whether it did. It is not killed: it may
// be saving changes. If that is not done at once, stop calls slow.
func (c *starting) stop(slow func()) bool {
	_ = c.process.Signal(syscall.SIGTERM)
	go func() { // it must not wait for a reader
		for range c.events {
		}
	}()
	select {
	case <-c.ended:
		return true
	case <-time.After(300 * time.Millisecond):
		slow()
	}
	select {
	case <-c.ended:
		return true
	case <-time.After(stopWait):
		return false
	}
}

func (c *starting) died() error {
	return messages.DaemonDied(c.entry.Space, lastLine(c.entry.LogPath, c.logFrom))
}

// lastLine returns the last line of a log if it was written after from.
func lastLine(path string, from int64) string {
	f, err := os.Open(path)
	if err != nil {
		return ""
	}
	defer f.Close()
	if st, err := f.Stat(); err == nil {
		from = max(from, st.Size()-4096)
	}
	data, _ := io.ReadAll(io.NewSectionReader(f, from, 4096))
	lines := strings.Split(strings.TrimSpace(string(data)), "\n")
	return strings.TrimPrefix(strings.TrimSpace(lines[len(lines)-1]), "ospacefsd: ")
}
