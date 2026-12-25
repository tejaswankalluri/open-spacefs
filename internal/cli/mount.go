package cli

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"strings"
	"time"

	"github.com/tejaswankalluri/open-spacefs/internal/control"
	"github.com/tejaswankalluri/open-spacefs/internal/daemonctl"
	"github.com/tejaswankalluri/open-spacefs/internal/localstate"
	"github.com/tejaswankalluri/open-spacefs/internal/maybe"
	"github.com/tejaswankalluri/open-spacefs/internal/messages"
)

// MountCmd mounts a space by supervising its daemon.
type MountCmd struct {
	Space string `arg:"" help:"Space name to mount"`
	At    string `name:"at" help:"Mountpoint directory (default: ~/OpenSpaceFS/<space>)" type:"path"`
}

// mountAnswer is what mount says with --json.
type mountAnswer struct {
	*daemonctl.Entry
	Warnings []messages.Message `json:"warnings,omitempty"`
	About    string             `json:"about,omitempty"` // when this computer uses the drive for the first time
}

func (c *MountCmd) Run(ctx *Context) error {
	if err := checkFUSE(); err != nil {
		return err
	}
	cfg, err := loadEffective(ctx)
	if err != nil {
		return err
	}
	if err := requireStorage(cfg); err != nil {
		return err
	}
	mp := c.At
	if mp == "" {
		mp, err = daemonctl.DefaultMountPoint(c.Space)
		if err != nil {
			return err
		}
	}
	// The daemon reads the same file. What the variables say it gets from this process, so
	// nothing of that is ever written down.
	cfgPath, err := configPath(ctx)
	if err != nil {
		return err
	}
	if _, err := os.Stat(cfgPath); errors.Is(err, os.ErrNotExist) {
		cfgPath = ""
	}
	state, err := daemonctl.StateDir()
	if err != nil {
		return err
	}
	runCtx, stop := interruptible()
	defer stop()
	used := localstate.Used(localstate.Dir(state, address(cfg, c.Space)))
	progress := ctx.progress(c.Space)
	out := mountAnswer{}
	e, err := daemonctl.SpawnAndWait(runCtx, daemonctl.MountOpts{
		Space:      c.Space,
		MountPoint: mp,
		ConfigPath: cfgPath,
		Folder:     address(cfg, c.Space).ID(),
		OnEvent: func(ev control.StartEvent) {
			if ev.Progress != nil {
				progress(*ev.Progress)
			}
			if ev.Warning != nil {
				fmt.Fprintf(ctx.Stderr, "%s\n", ev.Warning)
				out.Warnings = append(out.Warnings, *ev.Warning)
			}
		},
	})
	if err != nil {
		var said *messages.Error
		if strings.Contains(err.Error(), "already mounted") || errors.As(err, &said) && said.Code == "not-ready" {
			return exitf(ExitAlreadyMounted, "%v", err)
		}
		if errors.Is(err, context.Canceled) { // and the daemon has stopped
			err = explained(runCtx.Err(), messages.About{Drive: c.Space, NeverUsed: used == maybe.No})
		}
		return &ExitError{ExitDaemonFailed, err}
	}
	sayUnsaved(ctx, e.Space)
	if e.Format == daemonctl.FormatNew && used == maybe.No {
		out.About = messages.Databases(e.Space)
	}
	if ctx.JSON {
		out.Entry = e
		return ctx.printJSON(out)
	}
	ctx.println("mounted %s at %s (pid %d)", e.Space, e.MountPoint, e.PID)
	if out.About != "" {
		ctx.println("\n%s", out.About)
	}
	return nil
}

var fuseDevice = "/dev/fuse" // tests change it

// checkFUSE says what is missing for a mount on Linux.
func checkFUSE() error {
	if goos != "linux" {
		return nil
	}
	if _, err := os.Stat(fuseDevice); errors.Is(err, os.ErrNotExist) {
		return messages.NoFUSE("/dev/fuse")
	}
	if os.Geteuid() == 0 { // it needs no helper
		return nil
	}
	for _, helper := range []string{"fusermount3", "fusermount"} {
		if _, err := exec.LookPath(helper); err == nil {
			return nil
		}
	}
	return messages.NoFUSE("fusermount3")
}

// UnmountCmd stops a supervised daemon.
type UnmountCmd struct {
	Target string `arg:"" help:"Space name or mountpoint directory"`
	Force  bool   `name:"force" help:"Do not wait for uploads. Files that are not uploaded are listed and kept in a folder on this computer. Spaces of the new format do not need it"`

	Wait time.Duration `name:"wait" default:"5m" help:"New format: how long the upload may take. What is left stays on this computer"`
}

// Help is what "ospacefs unmount --help" shows below the summary.
func (c *UnmountCmd) Help() string {
	return `A space of the new format can be unmounted while changes are not uploaded yet. They stay on this
computer until the next mount, and the exit code is 0. A script that must know reads "pending" in
the output of --json (null: not known), or runs "ospacefs sync" first.`
}

func (c *UnmountCmd) Run(ctx *Context) error {
	e, err := daemonctl.FindByMountOrSpace(c.Target)
	if err != nil {
		return notFound(err)
	}
	if e.Format != daemonctl.FormatOld {
		return c.unmountNew(ctx, e)
	}
	return c.unmountOld(ctx, e)
}

// notFound is for an error of FindByMountOrSpace.
func notFound(err error) error {
	var said *messages.Error // that nobody can tell is not the same as "not mounted"
	if errors.As(err, &said) {
		return err
	}
	return exitf(ExitNotMounted, "%v", err)
}

// LogsCmd tails a daemon log.
type LogsCmd struct {
	Space  string `arg:"" optional:"" help:"Space name (default: sole mounted space)"`
	Follow bool   `name:"f" help:"Follow log output" short:"f"`
}

func (c *LogsCmd) Run(ctx *Context) error {
	space := c.Space
	if space == "" {
		ents, damaged, err := daemonctl.ListEntries()
		if err != nil {
			return err
		}
		for _, err := range damaged { // it may be the one that is meant
			return err
		}
		live := make([]daemonctl.Entry, 0)
		for _, e := range ents {
			if e.Running() {
				live = append(live, e)
			}
		}
		if len(live) == 0 {
			return exitf(ExitNotMounted, "no mounted spaces")
		}
		if len(live) > 1 {
			return exitf(ExitUsage, "multiple mounts; specify space")
		}
		space = live[0].Space
	}
	if err := sanitizeSpace(space); err != nil {
		return exitf(ExitUsage, "%v", err)
	}
	e, err := daemonctl.LoadEntry(space)
	if err != nil {
		return err
	}
	path, err := daemonctl.LogPath(space)
	if err != nil {
		return err
	}
	if e != nil {
		path = e.LogPath
	}
	f, err := os.Open(path) // also of a daemon that has ended, which is when people need it
	if e == nil && errors.Is(err, os.ErrNotExist) {
		return exitf(ExitNotMounted, "not mounted, and there is no log: %s", space)
	}
	if err != nil {
		return err
	}
	defer f.Close()
	if !c.Follow {
		_, err = io.Copy(ctx.Stdout, f)
		return err
	}
	r := bufio.NewReader(f)
	for {
		line, err := r.ReadString('\n')
		if len(line) > 0 {
			fmt.Fprint(ctx.Stdout, line)
		}
		if err == io.EOF {
			time.Sleep(200 * time.Millisecond)
			continue
		}
		if err != nil {
			return err
		}
	}
}
