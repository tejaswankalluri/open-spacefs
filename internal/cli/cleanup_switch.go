package cli

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io/fs"
	"strings"
	"time"

	"github.com/tejaswankalluri/open-spacefs/internal/control"
	"github.com/tejaswankalluri/open-spacefs/internal/daemonctl"
	"github.com/tejaswankalluri/open-spacefs/internal/localstate"
	"github.com/tejaswankalluri/open-spacefs/internal/messages"
)

// The part of cleanup that changes something. The daemon does it, as only that deletes.

// notFreed is what goes later or not at all. docs/limits.md says the same.
const notFreed = `Files that were uploaded together are stored together. As long as more than half of that is needed, all
of it stays, however much it is. This is often so for small files, and for the old parts of a large file
of which you changed only a part. Once at most half is needed, the rest goes too, if that is enough to be
worth it: 1 MB, or in larger spaces a twentieth of the space, but not more than 70 MB. If the space takes
more than 8 GB, this goes in small steps and can take months.
`

const cleanupOn = `The cleanup of %[1]s is on, on this computer, while the space is mounted.

Files that you delete, and earlier versions of files that you change, now leave the bucket
after about 16 days.
` + notFreed + `
If the space takes more than 8 GB, the oldest goes earlier, after about 9 days.
It takes longer if the space is not mounted here every day: about 20 days with every other day, and
about 5 weeks with one day a week.
There is no command to get such files back, also not before that.

If a computer was offline for longer than that and has changed a part of a large file, and somebody
has replaced this file meanwhile, it may not be able to upload this change. The change then stays on
that computer.

To see how it stands: ospacefs cleanup %[1]s. To switch it off: ospacefs cleanup %[1]s --off
`

func (c *CleanupCmd) change(ctx *Context) error {
	e, err := daemonctl.FindByMountOrSpace(c.Drive)
	switch {
	case err == nil && e.Format == daemonctl.FormatOld:
		return messages.OnlyNew("cleanup", c.Drive)
	case err != nil || !e.Running():
		if c.On || c.Off {
			return c.switchUnmounted(ctx)
		}
		return messages.CleanupUnmounted(c.Drive)
	}
	req := control.Request{Call: control.CallCleanupOff}
	switch {
	case c.Now:
		req.Call = control.CallCleanupNow
		// It deletes at once, so it must be the drive that cleanup without --now shows.
		cfg, err := loadEffective(ctx)
		if err != nil {
			return err
		}
		if e.Folder != address(cfg, e.Space).ID() {
			return exitf(ExitRuntime, "%s is mounted from another bucket than the one that is set now. Unmount it and mount it again. Nothing was deleted", c.Drive)
		}
		if err := c.sure(ctx, e); err != nil {
			return err
		}
	case c.On:
		req.Call = control.CallCleanupOn
	case c.Take:
		req.Call = control.CallCleanupTake
		if !ctx.JSON {
			fmt.Fprintf(ctx.Stderr, "%s: looking at all that the space has in the bucket. This can take some minutes\n", c.Drive)
		}
	case c.Seen != "":
		req.Call, req.ID = control.CallCleanupSeen, c.Seen
	case c.ClearAlarm != "":
		req.Call, req.ID = control.CallClearAlarm, c.ClearAlarm
	}
	run, stop := interruptible()
	defer stop()
	var st control.Status
	if err := e.Call(run, req, nil, &st); err != nil {
		return failed(run, c.Drive, err)
	}
	return c.changed(ctx, st.Cleanup)
}

// switchUnmounted leaves a note for the daemon of the next mount.
func (c *CleanupCmd) switchUnmounted(ctx *Context) error {
	cfg, err := loadEffective(ctx)
	if err != nil {
		return err
	}
	if err := requireStorage(cfg); err != nil {
		return err
	}
	state, err := daemonctl.StateDir()
	if err != nil {
		return err
	}
	dir := localstate.Dir(state, address(cfg, c.Drive))
	if _, err := localstate.ReadDrive(dir); errors.Is(err, fs.ErrNotExist) {
		return messages.CleanupUnmounted(c.Drive) // this computer does not have it, so it is off
	}
	mounted, err := daemonctl.WhileUnmounted(context.Background(), c.Drive, func() error {
		lock, err := parts.lock(dir)
		if err != nil {
			return explained(err, messages.About{Drive: c.Drive})
		}
		defer lock.Close()
		return localstate.Write(dir, localstate.CleanupFile, localstate.Cleanup{On: c.On})
	})
	if mounted {
		return messages.NotNow(c.Drive)
	}
	if err != nil {
		return err
	}
	return c.changed(ctx, &control.Cleanup{On: c.On})
}

func (c *CleanupCmd) changed(ctx *Context, now *control.Cleanup) error {
	switch {
	case ctx.JSON:
		return ctx.printJSON(now)
	case c.On:
		ctx.println(cleanupOn, c.Drive)
	case c.Off:
		ctx.println("The cleanup of %s is off. This computer deletes nothing from the bucket.", c.Drive)
	case c.Now:
		if now.FreedNow > 0 {
			ctx.println("Freed: %s", bytesText(now.FreedNow))
		} else {
			ctx.println("Nothing was freed now.")
		}
		if now.Waiting > 0 {
			ctx.println("%s are left over and will be deleted within about 16 days. Most of it can go after about 4 days,\nif you run this again then. It takes longer if the space is not mounted every day.", bytesText(now.Waiting))
		} else {
			ctx.println("Nothing else is waiting to be deleted. What you have deleted in the last two days may not count yet.")
		}
		ctx.println("To see all that is in the bucket: ospacefs cleanup %s", c.Drive)
	case c.Take:
		ctx.println("This computer cleans up %s from now on. What is left over may have to wait again.", c.Drive)
	case c.Seen != "":
		ctx.println("Status does not show this message any more.")
	default:
		ctx.println("The cleanup of %s is allowed again, on all computers. All waiting begins again.", c.Drive)
	}
	return nil
}

const cleanupNow = `This deletes what has been left over in the bucket for some days, and does not wait for the rest of the
16 days. It cannot be undone. What was deleted less than about 4 days ago stays for now, and for longer if
the space is not mounted every day. Small files that were saved in the last two weeks can stay longer too.
` + notFreed + `
If a computer was offline for longer than 48 hours and has changed a part of a large file, and
somebody has replaced this file meanwhile, it may not be able to upload this change.

`

// sure asks the user, unless they have said yes.
func (c *CleanupCmd) sure(ctx *Context, e *daemonctl.Entry) error {
	switch {
	case c.Yes:
		return nil
	case ctx.JSON || !isTerminal(ctx.Stdin):
		return exitf(ExitUsage, "--now deletes something, and nobody can be asked here. If you are sure, add --yes. Nothing was deleted")
	}
	run, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	var st control.Status
	if err := e.Call(run, control.Request{Call: control.CallStatus}, nil, &st); err != nil {
		return failed(run, c.Drive, err)
	}
	if st.Cleanup == nil || !st.Cleanup.On {
		return messages.CleanupOff(c.Drive)
	}
	fmt.Fprint(ctx.Stderr, cleanupNow)
	if !st.Cleanup.Last.IsZero() {
		fmt.Fprintf(ctx.Stderr, "On %s, %s could go.\n", st.Cleanup.Last.Local().Format("2 Jan 15:04"), bytesText(st.Cleanup.AtOnce))
	}
	fmt.Fprintf(ctx.Stderr, "Delete it from %s now? [y/N] ", c.Drive)
	line, _ := bufio.NewReader(ctx.Stdin).ReadString('\n')
	if a := strings.ToLower(strings.TrimSpace(line)); a != "y" && a != "yes" {
		return exitf(ExitRuntime, "Nothing was deleted.")
	}
	return nil
}

// mounted returns the entry of the drive if a daemon has it.
func mounted(ents []daemonctl.Entry, where localstate.Address) *daemonctl.Entry {
	for _, e := range ents {
		if e.Space == where.Space && e.Format == daemonctl.FormatNew && e.Folder == where.ID() && e.Running() {
			return &e
		}
	}
	return nil
}

// state returns how it stands with the cleanup on this computer.
func (c *CleanupCmd) state(ctx context.Context, where localstate.Address) *control.Cleanup {
	if ents, _, err := daemonctl.ListEntries(); err == nil {
		if e := mounted(ents, where); e != nil {
			ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
			defer cancel()
			var st control.Status
			if err := e.Call(ctx, control.Request{Call: control.CallStatus}, nil, &st); err == nil && st.Cleanup != nil {
				return st.Cleanup
			}
		}
	}
	var saved localstate.Cleanup
	if state, err := daemonctl.StateDir(); err == nil {
		_ = localstate.Read(localstate.Dir(state, where), localstate.CleanupFile, &saved) // off if it cannot be read
	}
	return &control.Cleanup{On: saved.On}
}

// cleanupText says it in one line.
// With sums, the sums of right now stand above it, so it has none of the last look.
func cleanupText(c *control.Cleanup, sums bool) string {
	const day = "2 Jan"
	switch {
	case !c.On:
		return "off"
	case c.Alarm != "":
		return "stopped, as something was wrong. See: ospacefs status"
	case !c.Elsewhere.IsZero():
		return fmt.Sprintf("on, but another computer does it, at least until %s", c.Elsewhere.Local().Format(day))
	case !c.Known && c.Error != "":
		return "does not work until the next mount: " + c.Error
	case !c.Known:
		return "on, while the space is mounted"
	}
	text := "on"
	switch {
	case c.Running:
		text += ", looking right now"
	case c.Last.IsZero():
		text += ", has not looked yet"
	}
	if !c.Last.IsZero() {
		last := c.Last.Local().Format("2 Jan 15:04")
		switch {
		case sums:
			text += fmt.Sprintf(". It looks about once a day, the last time on %s. What you have deleted since then counts from the next look on", last)
		case c.Waiting == 0:
			text += fmt.Sprintf(". At the last look, on %s, nothing was waiting to be deleted", last)
		default:
			text += fmt.Sprintf(". At the last look, on %s, %s were waiting to be deleted", last, bytesText(c.Waiting))
		}
		if c.NextBytes > 0 {
			text += fmt.Sprintf(". From about %s on, %s go", c.Next.Local().Format(day), bytesText(c.NextBytes))
		}
	}
	if c.Freed > 0 {
		text += fmt.Sprintf(". Freed so far: %s", bytesText(c.Freed))
	}
	if c.Error != "" {
		text += ". The last time it did not get to the end: " + c.Error
	}
	return text
}
