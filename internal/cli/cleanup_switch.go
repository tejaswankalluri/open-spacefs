package cli

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"time"

	"github.com/tejaswankalluri/open-spacefs/internal/control"
	"github.com/tejaswankalluri/open-spacefs/internal/daemonctl"
	"github.com/tejaswankalluri/open-spacefs/internal/localstate"
	"github.com/tejaswankalluri/open-spacefs/internal/messages"
)

// The part of cleanup that changes something. The daemon does it, as only that deletes.

const cleanupOn = `The cleanup of %[1]s is on, on this computer, while the drive is mounted.

What you delete, and earlier versions of what you change, now leaves the bucket after about 16 days.
If the drive takes more than 8 GB, the oldest goes earlier, after 9 days at the least.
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
	case c.On:
		req.Call = control.CallCleanupOn
	case c.Take:
		req.Call = control.CallCleanupTake
		if !ctx.JSON {
			fmt.Fprintf(ctx.Stderr, "%s: looking at all of the drive in the bucket. This can take some minutes\n", c.Drive)
		}
	case c.Seen:
		req.Call = control.CallCleanupSeen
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
	case c.Take:
		ctx.println("This computer cleans up %s from now on. What is left over may have to wait again.", c.Drive)
	case c.Seen:
		ctx.println("Status does not show these messages any more.")
	default:
		ctx.println("The cleanup of %s is allowed again, on all computers. All waiting begins again.", c.Drive)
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
func cleanupText(c *control.Cleanup) string {
	const day = "2 Jan"
	switch {
	case !c.On:
		return "off"
	case c.Alarm != "":
		return "stopped, as something was wrong. See: ospacefs status"
	case !c.Elsewhere.IsZero():
		return fmt.Sprintf("on, but another computer does it, at least until %s", c.Elsewhere.Local().Format(day))
	case !c.Known:
		return "on, while the drive is mounted"
	}
	text := "on"
	switch {
	case c.Running:
		text += ", looking right now"
	case c.Last.IsZero():
		text += ", has not looked yet"
	}
	if !c.Last.IsZero() {
		text += fmt.Sprintf(". On %s, %s were left over", c.Last.Local().Format("2 Jan 15:04"), bytesText(c.Waiting))
		if c.NextBytes > 0 {
			text += fmt.Sprintf("; %s of it go from about %s on", bytesText(c.NextBytes), c.Next.Local().Format(day))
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
