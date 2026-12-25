package cli

// What mount and unmount do only for drives of the new format.

import (
	"context"
	"errors"
	"time"

	"github.com/tejaswankalluri/open-spacefs/internal/config"
	"github.com/tejaswankalluri/open-spacefs/internal/control"
	"github.com/tejaswankalluri/open-spacefs/internal/daemonctl"
	"github.com/tejaswankalluri/open-spacefs/internal/localstate"
	"github.com/tejaswankalluri/open-spacefs/internal/maybe"
	"github.com/tejaswankalluri/open-spacefs/internal/messages"
	"github.com/tejaswankalluri/open-spacefs/internal/spaces"
	"github.com/tejaswankalluri/open-spacefs/internal/store"
)

// careful reports whether what is at the mount point must not simply be unmounted, as is
// done for drives of the old format. It looks there only if that matters, and asks the
// bucket only if there is something.
func (c *MountCmd) careful(ctx context.Context, cfg *config.Config, state, at string, used maybe.Bool) bool {
	if used != maybe.No {
		return true
	}
	if !daemonctl.Occupied(at) {
		return false
	}
	b, err := store.OpenS3(cfg.Storage)
	if err != nil {
		return true
	}
	defer b.Close()
	info, err := parts.detect(ctx, b, state, address(cfg, c.Space))
	return err != nil || info.Kind != spaces.Old && info.Kind != spaces.None
}

// endWait is how long a daemon may take to end after it has answered.
var endWait = control.Silence

// ended waits until a daemon has ended.
func ended(ctx context.Context, e *daemonctl.Entry, wait time.Duration) bool {
	for deadline := time.Now().Add(wait); e.Running(); time.Sleep(50 * time.Millisecond) {
		if ctx.Err() != nil || time.Now().After(deadline) {
			return false
		}
	}
	return true
}

// unmountNew lets the daemon upload what it has. It never stops it by force, also not
// after an error.
func (c *UnmountCmd) unmountNew(ctx *Context, e *daemonctl.Entry) error {
	if c.Wait <= 0 {
		return exitf(ExitUsage, "--wait must be more than 0")
	}
	run, stop := interruptible()
	defer stop()
	var st control.Status // if the daemon has ended by itself, nobody knows what is left
	if e.Socket == "" {
		if err := daemonctl.UnmountUnknown(e); err != nil {
			return err
		}
		return c.unmounted(ctx, e, st)
	}
	if e.Running() {
		if err := e.Stuck(); err != nil {
			return err
		}
		err := e.Call(run, control.Request{Call: control.CallStop, Wait: c.Wait}, ctx.progress(e.Space), &st)
		if errors.Is(err, daemonctl.ErrNoAnswer) && ended(run, e, 2*time.Second) {
			err, st = nil, control.Status{}
		}
		if err != nil {
			return failed(run, e.Space, err)
		}
		if !ended(run, e, endWait) {
			return messages.StillRunning(e.Space, e.PID, true)
		}
	}
	if err := e.CleanUp(); err != nil {
		return err
	}
	if _, known := st.Pending.Known(); !known { // it has ended by itself, and has left a note
		if f, ok := folderOf(e); ok {
			st.Pending = lastStatus(f).Pending
			if f.Unsent == maybe.No {
				st.Pending = maybe.Exactly(0)
			}
		}
	}
	return c.unmounted(ctx, e, st)
}

// folderOf returns the folder that a daemon of the new format works with.
func folderOf(e *daemonctl.Entry) (localstate.Folder, bool) {
	state, err := daemonctl.StateDir()
	if err != nil {
		return localstate.Folder{}, false
	}
	folders, err := localstate.List(state)
	if err != nil {
		return localstate.Folder{}, false
	}
	for _, f := range folders {
		if f.Space == e.Space && f.ID() == e.Folder {
			return f, true
		}
	}
	return localstate.Folder{}, false
}

// unmounted says what is left.
func (c *UnmountCmd) unmounted(ctx *Context, e *daemonctl.Entry, st control.Status) error {
	if ctx.JSON {
		return ctx.printJSON(map[string]any{"unmounted": e.Space, "pending": st.Pending})
	}
	ctx.println("unmounted %s", e.Space)
	if left := messages.Waiting(st.Pending); e.Format == "" { // an old drive has no such upload
		ctx.println("%s", left)
	} else if left != "" {
		ctx.println("%s Mount the drive again to upload what is left: ospacefs mount %s", left, e.Space)
	} else {
		ctx.println("Everything is uploaded.")
	}
	return nil
}
