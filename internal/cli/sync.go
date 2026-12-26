package cli

import (
	"time"

	"github.com/tejaswankalluri/open-spacefs/internal/control"
	"github.com/tejaswankalluri/open-spacefs/internal/daemonctl"
	"github.com/tejaswankalluri/open-spacefs/internal/messages"
)

// SyncCmd waits until everything that was saved so far is uploaded.
type SyncCmd struct {
	Drive string        `arg:"" name:"space" help:"Space name or mountpoint directory"`
	Wait  time.Duration `name:"wait" default:"5m" help:"How long to wait at most"`
}

func (c *SyncCmd) Run(ctx *Context) error {
	if c.Wait <= 0 {
		return exitf(ExitUsage, "--wait must be more than 0")
	}
	e, err := daemonctl.FindByMountOrSpace(c.Drive)
	if err != nil {
		return notFound(err)
	}
	if e.Format == daemonctl.FormatOld {
		return messages.OnlyNew("sync", e.Space)
	}
	if !e.Running() {
		return exitf(ExitNotMounted, "not mounted: %s", e.Space)
	}
	run, stop := interruptible()
	defer stop()
	var st control.Status
	if err := e.Call(run, control.Request{Call: control.CallSync, Wait: c.Wait}, ctx.progress(e.Space), &st); err != nil {
		return failed(run, e.Space, err)
	}
	if !st.Pending.None() {
		return messages.NotUploaded(e.Space, st.Pending, st.Online)
	}
	if ctx.JSON {
		return ctx.printJSON(map[string]string{"uploaded": e.Space})
	}
	ctx.println("Everything is uploaded.")
	return nil
}
