package cli

// What status shows only for drives of the new format.

import (
	"context"
	"fmt"
	"maps"
	"slices"
	"strings"
	"time"

	"github.com/tejaswankalluri/open-spacefs/internal/control"
	"github.com/tejaswankalluri/open-spacefs/internal/daemonctl"
	"github.com/tejaswankalluri/open-spacefs/internal/localstate"
	"github.com/tejaswankalluri/open-spacefs/internal/maybe"
	"github.com/tejaswankalluri/open-spacefs/internal/messages"
)

// waitingRow is a drive of the new format that is not mounted, while this computer may
// have changes for it. Nothing mounts it by itself after a restart, so this is the only
// sign.
type waitingRow struct {
	Space   string    `json:"space"`
	Folder  string    `json:"folder"`
	Pending maybe.Int `json:"pending"`
}

// ask gets the status of the daemon.
func (r *statusRow) ask(e *daemonctl.Entry) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	var st control.Status
	if err := e.Call(ctx, control.Request{Call: control.CallStatus}, nil, &st); err != nil {
		r.Error = err.Error()
		return
	}
	r.Status = &st
}

func (c *StatusCmd) waiting(mounted map[string]bool) (out []waitingRow, err error) {
	state, err := daemonctl.StateDir()
	if err != nil {
		return nil, err
	}
	folders, err := localstate.List(state)
	if err != nil {
		return nil, err
	}
	for _, f := range folders {
		if f.Unsent == maybe.No || mounted[f.Space] || c.Space != "" && f.Space != c.Space {
			continue
		}
		out = append(out, waitingRow{f.Space, f.ID(), lastStatus(f).Pending})
	}
	return out, nil
}

// printNew shows a drive of the new format. What the daemon does not say is shown as not
// known, and never left out.
func (c *StatusCmd) printNew(ctx *Context, r statusRow) {
	ctx.println("%s  %s  new format", r.Space, r.MountPoint)
	st := r.Status
	switch {
	case !*r.Alive:
		ctx.println("  Its ospacefsd has ended. %s To mount it again: ospacefs mount %s", messages.Waiting(maybe.Int{}), r.Space)
		return
	case st == nil:
		ctx.println("  Its ospacefsd does not answer: %s", r.Error)
		return
	}
	if !st.Online {
		ctx.println("  The bucket cannot be reached")
	}
	switch n, known := st.Pending.Known(); {
	case !known:
		ctx.println("  Uploading: not known how much is left")
	case n == 0:
		ctx.println("  Everything is uploaded")
	case st.Oldest.IsZero():
		ctx.println("  Uploading: %s", count(n, "change"))
	default:
		ctx.println("  Uploading: %s, oldest %s ago", count(n, "change"), rough(time.Since(st.Oldest)))
	}
	for _, m := range st.NeedsYou {
		ctx.println("  Needs you: %s", strings.ReplaceAll(m.String(), "\n", "\n    "))
	}
	if st.Looked.IsZero() {
		ctx.println("  Not checked yet whether anything needs you")
	}
	for _, ev := range st.Events {
		ctx.println("  %s  %s: %s", ev.At.Local().Format("2 Jan 15:04"), ev.Path, ev.Message.Text)
	}
	if bytes, known := storedBytes(st); known {
		ctx.println("  Storage: %.1f GB, seen %s", float64(bytes)/1e9, st.Stored.At.Local().Format("2 Jan 15:04"))
	} else {
		ctx.println("  Storage: not known yet")
	}
	if c.Details {
		for _, k := range slices.Sorted(maps.Keys(st.Details)) {
			ctx.println("    %s: %v", k, st.Details[k])
		}
	}
}

func storedBytes(st *control.Status) (int64, bool) {
	if st.Stored == nil {
		return 0, false
	}
	return st.Stored.Bytes.Known()
}

func rough(d time.Duration) string {
	switch {
	case d < 2*time.Minute:
		return fmt.Sprintf("%d s", max(0, int(d.Seconds())))
	case d < 2*time.Hour:
		return fmt.Sprintf("%d min", int(d.Minutes()))
	case d < 48*time.Hour:
		return fmt.Sprintf("%d hours", int(d.Hours()))
	}
	return fmt.Sprintf("%d days", int(d.Hours()/24))
}
