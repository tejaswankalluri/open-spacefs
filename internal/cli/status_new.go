package cli

// What status shows only for drives of the new format.

import (
	"context"
	"fmt"
	"maps"
	"slices"
	"strconv"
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
	Bucket  string    `json:"bucket,omitempty"`
	Pending maybe.Int `json:"pending"`
	Text    string    `json:"text"` // the same in words

	other bool // another drive of the same name is mounted
}

func (w waitingRow) print(ctx *Context) {
	ctx.println("%s  not mounted. %s", w.Space, messages.Waiting(w.Pending))
	if !w.other {
		ctx.println("  To upload them: ospacefs mount %s", w.Space)
		return
	}
	where := "the folder " + w.Folder
	if w.Bucket != "" {
		where += ", for the bucket " + w.Bucket
	}
	ctx.println("  What is mounted as %s now is another space. These changes are in %s.", w.Space, where)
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

func (c *StatusCmd) waiting(ents []daemonctl.Entry, damaged map[string]error) (out []waitingRow, err error) {
	state, err := daemonctl.StateDir()
	if err != nil {
		return nil, err
	}
	folders, err := localstate.List(state)
	if err != nil {
		return nil, err
	}
	for _, f := range folders {
		if f.Unsent == maybe.No || damaged[f.Space] != nil || c.Space != "" && f.Space != c.Space {
			continue
		}
		mounted, other := inUse(ents, f)
		if !mounted {
			left := lastStatus(f).Pending
			out = append(out, waitingRow{f.Space, f.ID(), f.Bucket, left, messages.Waiting(left), other})
		}
	}
	return out, nil
}

// inUse reports whether a daemon has the folder, or may have it. If not, other says that
// another drive of the same name is mounted: one from another bucket, or an old one.
func inUse(ents []daemonctl.Entry, f localstate.Folder) (mounted, other bool) {
	for _, e := range ents {
		if e.Space != f.Space || !e.Running() {
			continue
		}
		if e.Format != daemonctl.FormatOld && (e.Folder == "" || e.Folder == f.ID()) {
			return true, false
		}
		other = true
	}
	return false, other
}

// printNew shows a drive of the new format. left is what a daemon that has ended may have
// left. If it matters that something is not known, it says so.
func (c *StatusCmd) printNew(ctx *Context, r statusRow, left *waitingRow) {
	ctx.println("%s  %s  new format", r.Space, r.MountPoint)
	st := r.Status
	switch {
	case !*r.Alive:
		text := "Its ospacefsd has ended."
		if left != nil {
			text += " " + messages.Waiting(left.Pending)
		}
		ctx.println("  %s To mount it again: ospacefs mount %s", text, r.Space)
		return
	case st == nil:
		ctx.println("  Its ospacefsd does not answer: %s", r.Error)
		return
	}
	if r.Finishing {
		ctx.println("  Unmounted. Its ospacefsd ends when everything is uploaded, or when the time for that is over")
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
		ctx.println("  Storage: %s, seen %s", bytesText(bytes), st.Stored.At.Local().Format("2 Jan 15:04"))
	}
	if st.Cleanup != nil {
		ctx.println("  Cleanup of the bucket: %s", cleanupText(st.Cleanup, false))
	}
	if c.Details {
		for _, k := range slices.Sorted(maps.Keys(st.Details)) {
			ctx.println("    %s: %s", k, value(st.Details[k]))
		}
	}
}

// value writes numbers in full. JSON has made a float64 of each.
func value(v any) string {
	if f, ok := v.(float64); ok {
		return strconv.FormatFloat(f, 'f', -1, 64)
	}
	return fmt.Sprint(v)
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
