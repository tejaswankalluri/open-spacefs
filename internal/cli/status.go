package cli

import (
	"fmt"
	"maps"
	"slices"
	"strings"

	"github.com/tejaswankalluri/open-spacefs/internal/admin"
	"github.com/tejaswankalluri/open-spacefs/internal/control"
	"github.com/tejaswankalluri/open-spacefs/internal/daemonctl"
)

// StatusCmd shows mounted spaces and live cache stats.
type StatusCmd struct {
	Space   string `arg:"" optional:"" help:"Limit to one space"`
	Details bool   `name:"details" help:"New format: also show technical values"`
}

type statusRow struct {
	Space      string          `json:"space"`
	PID        int             `json:"pid"`
	Alive      *bool           `json:"alive"` // null if nobody knows
	MountPoint string          `json:"mountpoint"`
	AdminAddr  string          `json:"admin_addr,omitempty"`
	LogPath    string          `json:"log_path,omitempty"`
	Daemon     *admin.Snapshot `json:"daemon,omitempty"`
	Error      string          `json:"error,omitempty"`

	Format string          `json:"format,omitempty"`
	Status *control.Status `json:"status,omitempty"` // only of the new format

	// Finishing: it is unmounted, but the daemon still uploads what is left.
	Finishing bool `json:"finishing,omitempty"`

	folder string // of the entry
}

func (c *StatusCmd) Run(ctx *Context) error {
	_ = daemonctl.ScrubStale()
	ents, damaged, err := daemonctl.ListEntries()
	if err != nil {
		return err
	}
	if err := damaged[c.Space]; err != nil {
		return err
	}
	var rows []statusRow
	for _, space := range slices.Sorted(maps.Keys(damaged)) {
		if c.Space == "" {
			rows = append(rows, statusRow{Space: space, Error: damaged[space].Error()})
		}
	}
	for _, e := range ents {
		if c.Space != "" && e.Space != c.Space {
			continue
		}
		alive := e.Running()
		row := statusRow{
			Space:      e.Space,
			PID:        e.PID,
			Alive:      &alive,
			MountPoint: e.MountPoint,
			AdminAddr:  e.AdminAddr,
			LogPath:    e.LogPath,
			Format:     e.Format,
			folder:     e.Folder,
		}
		if alive && e.Socket != "" {
			row.ask(&e)
			row.Finishing = e.Finishing()
		} else if alive && e.AdminAddr != "" {
			var snap admin.Snapshot
			if err := daemonctl.FetchStatus(e.AdminAddr, &snap); err != nil {
				row.Error = err.Error()
			} else {
				row.Daemon = &snap
			}
		}
		rows = append(rows, row)
	}
	unsaved, err := unsavedFiles(ctx, c.Space)
	if err != nil { // the rest is of use without it
		fmt.Fprintf(ctx.Stderr, "cannot tell whether there are files that did not get into the bucket: %v\n", err)
	}
	waiting, err := c.waiting(ents, damaged)
	if err != nil {
		return err
	}
	if c.Space != "" && len(rows)+len(waiting) == 0 {
		for _, r := range unsaved {
			fmt.Fprintln(ctx.Stderr, r)
		}
		return exitf(ExitNotMounted, "not mounted: %s", c.Space)
	}
	if ctx.JSON {
		out := map[string]any{"mounts": rows}
		if len(unsaved) > 0 {
			out["unsaved"] = unsaved
		}
		if len(waiting) > 0 {
			out["waiting"] = waiting
		}
		return ctx.printJSON(out)
	}
	if len(rows)+len(waiting) == 0 {
		ctx.println("no mounts")
	}
	for _, r := range rows {
		if r.Alive == nil {
			ctx.println("%s  unknown: %s", r.Space, r.Error)
			continue
		}
		if r.Format == daemonctl.FormatNew {
			// One that has ended may have left changes. That is one drive, so one entry.
			var left *waitingRow
			if i := slices.IndexFunc(waiting, func(w waitingRow) bool { return w.Space == r.Space && w.Folder == r.folder && !w.other }); i >= 0 && !*r.Alive {
				w := waiting[i]
				left, waiting = &w, slices.Delete(waiting, i, i+1)
			}
			c.printNew(ctx, r, left)
			continue
		}
		alive := "dead"
		if *r.Alive {
			alive = "alive"
		}
		line := fmtStatus(r.Space, r.PID, alive, r.MountPoint)
		if r.Daemon != nil {
			cs := r.Daemon.Cache
			line += fmtStatusCache(cs.Hits, cs.Misses, cs.BytesUsed, cs.Budget) + pendingText(r.Daemon.Pending)
		}
		if r.Error != "" {
			line += " err=" + r.Error
		}
		ctx.println("%s", line)
	}
	for _, r := range unsaved {
		ctx.println("%s", r)
	}
	for _, w := range waiting {
		w.print(ctx)
	}
	return nil
}

func fmtStatus(space string, pid int, alive, mp string) string {
	var b strings.Builder
	b.WriteString(space)
	b.WriteString("  pid=")
	b.WriteString(itoa(pid))
	b.WriteString("  ")
	b.WriteString(alive)
	b.WriteString("  ")
	b.WriteString(mp)
	return b.String()
}

func fmtStatusCache(hits, misses, used, budget int64) string {
	return "  cache hits=" + itoa64(hits) + " misses=" + itoa64(misses) +
		" used=" + itoa64(used) + "/" + itoa64(budget)
}

func itoa(n int) string {
	return itoa64(int64(n))
}

func itoa64(n int64) string {
	if n == 0 {
		return "0"
	}
	var neg bool
	if n < 0 {
		neg = true
		n = -n
	}
	var buf [20]byte
	i := len(buf)
	for n > 0 {
		i--
		buf[i] = byte('0' + n%10)
		n /= 10
	}
	if neg {
		i--
		buf[i] = '-'
	}
	return string(buf[i:])
}
