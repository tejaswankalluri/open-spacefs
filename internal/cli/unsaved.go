package cli

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"syscall"
	"time"

	"github.com/tejaswankalluri/open-spacefs/internal/daemonctl"
	"github.com/tejaswankalluri/open-spacefs/internal/pipeline"
)

// Changes of old drives that are not uploaded, or never were.

// unsavedRow is a folder with files that did not get into the bucket.
type unsavedRow struct {
	Space string `json:"space"`
	Files int    `json:"files"`
	Dir   string `json:"dir"`
}

func (r unsavedRow) String() string {
	return fmt.Sprintf("%s  %s that did not get into the bucket: %s", r.Space, files(r.Files), r.Dir)
}

// unsavedFiles returns the folders of one space, or of all if space is empty.
func unsavedFiles(ctx *Context, space string) ([]unsavedRow, error) {
	cfg, err := loadEffective(ctx)
	if err != nil {
		return nil, err
	}
	spaces := []string{space}
	if space == "" {
		spaces = nil
		for _, name := range []string{"unsaved", "staging/spaces"} {
			dirs, err := os.ReadDir(filepath.Join(cfg.Cache.Dir, name))
			if err != nil && !errors.Is(err, os.ErrNotExist) && !errors.Is(err, syscall.ENOTDIR) {
				return nil, err
			}
			for _, d := range dirs {
				spaces = append(spaces, d.Name())
			}
		}
		slices.Sort(spaces)
		spaces = slices.Compact(spaces)
	}
	var rows []unsavedRow
	for _, s := range spaces {
		n, err := pipeline.Unsaved(cfg.Cache.Dir, s)
		if err != nil {
			return nil, err
		}
		if n > 0 {
			rows = append(rows, unsavedRow{s, n, pipeline.UnsavedDir(cfg.Cache.Dir, s)})
		}
		if n, dir := pipeline.Aside(cfg.Cache.Dir, s); n > 0 {
			rows = append(rows, unsavedRow{s, n, dir})
		}
	}
	return rows, nil
}

// sayUnsaved prints where such files are, for commands that do something else.
func sayUnsaved(ctx *Context, space string) {
	rows, err := unsavedFiles(ctx, space)
	if err != nil {
		fmt.Fprintf(ctx.Stderr, "cannot tell whether there are files that did not get into the bucket: %v\n", err)
	}
	for _, r := range rows {
		fmt.Fprintln(ctx.Stderr, r)
	}
}

func files(n int) string {
	if n == 1 {
		return "1 file"
	}
	return fmt.Sprintf("%d files", n)
}

func bytesText(n int64) string {
	v, unit := float64(n), 0
	for ; v >= 1000 && unit < 4; unit++ {
		v /= 1000
	}
	if unit == 0 {
		return fmt.Sprintf("%d B", n)
	}
	return fmt.Sprintf("%.1f %cB", v, " kMGT"[unit])
}

// pendingText is for the line of status.
func pendingText(p *pipeline.Pending) string {
	if p == nil || p.Files == 0 {
		return ""
	}
	text := fmt.Sprintf("  not uploaded: %s, %s", files(p.Files), bytesText(p.Bytes))
	if len(p.Names) > 0 {
		text += fmt.Sprintf(", the oldest for %s: %s", time.Since(p.Oldest).Round(time.Second), p.Names[0])
	}
	if p.Error != "" {
		text += " (last error: " + p.Error + ")"
	}
	return text
}

// namesText lists the files, one in a line.
func namesText(p *pipeline.Pending) string {
	const most = 20
	var b strings.Builder
	for i, name := range p.Names {
		if i == most {
			break
		}
		fmt.Fprintf(&b, "  %s\n", name)
	}
	if more := p.Files - min(len(p.Names), most); more > 0 {
		fmt.Fprintf(&b, "  and %d more\n", more)
	}
	return b.String()
}

// unmountOld waits until everything is uploaded, then detaches the drive, and then ends
// the daemon. If an upload makes no progress, or a program uses the drive, it fails and
// the drive stays as it is.
func (c *UnmountCmd) unmountOld(ctx *Context, e *daemonctl.Entry) error {
	count := func() (n int) {
		rows, _ := unsavedFiles(ctx, e.Space)
		for _, r := range rows {
			n += r.Files
		}
		return n
	}
	before := count()
	if !e.Running() {
		if err := daemonctl.Unmount(e); err != nil {
			return err
		}
		return c.done(ctx, e, 0)
	}
	if err := c.awaitUploads(ctx, e); err != nil {
		return err
	}
	if daemonctl.IsMountPoint(e.MountPoint) {
		err := daemonctl.Detach(e.MountPoint)
		if errors.Is(err, daemonctl.ErrInUse) {
			return fmt.Errorf("a program still has a file or folder in %s open, so nothing was unmounted. Close it and try again", e.MountPoint)
		}
		if err != nil {
			return fmt.Errorf("cannot unmount %s, so the daemon goes on: %w", e.MountPoint, err)
		}
	}
	stop := daemonctl.Unmount
	if c.Force {
		stop = daemonctl.UnmountNow
	}
	if err := stop(e); err != nil {
		return err
	}
	return c.done(ctx, e, count()-before)
}

// done tells the result. kept is how many files went into the folder.
func (c *UnmountCmd) done(ctx *Context, e *daemonctl.Entry, kept int) error {
	out := map[string]any{"unmounted": e.Space}
	text := "unmounted " + e.Space
	if kept > 0 {
		rows, err := unsavedFiles(ctx, e.Space)
		if err != nil {
			return err
		}
		text += fmt.Sprintf(". %s did not get into the bucket: %s", files(kept), rows[0].Dir)
		if !c.Force {
			return errors.New(text)
		}
		out["unsaved"] = unsavedRow{e.Space, kept, rows[0].Dir}
	}
	if ctx.JSON {
		return ctx.printJSON(out)
	}
	ctx.println("%s", text)
	return nil
}

// awaitUploads returns nil when nothing is left, or with --force.
func (c *UnmountCmd) awaitUploads(ctx *Context, e *daemonctl.Entry) error {
	began := time.Now()
	said, saidAt := "", time.Time{}
	for ; ; time.Sleep(200 * time.Millisecond) {
		p, err := e.Pending()
		switch {
		case err != nil && !e.Running():
			return nil // it has ended by itself
		case err != nil && c.Force:
			return nil // it saves what it has when it ends
		case err != nil && time.Since(began) < daemonctl.Patience:
			continue
		case err != nil:
			return fmt.Errorf("the daemon of %s does not say what is not uploaded, so nothing was unmounted: %w. Its log: ospacefs logs %s. To end it anyway: ospacefs unmount %s --force", e.Space, err, e.Space, e.Space)
		case p == nil:
			fmt.Fprintf(ctx.Stderr, "the daemon of %s is of an older version and cannot say whether everything is uploaded. When it ends, it goes on uploading for 15 seconds at most\n", e.Space)
			return nil
		case p.Files == 0:
			return nil
		}
		left := fmt.Sprintf("%s (%s)", files(p.Files), bytesText(p.Bytes))
		if c.Force {
			fmt.Fprintf(ctx.Stderr, "not uploaded: %s\n%s", left, namesText(p))
			return nil
		}
		if p.Stalled(began, daemonctl.Patience) {
			why := "A program may still be writing"
			if p.Error != "" {
				why = "The last error: " + p.Error
			}
			return fmt.Errorf("%s of %s not uploaded, and there was no progress for %s. %s\n%sNothing was unmounted, and the upload goes on. To unmount anyway, and keep these files in a folder on this computer: ospacefs unmount %s --force",
				left, e.Space, daemonctl.Patience, why, namesText(p), e.Space)
		}
		if left != said && time.Since(saidAt) >= time.Second {
			fmt.Fprintf(ctx.Stderr, "uploading, %s left\n", left)
			said, saidAt = left, time.Now()
		}
	}
}
