package cli

import (
	"cmp"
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
	ents, _, err := daemonctl.ListEntries()
	if err != nil {
		return nil, err
	}
	running := map[string]bool{}
	for _, e := range ents {
		running[e.Space] = e.Running()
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
		n, dir, err := pipeline.Left(cfg.Cache.Dir, s, running[s])
		if err != nil {
			return nil, err
		}
		if n > 0 {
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
	var res unmounted
	count := func() (n int) {
		cfg, err := loadEffective(ctx)
		if err == nil {
			res.dir = pipeline.UnsavedDir(cfg.Cache.Dir, e.Space)
			n, err = pipeline.Unsaved(cfg.Cache.Dir, e.Space)
		}
		res.err = cmp.Or(res.err, err)
		return n
	}
	before := count()
	if !e.Running() {
		if err := daemonctl.Unmount(e); err != nil {
			return err
		}
		sayUnsaved(ctx, e.Space) // what it has left
		return c.done(ctx, e, unmounted{})
	}
	left, err := c.awaitUploads(ctx, e)
	if err != nil {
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
	if left != nil && !e.Running() { // or it takes care of them when it ends
		res.pending = *left
	}
	stop := daemonctl.Unmount
	if c.Force {
		stop = daemonctl.UnmountNow
	}
	if err := stop(e); err != nil {
		return err
	}
	res.kept = count() - before
	return c.done(ctx, e, res)
}

// unmounted is what is known about the changes after an unmount.
type unmounted struct {
	dir     string           // for files that did not get into the bucket
	kept    int              // how many went there now
	err     error            // why that is not known
	pending pipeline.Pending // was left when the daemon ended by itself
}

// done tells the result. It is no success if changes did not get into the bucket, or if
// nobody knows, except that --force allows them in the folder.
func (c *UnmountCmd) done(ctx *Context, e *daemonctl.Entry, res unmounted) error {
	out := map[string]any{"unmounted": e.Space}
	text := "unmounted " + e.Space
	if res.err != nil {
		return fmt.Errorf("%s, but cannot tell whether there are files that did not get into the bucket. They would be in the folder unsaved of the cache: %w", text, res.err)
	}
	if res.kept > 0 {
		text += fmt.Sprintf(". %s did not get into the bucket: %s", files(res.kept), res.dir)
		out["unsaved"] = unsavedRow{e.Space, res.kept, res.dir}
	}
	if res.pending.Files > res.kept {
		text += fmt.Sprintf(". But its daemon had ended before everything was uploaded, and changes of these files may be lost:\n%s", namesText(&res.pending))
		rows, _ := unsavedFiles(ctx, e.Space)
		for _, r := range rows {
			if r.Dir != res.dir {
				text += fmt.Sprintf("Parts of them may be in %s. The next mount puts those into %s\n", r.Dir, res.dir)
			}
		}
		return fmt.Errorf("%sThe log: ospacefs logs %s", text, e.Space)
	}
	if res.kept > 0 && !c.Force {
		return errors.New(text)
	}
	if ctx.JSON {
		return ctx.printJSON(out)
	}
	ctx.println("%s", text)
	return nil
}

// awaitUploads returns when nothing is left, or with --force, or when the daemon has ended.
// left is its last answer.
func (c *UnmountCmd) awaitUploads(ctx *Context, e *daemonctl.Entry) (left *pipeline.Pending, err error) {
	began := time.Now()
	said, saidAt := "", time.Time{}
	for ; ; time.Sleep(200 * time.Millisecond) {
		p, err := e.Pending()
		switch {
		case err != nil && !e.Running():
			return left, nil // it has ended by itself
		case err != nil && c.Force:
			return left, nil // it saves what it has when it ends
		case err != nil && time.Since(began) < daemonctl.Patience:
			continue
		case err != nil:
			return nil, fmt.Errorf("the daemon of %s does not say what is not uploaded, so nothing was unmounted: %w. Its log: ospacefs logs %s. To end it anyway: ospacefs unmount %s --force", e.Space, err, e.Space, e.Space)
		case p == nil:
			fmt.Fprintf(ctx.Stderr, "the daemon of %s is of an older version and cannot say whether everything is uploaded. When it ends, it goes on uploading for 15 seconds at most\n", e.Space)
			return p, nil
		case p.Files == 0:
			return p, nil
		}
		left = p
		what := fmt.Sprintf("%s (%s)", files(p.Files), bytesText(p.Bytes))
		if c.Force {
			fmt.Fprintf(ctx.Stderr, "not uploaded: %s\n%s", what, namesText(p))
			return p, nil
		}
		if p.Stalled(began, daemonctl.Patience) {
			why := "A program may still be writing"
			if p.Error != "" {
				why = "The last error: " + p.Error
			}
			return nil, fmt.Errorf("%s of %s not uploaded, and there was no progress for %s. %s\n%sNothing was unmounted, and the upload goes on. To unmount anyway, and keep these files in a folder on this computer: ospacefs unmount %s --force",
				what, e.Space, daemonctl.Patience, why, namesText(p), e.Space)
		}
		if what != said && time.Since(saidAt) >= time.Second {
			fmt.Fprintf(ctx.Stderr, "uploading, %s left\n", what)
			said, saidAt = what, time.Now()
		}
	}
}
