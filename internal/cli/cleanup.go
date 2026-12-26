package cli

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/tejaswankalluri/open-spacefs/internal/checkpoint"
	"github.com/tejaswankalluri/open-spacefs/internal/collector"
	"github.com/tejaswankalluri/open-spacefs/internal/config"
	"github.com/tejaswankalluri/open-spacefs/internal/control"
	"github.com/tejaswankalluri/open-spacefs/internal/daemonctl"
	"github.com/tejaswankalluri/open-spacefs/internal/localstate"
	"github.com/tejaswankalluri/open-spacefs/internal/maybe"
	"github.com/tejaswankalluri/open-spacefs/internal/messages"
	"github.com/tejaswankalluri/open-spacefs/internal/metalog"
	"github.com/tejaswankalluri/open-spacefs/internal/spaces"
	"github.com/tejaswankalluri/open-spacefs/internal/store"
)

// CleanupCmd says what of a drive in the bucket is not needed any more. It writes nothing,
// neither there nor here, and the drive need not be mounted. If it is, its daemon makes a
// checkpoint first, as until then all that was deleted counts as used.
type CleanupCmd struct {
	Drive string `arg:"" name:"space" help:"Space name"`

	On         bool   `name:"on" xor:"do" help:"From now on, delete files from the bucket about 16 days after you delete them, while the space is mounted here"`
	Off        bool   `name:"off" xor:"do" help:"Delete nothing any more. This is how each space begins"`
	Now        bool   `name:"now" xor:"do" help:"Once, delete now what has been left over for about 4 days or longer. The cleanup must be on"`
	Yes        bool   `name:"yes" short:"y" help:"With --now: do not ask"`
	Take       bool   `name:"take" xor:"do" help:"Do it on this computer from now on, and not on another one"`
	Seen       string `name:"seen" xor:"do" placeholder:"ID" help:"Do not show this message of the cleanup in status any more, and none before it"`
	ClearAlarm string `name:"clear-alarm" xor:"do" placeholder:"ID" help:"Allow the cleanup again that was stopped because something was wrong"`
}

// Help is what "ospacefs cleanup --help" shows below the summary.
func (c *CleanupCmd) Help() string {
	return `Without an option it only looks, and deletes nothing.

If the space is mounted and there were changes, the space first writes its new list of files
into the bucket. Without that, files that you have just deleted would still count as used.

If your file manager has a trash, files in it are still in the space. Empty it first.`
}

// r2Free is what Cloudflare R2 stores for free, all buckets of an account together.
const r2Free = 10e9

// room is where the space of a drive goes. All parts together are Total.
type room struct {
	Drive string    `json:"space"`
	Time  time.Time `json:"time"` // by the clock of the storage service

	Total int64 `json:"total_bytes"`
	Used  int64 `json:"used_bytes"` // by files
	// Unneeded is in packs that nothing needs any more. HalfEmpty is not needed either, but
	// it is in packs with something that is.
	Unneeded  int64 `json:"unneeded_bytes"`
	HalfEmpty int64 `json:"half_empty_bytes"`
	// Unknown is in packs that no list names: of an upload that has ended in the middle, or
	// of one that is still going on.
	Unknown int64 `json:"unknown_bytes"`
	Lists   int64 `json:"lists_bytes"` // which files there are; the content of small ones can be in them
	// OldLists is what no list needs of the packs that the lists are in. A later checkpoint
	// makes it go, but only once there is more than that of the lists and 8 MiB.
	OldLists int64 `json:"old_lists_bytes"`
	// Log is the log of changes, with the content of small files in it. OldLog is the part
	// of it that the last checkpoint has made superfluous.
	Log    int64 `json:"log_bytes"`
	OldLog int64 `json:"old_log_bytes"`

	// Late: there are changes after the last checkpoint. What they have replaced or deleted
	// counts as used until the next one. Since is when the last one was made.
	Late    bool             `json:"recent_deletions_count_as_used"`
	Since   time.Time        `json:"counted_as_used_since,omitzero"`
	Foreign int              `json:"foreign_objects"` // among the packs, but not from ospacefs
	Deletes bool             `json:"deletes"`         // whether this computer deletes what is left over
	Cleanup *control.Cleanup `json:"cleanup"`
	R2Free  int64            `json:"r2_free_bytes"`

	hint string // what helps if it is Late
}

func (c *CleanupCmd) Run(ctx *Context) (err error) {
	if err := sanitizeSpace(c.Drive); err != nil {
		return exitf(ExitUsage, "%v", err)
	}
	if c.Yes && !c.Now {
		return exitf(ExitUsage, "--yes goes only with --now")
	}
	if c.On || c.Off || c.Now || c.Take || c.Seen != "" || c.ClearAlarm != "" {
		return c.change(ctx)
	}
	cfg, err := loadEffective(ctx)
	if err != nil {
		return err
	}
	if err := requireStorage(cfg); err != nil {
		return err
	}
	b, err := store.OpenS3(cfg.Storage)
	if err != nil {
		return err
	}
	defer b.Close()
	run, stop := interruptible()
	defer stop()
	defer func() {
		if err != nil && run.Err() != nil {
			err = exitf(ExitRuntime, "Stopped. Nothing was deleted.")
		}
	}()
	if !ctx.JSON {
		fmt.Fprintf(ctx.Stderr, "%s: reading what is in the bucket\n", c.Drive)
	}
	about, err := c.isNew(run, cfg, b)
	if err != nil {
		return err
	}
	where := address(cfg, c.Drive)
	hint, err := c.refresh(run, where)
	if err != nil {
		return explained(err, about)
	}
	r, err := look(run, checkpoint.Store{Backend: b, Space: c.Drive})
	var damage *collector.DamageError
	switch {
	case errors.Is(err, metalog.ErrRootChanged) && run.Err() == nil:
		return messages.StillChanging(c.Drive)
	case errors.As(err, &damage):
		return &messages.Error{Message: messages.DataMissing(damage, about)}
	case err != nil:
		return explained(err, about)
	}
	r.Cleanup = c.state(run, where)
	r.Deletes = r.Cleanup.On
	if ctx.JSON {
		return ctx.printJSON(r)
	}
	r.hint = hint
	r.print(ctx)
	return nil
}

// isNew returns an error if there is no drive of the new format.
func (c *CleanupCmd) isNew(ctx context.Context, cfg *config.Config, b store.Backend) (messages.About, error) {
	about := messages.About{Drive: c.Drive}
	state, err := daemonctl.StateDir()
	if err != nil {
		return about, err
	}
	where := address(cfg, c.Drive)
	about.NeverUsed = localstate.Used(localstate.Dir(state, where)) == maybe.No
	ctx, cancel := context.WithTimeout(ctx, verifyWait)
	defer cancel()
	info, err := parts.detect(ctx, b, state, where)
	if err != nil {
		return about, explained(err, about)
	}
	if no := messages.ForKind(info, false); no != nil {
		return about, no
	}
	switch info.Kind {
	case spaces.V3:
		return about, nil
	case spaces.None:
		return about, messages.NoDrive(c.Drive, cfg.Storage.Bucket)
	}
	return about, messages.OnlyNew("cleanup", c.Drive)
}

// refresh asks the daemon for a checkpoint, if the drive is mounted. That it cannot have
// one is no error: hint says what the user can do then. An error means only that the user
// has interrupted it.
func (c *CleanupCmd) refresh(ctx context.Context, where localstate.Address) (hint string, err error) {
	const again = "Run this again in a few minutes to see it."
	ents, _, err := daemonctl.ListEntries()
	if err != nil {
		return again, nil
	}
	if e := mounted(ents, where); e != nil {
		var made control.Checkpoint
		var said *messages.Error
		err := e.Call(ctx, control.Request{Call: control.CallCheckpoint}, nil, &made)
		switch {
		case ctx.Err() != nil:
			return "", ctx.Err()
		case errors.As(err, &said):
			return "The mounted space could not write its new list of files: " + said.String(), nil
		case err != nil:
			return "The mounted space did not answer. " + again, nil
		case made.Wait > 0:
			return fmt.Sprintf("Run this again in %s to see it.", rough(made.Wait+time.Second)), nil
		}
		return again, nil // somebody uses it right now
	}
	return "To see it, mount the space and run this again: ospacefs mount " + c.Drive, nil
}

// look reads the drive. If it gets a new checkpoint meanwhile, look begins again.
func look(ctx context.Context, st checkpoint.Store) (*room, error) {
	var plan *collector.Plan
	var err error
	for range 3 {
		if plan, _, err = collector.Sweep(ctx, collector.Config{Store: st}, nil); !errors.Is(err, metalog.ErrRootChanged) {
			break
		}
	}
	if err != nil {
		return nil, err
	}
	r := roomOf(plan)
	if err := r.addLog(ctx, st, plan.Checkpoint); err != nil {
		return nil, err
	}
	if r.Late {
		r.Since = lastCheckpoint(ctx, st)
	}
	return r, nil
}

// lastCheckpoint returns when it was made, or zero if there is none or it cannot be read.
func lastCheckpoint(ctx context.Context, st checkpoint.Store) time.Time {
	root, err := metalog.LoadRoot(ctx, st.Backend, st.Space)
	if err != nil {
		return time.Time{}
	}
	r, err := checkpoint.OpenReader(ctx, st, root, 0)
	if err != nil {
		return time.Time{}
	}
	return r.Created().UTC()
}

// addLog adds the segments. Those before the one of the checkpoint are not needed.
func (r *room) addLog(ctx context.Context, st checkpoint.Store, checkpoint uint64) error {
	const page = 1000
	needed := metalog.SegmentKey(st.Space, checkpoint)
	for after := ""; ; {
		objs, err := st.Backend.ListAfter(ctx, metalog.LogPrefix(st.Space), after, page)
		if err != nil {
			return err
		}
		for _, o := range objs {
			after = o.Key
			r.Total += o.Size
			if o.Key < needed {
				r.OldLog += o.Size
			} else {
				r.Log += o.Size
			}
		}
		if len(objs) < page {
			return nil
		}
	}
}

// roomOf adds up what a sweep has found.
func roomOf(p *collector.Plan) *room {
	r := &room{
		Drive: p.Space, Time: p.Time.UTC(), Total: p.Total, Used: p.Blocks,
		Late: p.End.Seq > p.Checkpoint, Foreign: len(p.Foreign), R2Free: r2Free,
	}
	for _, x := range p.Packs {
		switch {
		case !x.Object:
		case x.Reason == collector.Used, x.Reason == collector.Stuck:
			r.Used += x.Live
			r.HalfEmpty += x.Size - x.Live
		case x.Reason == collector.Own:
			r.Lists += x.Live
			r.OldLists += x.Size - x.Live
		case x.Reason == collector.Unnamed:
			r.Unknown += x.Size
		default:
			r.Unneeded += x.Size
		}
	}
	return r
}

func (r *room) print(ctx *Context) {
	used, half, lists, oldLists := r.Used, r.HalfEmpty, r.Lists, r.OldLists
	// Each pack has a few bytes more than its files.
	few := max(1e6, r.Total/100)
	if half < few {
		used, half = used+half, 0
	}
	if oldLists < few {
		lists, oldLists = lists+oldLists, 0
	}
	if r.Total == 0 {
		ctx.println("%s is empty and takes nothing in the bucket. What is not uploaded yet is not counted.", r.Drive)
		return
	}
	ctx.println("%s takes %s in the bucket:\n", r.Drive, bytesText(r.Total))
	line := func(n int64, text string) {
		if n > 0 {
			ctx.println("  %9s  %s", bytesText(n), text)
		}
	}
	since := ""
	if !r.Since.IsZero() {
		since = " since " + r.Since.Local().Format("2 Jan 15:04")
	}
	if r.Late {
		line(used, "used by files, or by files that were deleted or changed"+since)
	} else {
		line(used, "used by files")
	}
	line(r.Unneeded, "left over from deleted and changed files, and from older lists")
	line(half, "left over too, but stored together with something that is still used")
	line(r.Unknown, "from uploads that were interrupted, or that are still going on")
	line(r.OldLog, "left over from the log of changes, which has earlier versions of small files in it")
	line(r.Log, "log of the latest changes, with small files in it")
	line(oldLists, "left over in the lists of files. It goes once there is more of it")
	line(lists, "lists of files, with some small files in them")
	ctx.println("")
	if r.Late {
		if since == "" {
			since = " so far"
		}
		ctx.println("What was deleted or changed%s still counts as used here. %s\n", since, r.hint)
	}
	ctx.println("What is not uploaded yet is not counted.")
	if r.Foreign > 0 {
		ctx.println("Not counted, as not from ospacefs: %s in the folder of the space.", count(int64(r.Foreign), "object"))
	}
	if r.Cleanup.On {
		ctx.println("Cleanup of the bucket: %s", cleanupText(r.Cleanup, true))
	} else {
		ctx.println("Nothing of this is deleted from the bucket, as the cleanup is off. To switch it on: ospacefs cleanup %s --on", r.Drive)
	}
	ctx.println("\n%s", r.free())
}

// free compares the drive with what is free on R2.
func (r *room) free() string {
	const others = "Your other spaces and buckets there count too. Other services have other limits."
	if r.Total > r.R2Free {
		return fmt.Sprintf("On Cloudflare R2, %s are free. This space alone takes up more than that, so it costs money there. %s", bytesText(r.R2Free), others)
	}
	percent := "less than 1 %"
	if n := r.Total * 100 / r.R2Free; n > 0 {
		percent = fmt.Sprintf("%d %%", n)
	}
	return fmt.Sprintf("On Cloudflare R2, %s are free. This space takes %s of that. %s", bytesText(r.R2Free), percent, others)
}
