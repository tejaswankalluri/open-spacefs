package cli

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/tejaswankalluri/open-spacefs/internal/checkpoint"
	"github.com/tejaswankalluri/open-spacefs/internal/collector"
	"github.com/tejaswankalluri/open-spacefs/internal/config"
	"github.com/tejaswankalluri/open-spacefs/internal/daemonctl"
	"github.com/tejaswankalluri/open-spacefs/internal/localstate"
	"github.com/tejaswankalluri/open-spacefs/internal/maybe"
	"github.com/tejaswankalluri/open-spacefs/internal/messages"
	"github.com/tejaswankalluri/open-spacefs/internal/metalog"
	"github.com/tejaswankalluri/open-spacefs/internal/spaces"
	"github.com/tejaswankalluri/open-spacefs/internal/store"
)

// CleanupCmd says what of a drive in the bucket is not needed any more. It writes nothing,
// neither there nor here, and the drive need not be mounted.
type CleanupCmd struct {
	Drive string `arg:"" help:"Drive name"`
}

// Help is what "ospacefs cleanup --help" shows below the summary.
func (c *CleanupCmd) Help() string {
	return `It only looks, and changes nothing. This version cannot delete what is left over yet.`
}

// r2Free is what Cloudflare R2 stores for free, all buckets of an account together.
const r2Free = 10e9

// room is where the space of a drive goes. All parts together are Total.
type room struct {
	Drive string    `json:"drive"`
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
	Lists   int64 `json:"lists_bytes"` // which files there are, and the log of changes

	// Late: there are changes after the last checkpoint. What they have replaced or deleted
	// counts as used until the next one.
	Late    bool  `json:"recent_deletions_count_as_used"`
	Foreign int   `json:"foreign_objects"` // among the packs, but not from ospacefs
	Deletes bool  `json:"deletes"`         // whether this version would delete anything
	R2Free  int64 `json:"r2_free_bytes"`
}

func (c *CleanupCmd) Run(ctx *Context) error {
	if err := sanitizeSpace(c.Drive); err != nil {
		return exitf(ExitUsage, "%v", err)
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
	about, err := c.isNew(run, cfg, b)
	if err != nil {
		return err
	}
	if !ctx.JSON {
		fmt.Fprintf(ctx.Stderr, "%s: reading what is in the bucket\n", c.Drive)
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
	case ctx.JSON:
		return ctx.printJSON(r)
	}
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
	log, err := size(ctx, st.Backend, metalog.LogPrefix(st.Space))
	if err != nil {
		return nil, err
	}
	return roomOf(plan, log), nil
}

func size(ctx context.Context, b store.Backend, prefix string) (sum int64, err error) {
	const page = 1000
	for after := ""; ; {
		objs, err := b.ListAfter(ctx, prefix, after, page)
		if err != nil {
			return 0, err
		}
		for _, o := range objs {
			sum += o.Size
			after = o.Key
		}
		if len(objs) < page {
			return sum, nil
		}
	}
}

// roomOf adds up what a sweep has found. log is the size of the segments.
func roomOf(p *collector.Plan, log int64) *room {
	r := &room{
		Drive: p.Space, Time: p.Time.UTC(), Total: p.Total + log, Used: p.Blocks, Lists: log,
		Late: p.End.Seq > p.Checkpoint, Foreign: len(p.Foreign), R2Free: r2Free,
	}
	for _, x := range p.Packs {
		switch {
		case !x.Object:
		case x.Reason == collector.Used, x.Reason == collector.Stuck:
			r.Used += x.Live
			r.HalfEmpty += x.Size - x.Live
		case x.Reason == collector.Own:
			r.Lists += x.Size
		case x.Reason == collector.Unnamed:
			r.Unknown += x.Size
		default:
			r.Unneeded += x.Size
		}
	}
	return r
}

func (r *room) print(ctx *Context) {
	used, half := r.Used, r.HalfEmpty
	// Each pack has a few bytes more than its files.
	if half < max(1e6, r.Total/100) {
		used, half = used+half, 0
	}
	ctx.println("%s takes %s in the bucket:\n", r.Drive, bytesText(r.Total))
	line := func(n int64, text string) {
		if n > 0 {
			ctx.println("  %9s  %s", bytesText(n), text)
		}
	}
	line(used, "used by files")
	line(r.Unneeded, "left over from deleted and changed files, and from older lists")
	line(half, "left over too, but stored together with something that is still used")
	line(r.Unknown, "from uploads that were interrupted, or that are still going on")
	line(r.Lists, "lists of files and changes")
	ctx.println("")
	if r.Late {
		ctx.println("What was deleted or changed lately may still count as used here.")
	}
	ctx.println("What is not uploaded yet is not counted.")
	if r.Foreign > 0 {
		ctx.println("%s in the folder of the drive are not from ospacefs. They are not counted.", count(int64(r.Foreign), "object"))
	}
	ctx.println("This version of ospacefs only shows this. It does not delete anything from the bucket yet.")
	ctx.println("\n%s", r.free())
}

// free compares the drive with what is free on R2.
func (r *room) free() string {
	const others = "Your other drives and buckets there count too. Other services have other limits."
	if r.Total > r.R2Free {
		return fmt.Sprintf("On Cloudflare R2, %s are free. This drive alone takes more than that, so it costs money there. %s", bytesText(r.R2Free), others)
	}
	percent := "less than 1 %"
	if n := r.Total * 100 / r.R2Free; n > 0 {
		percent = fmt.Sprintf("%d %%", n)
	}
	return fmt.Sprintf("On Cloudflare R2, %s are free. This drive takes %s of that. %s", bytesText(r.R2Free), percent, others)
}
