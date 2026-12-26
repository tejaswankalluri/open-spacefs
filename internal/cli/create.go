package cli

import (
	"regexp"
	"runtime"

	"github.com/tejaswankalluri/open-spacefs/internal/daemonctl"
	"github.com/tejaswankalluri/open-spacefs/internal/localstate"
	"github.com/tejaswankalluri/open-spacefs/internal/maybe"
	"github.com/tejaswankalluri/open-spacefs/internal/messages"
	"github.com/tejaswankalluri/open-spacefs/internal/spaces"
	"github.com/tejaswankalluri/open-spacefs/internal/store"
)

// CreateCmd makes a drive of the new format. It can be repeated after an interruption.
type CreateCmd struct {
	Drive string `arg:"" name:"space" help:"Name of the new space: a-z, 0-9 and -"`
}

var driveName = regexp.MustCompile(`^[a-z0-9]([a-z0-9-]{0,61}[a-z0-9])?$`)

var goos = runtime.GOOS // tests change it

func (c *CreateCmd) Run(ctx *Context) error {
	if !driveName.MatchString(c.Drive) {
		return &ExitError{ExitUsage, messages.BadName(c.Drive)}
	}
	if goos != "linux" {
		return messages.NoMac(c.Drive)
	}
	cfg, err := loadEffective(ctx)
	if err != nil {
		return err
	}
	if err := requireStorage(cfg); err != nil {
		return err
	}
	// An empty drive of the old format leaves nothing in the bucket, but it may be about
	// to save files.
	if e, err := daemonctl.LoadEntry(c.Drive); err != nil {
		return err
	} else if e != nil && e.Format != daemonctl.FormatNew && e.Running() {
		return messages.MountedOld(c.Drive)
	}
	state, err := daemonctl.StateDir()
	if err != nil {
		return err
	}
	b, err := store.OpenS3(cfg.Storage)
	if err != nil {
		return err
	}
	defer b.Close()
	run, stop := interruptible()
	defer stop()

	where := address(cfg, c.Drive)
	about := messages.About{
		Drive: c.Drive, Pending: maybe.Exactly(0),
		NeverUsed: localstate.Used(localstate.Dir(state, where)) == maybe.No,
	}
	info, err := parts.detect(run, b, state, where)
	if err != nil {
		return explained(err, about)
	}
	if no := messages.ForKind(info, true); no != nil {
		return no
	}
	there := info.Kind == spaces.V3
	if !there {
		if info, err = parts.create(run, b, c.Drive); err != nil {
			return explained(err, about)
		}
		if no := messages.ForKind(info, true); no != nil {
			return no
		}
		if info.Kind != spaces.V3 {
			return messages.ForKind(spaces.Info{Name: c.Drive, Kind: spaces.Begun}, false)
		}
	}
	switch {
	case ctx.JSON && there:
		return ctx.printJSON(map[string]string{"exists": c.Drive, "about": messages.Limits(c.Drive)})
	case ctx.JSON:
		return ctx.printJSON(map[string]string{"created": c.Drive, "about": messages.Limits(c.Drive)})
	case there: // perhaps from a create whose answer was lost, so this is no failure
		ctx.println("%s", messages.ExistsEmpty(c.Drive))
	default:
		ctx.println("%s", messages.Created(c.Drive))
	}
	return nil
}
