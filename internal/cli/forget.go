package cli

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"github.com/tejaswankalluri/open-spacefs/internal/control"
	"github.com/tejaswankalluri/open-spacefs/internal/daemonctl"
	"github.com/tejaswankalluri/open-spacefs/internal/localstate"
	"github.com/tejaswankalluri/open-spacefs/internal/maybe"
	"github.com/tejaswankalluri/open-spacefs/internal/messages"
)

// ForgetCmd removes what this computer knows about a drive. The drive itself stays. It
// deletes nothing that may be only here.
type ForgetCmd struct {
	Drive    string `arg:"" name:"space" help:"Space name"`
	KeepCopy bool   `name:"keep-copy" help:"Delete nothing, but put it aside. Also with changes that are not uploaded"`
	Folder   string `name:"folder" help:"Which one, if there are spaces of this name in several buckets"`
}

func (c *ForgetCmd) Run(ctx *Context) error {
	if err := sanitizeSpace(c.Drive); err != nil {
		return exitf(ExitUsage, "%v", err)
	}
	state, err := daemonctl.StateDir()
	if err != nil {
		return err
	}
	f, err := c.find(state)
	if err != nil {
		return err
	}
	last := lastStatus(f)
	var moved string
	mounted, err := daemonctl.WhileUnmounted(context.Background(), c.Drive, func() error {
		lock, err := parts.lock(f.Dir)
		if err != nil {
			return explained(err, messages.About{Drive: c.Drive, Pending: last.Pending})
		}
		defer lock.Close()
		moved, err = localstate.Forget(state, f.Dir, c.KeepCopy)
		return err
	})
	switch {
	case mounted:
		if e, err := daemonctl.LoadEntry(c.Drive); err == nil && e != nil {
			if err := e.Stuck(); err != nil {
				return err
			}
			if e.Finishing() {
				return messages.Finishing(c.Drive)
			}
		}
		return exitf(ExitAlreadyMounted, "%s is mounted. Unmount it first: ospacefs unmount %s", c.Drive, c.Drive)
	case errors.Is(err, localstate.ErrNewer):
		return explained(err, messages.About{Drive: c.Drive})
	case errors.Is(err, localstate.ErrUnsent):
		return messages.Unsent(c.Drive, last.Pending)
	case err != nil && moved != "":
		return fmt.Errorf("what this computer had of %s is in %s now, but a power cut could undo that: %w", c.Drive, moved, err)
	case err != nil:
		return explained(err, messages.About{Drive: c.Drive})
	case ctx.JSON:
		return ctx.printJSON(map[string]string{"forgotten": c.Drive, "moved_to": moved})
	case moved != "":
		ctx.println("This computer has forgotten %s. What it had of it is in %s", c.Drive, moved)
	default:
		ctx.println("This computer has forgotten %s. The space itself is still in the bucket.", c.Drive)
	}
	return nil
}

func (c *ForgetCmd) find(state string) (localstate.Folder, error) {
	all, err := localstate.List(state)
	if err != nil {
		return localstate.Folder{}, err
	}
	var found []localstate.Folder
	var names strings.Builder
	for _, f := range all {
		if f.Space == c.Drive && (c.Folder == "" || c.Folder == f.ID()) {
			found = append(found, f)
			fmt.Fprintf(&names, "\n  --folder %s  %s %s %s", f.ID(), f.Endpoint, f.Bucket, f.Prefix)
		}
	}
	switch len(found) {
	case 0:
		return localstate.Folder{}, fmt.Errorf("this computer knows nothing about a space %q of the new format", c.Drive)
	case 1:
		return found[0], nil
	}
	return localstate.Folder{}, exitf(ExitUsage, "there are several spaces with the name %q. Say which one:%s", c.Drive, names.String())
}

// lastStatus is what the last daemon has said when it ended. It may know nothing.
func lastStatus(f localstate.Folder) control.Status {
	var st control.Status
	if localstate.Read(f.Dir, localstate.StatusFile, &st) != nil {
		return control.Status{}
	}
	if f.Unsent != maybe.No && st.Pending.None() { // a later daemon did not get to its end
		st.Pending = maybe.Int{}
	}
	return st
}
