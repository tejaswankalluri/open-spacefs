package cli

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"syscall"
	"time"

	"github.com/tejaswankalluri/open-spacefs/internal/control"
	"github.com/tejaswankalluri/open-spacefs/internal/daemonctl"
	"github.com/tejaswankalluri/open-spacefs/internal/ingest"
	"github.com/tejaswankalluri/open-spacefs/internal/localstate"
	"github.com/tejaswankalluri/open-spacefs/internal/maybe"
	"github.com/tejaswankalluri/open-spacefs/internal/messages"
)

// ChangesCmd is about changes that are kept on this computer and cannot be uploaded.
type ChangesCmd struct {
	List    ChangesListCmd    `cmd:"" help:"Show them, with the ID of each"`
	Save    ChangesSaveCmd    `cmd:"" help:"Save copies of the changed files into another folder"`
	Discard ChangesDiscardCmd `cmd:"" help:"Give changes up for good. This cannot be undone"`
}

// ChangesListCmd shows them. It also works while the space is not mounted.
type ChangesListCmd struct {
	Space string `arg:"" help:"Space name or mountpoint directory"`
}

// changesList is what --json has.
type changesList struct {
	Space   string `json:"space"`
	Mounted bool   `json:"mounted"`
	// At is when it was like this. While the space is not mounted that is its last end.
	At      time.Time        `json:"at"`
	Changes []control.Change `json:"changes"`
	// Pending is how many changes are not uploaded, also those that just wait. It is only
	// known while the space is not mounted; otherwise status has it.
	Pending maybe.Int `json:"pending"`
}

func (c *ChangesListCmd) Run(ctx *Context) error {
	e, err := changesOf(c.Space)
	if err != nil {
		return err
	}
	l := changesList{Space: c.Space, At: time.Now()}
	if e != nil {
		run, stop := interruptible()
		defer stop()
		l.Space, l.Mounted = e.Space, true
		if err := e.Call(run, control.Request{Call: control.CallChanges}, nil, &l.Changes); err != nil {
			return failed(run, e.Space, err)
		}
	} else if err := l.unmounted(ctx); err != nil {
		return err
	}
	if l.Changes == nil {
		l.Changes = []control.Change{}
	}
	if ctx.JSON {
		return ctx.printJSON(l)
	}
	l.print(ctx)
	return nil
}

// changesOf returns the daemon that has the space, or nil if none has it.
func changesOf(name string) (*daemonctl.Entry, error) {
	e, err := daemonctl.FindByMountOrSpace(name)
	switch {
	case errors.As(err, new(*messages.Error)): // nobody can tell
		return nil, err
	case err != nil:
		return nil, nil
	case e.Format == daemonctl.FormatOld:
		return nil, messages.OnlyNew("changes", e.Space)
	case !e.Running():
		return nil, nil
	}
	return e, nil
}

// unmounted reads what the last daemon has noted at its end.
func (l *changesList) unmounted(ctx *Context) error {
	if err := sanitizeSpace(l.Space); err != nil {
		return exitf(ExitNotMounted, "nothing is mounted at %s", l.Space)
	}
	cfg, err := loadEffective(ctx)
	if err != nil {
		return err
	}
	if err := requireStorage(cfg); err != nil {
		return err
	}
	state, err := daemonctl.StateDir()
	if err != nil {
		return err
	}
	all, err := localstate.List(state)
	if err != nil {
		return err
	}
	id := address(cfg, l.Space).ID()
	i := slices.IndexFunc(all, func(f localstate.Folder) bool { return f.ID() == id })
	if i < 0 {
		return fmt.Errorf("this computer knows nothing about a space %q of the new format", l.Space)
	}
	st := lastStatus(all[i])
	if !st.At.IsZero() {
		l.At = st.At
	}
	l.Pending = st.Pending
	switch {
	case st.Pending.None() || st.At.IsZero() && all[i].Unsent == maybe.No:
		l.Pending = maybe.Exactly(0)
	case st.Changes == nil: // the daemon was killed, or could not tell
		return exitf(ExitNotMounted, "%s is not mounted, and it is not known what its last mount has left. To see that, mount it: ospacefs mount %s", l.Space, l.Space)
	default:
		l.Changes = st.Changes
	}
	return nil
}

func (l *changesList) print(ctx *Context) {
	const at = "2 Jan 15:04"
	if !l.Mounted {
		ctx.println("%s is not mounted. This is what was known on %s.", l.Space, l.At.Local().Format(at))
	}
	if len(l.Changes) == 0 {
		ctx.println("There is no change of %s that cannot be uploaded.", l.Space)
		if !l.Mounted && !l.Pending.None() {
			ctx.println("%s To upload what is waiting, mount the space: ospacefs mount %s", messages.Waiting(l.Pending), l.Space)
		}
		return
	}
	ctx.println("%s of %s cannot be uploaded, and only this computer has what is in it:", count(int64(len(l.Changes)), "change"), l.Space)
	content := false
	for _, c := range l.Changes {
		content = content || c.HasContent
		ctx.println("\n  %s  %s", c.ID, changeText(c))
		ctx.println("    %s", c.Reason.Text)
		if len(c.With) > 0 {
			ctx.println("    It can only be given up together with: %s", strings.Join(c.With, " "))
		}
	}
	ctx.println("")
	if !l.Mounted {
		ctx.println("Mount the space to try the upload once more, to save copies, or to give changes up: ospacefs mount %s", l.Space)
		return
	}
	if content {
		ctx.println("To save copies of the files: ospacefs changes save %s FOLDER", l.Space)
	}
	ctx.println("To give a change up for good: ospacefs changes discard %s ID", l.Space)
	ctx.println("To try the upload once more, unmount the space and mount it again.")
}

// changeText names a change in one line.
func changeText(c control.Change) string {
	name := "a " + c.Type + " whose name is not known"
	if c.Path != "" {
		name = fmt.Sprintf("%q", c.Path)
		if c.Type != "file" {
			name += ", a " + c.Type
		}
	}
	what := map[string]string{"write": "changed", "setattr": "with new permissions or times", "rename": "renamed or moved", "remove": "deleted"}[c.Op]
	if c.New {
		what = "new"
	}
	if what != "" {
		name += ", " + what
	}
	if n, known := c.Size.Known(); known {
		name += ", " + bytesText(n)
	}
	if !c.At.IsZero() {
		name += ", last changed on " + c.At.Local().Format("2 Jan 2006 15:04")
	}
	return name
}

// ChangesSaveCmd writes copies. The changes stay in the list.
type ChangesSaveCmd struct {
	Space  string   `arg:"" help:"Space name or mountpoint directory"`
	Folder string   `arg:"" help:"An existing folder that is not in the space. Files in it are not replaced"`
	ID     []string `name:"id" help:"Only this change, by its ID from 'changes list'. Can be given several times"`
}

// savedChange is what --json has for each.
type savedChange struct {
	ID   string `json:"id"`
	Path string `json:"path"`
	control.Saved
}

// failedChange is one of which there is no copy.
type failedChange struct {
	ID    string           `json:"id"`
	Path  string           `json:"path"`
	Error messages.Message `json:"error"`
}

// Run saves all it can. It ends with an error if a copy is missing or not complete, so that
// a script does not go on and give the change up.
func (c *ChangesSaveCmd) Run(ctx *Context) error {
	e, all, err := mountedChanges(c.Space)
	if err != nil {
		return err
	}
	folder, err := outside(c.Folder, e)
	if err != nil {
		return err
	}
	if len(c.ID) > 0 {
		if all, err = named(e.Space, all, c.ID); err != nil {
			return err
		}
	}
	if i := slices.IndexFunc(all, func(c control.Change) bool { return !c.HasContent }); i >= 0 && len(c.ID) > 0 {
		return exitf(ExitUsage, "there is nothing to save of %s: %s. Nothing was saved", all[i].ID, changeText(all[i]))
	}
	saved, lost, whole := []savedChange{}, []failedChange{}, true
	run, stop := interruptible()
	defer stop()
	for _, ch := range all {
		if !ch.HasContent {
			continue
		}
		s := savedChange{ID: ch.ID, Path: ch.Path}
		if err := e.Call(run, control.Request{Call: control.CallSave, ID: ch.ID, Folder: folder}, nil, &s.Saved); err != nil {
			var said *messages.Error
			if !errors.As(err, &said) { // interrupted, or the daemon is gone
				err = failed(run, e.Space, err)
				if ctx.JSON && errors.As(err, &said) { // what was saved before is of interest too
					lost = append(lost, failedChange{ch.ID, ch.Path, said.Message})
					break
				}
				return err
			}
			lost = append(lost, failedChange{ch.ID, ch.Path, said.Message})
			if !ctx.JSON {
				ctx.println("NOT SAVED: %s\n  %s", changeText(ch), strings.ReplaceAll(said.String(), "\n", "\n  "))
			}
			continue
		}
		saved, whole = append(saved, s), whole && s.Complete
		if !ctx.JSON {
			s.print(ctx)
		}
	}
	bad := !whole || len(lost) > 0
	switch {
	case ctx.JSON:
		if err := ctx.printJSON(map[string]any{"space": e.Space, "saved": saved, "failed": lost}); err != nil || !bad {
			return err
		}
		return errSaid
	case bad:
		return exitf(ExitRuntime, "not everything could be saved completely, see above. The changes are still in the list: ospacefs changes list %s", e.Space)
	case len(saved) == 0:
		ctx.println("There is no file to save: no change of %s with content is waiting that cannot be uploaded.", e.Space)
	default:
		ctx.println("The changes are still in the list: ospacefs changes list %s", e.Space)
	}
	return nil
}

func (s *savedChange) print(ctx *Context) {
	name := "A file whose name is not known"
	if s.Path != "" {
		name = fmt.Sprintf("%q", s.Path)
	}
	ctx.println("%s was saved as %q", name, s.File)
	if s.Complete {
		return
	}
	if n, known := s.Missing.Known(); known {
		ctx.println("  NOT COMPLETE: only %s of %s could be read. The rest of the copy is zeros.", bytesText(s.Size-n), bytesText(s.Size))
	} else {
		ctx.println("  NOT COMPLETE: parts of it could not be read, and it is not known how much is missing or old. Where something is known to be missing, the copy has zeros.")
	}
	ctx.println("  What is missing: %q", s.List)
}

// mountedChanges asks the daemon for all.
func mountedChanges(name string) (*daemonctl.Entry, []control.Change, error) {
	e, err := changesOf(name)
	if err != nil {
		return nil, nil, err
	}
	if e == nil {
		return nil, nil, exitf(ExitNotMounted, "%s is not mounted, and that is needed for this. Mount it first: ospacefs mount %s", name, name)
	}
	run, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	var all []control.Change
	if err := e.Call(run, control.Request{Call: control.CallChanges}, nil, &all); err != nil {
		return nil, nil, failed(run, e.Space, err)
	}
	return e, all, nil
}

// named returns the changes with these IDs.
func named(space string, all []control.Change, ids []string) (out []control.Change, err error) {
	for _, id := range ids {
		i := slices.IndexFunc(all, func(c control.Change) bool { return c.ID == id })
		if i < 0 {
			return nil, explained(fmt.Errorf("%w: %q", ingest.ErrNoSuchChange, id), messages.About{Drive: space})
		}
		if !slices.ContainsFunc(out, func(c control.Change) bool { return c.ID == id }) {
			out = append(out, all[i])
		}
	}
	return out, nil
}

// outside returns the full path of a folder, which must not be in the space: the daemon
// would wait for itself, and the copy would be one more change.
func outside(folder string, e *daemonctl.Entry) (string, error) {
	folder, err := filepath.Abs(folder)
	if err != nil {
		return "", err
	}
	at, err := os.Stat(folder)
	switch {
	case errors.Is(err, os.ErrNotExist):
		return "", exitf(ExitUsage, "there is no folder %s. Make it first", folder)
	case err != nil:
		return "", err
	case !at.IsDir():
		return "", exitf(ExitUsage, "%s is not a folder", folder)
	}
	inside := exitf(ExitUsage, "%s is in the space %s itself. Take a folder outside of it", folder, e.Space)
	real, err := filepath.EvalSymlinks(folder)
	if err != nil {
		return "", err
	}
	top, err := filepath.EvalSymlinks(e.MountPoint)
	if errors.Is(err, os.ErrNotExist) { // unmounted, and somebody has deleted the folder
		return folder, nil
	}
	if err != nil {
		return "", err
	}
	// Also if it is unmounted already: with a file in it the next mount would fail.
	if rel, err := filepath.Rel(top, real); err != nil || rel == "." || filepath.IsLocal(rel) {
		return "", inside
	}
	// It can also be mounted at a second place.
	var dev [3]uint64
	for i, path := range []string{real, top, filepath.Dir(top)} {
		st, err := os.Stat(path)
		if err != nil {
			return "", err
		}
		sys, ok := st.Sys().(*syscall.Stat_t)
		if !ok {
			return "", inside
		}
		dev[i] = uint64(sys.Dev)
	}
	if mounted := dev[1] != dev[2]; mounted && dev[0] == dev[1] {
		return "", inside
	}
	return folder, nil
}

// ChangesDiscardCmd gives changes up. There is no way to name all of them at once.
type ChangesDiscardCmd struct {
	Space string   `arg:"" help:"Space name or mountpoint directory"`
	ID    []string `arg:"" help:"The IDs of the changes, from 'changes list'"`
	Yes   bool     `name:"yes" short:"y" help:"Do not ask"`
}

func (c *ChangesDiscardCmd) Run(ctx *Context) error {
	if !c.Yes && (ctx.JSON || !isTerminal(ctx.Stdin)) {
		return exitf(ExitUsage, "this gives changes up for good, and nobody can be asked here. If you are sure, add --yes. Nothing was given up")
	}
	e, all, err := mountedChanges(c.Space)
	if err != nil {
		return err
	}
	list, err := named(e.Space, all, c.ID)
	if err != nil {
		return err
	}
	for _, ch := range list {
		for _, id := range ch.With {
			if !slices.Contains(c.ID, id) {
				return explained(fmt.Errorf("%w: %s", ingest.ErrTied, id), messages.About{Drive: e.Space})
			}
		}
	}
	if !c.Yes {
		if err := c.sure(ctx, e.Space, list); err != nil {
			return err
		}
	}
	req := control.Request{Call: control.CallDiscard}
	for _, ch := range list {
		req.IDs = append(req.IDs, ch.ID)
	}
	run, stop := interruptible()
	defer stop()
	if err := e.Call(run, req, nil, &struct{}{}); err != nil {
		return failed(run, e.Space, err)
	}
	if ctx.JSON {
		return ctx.printJSON(map[string]any{"space": e.Space, "discarded": req.IDs})
	}
	for _, ch := range list {
		ctx.println("Given up: %s", changeText(ch))
	}
	return nil
}

func (c *ChangesDiscardCmd) sure(ctx *Context, space string, list []control.Change) error {
	fmt.Fprintln(ctx.Stderr, "This gives up for good, and it cannot be undone:")
	missing := false
	for _, ch := range list {
		then := "Afterwards it is as in the bucket, without this change."
		if ch.New {
			then = "Afterwards it is gone: the bucket does not have it."
		}
		fmt.Fprintf(ctx.Stderr, "  %s\n    %s\n", changeText(ch), then)
		if !ch.HasContent {
			continue
		}
		if st, err := os.Stat(ch.Copy); ch.Copy != "" && err == nil && st.Mode().IsRegular() {
			fmt.Fprintf(ctx.Stderr, "    A complete copy was saved as %q\n", ch.Copy)
			continue
		}
		missing = true
		fmt.Fprintln(ctx.Stderr, "    NO COMPLETE COPY of it is known that was saved with 'ospacefs changes save' since the space was mounted.")
	}
	if missing {
		fmt.Fprintf(ctx.Stderr, "To save what there is, answer n and run this first: ospacefs changes save %s FOLDER\n", space)
	}
	fmt.Fprintf(ctx.Stderr, "Give up %s of %s? [y/N] ", count(int64(len(list)), "change"), space)
	line, _ := bufio.NewReader(ctx.Stdin).ReadString('\n')
	if a := strings.ToLower(strings.TrimSpace(line)); a != "y" && a != "yes" {
		return exitf(ExitRuntime, "Nothing was given up.")
	}
	return nil
}
