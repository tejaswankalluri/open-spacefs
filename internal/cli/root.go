// Package cli implements the Kong-driven ospacefs command surface (ADR-018).
package cli

import (
	"errors"
	"fmt"
	"io"
	"os"

	"github.com/alecthomas/kong"

	"github.com/tejaswankalluri/open-spacefs/internal/messages"
)

// Exit codes (ADR-018).
const (
	ExitOK             = 0
	ExitRuntime        = 1
	ExitUsage          = 2
	ExitNotConfigured  = 3
	ExitNotMounted     = 4
	ExitAlreadyMounted = 5
	ExitDaemonFailed   = 6
)

// ExitError carries a process exit code.
type ExitError struct {
	Code int
	Err  error
}

func (e *ExitError) Error() string {
	if e.Err == nil {
		return fmt.Sprintf("exit %d", e.Code)
	}
	return e.Err.Error()
}

func (e *ExitError) Unwrap() error { return e.Err }

// errSaid ends a command with ExitRuntime if its output says all, also for --json.
var errSaid = &ExitError{Code: ExitRuntime}

func exitf(code int, format string, args ...any) error {
	return &ExitError{Code: code, Err: fmt.Errorf(format, args...)}
}

// Globals shared across commands.
type Globals struct {
	JSON       bool   `name:"json" help:"Machine-readable JSON output"`
	ConfigFile string `name:"config" help:"Path to config.yaml (default: user config)" type:"path"`
}

// Root is the Kong CLI root.
type Root struct {
	Globals

	ShowVersion kong.VersionFlag `name:"version" help:"Print version"`

	Setup   SetupCmd   `cmd:"" help:"Ask for the bucket and its access key, and save them"`
	Config  ConfigCmd  `cmd:"" help:"Get/set persisted configuration"`
	Spaces  SpacesCmd  `cmd:"" help:"Discover spaces in the configured bucket"`
	Mount   MountCmd   `cmd:"" help:"Mount a space"`
	Unmount UnmountCmd `cmd:"" help:"Unmount and stop the daemon"`
	Logs    LogsCmd    `cmd:"" help:"Tail daemon logs"`
	Status  StatusCmd  `cmd:"" help:"Mounted spaces and cache stats"`
	Cache   CacheCmd   `cmd:"" help:"Cache clear / stats"`
	Create  CreateCmd  `cmd:"" help:"Make a space of the new format"`
	Sync    SyncCmd    `cmd:"" help:"Wait until everything is uploaded"`
	Cleanup CleanupCmd `cmd:"" help:"Show what a space takes in the bucket, and delete what is left over if you want"`
	Changes ChangesCmd `cmd:"" help:"Changes that cannot be uploaded: show them, save copies, or give them up"`
	Forget  ForgetCmd  `cmd:"" help:"Remove what this computer knows about a space"`

	Version VersionCmd `cmd:"" help:"Print version"`
}

// Version is set by main via ldflags / SetVersion.
var Version = "dev"

// SetVersion updates the reported version string.
func SetVersion(v string) { Version = v }

// Context is passed to Kong Run methods.
type Context struct {
	*Globals
	Stdin  *os.File
	Stdout io.Writer
	Stderr io.Writer
}

// Run parses args and executes. Returns a process exit code.
func Run(args []string, stdout, stderr io.Writer) int {
	var root Root
	parser, err := kong.New(&root,
		kong.Name("ospacefs"),
		kong.Description("Open-SpaceFS control CLI — configure the storage, list spaces and mount them."),
		kong.UsageOnError(),
		kong.ConfigureHelp(kong.HelpOptions{Compact: true}),
		kong.Vars{"version": "ospacefs " + Version}, // for the flag
		kong.Writers(stdout, stderr),
	)
	if err != nil {
		fmt.Fprintf(stderr, "ospacefs: %v\n", err)
		return ExitRuntime
	}
	kctx, err := parser.Parse(args)
	if err != nil {
		fmt.Fprintf(stderr, "ospacefs: %v\n", err)
		return ExitUsage
	}
	ctx := &Context{Globals: &root.Globals, Stdin: os.Stdin, Stdout: stdout, Stderr: stderr}
	if err := kctx.Run(ctx); err != nil {
		var said *messages.Error
		if ctx.JSON && !errors.Is(err, errSaid) {
			m := messages.Message{Code: "failed", Text: err.Error()}
			if errors.As(err, &said) {
				m = said.Message
			}
			_ = ctx.printJSON(map[string]any{"error": m})
		}
		var ee *ExitError
		if errors.As(err, &ee) { // kong wraps what a command returns
			if ee.Err != nil {
				fmt.Fprintf(stderr, "ospacefs: %v\n", ee.Err)
			}
			return ee.Code
		}
		fmt.Fprintf(stderr, "ospacefs: %v\n", err)
		return ExitRuntime
	}
	return ExitOK
}

// Main is the process entry used by cmd/ospacefs.
func Main() {
	os.Exit(Run(os.Args[1:], os.Stdout, os.Stderr))
}
