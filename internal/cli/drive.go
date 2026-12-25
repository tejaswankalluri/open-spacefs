package cli

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/tejaswankalluri/open-spacefs/internal/config"
	"github.com/tejaswankalluri/open-spacefs/internal/control"
	"github.com/tejaswankalluri/open-spacefs/internal/localstate"
	"github.com/tejaswankalluri/open-spacefs/internal/maybe"
	"github.com/tejaswankalluri/open-spacefs/internal/messages"
	"github.com/tejaswankalluri/open-spacefs/internal/spaces"
	"github.com/tejaswankalluri/open-spacefs/internal/store"
)

// This file has what the commands for drives of the new format share.

// parts are what the commands use of other packages. The tests put fakes here.
var parts = struct {
	detect func(ctx context.Context, b store.Backend, state string, a localstate.Address) (spaces.Info, error)
	// create returns what there is then. That can be something else than a new drive, if an
	// old version saved files under the name at the same time.
	create func(ctx context.Context, b store.Backend, space string) (spaces.Info, error)
	// lock locks the folder of a drive, or fails if somebody else works on it.
	lock func(dir string) (io.Closer, error)
}{
	detect: spaces.Detect,
	create: spaces.Create,
	lock: func(dir string) (io.Closer, error) {
		h, err := localstate.Lock(dir)
		if err != nil {
			return nil, err // not a nil *Held in an io.Closer
		}
		return h, nil
	},
}

func address(cfg *config.Config, space string) localstate.Address {
	s := cfg.Storage
	return localstate.Address{Endpoint: s.Endpoint, Bucket: s.Bucket, Prefix: s.Prefix, Space: space}
}

// explained turns an error into one for people.
func explained(err error, about messages.About) error {
	if err == nil {
		return nil
	}
	return &messages.Error{Message: messages.Explain(err, about)}
}

// interruptible ends with Ctrl-C.
func interruptible() (context.Context, context.CancelFunc) {
	return signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
}

var phases = map[string]string{
	control.PhaseOpen:    "reading what this computer knows",
	control.PhaseCatchUp: "reading what is new in the bucket",
	control.PhaseVerify:  "comparing with the old files",
	control.PhaseMount:   "mounting",
	control.PhaseUpload:  "uploading",
	control.PhaseStop:    "waiting for ospacefsd to stop",
}

// progress shows on Stderr what the daemon of a drive does. A phase is named once, and
// its numbers every few seconds.
func (c *Context) progress(space string) func(control.Progress) {
	const every = 5 * time.Second
	var last control.Progress
	var at time.Time
	return func(p control.Progress) {
		if c.JSON || p.Phase == "" || p.Phase == last.Phase && (p == last || time.Since(at) < every) {
			return
		}
		last, at = p, time.Now()
		text := phases[p.Phase]
		if text == "" {
			text = p.Phase
		}
		switch {
		case p.Phase == control.PhaseUpload && p.Total > 0:
			text += ", " + count(p.Total-p.Done, "change") + " left"
		case p.Total > 0:
			text += fmt.Sprintf(", %d of %d", p.Done, p.Total)
		}
		fmt.Fprintf(c.Stderr, "%s: %s\n", space, text)
	}
}

func count(n int64, what string) string {
	if n == 1 {
		return "1 " + what
	}
	return fmt.Sprintf("%d %ss", n, what)
}

// failed gives an error of a call to a daemon a text.
func failed(ctx context.Context, space string, err error) error {
	var said *messages.Error
	switch {
	case errors.As(err, &said):
		return err
	case ctx.Err() != nil:
		return explained(ctx.Err(), messages.About{Drive: space, Pending: maybe.Int{}})
	}
	return messages.NoAnswer(space, err)
}
