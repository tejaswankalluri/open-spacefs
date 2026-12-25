package daemonmain

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"runtime"
	"syscall"
	"time"

	"github.com/tejaswankalluri/open-spacefs/internal/config"
	"github.com/tejaswankalluri/open-spacefs/internal/daemon"
	"github.com/tejaswankalluri/open-spacefs/internal/daemonctl"
	"github.com/tejaswankalluri/open-spacefs/internal/localstate"
	"github.com/tejaswankalluri/open-spacefs/internal/maybe"
	"github.com/tejaswankalluri/open-spacefs/internal/messages"
	"github.com/tejaswankalluri/open-spacefs/internal/pipeline"
	"github.com/tejaswankalluri/open-spacefs/internal/spaces"
	"github.com/tejaswankalluri/open-spacefs/internal/store"
	"github.com/tejaswankalluri/open-spacefs/internal/vfs"
)

// How long to wait for the bucket to say which format a drive has. One that this computer
// has used in the new format can be mounted without.
const (
	detectWait     = 45 * time.Second // below control.Silence
	detectWaitUsed = 10 * time.Second
)

// runNew runs the daemon for a drive of the new format. It reports false if the drive has
// the old one, and has said nothing on the start pipe then: that is how ospacefs knows.
func runNew(ctx context.Context, start *daemon.Start, cfg *config.Config, l *slog.Logger, o vfs.Options, admin string) (done bool, err error) {
	if cfg.Storage.Endpoint == "" || cfg.Storage.Bucket == "" || cfg.Storage.AccessKeyID == "" {
		return false, nil // the old way has the words for it
	}
	signals := make(chan os.Signal, 2)
	signal.Notify(signals, os.Interrupt, syscall.SIGTERM)
	fail := func(m messages.Message) (bool, error) {
		start.Fail(m)
		return true, &messages.Error{Message: m}
	}
	state, err := daemonctl.StateDir()
	if err != nil {
		return true, err
	}
	b, err := store.OpenS3(cfg.Storage)
	if err != nil {
		return true, err
	}
	s := cfg.Storage
	where := localstate.Address{Endpoint: s.Endpoint, Bucket: s.Bucket, Prefix: s.Prefix, Space: o.Space}
	used := localstate.Used(localstate.Dir(state, where))
	wait := detectWait
	if used != maybe.No {
		wait = detectWaitUsed
	}
	dctx, cancel := context.WithTimeout(ctx, wait)
	defer cancel()
	info, err := spaces.Detect(dctx, b, state, where)
	switch {
	case ctx.Err() != nil:
		err = ctx.Err()
	case err != nil && info.UsedHere == maybe.Yes:
		l.Warn("the bucket does not say what the space is, but this computer knows", "err", err)
		err = nil
		info.Kind = spaces.V3
	}
	if err != nil {
		b.Close()
		return fail(messages.Explain(err, messages.About{Drive: o.Space, NeverUsed: used == maybe.No}))
	}
	if no := messages.ForKind(info, false); no != nil {
		b.Close()
		return fail(no.Message)
	}
	if info.Kind == spaces.None && runtime.GOOS == "linux" { // a Mac has only old drives
		// An old drive that never uploaded anything looks the same. What it has left after a
		// crash is taken care of by the old way alone.
		left, dir, err := pipeline.Left(cfg.Cache.Dir, o.Space, false)
		if err != nil {
			b.Close()
			return true, fmt.Errorf("cannot tell whether there are files of an old space in %s: %w", dir, err)
		}
		if left == 0 {
			b.Close()
			return fail(messages.NoDrive(o.Space, s.Bucket).Message)
		}
	}
	if info.Kind != spaces.V3 {
		signal.Stop(signals)
		return false, b.Close()
	}
	if runtime.GOOS != "linux" {
		b.Close()
		return fail(messages.NoMac(o.Space).Message)
	}
	return true, daemon.Run(daemon.Options{
		Config: cfg, Space: o.Space, MountPoint: o.MountPoint, AdminAddr: admin, Version: version, State: state,
		Backend: b, Start: start, Log: l, Signals: signals,
	})
}
