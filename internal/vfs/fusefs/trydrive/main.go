// Command trydrive mounts a storage v3 drive, to try it before the daemon can
// (T6-16). It runs in the foreground until Ctrl-C.
//
//	go run ./internal/vfs/fusefs/trydrive -memory -at ~/v3test
//	go run ./internal/vfs/fusefs/trydrive -space v3test -create -at ~/v3test
//
// The first keeps everything in memory, and all of it is gone at the end. The second
// uses the bucket of the normal configuration. It refuses a space that has files of
// the present format, so take a new name.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"path/filepath"
	"regexp"
	"slices"
	"syscall"
	"time"

	"github.com/tejaswankalluri/open-spacefs/internal/config"
	"github.com/tejaswankalluri/open-spacefs/internal/drive"
	"github.com/tejaswankalluri/open-spacefs/internal/importer"
	"github.com/tejaswankalluri/open-spacefs/internal/ingest"
	"github.com/tejaswankalluri/open-spacefs/internal/metalog"
	"github.com/tejaswankalluri/open-spacefs/internal/store"
	"github.com/tejaswankalluri/open-spacefs/internal/vfs/fusefs"
)

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, "trydrive:", err)
		os.Exit(1)
	}
}

func run() error {
	space := flag.String("space", "", "name of the space")
	at := flag.String("at", "", "folder to mount at")
	create := flag.Bool("create", false, "make the space if it is new")
	memory := flag.Bool("memory", false, "keep everything in memory instead of the bucket")
	cfgPath := flag.String("config", "", "configuration file (default: the one of ospacefs)")
	state := flag.String("state", "", "folder for local state (default: ~/.local/state/ospacefs-v3/<space>)")
	verbose := flag.Bool("v", false, "log more")
	flag.Parse()
	if *at == "" {
		return errors.New("-at is missing")
	}
	level := slog.LevelInfo
	if *verbose {
		level = slog.LevelDebug
	}
	l := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: level}))
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	var b store.Backend = store.NewMemory()
	if *memory {
		dir, err := os.MkdirTemp("", "trydrive-*")
		if err != nil {
			return err
		}
		defer os.RemoveAll(dir)
		*space, *state, *create = "memory", dir, true
	} else {
		if !regexp.MustCompile(`^[a-z0-9][a-z0-9-]{0,62}$`).MatchString(*space) {
			return errors.New("-space needs a name of a-z, 0-9 and -")
		}
		cfg, err := config.LoadEffective(*cfgPath)
		if err != nil {
			return err
		}
		if b, err = store.OpenS3(cfg.Storage); err != nil {
			return err
		}
		for _, p := range []string{"files/", "blocks/"} {
			old, err := b.ListAfter(ctx, "spaces/"+*space+"/"+p, "", 2)
			if err != nil {
				return err
			}
			if slices.ContainsFunc(old, func(o store.ObjectInfo) bool { return o.Key != importer.FenceKey(*space) }) {
				return fmt.Errorf("space %q has files of the present format, take another name", *space)
			}
		}
		if *state == "" {
			home, err := os.UserHomeDir()
			if err != nil {
				return err
			}
			*state = filepath.Join(home, ".local", "state", "ospacefs-v3", *space)
		}
	}
	defer b.Close()
	if err := os.MkdirAll(*at, 0o755); err != nil {
		return err
	}
	if *create {
		if err := makeSpace(ctx, b, *space); err != nil {
			return err
		}
	}
	host, _ := os.Hostname()
	fs := fusefs.New(fusefs.Options{Logger: l})
	d, err := drive.Open(ctx, drive.Config{
		Backend: b, Space: *space, Host: host, Dir: *state, Logger: l, OnChange: fs.Changed, Admit: admit,
		OnEvent: func(e ingest.Event) {
			l.Warn("a change went elsewhere", "kind", e.Kind.String(), "op", e.Op, "name", e.Name, "err", e.Err)
		},
	})
	if err != nil {
		return err
	}
	m, err := fs.Mount(*at, d)
	if err == nil {
		l.Info("mounted, Ctrl-C ends it", "at", *at, "state", *state)
		gone := make(chan error, 1)
		go func() { gone <- m.Wait(context.Background()) }()
		serve(ctx, d, m, gone, l)
	}
	l.Info("waiting for uploads, for up to 5 minutes")
	cctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	return errors.Join(err, d.Close(cctx))
}

// admit refuses a drive that was imported from an old one. Whoever mounts that has to
// close the way back first, which this program does not do. After it was refused once
// there is no way around: without Config.Offline, Open needs the network.
func admit(ctx context.Context, v metalog.State) error {
	return v.View(ctx, func(v metalog.View) error {
		st, err := importer.StatusOf(v)
		if err == nil && st != importer.NotStarted {
			err = errors.New("this drive was moved from the old version, and trydrive must not change it")
		}
		return err
	})
}

// makeSpace makes an empty drive if there is none. The fence comes first, so that no
// old client saves files there.
func makeSpace(ctx context.Context, b store.Backend, space string) error {
	if _, err := metalog.LoadRoot(ctx, b, space); !errors.Is(err, metalog.ErrNoLog) {
		return err
	}
	_, err := b.PutIfAbsent(ctx, importer.FenceKey(space), []byte(importer.FenceBody))
	if err != nil && !store.IsPreconditionFailed(err) {
		return fmt.Errorf("write the fence: %w", err)
	}
	_, err = metalog.CreateRoot(ctx, b, space)
	return err
}

// serve returns when the file system is no longer mounted.
func serve(ctx context.Context, d *drive.Drive, m *fusefs.Mounted, gone <-chan error, l *slog.Logger) {
	t := time.NewTicker(10 * time.Second)
	defer t.Stop()
	last := ""
	for {
		select {
		case <-gone:
			return
		case <-ctx.Done():
			if err := m.Unmount(); err != nil {
				l.Warn("still in use, trying again", "err", err)
				select {
				case <-gone:
					return
				case <-time.After(2 * time.Second):
				}
				continue
			}
			<-gone
			return
		case <-t.C:
			s := d.Status(ctx)
			if s.Problem != "" {
				l.Error(s.Problem)
			}
			now := fmt.Sprintf("%v %v %d %d %v %v %d", s.Problem, s.Repairing, s.Upload.Pending, s.Upload.Parked, s.Upload.LastErr, s.NoCheckpoints, s.Checkpoint.Checkpoint)
			if now != last {
				l.Info("status", "repairing", s.Repairing, "pending", s.Upload.Pending, "parked", s.Upload.Parked, "last error", s.Upload.LastErr,
					"segment", s.Position.Seq, "checkpoint", s.Checkpoint.Checkpoint, "no checkpoints", s.NoCheckpoints)
				last = now
			}
		}
	}
}
