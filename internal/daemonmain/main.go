// Package daemonmain is the program ospacefsd: the daemon of a mounted drive. ospacefs has it
// in it and starts itself for it, see daemonctl.DaemonName.
package daemonmain

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"path/filepath"
	"runtime"
	"runtime/debug"
	"strings"
	"syscall"
	"time"

	"github.com/tejaswankalluri/open-spacefs/internal/admin"
	"github.com/tejaswankalluri/open-spacefs/internal/cache"
	"github.com/tejaswankalluri/open-spacefs/internal/config"
	"github.com/tejaswankalluri/open-spacefs/internal/daemon"
	"github.com/tejaswankalluri/open-spacefs/internal/daemonctl"
	"github.com/tejaswankalluri/open-spacefs/internal/fscore"
	"github.com/tejaswankalluri/open-spacefs/internal/logging"
	"github.com/tejaswankalluri/open-spacefs/internal/messages"
	"github.com/tejaswankalluri/open-spacefs/internal/meta"
	"github.com/tejaswankalluri/open-spacefs/internal/pipeline"
	"github.com/tejaswankalluri/open-spacefs/internal/store"
	"github.com/tejaswankalluri/open-spacefs/internal/vfs"
	vfsnfs "github.com/tejaswankalluri/open-spacefs/internal/vfs/nfs"
	"github.com/tejaswankalluri/open-spacefs/internal/vfs/writes"
)

var version = "dev"

// Main runs the daemon with the arguments of this process.
func Main(v string) {
	version = v
	if err := run(); err != nil {
		fmt.Fprintf(os.Stderr, "ospacefsd: %v\n", err)
		os.Exit(1)
	}
}

func run() error {
	start := daemon.OpenStart() // before anything else
	daemonctl.NameProcess()
	if os.Getenv("GOGC") == "" {
		// The heap is mostly large buffers, which cost the collector nothing to look
		// at. With the default of 100 the process takes twice what it uses.
		debug.SetGCPercent(50)
	}
	configPath := flag.String("config", "", "path to YAML config file")
	showVersion := flag.Bool("version", false, "print version and exit")
	mountPoint := flag.String("mount", "", "mount the space at this directory")
	transport := flag.String("transport", "", "nfs (default on darwin) or fuse")
	nfsSoft := flag.Bool("nfs-soft", false, "use bounded soft retries for the NFS mount")
	space := flag.String("space", "", "space name to expose (defaults to bucket prefix or 'default')")
	adminAddr := flag.String("admin-addr", "", "loopback admin HTTP listen addr (e.g. 127.0.0.1:9100)")
	logLevel := flag.String("log-level", "", "override log level (debug|info|warn|error)")
	logFormat := flag.String("log-format", "", "override log format (text|json)")
	flag.Parse()

	if *showVersion {
		fmt.Println("ospacefsd", version)
		return nil
	}

	if _, err := config.LoadDotEnv(".env"); err != nil {
		return err
	}
	cfg, err := loadConfig(*configPath)
	if err != nil {
		return err
	}
	if *logLevel != "" {
		cfg.Log.Level = *logLevel
	}
	if *logFormat != "" {
		cfg.Log.Format = *logFormat
	}
	logger, err := logging.New(logging.Options{
		Level:  cfg.Log.Level,
		Format: cfg.Log.Format,
	})
	if err != nil {
		return err
	}
	slog.SetDefault(logger)
	logger.Info("ospacefsd starting", "version", version, "space", *space, "pid", os.Getpid())

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	runCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	if *mountPoint == "" {
		return serveIdle(runCtx, cfg, logger)
	}
	opts := mountOptions(*mountPoint, *space, cfg)
	if done, err := runNew(runCtx, start, cfg, logger, opts, *adminAddr); done || err != nil {
		return err
	}
	t := strings.ToLower(*transport)
	if t == "" && runtime.GOOS == "darwin" {
		t = "nfs" // ADR-012
	}
	if t == "" {
		t = "fuse"
	}
	// The first signal ends the mount. A second one says that there is no time to upload
	// what is left.
	giveUp := make(chan struct{})
	signals := make(chan os.Signal, 2)
	signal.Notify(signals, os.Interrupt, syscall.SIGTERM)
	go func() {
		<-signals
		<-signals
		close(giveUp)
	}()
	return runMount(runCtx, cancel, giveUp, cfg, logger, opts, t, *nfsSoft, *adminAddr)
}

// loadConfig returns the settings of the file, if one is named, with those of the
// environment over them. Only together they must be complete.
func loadConfig(path string) (*config.Config, error) {
	if path != "" {
		if _, err := os.Stat(path); err != nil {
			return nil, fmt.Errorf("config: %w", err)
		}
		return config.LoadEffective(path)
	}
	cfg, err := config.Load("")
	if err != nil {
		return nil, err
	}
	cfg.Storage.ApplyEnv(os.LookupEnv)
	cfg.ApplyEnv(os.LookupEnv)
	return cfg, nil
}

func serveIdle(ctx context.Context, cfg *config.Config, logger *slog.Logger) error {
	logger.Info("idle; pass -mount to attach a drive")
	<-ctx.Done()
	logger.Info("ospacefsd stopped")
	return nil
}

func mountOptions(point, space string, cfg *config.Config) vfs.Options {
	name := strings.TrimSpace(space)
	if name == "" && cfg.Storage.Prefix != "" {
		name = strings.Trim(cfg.Storage.Prefix, "/")
	}
	if name == "" {
		name = "default"
	}
	return vfs.Options{
		Space:      name,
		MountPoint: point,
		AttrTTL:    time.Duration(cfg.Mount.AttrTTLSeconds) * time.Second,
		ReadOnly:   true,
	}
}

// stopPatience is how long the uploads may make no progress before the daemon ends
// without them. What is left is in a folder then.
const stopPatience = 15 * time.Second

// handOverTime is how long the kernel may take to hand over changes of open files.
const handOverTime = 5 * time.Second

func runMount(ctx context.Context, cancel context.CancelFunc, giveUp <-chan struct{}, cfg *config.Config, logger *slog.Logger,
	opts vfs.Options, transport string, nfsSoft bool, adminAddr string,
) error {
	if cfg.Storage.Endpoint == "" || cfg.Storage.Bucket == "" {
		return messages.NotConfigured()
	}
	if cfg.Storage.AccessKeyID == "" {
		return messages.NotConfigured()
	}
	if err := os.MkdirAll(opts.MountPoint, 0o755); err != nil {
		return fmt.Errorf("create mountpoint %s: %w", opts.MountPoint, err)
	}
	if err := os.MkdirAll(cfg.Cache.Dir, 0o755); err != nil {
		return fmt.Errorf("create cache dir %s: %w", cfg.Cache.Dir, err)
	}

	var adm *admin.Server
	if adminAddr != "" {
		var err error
		adm, err = admin.New(admin.Options{
			Addr:      adminAddr,
			Version:   version,
			Space:     opts.Space,
			Mount:     opts.MountPoint,
			Transport: transport,
			Mode:      "starting",
		})
		if err != nil {
			return err
		}
		if err := adm.Start(); err != nil {
			return err
		}
		defer func() {
			cctx, ccancel := context.WithTimeout(context.Background(), 2*time.Second)
			defer ccancel()
			_ = adm.Close(cctx)
		}()
		logger.Info("admin listening", "addr", adm.Addr())
	}

	backend, err := store.OpenS3(cfg.Storage)
	if err != nil {
		return err
	}
	if err := backend.Probe(ctx); err != nil {
		return err
	}
	db, err := meta.Open(filepath.Join(cfg.Cache.Dir, "meta.db"))
	if err != nil {
		return err
	}
	defer db.Close()

	stagingDir := filepath.Join(cfg.Cache.Dir, "staging")
	if _, rerr := pipeline.Recover(ctx, backend, db, opts.Space, stagingDir,
		pipeline.RecoverOpts{Log: logger}); errors.Is(rerr, pipeline.ErrStaged) {
		return rerr
	} else if rerr != nil {
		logger.Warn("recovery sweep incomplete; continuing",
			"space", opts.Space, "err", rerr)
	}

	logger.Info("loading space metadata", "space", opts.Space)
	tree, err := fscore.LoadSpace(ctx, backend, db, opts.Space)
	if err != nil {
		return err
	}

	var mountDir string
	var unmount func() error
	var handOver func(context.Context)
	var written *writes.Registry
	mode := "read-only"

	switch transport {
	case "nfs", "fuse":
		cacheOpts := cache.Options{
			Dir:          cfg.Cache.Dir,
			BudgetBytes:  cfg.Cache.BudgetBytes,
			MaxReadahead: cfg.Cache.Readahead,
		}
		blockCache, err := cache.Open(cacheOpts, db)
		if err != nil {
			return err
		}
		defer blockCache.Close()
		if adm != nil {
			adm.SetStats(blockCache.Stats)
		}

		staging, err := pipeline.NewStaging(pipeline.Options{
			Dir:          filepath.Join(cfg.Cache.Dir, "staging"),
			RamPoolBytes: cfg.Cache.StagingPoolBytes,
		})
		if err != nil {
			return err
		}
		journal := pipeline.NewGroupJournal(db, 0, 0)
		flusher, err := pipeline.NewFlusher(backend, cfg.Cache.FlushConcurrency, journal)
		if err != nil {
			return err
		}
		refs := pipeline.NewSpaceRefs(backend, opts.Space, 30*time.Second, pipeline.BlockAge)
		gc := pipeline.NewGC(backend,
			time.Duration(cfg.Cache.GcGraceSeconds)*time.Second, refs)
		committer, err := pipeline.NewCommitter(backend, flusher, gc)
		if err != nil {
			return err
		}
		defer journal.Close()
		defer gc.Close()

		deps := vfsnfs.Deps{
			DB:         db,
			Staging:    staging,
			Flusher:    flusher,
			Committer:  committer,
			Journal:    journal,
			GC:         gc,
			BlockSize:  cfg.Cache.BlockSize,
			CommitIdle: 0,
		}
		logger.Info("cache ready",
			"dir", cacheOpts.Dir,
			"budget_bytes", cacheOpts.BudgetBytes,
			"readahead", cfg.Cache.Readahead,
			"flush_workers", cfg.Cache.FlushConcurrency)

		if transport == "nfs" {
			port, reg, stopSrv, err := vfsnfs.Export(opts.Space, tree, backend,
				blockCache, cfg.Cache.Readahead, deps)
			if err != nil {
				return err
			}
			defer stopSrv()
			if err := vfsnfs.MountAt(port, opts.MountPoint, nfsSoft); err != nil {
				return err
			}
			mountDir, written = opts.MountPoint, reg
			unmount = func() error { return vfsnfs.UnmountAt(opts.MountPoint) }

			go func() {
				ticker := time.NewTicker(2 * time.Second)
				defer ticker.Stop()
				for {
					select {
					case <-ctx.Done():
						return
					case <-ticker.C:
						if !daemonctl.IsMountPoint(opts.MountPoint) {
							logger.Info("external unmount detected, exiting")
							cancel()
							return
						}
					}
				}
			}()
		} else {
			opts.Write = &vfs.WriteStack{
				Deps:     deps,
				Cache:    blockCache,
				MaxAhead: cfg.Cache.Readahead,
			}
			opts.ReadOnly = false
			mounted, err := vfs.Mount(opts, backend, tree)
			if err != nil {
				return err
			}
			mountDir, written = mounted.Dir(), mounted.Writes()
			unmount, handOver = mounted.Unmount, mounted.HandOver
			go func() {
				_ = mounted.Join(ctx)
				logger.Info("mount detached, exiting")
				cancel()
			}()
		}
		mode = "read-write"
	default:
		return fmt.Errorf("unknown transport %q (nfs|fuse)", transport)
	}

	if adm != nil {
		adm.SetMount(mountDir, transport, mode)
		adm.SetPending(written.Pending)
		adm.MarkReady()
	}

	logger.Info("mounted",
		"space", opts.Space,
		"at", mountDir,
		"transport", transport,
		"mode", mode,
		"version", version,
	)

	<-ctx.Done()
	logger.Info("unmounting", "at", mountDir)
	// First, since the kernel hands over what programs have written. It fails if a file is
	// open, and then the programs get errors from here on.
	err = unmount()
	if err != nil && handOver != nil {
		limit, done := context.WithTimeout(context.Background(), handOverTime)
		go func() {
			select {
			case <-giveUp:
				done()
			case <-limit.Done():
			}
		}()
		handOver(limit)
		done()
	}
	written.Stop(writes.StopOptions{
		Dir:      pipeline.UnsavedDir(cfg.Cache.Dir, opts.Space),
		Patience: stopPatience,
		GiveUp:   giveUp,
	})
	if err != nil {
		err = unmount()
	}
	if err != nil {
		logger.Error("unmount failed", "err", err)
	}
	logger.Info("ospacefsd stopped")
	return nil
}
