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
	"runtime"
	"strings"
	"syscall"
	"time"

	"github.com/tejaswankalluri/open-spacefs/internal/cache"
	"github.com/tejaswankalluri/open-spacefs/internal/config"
	"github.com/tejaswankalluri/open-spacefs/internal/fscore"
	"github.com/tejaswankalluri/open-spacefs/internal/logging"
	"github.com/tejaswankalluri/open-spacefs/internal/meta"
	"github.com/tejaswankalluri/open-spacefs/internal/pipeline"
	"github.com/tejaswankalluri/open-spacefs/internal/store"
	"github.com/tejaswankalluri/open-spacefs/internal/vfs"
	vfsnfs "github.com/tejaswankalluri/open-spacefs/internal/vfs/nfs"
)

var version = "dev"

func main() {
	if err := run(); err != nil {
		fmt.Fprintf(os.Stderr, "ospacefsd: %v\n", err)
		os.Exit(1)
	}
}

func run() error {
	configPath := flag.String("config", "", "path to YAML config file")
	showVersion := flag.Bool("version", false, "print version and exit")
	mountPoint := flag.String("mount", "", "mount the space at this directory (M1: read-only)")
	transport := flag.String("transport", "", "nfs (default on darwin) or fuse")
	nfsSoft := flag.Bool("nfs-soft", false, "use bounded soft retries for the NFS mount")
	space := flag.String("space", "", "space name to expose (defaults to bucket prefix or 'default')")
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
	cfg, err := config.Load(*configPath)
	if err != nil {
		return err
	}
	cfg.Storage.ApplyEnv(os.LookupEnv)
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

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	if *mountPoint == "" {
		return serveIdle(ctx, cfg, logger)
	}
	t := strings.ToLower(*transport)
	if t == "" && runtime.GOOS == "darwin" {
		t = "nfs" // ADR-012
	}
	if t == "" {
		t = "fuse"
	}
	return runMount(ctx, cfg, logger, mountOptions(*mountPoint, *space, cfg), t, *nfsSoft)
}

// serveIdle is the no-mount skeleton mode: stay alive until signalled.
func serveIdle(ctx context.Context, cfg *config.Config, logger *slog.Logger) error {
	logger.Info("ospacefsd starting (idle; pass -mount to attach a drive)",
		"version", version, "pid", os.Getpid())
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

func runMount(ctx context.Context, cfg *config.Config, logger *slog.Logger,
	opts vfs.Options, transport string, nfsSoft bool,
) error {
	if cfg.Storage.Endpoint == "" || cfg.Storage.Bucket == "" {
		return errors.New("storage not configured: set SPACEFS_* in .env or a config file")
	}
	if cfg.Storage.AccessKeyID == "" {
		return errors.New("missing SPACEFS_ACCESS_KEY_ID / SECRET")
	}
	if err := os.MkdirAll(opts.MountPoint, 0o755); err != nil {
		return fmt.Errorf("create mountpoint %s: %w", opts.MountPoint, err)
	}
	if err := os.MkdirAll(cfg.Cache.Dir, 0o755); err != nil {
		return fmt.Errorf("create cache dir %s: %w", cfg.Cache.Dir, err)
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

	// Mount-time recovery (architecture §5.3 / ADR-016): classify leftover
	// journal entries, wipe stale staging spill files (no sessions exist yet,
	// so all of them are debris), and sweep orphaned block objects.
	stagingDir := filepath.Join(cfg.Cache.Dir, "staging")
	if _, rerr := pipeline.Recover(ctx, backend, db, opts.Space, stagingDir,
		pipeline.RecoverOpts{Log: logger}); rerr != nil {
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
	mode := "read-only" // fuse transport remains read-only (Linux leg, T1-D2)

	switch transport {
	case "nfs":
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

		// Write stack (ADR-014/015/016): staging → flusher → committer,
		// journal + GC alongside. All daemon-owned; NFS writer consumes them.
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
		refs := pipeline.NewSpaceRefs(backend, opts.Space, 30*time.Second)
		gc := pipeline.NewGC(backend,
			time.Duration(cfg.Cache.GcGraceSeconds)*time.Second, refs)
		committer, err := pipeline.NewCommitter(backend, flusher, gc)
		if err != nil {
			return err
		}

		deps := vfsnfs.Deps{
			DB:         db,
			Staging:    staging,
			Flusher:    flusher,
			Committer:  committer,
			Journal:    journal,
			GC:         gc,
			BlockSize:  cfg.Cache.BlockSize,
			CommitIdle: 0, // default (3s) until T4 tuning exposes a knob
		}

		port, stopSrv, err := vfsnfs.Export(opts.Space, tree, backend,
			blockCache, cfg.Cache.Readahead, deps)
		if err != nil {
			journal.Close()
			gc.Close()
			return err
		}
		defer stopSrv()
		defer journal.Close()
		defer gc.Close()
		logger.Info("cache ready",
			"dir", cacheOpts.Dir,
			"budget_bytes", cacheOpts.BudgetBytes,
			"readahead", cfg.Cache.Readahead,
			"flush_workers", cfg.Cache.FlushConcurrency)
		if err := vfsnfs.MountAt(port, opts.MountPoint, nfsSoft); err != nil {
			return err
		}
		mountDir = opts.MountPoint
		unmount = func() error { return vfsnfs.UnmountAt(opts.MountPoint) }
		mode = "read-write"
	case "fuse":
		mounted, err := vfs.Mount(opts, backend, tree)
		if err != nil {
			return err
		}
		mountDir = mounted.Dir()
		unmount = mounted.Unmount
		go func() { _ = mounted.Join(ctx) }()
	default:
		return fmt.Errorf("unknown transport %q (nfs|fuse)", transport)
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
	if err := unmount(); err != nil {
		logger.Error("unmount failed", "err", err)
	}
	logger.Info("ospacefsd stopped")
	return db.Close()
}
