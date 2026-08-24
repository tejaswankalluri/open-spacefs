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
	"strings"
	"syscall"
	"time"

	"github.com/tejaswankalluri/open-spacefs/internal/config"
	"github.com/tejaswankalluri/open-spacefs/internal/fscore"
	"github.com/tejaswankalluri/open-spacefs/internal/logging"
	"github.com/tejaswankalluri/open-spacefs/internal/meta"
	"github.com/tejaswankalluri/open-spacefs/internal/store"
	"github.com/tejaswankalluri/open-spacefs/internal/vfs"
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
	return runMount(ctx, cfg, logger, mountOptions(*mountPoint, *space, cfg))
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

func runMount(ctx context.Context, cfg *config.Config, logger *slog.Logger, opts vfs.Options) error {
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

	logger.Info("loading space metadata", "space", opts.Space)
	tree, err := fscore.LoadSpace(ctx, backend, db, opts.Space)
	if err != nil {
		return err
	}

	mounted, err := vfs.Mount(opts, backend, tree)
	if err != nil {
		return err
	}
	logger.Info("mounted",
		"space", opts.Space,
		"at", mounted.Dir(),
		"mode", "read-only",
		"version", version,
	)

	go func() {
		<-ctx.Done()
		logger.Info("unmounting", "at", mounted.Dir())
		if err := mounted.Unmount(); err != nil {
			logger.Error("unmount failed", "err", err)
		}
	}()

	err = mounted.Join(ctx)
	switch {
	case err == nil:
	case errors.Is(err, context.Canceled):
	default:
		return fmt.Errorf("vfs: join: %w", err)
	}
	logger.Info("ospacefsd stopped")
	return db.Close()
}
