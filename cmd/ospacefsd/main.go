package main

import (
	"context"
	"flag"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"syscall"

	"github.com/tejaswankalluri/open-spacefs/internal/config"
	"github.com/tejaswankalluri/open-spacefs/internal/logging"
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

	logger.Info("ospacefsd starting",
		"version", version,
		"pid", os.Getpid(),
		"bucket", cfg.Storage.Bucket,
		"cache_dir", cfg.Cache.Dir,
	)

	// TODO(M1): serve mounted spaces here.
	<-ctx.Done()

	logger.Info("ospacefsd stopped")
	return nil
}
