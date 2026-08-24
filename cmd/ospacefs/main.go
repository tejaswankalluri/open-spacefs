package main

import (
	"context"
	"fmt"
	"os"

	"github.com/tejaswankalluri/open-spacefs/internal/config"
	"github.com/tejaswankalluri/open-spacefs/internal/store"
)

var version = "dev"

const usage = `ospacefs — Open-SpaceFS control CLI

Usage:
  ospacefs <command> [flags]

Commands:
  check-storage    verify object-storage connectivity from .env/config
  version          print version

Planned (M4):
  mount, unmount, status, cache clear, config validate
`

func main() {
	cmd := "version"
	if len(os.Args) > 1 {
		cmd = os.Args[1]
	}
	var err error
	switch cmd {
	case "version", "--version", "-v":
		fmt.Println("ospacefs", version)
	case "check-storage":
		err = checkStorage()
	case "help", "--help", "-h":
		fmt.Print(usage)
	default:
		fmt.Fprintf(os.Stderr, "unknown command %q\n\n%s", cmd, usage)
		os.Exit(2)
	}
	if err != nil {
		fmt.Fprintf(os.Stderr, "ospacefs: %v\n", err)
		os.Exit(1)
	}
}

// checkStorage loads .env + environment into a Storage config and probes the bucket.
func checkStorage() error {
	if _, err := config.LoadDotEnv(".env"); err != nil {
		return err
	}
	cfg := config.Defaults()
	cfg.Storage.ApplyEnv(os.LookupEnv)
	if cfg.Storage.Endpoint == "" || cfg.Storage.Bucket == "" {
		return fmt.Errorf("storage not configured: set SPACEFS_ENDPOINT and SPACEFS_BUCKET (.env or environment)")
	}
	b, cleanup, err := store.OpenS3(cfg.Storage)
	if err != nil {
		return err
	}
	defer cleanup()
	ctx := context.Background()
	if err := b.Probe(ctx); err != nil {
		return fmt.Errorf("probe %s: %w", cfg.Storage.Bucket, err)
	}
	fmt.Printf("OK: bucket %q reachable at %s\n", cfg.Storage.Bucket, cfg.Storage.Endpoint)
	return nil
}
