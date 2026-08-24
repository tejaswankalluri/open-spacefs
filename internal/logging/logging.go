package logging

import (
	"fmt"
	"log/slog"
	"os"
	"strings"
)

type Options struct {
	Level  string // debug | info | warn | error (default info)
	Format string // text | json (default text)
}

func New(opts Options) (*slog.Logger, error) {
	return newTo(opts, os.Stderr)
}

func newTo(opts Options, w *os.File) (*slog.Logger, error) {
	level, err := parseLevel(opts.Level)
	if err != nil {
		return nil, err
	}
	hopts := slog.HandlerOptions{Level: level}

	var h slog.Handler
	switch strings.ToLower(opts.Format) {
	case "", "text":
		h = slog.NewTextHandler(w, &hopts)
	case "json":
		h = slog.NewJSONHandler(w, &hopts)
	default:
		return nil, fmt.Errorf("logging: unknown format %q (want text|json)", opts.Format)
	}
	return slog.New(h), nil
}

func parseLevel(s string) (slog.Level, error) {
	switch strings.ToLower(s) {
	case "", "info":
		return slog.LevelInfo, nil
	case "debug":
		return slog.LevelDebug, nil
	case "warn", "warning":
		return slog.LevelWarn, nil
	case "error":
		return slog.LevelError, nil
	default:
		return 0, fmt.Errorf("logging: unknown level %q (want debug|info|warn|error)", s)
	}
}
