package logging

import (
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func capture(t *testing.T, opts Options, log func(*slog.Logger)) string {
	t.Helper()
	f := filepath.Join(t.TempDir(), "out.log")
	w, err := os.Create(f)
	if err != nil {
		t.Fatal(err)
	}
	defer w.Close()
	l, err := newTo(opts, w)
	if err != nil {
		t.Fatal(err)
	}
	log(l)
	data, err := os.ReadFile(f)
	if err != nil {
		t.Fatal(err)
	}
	return string(data)
}

func TestNewLevelSelection(t *testing.T) {
	cases := []struct {
		in      string
		want    slog.Level
		wantErr bool
	}{
		{"", slog.LevelInfo, false},
		{"info", slog.LevelInfo, false},
		{"DEBUG", slog.LevelDebug, false},
		{"Warn", slog.LevelWarn, false},
		{"warning", slog.LevelWarn, false},
		{"error", slog.LevelError, false},
		{"verbose", 0, true},
	}
	for _, c := range cases {
		l, err := New(Options{Level: c.in})
		if c.wantErr {
			if err == nil {
				t.Errorf("level %q: expected error", c.in)
			}
			continue
		}
		if err != nil {
			t.Errorf("level %q: unexpected error %v", c.in, err)
			continue
		}
		if !l.Enabled(t.Context(), c.want) {
			t.Errorf("level %q: expected enabled=%v", c.in, c.want)
		}
	}
}

func TestNewFormatSelection(t *testing.T) {
	if _, err := New(Options{Format: "xml"}); err == nil {
		t.Error("expected error for unknown format")
	}
	for _, f := range []string{"", "text", "json"} {
		if _, err := New(Options{Format: f}); err != nil {
			t.Errorf("format %q: unexpected error %v", f, err)
		}
	}
}

func TestJSONFormatOutput(t *testing.T) {
	out := capture(t, Options{Format: "json"}, func(l *slog.Logger) { l.Info("hello", "k", "v") })
	if !strings.Contains(out, `"msg":"hello"`) || !strings.Contains(out, `"k":"v"`) {
		t.Errorf("json output missing fields: %s", out)
	}
}

func TestTextFormatOutput(t *testing.T) {
	out := capture(t, Options{}, func(l *slog.Logger) { l.Warn("careful") })
	if !strings.Contains(out, "careful") || strings.Contains(out, `"`) {
		t.Errorf("text output unexpected: %s", out)
	}
}

func TestLevelFiltering(t *testing.T) {
	out := capture(t, Options{Level: "error"}, func(l *slog.Logger) { l.Info("dropped") })
	if out != "" {
		t.Errorf("info should be filtered at error level, got: %s", out)
	}
}
