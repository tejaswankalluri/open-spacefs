package cli

import (
	"bytes"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/tejaswankalluri/open-spacefs/internal/config"
	"github.com/tejaswankalluri/open-spacefs/internal/daemonctl"
)

func TestVersionAndHelp(t *testing.T) {
	SetVersion("testver")
	var out, errb bytes.Buffer
	code := Run([]string{"version"}, &out, &errb)
	if code != ExitOK {
		t.Fatalf("code=%d err=%s", code, errb.String())
	}
	if !strings.Contains(out.String(), "testver") {
		t.Fatalf("out=%q", out.String())
	}
	code = Run([]string{"--json", "version"}, &out, &errb)
	if code != ExitOK || !strings.Contains(out.String(), `"version"`) {
		t.Fatalf("json version: code=%d out=%s", code, out.String())
	}
}

func TestUnknownCommandExitUsage(t *testing.T) {
	var out, errb bytes.Buffer
	code := Run([]string{"not-a-command"}, &out, &errb)
	if code != ExitUsage {
		t.Fatalf("code=%d want %d stderr=%s", code, ExitUsage, errb.String())
	}
}

func TestConfigPathGetSet(t *testing.T) {
	dir := t.TempDir()
	cfgPath := filepath.Join(dir, "config.yaml")
	t.Setenv("XDG_CONFIG_HOME", dir) // UserConfigPath uses UserConfigDir; override via --config

	var out, errb bytes.Buffer
	code := Run([]string{"--config", cfgPath, "config", "set", "storage.bucket", "mybkt"}, &out, &errb)
	if code != ExitOK {
		t.Fatalf("set: %d %s", code, errb.String())
	}
	st, err := os.Stat(cfgPath)
	if err != nil {
		t.Fatal(err)
	}
	if st.Mode().Perm() != 0o600 {
		t.Fatalf("mode=%o", st.Mode().Perm())
	}
	out.Reset()
	errb.Reset()
	code = Run([]string{"--config", cfgPath, "config", "get", "storage.bucket"}, &out, &errb)
	if code != ExitOK || strings.TrimSpace(out.String()) != "mybkt" {
		t.Fatalf("get: code=%d out=%q err=%s", code, out.String(), errb.String())
	}
	out.Reset()
	code = Run([]string{"--config", cfgPath, "config", "path"}, &out, &errb)
	if code != ExitOK || !strings.Contains(out.String(), cfgPath) {
		t.Fatalf("path: %s", out.String())
	}

	// Secrets redacted by default.
	cfg := config.Defaults()
	cfg.Storage.Endpoint = "https://example.com"
	cfg.Storage.Bucket = "b"
	cfg.Storage.AccessKeyID = "AKIA"
	cfg.Storage.SecretAccessKey = "secret"
	if err := config.Save(cfgPath, &cfg); err != nil {
		t.Fatal(err)
	}
	out.Reset()
	errb.Reset()
	code = Run([]string{"--config", cfgPath, "config", "get", "storage.secret_access_key"}, &out, &errb)
	if code != ExitOK || strings.TrimSpace(out.String()) != "***" {
		t.Fatalf("redact: out=%q", out.String())
	}
}

func TestExitErrorCodes(t *testing.T) {
	t.Chdir(t.TempDir())
	t.Setenv("XDG_STATE_HOME", t.TempDir())
	var out, errb bytes.Buffer
	if code := Run([]string{"unmount", "photos"}, &out, &errb); code != ExitNotMounted {
		t.Errorf("unmount: code %d: %s", code, errb.String())
	}
	if got := errb.String(); got != "ospacefs: not mounted: photos\n" {
		t.Errorf("message %q", got)
	}
}

func TestLogsOfDaemonThatHasEnded(t *testing.T) {
	t.Setenv("XDG_STATE_HOME", t.TempDir())
	var out, errb bytes.Buffer
	if code := Run([]string{"logs", "photos"}, &out, &errb); code != ExitNotMounted {
		t.Errorf("no log: code %d: %s", code, errb.String())
	}
	if _, err := daemonctl.EnsureDirs(); err != nil {
		t.Fatal(err)
	}
	path, err := daemonctl.LogPath("photos")
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, []byte("why\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if code := Run([]string{"logs", "photos"}, &out, &errb); code != ExitOK || out.String() != "why\n" {
		t.Errorf("code %d, %q", code, out.String())
	}
}
