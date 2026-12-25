package cli

import (
	"bytes"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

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
	if code != ExitOK || !strings.Contains(out.String(), `"version"`) || !strings.Contains(out.String(), `"interface": 1`) {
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

// Nobody knows whether a drive with a damaged entry has a daemon, and with it files that
// are not uploaded.
func TestDamagedEntry(t *testing.T) {
	dir := t.TempDir()
	t.Setenv("XDG_STATE_HOME", dir)
	if _, err := daemonctl.EnsureDirs(); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "open-spacefs", "mounts", "photos.json"), nil, 0o600); err != nil {
		t.Fatal(err)
	}
	cfg := config.Defaults()
	cfg.Cache.Dir = filepath.Join(dir, "cache")
	cfgPath := filepath.Join(dir, "config.yaml")
	if err := config.Save(cfgPath, &cfg); err != nil {
		t.Fatal(err)
	}
	var files []string
	for _, at := range []string{"spaces/photos", "staging/spaces/photos"} {
		file := filepath.Join(cfg.Cache.Dir, at, "file")
		if err := os.MkdirAll(filepath.Dir(file), 0o700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(file, []byte("not uploaded"), 0o600); err != nil {
			t.Fatal(err)
		}
		files = append(files, file)
	}

	for _, c := range []struct {
		args string
		code int
	}{
		{"cache clear --space photos", ExitRuntime},
		{"--json cache clear --space photos", ExitRuntime},
		{"unmount photos", ExitRuntime},
		{"logs", ExitRuntime},
		{"sync photos", ExitRuntime},
		{"status photos", ExitRuntime},
		{"cache stats --space photos", ExitRuntime},
		{"status", ExitOK},
		{"--json status", ExitOK},
		{"cache stats", ExitOK},
		{"--json cache stats", ExitOK},
	} {
		var out, errb bytes.Buffer
		code := Run(append([]string{"--config", cfgPath}, strings.Fields(c.args)...), &out, &errb)
		if all := out.String() + errb.String(); code != c.code || !strings.Contains(all, "cannot tell whether") {
			t.Errorf("%s: code %d, %s", c.args, code, all)
		}
		if strings.Contains(out.String(), `"alive": false`) {
			t.Errorf("%s: %s", c.args, out.String())
		}
	}
	for _, file := range files {
		if _, err := os.Stat(file); err != nil {
			t.Error(err)
		}
	}

	// Without an entry there is no daemon.
	if err := os.Remove(filepath.Join(dir, "open-spacefs", "mounts", "photos.json")); err != nil {
		t.Fatal(err)
	}
	var out, errb bytes.Buffer
	if code := Run([]string{"--config", cfgPath, "cache", "clear", "--space", "photos"}, &out, &errb); code != ExitOK {
		t.Errorf("clear: code %d, %s", code, errb.String())
	}
	if _, err := os.Stat(files[0]); err == nil {
		t.Errorf("%s is still there", files[0])
	}
	if _, err := os.Stat(files[1]); err != nil { // it may be the only copy
		t.Error(err)
	}
}

// What was not uploaded may be the only copy, so clearing the cache leaves it alone.
func TestCacheClearKeepsUnsaved(t *testing.T) {
	dir := t.TempDir()
	t.Setenv("XDG_STATE_HOME", dir)
	cfg := config.Defaults()
	cfg.Cache.Dir = filepath.Join(dir, "cache")
	cfgPath := filepath.Join(dir, "config.yaml")
	if err := config.Save(cfgPath, &cfg); err != nil {
		t.Fatal(err)
	}
	stays := map[string]bool{"spaces/photos/x": false, "staging/spaces/photos/u.staging": true, "unsaved/photos/2026-01-02_03-04-05/a": true}
	for at := range stays {
		file := filepath.Join(cfg.Cache.Dir, at)
		if err := os.MkdirAll(filepath.Dir(file), 0o700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(file, []byte("data"), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	var out, errb bytes.Buffer
	if code := Run([]string{"--config", cfgPath, "cache", "clear", "--space", "photos"}, &out, &errb); code != ExitOK {
		t.Fatalf("code %d, %s", code, errb.String())
	}
	for at, want := range stays {
		if _, err := os.Stat(filepath.Join(cfg.Cache.Dir, at)); (err == nil) != want {
			t.Errorf("%s: %v", at, err)
		}
	}
	for _, where := range []string{"unsaved/photos", "staging/spaces/photos"} {
		if !strings.Contains(errb.String(), filepath.Join(cfg.Cache.Dir, where)) {
			t.Errorf("%s is not named: %s", where, errb.String())
		}
	}
}

// unmount of an old drive reports success only if it knows that nothing is lost.
func TestUnmountOld(t *testing.T) {
	const nothing, one = `{"pending":{"files":0}}`, `{"pending":{"files":1,"bytes":7,"names":["d/a"]}}`
	was := daemonctl.Patience
	t.Cleanup(func() { daemonctl.Patience = was })
	daemonctl.Patience = 500 * time.Millisecond
	for _, c := range []struct {
		name   string
		answer string // of the daemon
		then   string // its next answer
		keeps  bool   // the daemon puts a file into the folder at its end
		staged bool   // and there is one in staging
		locked bool   // nobody can read the folder
		args   []string
		code   int
		wants  []string
		runs   bool // the daemon goes on
	}{
		{name: "nothing is left", answer: nothing, code: ExitOK, wants: []string{"unmounted photos\n"}},
		{name: "a file is kept", answer: nothing, keeps: true, code: ExitRuntime, wants: []string{"unmounted photos. 1 file did not get into the bucket: "}},
		{name: "a file is kept as wanted", answer: one, keeps: true, args: []string{"--force"}, code: ExitOK, wants: []string{"  d/a\n", "unmounted photos. 1 file did not get into the bucket: "}},
		{name: "no answer", answer: "", code: ExitRuntime, wants: []string{"does not say what is not uploaded, so nothing was unmounted"}, runs: true},
		{name: "an older daemon", answer: "{}", code: ExitOK, wants: []string{"is of an older version and cannot say", "unmounted photos\n"}},
		{name: "the daemon ends by itself", answer: one, then: "end", staged: true, code: ExitRuntime, wants: []string{"may be lost:\n  d/a\n", filepath.Join("staging", "spaces", "photos")}},
		{name: "the folder cannot be read", answer: nothing, locked: true, code: ExitRuntime, wants: []string{"cannot tell whether there are files"}},
	} {
		t.Run(c.name, func(t *testing.T) {
			w := newWorld(t)
			t.Setenv("XDG_CACHE_HOME", t.TempDir())
			cache := strings.TrimSpace(w.run(ExitOK, []string{"config", "get", "cache.dir"}))
			unsaved, status := filepath.Join(cache, "unsaved", "photos"), filepath.Join(t.TempDir(), "status")
			sc := scenario{Old: true, Status: status}
			if c.keeps {
				sc.Keeps = filepath.Join(unsaved, "2026-01-02_03-04-05", "d", "a")
			}
			w.daemon(sc)
			w.run(ExitOK, []string{"mount", "photos", "--at", w.at})
			answer := func(text string) {
				if err := os.WriteFile(status, []byte(text), 0o600); err != nil {
					t.Error(err)
				}
			}
			answer(c.answer)
			if c.then != "" {
				time.AfterFunc(300*time.Millisecond, func() { answer(c.then) })
			}
			staged := filepath.Join(cache, "staging", "spaces", "photos", "id.staging")
			if c.staged {
				if err := errors.Join(os.MkdirAll(filepath.Dir(staged), 0o700), os.WriteFile(staged, []byte("part"), 0o600)); err != nil {
					t.Fatal(err)
				}
				if text := w.run(ExitOK, []string{"status"}); strings.Contains(text, "did not get") {
					t.Errorf("a running daemon has it: %s", text)
				}
			}
			if c.locked {
				if err := errors.Join(os.MkdirAll(unsaved, 0o700), os.Chmod(unsaved, 0)); err != nil {
					t.Fatal(err)
				}
				t.Cleanup(func() { _ = os.Chmod(unsaved, 0o700) })
				if _, err := os.ReadDir(unsaved); err == nil {
					t.Skip("this user can read everything")
				}
			}
			w.run(c.code, append([]string{"unmount", "photos"}, c.args...), c.wants...)
			if e := w.entry(); (e != nil && e.Running()) != c.runs {
				t.Errorf("the daemon runs: %v", !c.runs)
			}
			if c.staged {
				w.run(ExitOK, []string{"status"}, "no mounts", "photos  1 file that did not get into the bucket: "+filepath.Dir(staged))
			}
		})
	}
}
