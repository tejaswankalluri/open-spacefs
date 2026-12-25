package config

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func writeTemp(t *testing.T, name, content string) string {
	t.Helper()
	p := filepath.Join(t.TempDir(), name)
	if err := os.WriteFile(p, []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}
	return p
}

func TestLoadDefaults(t *testing.T) {
	cfg, err := Load("")
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Cache.BlockSize != DefaultBlockSize {
		t.Errorf("block size = %d, want %d", cfg.Cache.BlockSize, DefaultBlockSize)
	}
	if cfg.Cache.BudgetBytes != DefaultBudgetBytes {
		t.Errorf("budget = %d", cfg.Cache.BudgetBytes)
	}
	if cfg.Mount.AttrTTLSeconds != DefaultAttrTTLSeconds {
		t.Errorf("attr ttl = %d", cfg.Mount.AttrTTLSeconds)
	}
}

func TestLoadYAML(t *testing.T) {
	p := writeTemp(t, "c.yaml", `
log:
  level: debug
  format: json
storage:
  endpoint: https://abc.r2.cloudflarestorage.com
  bucket: bkt
cache:
  block_size: 8388608
  readahead: 5
`)
	cfg, err := Load(p)
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Log.Level != "debug" || cfg.Log.Format != "json" {
		t.Errorf("log = %+v", cfg.Log)
	}
	if cfg.Storage.Bucket != "bkt" || cfg.Storage.Endpoint == "" {
		t.Errorf("storage = %+v", cfg.Storage)
	}
	if cfg.Cache.BlockSize != 8<<20 || cfg.Cache.Readahead != 5 {
		t.Errorf("cache = %+v", cfg.Cache)
	}
	if cfg.Mount.AttrTTLSeconds != DefaultAttrTTLSeconds {
		t.Errorf("unspecified mount field should keep default, got %d", cfg.Mount.AttrTTLSeconds)
	}
}

func TestLoadErrors(t *testing.T) {
	cases := map[string]string{
		"missing file":       "",
		"bad yaml":           "log: [unclosed",
		"unknown level":      "log:\n  level: loud\n",
		"unknown format":     "log:\n  format: xml\n",
		"bad endpoint":       "storage:\n  endpoint: no-scheme\n  bucket: b\n",
		"endpoint no bucket": "storage:\n  endpoint: https://x.example.com\n",
		"half credentials":   "storage:\n  endpoint: https://x.example.com\n  bucket: b\n  access_key_id: k\n",
		"bad block size":     "cache:\n  block_size: 3000000\n",
		"negative budget":    "cache:\n  budget_bytes: -1\n",
		"readahead range":    "cache:\n  readahead: 99\n",
	}
	for name, content := range cases {
		var path string
		if content != "" {
			path = writeTemp(t, "c.yaml", content)
		} else {
			path = filepath.Join(t.TempDir(), "does-not-exist.yaml")
		}
		if _, err := Load(path); err == nil {
			t.Errorf("%s: expected error", name)
		}
	}
}

func TestApplyEnv(t *testing.T) {
	s := Storage{}
	s.ApplyEnv(func(k string) (string, bool) { return "", false })
	if s.Endpoint != "" {
		t.Fatal("empty env should not modify")
	}
	vals := map[string]string{
		"SPACEFS_ENDPOINT":          "https://e.example.com",
		"SPACEFS_BUCKET":            "b",
		"SPACEFS_ACCESS_KEY_ID":     "ak",
		"SPACEFS_SECRET_ACCESS_KEY": "sk",
		"SPACEFS_PREFIX":            "sp/",
	}
	s.ApplyEnv(func(k string) (string, bool) { v, ok := vals[k]; return v, ok })
	if s.Endpoint != vals["SPACEFS_ENDPOINT"] || s.Bucket != "b" ||
		s.AccessKeyID != "ak" || s.SecretAccessKey != "sk" || s.Prefix != "sp/" {
		t.Errorf("applyenv incomplete: %+v", s)
	}
}

// unset takes variables away until the end of the test.
func unset(t *testing.T, names ...string) {
	for _, name := range names {
		t.Setenv(name, "") // so that it is put back
		os.Unsetenv(name)
	}
}

func TestLoadEnvFile(t *testing.T) {
	others := []string{"LD_PRELOAD", "XDG_STATE_HOME", "HTTPS_PROXY", "FOO", "MY_SPACEFS_BUCKET"}
	names := []string{"SPACEFS_TEST_A", "SPACEFS_TEST_B", "SPACEFS_TEST_C", "SPACEFS_TEST_D"}
	unset(t, append(names, others...)...)
	path := os.Getenv("PATH")
	t.Setenv("SPACEFS_TEST_B", "preset")
	p := writeTemp(t, "env", "# comment\nSPACEFS_TEST_A=hello\r\nSPACEFS_TEST_B=file\nSPACEFS_TEST_C=\"quoted value\"\nexport SPACEFS_TEST_D=mine\n"+
		"LD_PRELOAD=./p.so\nXDG_STATE_HOME=/nonexistent\nPATH=.\nexport HTTPS_PROXY=http://x\nexport FOO=bar\nMY_SPACEFS_BUCKET=x\nno line at all\n=\n")
	t.Setenv(envFile, p)
	if err := LoadEnvFile(); err != nil {
		t.Fatal(err)
	}
	for i, want := range []string{"hello", "preset", "quoted value", "mine"} {
		if got := os.Getenv(names[i]); got != want {
			t.Errorf("%s = %q, want %q", names[i], got, want)
		}
	}
	for _, name := range others {
		if v, set := os.LookupEnv(name); set {
			t.Errorf("%s=%s", name, v)
		}
	}
	if os.Getenv("PATH") != path {
		t.Error("PATH has changed")
	}
	if v := os.Getenv(envFile); v != "" {
		t.Errorf("the daemon would read %s again", v)
	}

	// Whoever names a file wants it to be used.
	bad := writeTemp(t, "bad", "SPACEFS_TEST E=very-secret\n")
	for _, p := range []string{bad, filepath.Join(t.TempDir(), "missing"), t.TempDir()} {
		t.Setenv(envFile, p)
		if err := LoadEnvFile(); err == nil || !strings.Contains(err.Error(), p) || strings.Contains(err.Error(), "very-secret") {
			t.Errorf("%s: %v", p, err)
		}
	}
}

// Nobody has named the .env in the current folder.
func TestStrayEnvFile(t *testing.T) {
	unset(t, envFile, "SPACEFS_BUCKET")
	for text, want := range map[string]bool{
		"": false,
		"FOO=bar\nexport X=y\nMY_SPACEFS_BUCKET=x": false,
		"FOO=bar\nexport SPACEFS_BUCKET=theirs\n":  true,
	} {
		t.Chdir(t.TempDir())
		if err := os.WriteFile(".env", []byte(text), 0o600); err != nil {
			t.Fatal(err)
		}
		if err := LoadEnvFile(); err != nil || os.Getenv("SPACEFS_BUCKET") != "" {
			t.Errorf("%q: used, or %v", text, err)
		}
		if got := StrayEnvFile(); got != want {
			t.Errorf("%q: %v", text, got)
		}
	}
	t.Chdir(t.TempDir())
	if StrayEnvFile() {
		t.Error("without a file")
	}
	if err := os.Mkdir(".env", 0o700); err != nil {
		t.Fatal(err)
	}
	if StrayEnvFile() {
		t.Error("with a folder")
	}
}
