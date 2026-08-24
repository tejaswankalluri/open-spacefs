package config

import (
	"os"
	"path/filepath"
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

func TestLoadDotEnv(t *testing.T) {
	dir := t.TempDir()
	p := writeTemp(t, ".env", `
# comment
SPACEFS_TEST_A=hello
SPACEFS_TEST_B="quoted value"
MALFORMED LINE
`)
	t.Setenv("SPACEFS_TEST_B", "preset")

	n, err := LoadDotEnv(p)
	if err == nil {
		t.Fatal("expected error for malformed line")
	}
	if n != 1 {
		t.Errorf("applied before error = %d, want 1", n)
	}
	if got := os.Getenv("SPACEFS_TEST_A"); got != "hello" {
		t.Errorf("A = %q", got)
	}
	if got := os.Getenv("SPACEFS_TEST_B"); got != "preset" {
		t.Errorf("B overridden: %q", got)
	}

	if n, err := LoadDotEnv(filepath.Join(dir, "missing.env")); err != nil || n != 0 {
		t.Errorf("missing file should be a no-op, got n=%d err=%v", n, err)
	}
}
