package config

import (
	"fmt"
	"net/url"
	"os"
	"path/filepath"

	"gopkg.in/yaml.v3"
)

const (
	DefaultBlockSize      = int64(4) << 20 // 4 MiB
	MinBlockSize          = int64(512) << 10
	MaxBlockSize          = int64(64) << 20
	DefaultBudgetBytes    = int64(20) << 30 // 20 GiB
	DefaultReadahead      = 3
	DefaultAttrTTLSeconds = 1
	DefaultStagingPool    = int64(256) << 20 // dirty-block RAM pool
	DefaultFlushWorkers   = 8                // parallel block uploads (architecture §7)
	DefaultGcGraceSeconds = 300              // superseded-block deletion delay
)

type Log struct {
	Level  string `yaml:"level"`  // debug|info|warn|error
	Format string `yaml:"format"` // text|json
}

type Storage struct {
	Endpoint        string `yaml:"endpoint"` // e.g. https://<account>.r2.cloudflarestorage.com
	Region          string `yaml:"region"`   // "auto" for R2; empty = provider default
	AccessKeyID     string `yaml:"access_key_id"`
	SecretAccessKey string `yaml:"secret_access_key"`
	Bucket          string `yaml:"bucket"`
	Prefix          string `yaml:"prefix"` // optional key prefix (space root)
}

type Cache struct {
	Dir         string `yaml:"dir"`          // sparse cache location
	BudgetBytes int64  `yaml:"budget_bytes"` // max on-disk cache size
	BlockSize   int64  `yaml:"block_size"`   // bytes, power of two
	Readahead   int    `yaml:"readahead"`    // blocks fetched ahead on sequential reads

	StagingPoolBytes int64 `yaml:"staging_pool_bytes"` // RAM cap for dirty blocks (ADR-014)
	FlushConcurrency int   `yaml:"flush_concurrency"`  // parallel block uploads (ADR-014)
	GcGraceSeconds   int   `yaml:"gc_grace_seconds"`   // delay before superseded blocks are deleted (ADR-015)
}

type Mount struct {
	AttrTTLSeconds int `yaml:"attr_ttl_seconds"`
}

type Config struct {
	Log     Log     `yaml:"log"`
	Storage Storage `yaml:"storage"`
	Cache   Cache   `yaml:"cache"`
	Mount   Mount   `yaml:"mount"`
}

func Defaults() Config {
	dir, _ := os.UserCacheDir()
	return Config{
		Cache: Cache{
			Dir:              filepath.Join(dir, "open-spacefs"),
			BudgetBytes:      DefaultBudgetBytes,
			BlockSize:        DefaultBlockSize,
			Readahead:        DefaultReadahead,
			StagingPoolBytes: DefaultStagingPool,
			FlushConcurrency: DefaultFlushWorkers,
			GcGraceSeconds:   DefaultGcGraceSeconds,
		},
		Mount: Mount{AttrTTLSeconds: DefaultAttrTTLSeconds},
	}
}

// Load reads a YAML config file over the defaults and validates the result.
// An empty path skips file loading entirely.
func Load(path string) (*Config, error) {
	cfg := Defaults()
	if path != "" {
		data, err := os.ReadFile(path)
		if err != nil {
			return nil, fmt.Errorf("config: read %s: %w", path, err)
		}
		if err := yaml.Unmarshal(data, &cfg); err != nil {
			return nil, fmt.Errorf("config: parse %s: %w", path, err)
		}
	}
	if err := cfg.Validate(); err != nil {
		return nil, fmt.Errorf("config: %w", err)
	}
	return &cfg, nil
}

// ApplyEnv overrides Storage fields from SPACEFS_* environment variables when set.
func (s *Storage) ApplyEnv(get func(string) (string, bool)) {
	apply := func(env string, dst *string) {
		if v, ok := get(env); ok && v != "" {
			*dst = v
		}
	}
	apply("SPACEFS_ENDPOINT", &s.Endpoint)
	apply("SPACEFS_REGION", &s.Region)
	apply("SPACEFS_ACCESS_KEY_ID", &s.AccessKeyID)
	apply("SPACEFS_SECRET_ACCESS_KEY", &s.SecretAccessKey)
	apply("SPACEFS_BUCKET", &s.Bucket)
	apply("SPACEFS_PREFIX", &s.Prefix)
}

func (c *Config) Validate() error {
	if err := validateLog(c.Log.Level, c.Log.Format); err != nil {
		return err
	}
	if err := c.Storage.validate(); err != nil {
		return err
	}
	return c.Cache.validate()
}

func validateLog(level, format string) error {
	switch level {
	case "", "debug", "info", "warn", "warning", "error":
	default:
		return fmt.Errorf("log.level %q invalid (debug|info|warn|error)", level)
	}
	switch format {
	case "", "text", "json":
	default:
		return fmt.Errorf("log.format %q invalid (text|json)", format)
	}
	return nil
}

func (s *Storage) validate() error {
	if s.Endpoint == "" && s.Bucket == "" {
		return nil // unconfigured storage is allowed until a mount needs it
	}
	u, err := url.Parse(s.Endpoint)
	if err != nil || u.Scheme != "https" && u.Scheme != "http" || u.Host == "" {
		return fmt.Errorf("storage.endpoint %q must be an absolute http(s) URL", s.Endpoint)
	}
	if s.Bucket == "" {
		return fmt.Errorf("storage.bucket required when storage.endpoint is set")
	}
	if (s.AccessKeyID == "") != (s.SecretAccessKey == "") {
		return fmt.Errorf("storage: access_key_id and secret_access_key must be set together")
	}
	return nil
}

func (c *Cache) validate() error {
	if c.Dir == "" {
		return fmt.Errorf("cache.dir must not be empty")
	}
	bs := c.BlockSize
	if bs < MinBlockSize || bs > MaxBlockSize || bs&(bs-1) != 0 {
		return fmt.Errorf("cache.block_size %d invalid (power of two, %d..%d)",
			bs, MinBlockSize, MaxBlockSize)
	}
	if c.BudgetBytes <= 0 {
		return fmt.Errorf("cache.budget_bytes %d must be positive", c.BudgetBytes)
	}
	if c.Readahead < 0 || c.Readahead > 32 {
		return fmt.Errorf("cache.readahead %d out of range 0..32", c.Readahead)
	}
	if c.StagingPoolBytes < 0 {
		return fmt.Errorf("cache.staging_pool_bytes %d must be >= 0", c.StagingPoolBytes)
	}
	if c.FlushConcurrency < 1 || c.FlushConcurrency > 64 {
		return fmt.Errorf("cache.flush_concurrency %d out of range 1..64", c.FlushConcurrency)
	}
	if c.GcGraceSeconds < 0 || c.GcGraceSeconds > 86400 {
		return fmt.Errorf("cache.gc_grace_seconds %d out of range 0..86400", c.GcGraceSeconds)
	}
	return nil
}
