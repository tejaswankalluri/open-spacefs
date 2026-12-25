package config

import (
	"errors"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"

	"gopkg.in/yaml.v3"
)

const (
	appName        = "open-spacefs"
	configFileName = "config.yaml"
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
	GcGraceSeconds   int   `yaml:"gc_grace_seconds"`   // delay before superseded blocks are deleted (ADR-015); new ones stay for pipeline.BlockAge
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

// UserConfigPath returns ~/.config/open-spacefs/config.yaml (XDG; ADR-018).
func UserConfigPath() (string, error) {
	if v := os.Getenv("XDG_CONFIG_HOME"); v != "" {
		return filepath.Join(v, appName, configFileName), nil
	}
	home, err := os.UserHomeDir()
	if err != nil {
		return "", fmt.Errorf("config: home dir: %w", err)
	}
	return filepath.Join(home, ".config", appName, configFileName), nil
}

// Load reads a YAML config file over the defaults and validates the result.
// An empty path skips file loading entirely.
func Load(path string) (*Config, error) {
	cfg, err := Read(path)
	if err != nil {
		return nil, err
	}
	if err := cfg.Validate(); err != nil {
		return nil, fmt.Errorf("config: %w", err)
	}
	return cfg, nil
}

// Read is Load for those who change the settings: they can be incomplete, as variables can
// have the rest.
func Read(path string) (*Config, error) {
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
	return &cfg, nil
}

// LoadEffective loads path (or the user config path when empty), then applies
// SPACEFS_* env overrides. Missing user config file is treated as defaults-only.
func LoadEffective(path string) (*Config, error) {
	if path == "" {
		p, err := UserConfigPath()
		if err != nil {
			return nil, err
		}
		path = p
	}
	cfg := Defaults()
	data, err := os.ReadFile(path)
	if err != nil {
		if !os.IsNotExist(err) {
			return nil, fmt.Errorf("config: read %s: %w", path, err)
		}
	} else {
		if err := yaml.Unmarshal(data, &cfg); err != nil {
			return nil, fmt.Errorf("config: parse %s: %w", path, err)
		}
	}
	cfg.Storage.ApplyEnv(os.LookupEnv)
	cfg.ApplyEnv(os.LookupEnv)
	if err := cfg.Validate(); err != nil {
		if StrayEnvFile() {
			return nil, fmt.Errorf("config: %w. The file .env in this folder is not read any more. To enter the values, run ospacefs setup. Or, if that file is yours, name it in the variable %s", err, envFile)
		}
		return nil, fmt.Errorf("config: %w", err)
	}
	return &cfg, nil
}

// Save writes cfg as YAML to path with mode 0600, creating parent dirs as needed.
func Save(path string, cfg *Config) error {
	if err := cfg.Validate(); err != nil {
		return fmt.Errorf("config: %w", err)
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		return fmt.Errorf("config: mkdir: %w", err)
	}
	data, err := yaml.Marshal(cfg)
	if err != nil {
		return fmt.Errorf("config: marshal: %w", err)
	}
	// CreateTemp makes it with mode 0600. Two can save at once.
	f, err := os.CreateTemp(filepath.Dir(path), filepath.Base(path)+".*.tmp")
	if err != nil {
		return fmt.Errorf("config: write: %w", err)
	}
	_, err = f.Write(data)
	if err == nil {
		err = f.Sync()
	}
	if err = errors.Join(err, f.Close()); err == nil {
		err = os.Rename(f.Name(), path)
	}
	if err != nil {
		_ = os.Remove(f.Name())
		return fmt.Errorf("config: write: %w", err)
	}
	return nil
}

// ApplyEnv overlays non-storage knobs from SPACEFS_* when set.
func (c *Config) ApplyEnv(get func(string) (string, bool)) {
	if v, ok := get("SPACEFS_CACHE_DIR"); ok && v != "" {
		c.Cache.Dir = v
	}
	if v, ok := get("SPACEFS_CACHE_BUDGET_BYTES"); ok && v != "" {
		if n, err := strconv.ParseInt(v, 10, 64); err == nil {
			c.Cache.BudgetBytes = n
		}
	}
	if v, ok := get("SPACEFS_LOG_LEVEL"); ok && v != "" {
		c.Log.Level = v
	}
	if v, ok := get("SPACEFS_LOG_FORMAT"); ok && v != "" {
		c.Log.Format = v
	}
}

// GetField returns a dotted config key as a string (secrets redacted unless showSecrets).
func (c *Config) GetField(key string, showSecrets bool) (string, error) {
	key = strings.TrimSpace(strings.ToLower(key))
	switch key {
	case "log.level":
		return c.Log.Level, nil
	case "log.format":
		return c.Log.Format, nil
	case "storage.endpoint":
		return c.Storage.Endpoint, nil
	case "storage.region":
		return c.Storage.Region, nil
	case "storage.access_key_id":
		if showSecrets {
			return c.Storage.AccessKeyID, nil
		}
		return redact(c.Storage.AccessKeyID), nil
	case "storage.secret_access_key":
		if showSecrets {
			return c.Storage.SecretAccessKey, nil
		}
		return redact(c.Storage.SecretAccessKey), nil
	case "storage.bucket":
		return c.Storage.Bucket, nil
	case "storage.prefix":
		return c.Storage.Prefix, nil
	case "cache.dir":
		return c.Cache.Dir, nil
	case "cache.budget_bytes":
		return strconv.FormatInt(c.Cache.BudgetBytes, 10), nil
	case "cache.block_size":
		return strconv.FormatInt(c.Cache.BlockSize, 10), nil
	case "cache.readahead":
		return strconv.Itoa(c.Cache.Readahead), nil
	case "cache.staging_pool_bytes":
		return strconv.FormatInt(c.Cache.StagingPoolBytes, 10), nil
	case "cache.flush_concurrency":
		return strconv.Itoa(c.Cache.FlushConcurrency), nil
	case "cache.gc_grace_seconds":
		return strconv.Itoa(c.Cache.GcGraceSeconds), nil
	case "mount.attr_ttl_seconds":
		return strconv.Itoa(c.Mount.AttrTTLSeconds), nil
	default:
		return "", fmt.Errorf("unknown config key %q", key)
	}
}

// SetField sets a dotted config key from a string value.
func (c *Config) SetField(key, value string) error {
	key = strings.TrimSpace(strings.ToLower(key))
	switch key {
	case "log.level":
		c.Log.Level = value
	case "log.format":
		c.Log.Format = value
	case "storage.endpoint":
		c.Storage.Endpoint = value
	case "storage.region":
		c.Storage.Region = value
	case "storage.access_key_id":
		c.Storage.AccessKeyID = value
	case "storage.secret_access_key":
		c.Storage.SecretAccessKey = value
	case "storage.bucket":
		c.Storage.Bucket = value
	case "storage.prefix":
		c.Storage.Prefix = value
	case "cache.dir":
		c.Cache.Dir = value
	case "cache.budget_bytes":
		n, err := strconv.ParseInt(value, 10, 64)
		if err != nil {
			return fmt.Errorf("cache.budget_bytes: %w", err)
		}
		c.Cache.BudgetBytes = n
	case "cache.block_size":
		n, err := strconv.ParseInt(value, 10, 64)
		if err != nil {
			return fmt.Errorf("cache.block_size: %w", err)
		}
		c.Cache.BlockSize = n
	case "cache.readahead":
		n, err := strconv.Atoi(value)
		if err != nil {
			return fmt.Errorf("cache.readahead: %w", err)
		}
		c.Cache.Readahead = n
	case "cache.staging_pool_bytes":
		n, err := strconv.ParseInt(value, 10, 64)
		if err != nil {
			return fmt.Errorf("cache.staging_pool_bytes: %w", err)
		}
		c.Cache.StagingPoolBytes = n
	case "cache.flush_concurrency":
		n, err := strconv.Atoi(value)
		if err != nil {
			return fmt.Errorf("cache.flush_concurrency: %w", err)
		}
		c.Cache.FlushConcurrency = n
	case "cache.gc_grace_seconds":
		n, err := strconv.Atoi(value)
		if err != nil {
			return fmt.Errorf("cache.gc_grace_seconds: %w", err)
		}
		c.Cache.GcGraceSeconds = n
	case "mount.attr_ttl_seconds":
		n, err := strconv.Atoi(value)
		if err != nil {
			return fmt.Errorf("mount.attr_ttl_seconds: %w", err)
		}
		c.Mount.AttrTTLSeconds = n
	default:
		return fmt.Errorf("unknown config key %q", key)
	}
	return c.Validate()
}

func redact(s string) string {
	if s == "" {
		return ""
	}
	return "***"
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
	if s.Endpoint == "" {
		return nil // incomplete config allowed until mount/verify
	}
	u, err := url.Parse(s.Endpoint)
	if err != nil || u.Scheme != "https" && u.Scheme != "http" || u.Host == "" {
		return fmt.Errorf("storage.endpoint %q must be an absolute http(s) URL", s.Endpoint)
	}
	if s.Bucket == "" {
		return fmt.Errorf("storage.bucket must be set when endpoint is provided")
	}
	if (s.AccessKeyID == "") != (s.SecretAccessKey == "") {
		return fmt.Errorf("storage.access_key_id and secret_access_key must both be set or both be empty")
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
