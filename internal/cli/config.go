package cli

import (
	"context"
	"fmt"
	"os"

	"github.com/tejaswankalluri/open-spacefs/internal/config"
	"github.com/tejaswankalluri/open-spacefs/internal/store"
)

// ConfigCmd groups config subcommands.
type ConfigCmd struct {
	Path   ConfigPathCmd   `cmd:"" help:"Print the user config file path"`
	Get    ConfigGetCmd    `cmd:"" help:"Get a config value"`
	Set    ConfigSetCmd    `cmd:"" help:"Set a config value and persist"`
	Verify ConfigVerifyCmd `cmd:"" help:"Probe object-storage connectivity"`
}

type ConfigPathCmd struct{}

func (c *ConfigPathCmd) Run(ctx *Context) error {
	path, err := configPath(ctx)
	if err != nil {
		return err
	}
	if ctx.JSON {
		return ctx.printJSON(map[string]string{"path": path})
	}
	ctx.println("%s", path)
	return nil
}

type ConfigGetCmd struct {
	Key         string `arg:"" optional:"" help:"Dotted key (omit to dump all non-secret fields)"`
	ShowSecrets bool   `name:"show-secrets" help:"Print credential values"`
}

func (c *ConfigGetCmd) Run(ctx *Context) error {
	cfg, path, err := loadConfigForEdit(ctx)
	if err != nil {
		return err
	}
	_ = path
	if c.Key == "" {
		keys := []string{
			"log.level", "log.format",
			"storage.endpoint", "storage.region", "storage.bucket", "storage.prefix",
			"storage.access_key_id", "storage.secret_access_key",
			"cache.dir", "cache.budget_bytes", "cache.block_size", "cache.readahead",
			"cache.staging_pool_bytes", "cache.flush_concurrency", "cache.gc_grace_seconds",
			"mount.attr_ttl_seconds",
		}
		out := map[string]string{}
		for _, k := range keys {
			v, _ := cfg.GetField(k, c.ShowSecrets)
			out[k] = v
		}
		if ctx.JSON {
			return ctx.printJSON(out)
		}
		for _, k := range keys {
			ctx.println("%s=%s", k, out[k])
		}
		return nil
	}
	v, err := cfg.GetField(c.Key, c.ShowSecrets)
	if err != nil {
		return exitf(ExitUsage, "%v", err)
	}
	if ctx.JSON {
		return ctx.printJSON(map[string]string{"key": c.Key, "value": v})
	}
	ctx.println("%s", v)
	return nil
}

type ConfigSetCmd struct {
	Key   string `arg:"" help:"Dotted config key"`
	Value string `arg:"" help:"Value to set"`
}

func (c *ConfigSetCmd) Run(ctx *Context) error {
	cfg, path, err := loadConfigForEdit(ctx)
	if err != nil {
		return err
	}
	if err := cfg.SetField(c.Key, c.Value); err != nil {
		return exitf(ExitUsage, "%v", err)
	}
	if err := config.Save(path, cfg); err != nil {
		return err
	}
	if ctx.JSON {
		return ctx.printJSON(map[string]string{"path": path, "key": c.Key, "value": c.Value})
	}
	ctx.println("set %s (saved %s)", c.Key, path)
	return nil
}

type ConfigVerifyCmd struct{}

func (c *ConfigVerifyCmd) Run(ctx *Context) error {
	cfg, err := loadEffective(ctx)
	if err != nil {
		return err
	}
	if cfg.Storage.Endpoint == "" || cfg.Storage.Bucket == "" {
		return exitf(ExitNotConfigured, "storage not configured: set storage.endpoint/bucket (ospacefs config set) or SPACEFS_* env")
	}
	b, err := store.OpenS3(cfg.Storage)
	if err != nil {
		return err
	}
	defer b.Close()
	if err := b.Probe(context.Background()); err != nil {
		return fmt.Errorf("probe %s: %w", cfg.Storage.Bucket, err)
	}
	if ctx.JSON {
		return ctx.printJSON(map[string]string{
			"status":   "ok",
			"bucket":   cfg.Storage.Bucket,
			"endpoint": cfg.Storage.Endpoint,
		})
	}
	ctx.println("OK: bucket %q reachable at %s", cfg.Storage.Bucket, cfg.Storage.Endpoint)
	return nil
}

func configPath(ctx *Context) (string, error) {
	if ctx.ConfigFile != "" {
		return ctx.ConfigFile, nil
	}
	return config.UserConfigPath()
}

func loadConfigForEdit(ctx *Context) (*config.Config, string, error) {
	if _, err := config.LoadDotEnv(".env"); err != nil {
		return nil, "", err
	}
	path, err := configPath(ctx)
	if err != nil {
		return nil, "", err
	}
	cfg := config.Defaults()
	_, err = os.ReadFile(path)
	if err != nil {
		if !os.IsNotExist(err) {
			return nil, "", err
		}
	} else {
		loaded, err := config.Load(path)
		if err != nil {
			return nil, "", err
		}
		cfg = *loaded
	}
	return &cfg, path, nil
}

func loadEffective(ctx *Context) (*config.Config, error) {
	if _, err := config.LoadDotEnv(".env"); err != nil {
		return nil, err
	}
	path := ctx.ConfigFile
	return config.LoadEffective(path)
}

// requireStorage ensures endpoint/bucket/creds exist.
func requireStorage(cfg *config.Config) error {
	if cfg.Storage.Endpoint == "" || cfg.Storage.Bucket == "" {
		return exitf(ExitNotConfigured, "storage not configured")
	}
	if cfg.Storage.AccessKeyID == "" {
		return exitf(ExitNotConfigured, "missing storage credentials")
	}
	return nil
}
