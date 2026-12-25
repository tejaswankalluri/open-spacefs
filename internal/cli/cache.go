package cli

import (
	"context"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"

	"github.com/tejaswankalluri/open-spacefs/internal/admin"
	"github.com/tejaswankalluri/open-spacefs/internal/daemonctl"
	"github.com/tejaswankalluri/open-spacefs/internal/pipeline"
)

// CacheCmd groups cache management commands.
type CacheCmd struct {
	Stats CacheStatsCmd `cmd:"" help:"Show cache stats for mounted spaces"`
	Clear CacheClearCmd `cmd:"" help:"Clear on-disk cache (space must be unmounted)"`
}

type CacheStatsCmd struct {
	Space string `name:"space" help:"Limit to one space"`
}

func (c *CacheStatsCmd) Run(ctx *Context) error {
	_ = daemonctl.ScrubStale()
	ents, damaged, err := daemonctl.ListEntries()
	if err != nil {
		return err
	}
	if err := damaged[c.Space]; err != nil {
		return err
	}
	var out []map[string]any
	for _, space := range slices.Sorted(maps.Keys(damaged)) {
		if c.Space == "" {
			out = append(out, map[string]any{"space": space, "error": damaged[space].Error()})
			if !ctx.JSON {
				ctx.println("%v", damaged[space])
			}
		}
	}
	for _, e := range ents {
		if c.Space != "" && e.Space != c.Space {
			continue
		}
		if !e.Running() {
			continue
		}
		var snap admin.Snapshot
		if err := daemonctl.FetchStatus(e.AdminAddr, &snap); err != nil {
			out = append(out, map[string]any{"space": e.Space, "error": err.Error()})
			continue
		}
		out = append(out, map[string]any{"space": e.Space, "stats": snap.Cache})
		if !ctx.JSON {
			cs := snap.Cache
			ctx.println("%s  hits=%d misses=%d evictions=%d used=%d/%d pinned=%d",
				e.Space, cs.Hits, cs.Misses, cs.Evictions, cs.BytesUsed, cs.Budget, cs.PinnedFiles)
		}
	}
	if ctx.JSON {
		return ctx.printJSON(map[string]any{"caches": out})
	}
	if len(out) == 0 {
		ctx.println("no live mounts")
	}
	return nil
}

type CacheClearCmd struct {
	Space string `name:"space" help:"Space whose local cache to clear (required)" required:""`
}

func (c *CacheClearCmd) Run(ctx *Context) error {
	if err := sanitizeSpace(c.Space); err != nil {
		return exitf(ExitUsage, "%v", err)
	}
	cfg, err := loadEffective(ctx)
	if err != nil {
		return err
	}
	dir := filepath.Join(cfg.Cache.Dir, "spaces", c.Space)
	mounted, err := daemonctl.WhileUnmounted(context.Background(), c.Space, func() error {
		if err := os.RemoveAll(dir); err != nil {
			return fmt.Errorf("clear cache %s: %w", dir, err)
		}
		return nil
	})
	if err != nil {
		return err
	}
	if mounted {
		return exitf(ExitAlreadyMounted, "unmount %s before clearing its cache", c.Space)
	}
	// What may be the only copy of a file stays.
	sayUnsaved(ctx, c.Space)
	staging := filepath.Join(cfg.Cache.Dir, "staging", "spaces", c.Space)
	if aside, _ := pipeline.Aside(cfg.Cache.Dir, c.Space); aside > 0 {
		// sayUnsaved has said that
	} else if left, _ := os.ReadDir(staging); len(left) > 0 {
		fmt.Fprintf(ctx.Stderr, "%s  changes of a daemon that did not end properly are kept: %s\n", c.Space, staging)
	}

	if ctx.JSON {
		return ctx.printJSON(map[string]string{"cleared": c.Space, "dir": dir})
	}
	ctx.println("cleared cache for %s (%s)", c.Space, dir)
	return nil
}

// sanitizeSpace rejects path traversal in space names used for filesystem paths.
func sanitizeSpace(space string) error {
	if space == "" || strings.Contains(space, "..") || strings.ContainsAny(space, `/\`) {
		return fmt.Errorf("invalid space name %q", space)
	}
	return nil
}
