package cli

import (
	"context"

	"github.com/tejaswankalluri/open-spacefs/internal/store"
)

// SpacesCmd groups space discovery commands.
type SpacesCmd struct {
	List SpacesListCmd `cmd:"" help:"List spaces in the configured bucket"`
}

type SpacesListCmd struct{}

func (c *SpacesListCmd) Run(ctx *Context) error {
	cfg, err := loadEffective(ctx)
	if err != nil {
		return err
	}
	if err := requireStorage(cfg); err != nil {
		return err
	}
	b, err := store.OpenS3(cfg.Storage)
	if err != nil {
		return err
	}
	defer b.Close()
	names, err := store.ListSpaceNames(context.Background(), b)
	if err != nil {
		return err
	}
	if ctx.JSON {
		return ctx.printJSON(map[string]any{"spaces": names})
	}
	if len(names) == 0 {
		ctx.println("(no spaces)")
		return nil
	}
	for _, n := range names {
		ctx.println("%s", n)
	}
	return nil
}
