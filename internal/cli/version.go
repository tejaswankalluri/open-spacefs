package cli

type VersionCmd struct{}

func (c *VersionCmd) Run(ctx *Context) error {
	if ctx.JSON {
		return ctx.printJSON(map[string]string{"version": Version})
	}
	ctx.println("ospacefs %s", Version)
	return nil
}
