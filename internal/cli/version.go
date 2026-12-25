package cli

type VersionCmd struct{}

// jsonInterface is the number of what the commands take and say with --json. The desktop app
// looks at it, as a build without a tag has no version that can be compared. It grows when
// the app needs something new.
const jsonInterface = 1

func (c *VersionCmd) Run(ctx *Context) error {
	if ctx.JSON {
		return ctx.printJSON(map[string]any{"version": Version, "interface": jsonInterface})
	}
	ctx.println("ospacefs %s", Version)
	return nil
}
