package cli

import (
	"encoding/json"
	"fmt"
)

func (c *Context) printJSON(v any) error {
	enc := json.NewEncoder(c.Stdout)
	enc.SetIndent("", "  ")
	return enc.Encode(v)
}

func (c *Context) println(format string, args ...any) {
	fmt.Fprintf(c.Stdout, format+"\n", args...)
}
