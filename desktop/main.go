// Command ospacefs-desktop is a window for people who do not use a terminal. It is only a
// face: the program ospacefs does all the work, and drives stay mounted without the app.
package main

import (
	"fmt"
	"io"
	"log/slog"
	"os"

	"github.com/wailsapp/wails/v3/pkg/application"

	"github.com/tejaswankalluri/open-spacefs/desktop/internal/ui"
)

func main() {
	handler := ui.Handler()
	app := application.New(application.Options{
		Name:   "Open-SpaceFS",
		Logger: slog.New(slog.NewTextHandler(io.Discard, nil)),
		Assets: application.AssetOptions{
			Handler:        handler,
			Middleware:     ui.Only(handler), // nothing of Wails itself can be called from the page
			DisableLogging: true,
		},
	})
	app.Window.NewWithOptions(application.WebviewWindowOptions{Title: "Open-SpaceFS", Width: 760, Height: 620, URL: "/"})
	if err := app.Run(); err != nil {
		fmt.Fprintln(os.Stderr, "ospacefs-desktop:", err)
		os.Exit(1)
	}
}
