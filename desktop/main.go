// Command ospacefs-desktop is a window for people who do not use a terminal. It is only a
// face: the program ospacefs does all the work, and spaces stay mounted without the app.
package main

import (
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"

	"github.com/wailsapp/wails/v3/pkg/application"

	"github.com/tejaswankalluri/open-spacefs/desktop/internal/program"
	"github.com/tejaswankalluri/open-spacefs/desktop/internal/ui"
)

func main() {
	dir, err := os.UserConfigDir()
	if err != nil {
		fmt.Fprintln(os.Stderr, "ospacefs-desktop:", err)
		os.Exit(1)
	}
	spaces := ui.New(program.Places(), filepath.Join(dir, "open-spacefs"))
	handler := spaces.Handler()
	app := application.New(application.Options{
		Name:   "Open-SpaceFS",
		Logger: slog.New(slog.NewTextHandler(io.Discard, nil)),
		Assets: application.AssetOptions{
			Handler:        handler,
			Middleware:     ui.Only(handler), // nothing of Wails itself can be called from the page
			DisableLogging: true,
		},
	})
	go spaces.Run(app.Context())
	app.Window.NewWithOptions(application.WebviewWindowOptions{Title: "Open-SpaceFS", Width: 1000, Height: 700, MinWidth: 420, MinHeight: 400, URL: "/"})
	if err := app.Run(); err != nil {
		fmt.Fprintln(os.Stderr, "ospacefs-desktop:", err)
		os.Exit(1)
	}
}
