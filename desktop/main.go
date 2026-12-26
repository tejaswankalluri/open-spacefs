// Command ospacefs-desktop is a window for people who do not use a terminal. It is only a
// face: the program ospacefs does all the work, and spaces stay mounted without the app.
package main

import (
	_ "embed"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"

	"github.com/wailsapp/wails/v3/pkg/application"
	"github.com/wailsapp/wails/v3/pkg/events"

	"github.com/tejaswankalluri/open-spacefs/desktop/internal/program"
	"github.com/tejaswankalluri/open-spacefs/desktop/internal/ui"
)

// id is also the name of the .desktop file and of the icon, so that the desktop knows which
// window belongs to them.
const id = "io.github.tejaswankalluri.OpenSpaceFS"

// version is set when it is built.
var version = "dev"

//go:embed icon.png
var icon []byte

func main() {
	dir, err := os.UserConfigDir()
	if err != nil {
		fmt.Fprintln(os.Stderr, "ospacefs-desktop:", err)
		os.Exit(1)
	}
	if !sandboxWorks() {
		tell(noWindow, noWindowText)
		os.Exit(1)
	}
	spaces := ui.New(program.Places(), filepath.Join(dir, "open-spacefs"))
	spaces.Version = version
	handler := spaces.Handler()
	var shown atomic.Pointer[application.WebviewWindow]
	show := func() {
		if window := shown.Load(); window != nil { // else it is about to come
			window.Show()
			window.UnMinimise()
			window.Focus()
		}
	}
	app := application.New(application.Options{
		Name:   "Open-SpaceFS",
		Icon:   icon,
		Logger: slog.New(slog.NewTextHandler(io.Discard, nil)),
		Linux:  application.LinuxOptions{ApplicationID: id, ProgramName: id},
		SingleInstance: &application.SingleInstanceOptions{
			UniqueID:               id,
			OnSecondInstanceLaunch: func(application.SecondInstanceData) { show() },
		},
		Assets: application.AssetOptions{
			Handler:        handler,
			Middleware:     ui.Only(handler), // nothing of Wails itself can be called from the page
			DisableLogging: true,
		},
	})
	window := app.Window.NewWithOptions(application.WebviewWindowOptions{Title: "Open-SpaceFS", Width: 1000, Height: 700, MinWidth: 420, MinHeight: 400, URL: "/"})
	shown.Store(window)
	window.RegisterHook(events.Common.WindowClosing, func(e *application.WindowEvent) {
		if iconIsShown() { // else the app would be running where nobody can find it
			e.Cancel()
			window.Hide()
		}
	})
	addIcon(app, spaces, ui.Show{Window: show, Quit: app.Quit})
	go spaces.Run(app.Context())
	if err := app.Run(); err != nil {
		fmt.Fprintln(os.Stderr, "ospacefs-desktop:", err)
		os.Exit(1)
	}
}

// addIcon puts the icon into the bar, with a menu that follows the spaces.
func addIcon(app *application.App, spaces *ui.App, show ui.Show) {
	tray := app.SystemTray.New()
	tray.SetIcon(icon)
	tray.SetLabel("Open-SpaceFS")
	var mu sync.Mutex
	var was string
	update := func() {
		mu.Lock()
		defer mu.Unlock()
		items := spaces.Menu(show)
		if text := ui.Text(items); text != was {
			was = text
			tray.SetMenu(menu(app.NewMenu(), items))
		}
	}
	update()
	changed := make(chan struct{}, 1)
	spaces.OnChange(func() {
		select {
		case changed <- struct{}{}:
		default:
		}
	})
	go func() { // not in OnChange: SetMenu waits for the main thread
		for {
			select {
			case <-changed:
				update()
			case <-app.Context().Done():
				return
			}
		}
	}()
}

func menu(m *application.Menu, items []ui.Item) *application.Menu {
	for _, it := range items {
		switch {
		case it.Label == "":
			m.AddSeparator()
		case len(it.Items) > 0:
			menu(m.AddSubmenu(it.Label), it.Items)
		case it.Do == nil:
			m.Add(it.Label).SetEnabled(false)
		default:
			m.Add(it.Label).OnClick(func(*application.Context) { go it.Do() })
		}
	}
	return m
}
