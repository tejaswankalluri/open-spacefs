package ui

import (
	"strings"
)

// Item is one line of the menu of the icon.
type Item struct {
	Label string // empty for a line between groups
	Do    func() // nil if it cannot be clicked
	Items []Item
}

// Show is what the menu needs of the window.
type Show struct {
	Window func()
	Quit   func()
}

// Menu returns what the icon offers now. What it does ends in the window only if it fails.
func (a *App) Menu(show Show) []Item {
	s := a.State()
	quit := Item{Label: "Quit", Do: show.Quit}
	open := Item{Label: "Open window", Do: show.Window}
	switch {
	case !s.Ready:
		return []Item{{Label: "Looking for your spaces"}, {}, open, quit}
	case s.Problem != nil && len(s.Spaces) == 0:
		return []Item{{Label: s.Problem.Text}, {}, open, quit}
	case s.Setup:
		return []Item{{Label: "Connect your bucket", Do: show.Window}, {}, quit}
	}
	var items []Item
	sync := false
	for _, sp := range s.Spaces {
		text := sp.Text
		if sp.Error != nil {
			text = "Needs you"
		}
		if sp.Busy != "" {
			text = sp.Busy
		}
		sub := []Item{}
		add := func(can bool, label string, do func(string) error) {
			if can {
				sub = append(sub, Item{Label: label, Do: func() { a.fromMenu(sp.Name, do, show.Window) }})
			}
		}
		add(sp.CanOpen, "Open folder", a.Open)
		add(sp.CanSync && sp.State != Uploaded, "Sync now", a.Sync)
		add(sp.CanMount, "Mount", a.Mount)
		add(sp.CanUnmount, "Unmount", a.Unmount)
		items = append(items, Item{Label: sp.Name + ": " + text, Items: sub})
		sync = sync || sp.CanSync && sp.State != Uploaded
	}
	if len(items) == 0 {
		items = append(items, Item{Label: "No spaces yet"})
	}
	items = append(items, Item{})
	if sync {
		items = append(items, Item{Label: "Sync all", Do: a.SyncAll})
	}
	return append(items, Item{Label: "New space", Do: func() { a.askNew(); show.Window() }}, open, Item{}, quit)
}

// fromMenu does something and shows the window if it fails: a menu has no place for errors.
func (a *App) fromMenu(name string, do func(string) error, window func()) {
	if err := do(name); err != nil {
		a.update(func() {
			if act := a.acts[name]; act == nil || act.busy == "" {
				a.acts[name] = &action{err: message(err)}
			}
		})
		window()
		return
	}
	a.mu.Lock()
	act := a.acts[name]
	failed := act != nil && act.busy == "" && act.err != nil // it has ended already
	if act != nil {
		act.failed = window
	}
	a.mu.Unlock()
	if failed {
		window()
	}
}

// askNew lets the page open the form for a new space.
func (a *App) askNew() { a.update(func() { a.newAsked++ }) }

// Text is the whole menu as text. A menu that did not change is not made again, since that
// would close it under the mouse.
func Text(items []Item) string {
	var b strings.Builder
	for _, it := range items {
		b.WriteString(it.Label)
		if it.Do != nil {
			b.WriteString(" *")
		}
		if len(it.Items) > 0 {
			b.WriteString(" (" + strings.ReplaceAll(Text(it.Items), "\n", "; ") + ")")
		}
		b.WriteString("\n")
	}
	return b.String()
}
