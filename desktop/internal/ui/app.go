// Package ui is what the app shows, and what it can be asked for. The window and the icon in
// the top bar are two faces of the same App.
package ui

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/tejaswankalluri/open-spacefs/desktop/internal/program"
)

// How often to look. The status asks only the daemons on this computer. A list asks the
// bucket, with one request for each 1000 objects, so it is made only when there is a reason.
var (
	seenEvery   = 3 * time.Second  // while the window is looked at
	hiddenEvery = 15 * time.Second // for the icon
	listEvery   = 10 * time.Minute // at most, after an upload
)

const (
	statusWait = 30 * time.Second
	listWait   = 10 * time.Minute
	checkWait  = 90 * time.Second
	actionWait = 30 * time.Minute // it ends earlier by itself
)

// State is all that the page shows.
type State struct {
	Ready   bool             `json:"ready"`             // the first look is over
	Problem *program.Message `json:"problem,omitempty"` // nothing works
	Setup   bool             `json:"setup"`             // it does not know the bucket yet
	Bucket  string           `json:"bucket,omitempty"`

	Spaces    []Space          `json:"spaces"`
	Listing   bool             `json:"listing"`         // the bucket is being asked
	Listed    time.Time        `json:"listed,omitzero"` // when it has answered
	ListError *program.Message `json:"listError,omitempty"`
	Bytes     *int64           `json:"bytes,omitempty"` // of all spaces
	Creating  string           `json:"creating,omitempty"`
	Warning   *program.Message `json:"warning,omitempty"` // of the settings

	NewAsked int `json:"newAsked"` // goes up when the menu of the icon wants the form for a new space

	Version string `json:"version"`           // of the app
	Command string `json:"command,omitempty"` // which ospacefs it uses, if that is of another version

	Theme string `json:"theme"`
	Hint  bool   `json:"hint"` // say once that spaces stay mounted without the app
}

// App knows how all spaces are.
type App struct {
	Version string // of the app itself. Set it before Run.

	places []string
	dir    string // for what the app itself remembers
	// open shows a folder in the file manager.
	open func(folder string) error

	wake   chan struct{} // look at the status now
	relist chan struct{}

	mu       sync.Mutex
	program  *program.Program
	problem  *program.Message
	ready    bool
	setup    bool
	settings Settings
	status   statusAnswer
	looks    int // how many have begun
	looked   int // the number of the one that status is from
	names    []string
	sizes    map[string]int64
	listed   time.Time
	listErr  *program.Message
	listing  bool
	stale    bool // something was uploaded since the list
	creating string
	warning  *program.Message
	newAsked int
	acts     map[string]*action
	prefs    prefs
	seen     time.Time // when the page has asked last
	changed  func()
}

// action is the last one with a space.
type action struct {
	busy   string
	err    *program.Message
	about  string
	failed func() // called if it fails
}

type prefs struct {
	Theme string `json:"theme,omitempty"`
	Hint  bool   `json:"hint,omitempty"` // it was read
}

var themes = []string{"system", "light", "dark"}

// New returns an App that keeps its few settings in dir.
func New(places []string, dir string) *App {
	a := &App{
		Version: "dev",
		places:  places, dir: dir, open: openFolder,
		wake: make(chan struct{}, 1), relist: make(chan struct{}, 1),
		sizes: map[string]int64{}, acts: map[string]*action{}, changed: func() {},
	}
	if data, err := os.ReadFile(a.prefsFile()); err == nil {
		_ = json.Unmarshal(data, &a.prefs) // else the defaults
	}
	if !slices.Contains(themes, a.prefs.Theme) { // it goes into the page
		a.prefs.Theme = themes[0]
	}
	return a
}

func (a *App) prefsFile() string { return filepath.Join(a.dir, "desktop.json") }

// OnChange calls f whenever something may have changed. Call it before Run.
func (a *App) OnChange(f func()) { a.changed = f }

// Run looks how everything is until ctx ends. What ospacefs does goes on after that.
func (a *App) Run(ctx context.Context) {
	a.find(ctx)
	go func() {
		for {
			select {
			case <-a.relist: // find asks for the first one
				a.list(ctx)
			case <-ctx.Done():
				return
			}
		}
	}()
	for ctx.Err() == nil {
		a.look(ctx)
		every := hiddenEvery
		if a.watched() {
			every = seenEvery
		}
		select {
		case <-a.wake:
		case <-time.After(every):
		case <-ctx.Done():
		}
	}
}

func poke(c chan struct{}) {
	select {
	case c <- struct{}{}:
	default:
	}
}

// watched reports whether the page is looked at.
func (a *App) watched() bool {
	a.mu.Lock()
	defer a.mu.Unlock()
	return time.Since(a.seen) < 2*seenEvery
}

func (a *App) update(f func()) {
	a.mu.Lock()
	f()
	a.mu.Unlock()
	a.changed()
}

// find looks for ospacefs. Without one it is tried again with each look, so that the app goes
// on when it is installed.
func (a *App) find(ctx context.Context) *program.Program {
	a.mu.Lock()
	p := a.program
	a.mu.Unlock()
	if p != nil {
		return p
	}
	p, err := program.Find(ctx, a.places)
	a.update(func() { a.program, a.problem = p, message(err) })
	if p != nil {
		a.readSettings(ctx, p)
		poke(a.relist)
	}
	return p
}

func (a *App) readSettings(ctx context.Context, p *program.Program) {
	ctx, cancel := context.WithTimeout(ctx, statusWait)
	defer cancel()
	var v map[string]string
	if p.Run(ctx, nil, &v, "config", "get") != nil {
		return // the list will say it
	}
	a.update(func() {
		a.settings = Settings{
			Endpoint: v["storage.endpoint"], Region: v["storage.region"], Bucket: v["storage.bucket"],
			HasKey: v["storage.access_key_id"] != "" && v["storage.secret_access_key"] != "", // stars
		}
		a.settings.service()
	})
}

func (a *App) look(ctx context.Context) {
	p := a.find(ctx)
	if p == nil {
		a.update(func() { a.ready = true })
		return
	}
	ctx, cancel := context.WithTimeout(ctx, statusWait)
	defer cancel()
	var st statusAnswer
	n := a.beginLook()
	err := p.Run(ctx, nil, &st, "status")
	if err != nil && errors.Is(ctx.Err(), context.Canceled) {
		return
	}
	a.update(func() {
		a.ready = true
		a.problem = message(err)
		if err != nil {
			if _, gone := os.Stat(p.Path); gone != nil {
				a.program = nil // look for another one
			}
			return // what was known is still there
		}
		if n < a.looked {
			return // an action has ended since then, and has looked after that
		}
		if a.uploaded(st) {
			a.stale = true
		}
		a.status, a.looked = st, n
		if a.stale && time.Since(a.seen) < 2*seenEvery && time.Since(a.listed) > listEvery && !a.listing {
			poke(a.relist)
		}
	})
}

// beginLook numbers the looks, so that an older one does not replace a newer one.
func (a *App) beginLook() int {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.looks++
	return a.looks
}

// uploaded reports whether a space has less to upload than before.
func (a *App) uploaded(now statusAnswer) bool {
	left := map[string]int64{}
	for _, r := range a.status.Mounts {
		if n := describe(r, "").Left; n != nil {
			left[r.Space] = *n
		}
	}
	return slices.ContainsFunc(now.Mounts, func(r mountRow) bool {
		n := describe(r, "").Left
		return n != nil && *n < left[r.Space]
	})
}

func (a *App) list(ctx context.Context) {
	a.mu.Lock()
	p := a.program
	a.listing = p != nil
	a.mu.Unlock()
	if p == nil {
		return
	}
	a.changed()
	ctx, cancel := context.WithTimeout(ctx, listWait)
	defer cancel()
	var l listAnswer
	err := message(p.Run(ctx, nil, &l, "spaces", "list"))
	a.update(func() {
		a.listing = false
		a.setup = err != nil && err.Code == "not-configured"
		a.listErr = err
		if a.setup {
			a.listErr = nil
		}
		if err != nil {
			return // the names and sizes from before stay
		}
		a.names, a.sizes, a.listed, a.stale = l.Spaces, map[string]int64{}, time.Now(), false
		for name, size := range l.Sizes {
			a.sizes[name] = size.Bytes
		}
	})
}

// State returns how everything is now.
func (a *App) State() State {
	a.mu.Lock()
	defer a.mu.Unlock()
	command := "ospacefs"
	if a.program != nil {
		command = a.program.Path
	}
	s := State{
		// Whether it must be set up is known at the latest after the first list.
		Ready:   a.ready && (a.problem != nil || a.setup || a.settings.Endpoint+a.settings.Account != "" || a.listErr != nil || !a.listed.IsZero()),
		Problem: a.problem, Setup: a.setup, Bucket: a.settings.Bucket,
		Spaces: merge(a.names, a.sizes, a.status, command), Listing: a.listing, Listed: a.listed, ListError: a.listErr, Creating: a.creating, Warning: a.warning, NewAsked: a.newAsked,
		Version: a.Version, Theme: a.prefs.Theme,
	}
	if a.program != nil && a.program.Version != a.Version {
		s.Command = fmt.Sprintf("It uses ospacefs %s, which is at %s", a.program.Version, a.program.Path)
	}
	var sum int64
	for i := range s.Spaces {
		sp := &s.Spaces[i]
		if sp.Bytes != nil {
			sum += *sp.Bytes
		}
		if sp.CanOpen && !a.prefs.Hint {
			s.Hint = true
		}
		if act := a.acts[sp.Name]; act != nil {
			sp.Busy, sp.Error, sp.About = act.busy, act.err, act.about
			if sp.Busy != "" {
				sp.CanMount, sp.CanUnmount, sp.CanSync = false, false, false
			}
		}
	}
	if !s.Listed.IsZero() {
		s.Bytes = &sum
	}
	return s
}

// Watch says that the page has asked.
func (a *App) Watch() {
	hidden := !a.watched()
	a.mu.Lock()
	a.seen = time.Now()
	a.mu.Unlock()
	if hidden {
		poke(a.wake)
	}
}

func (a *App) space(name string) (Space, error) {
	for _, s := range a.State().Spaces {
		if s.Name == name {
			return s, nil
		}
	}
	return Space{}, &program.Message{Code: "unknown", Text: "This space is not in the list any more."}
}

// noProgram is the answer to all that needs ospacefs. The caller holds the lock.
func (a *App) noProgram() error {
	if a.problem == nil {
		return &program.Message{Code: "starting", Text: "The app is still starting.", Next: "Try again in a moment."}
	}
	return a.problem
}

// start does something with a space. It does not wait for the end, so that nothing of the app
// waits for a slow connection. The State says what goes on.
func (a *App) start(name, busy string, do func(context.Context, *program.Program) (about string, err error)) error {
	a.mu.Lock()
	p, old := a.program, a.acts[name]
	if p == nil {
		defer a.mu.Unlock()
		return a.noProgram()
	}
	if old != nil && old.busy != "" {
		a.mu.Unlock()
		return &program.Message{Code: "busy", Text: "Something is being done with this space already.", Next: "Wait until that has ended."}
	}
	act := &action{busy: busy}
	a.acts[name] = act
	a.mu.Unlock()
	a.changed()
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), actionWait)
		defer cancel()
		about, err := do(ctx, p)
		a.lookNow(p)
		m := message(err)
		var failed func()
		a.update(func() {
			failed = act.failed
			if a.acts[name] == act { // not one with the same name in another bucket
				a.acts[name] = &action{err: m, about: about}
			}
		})
		if m != nil && failed != nil {
			failed()
		}
	}()
	return nil
}

// lookNow reads the status, so that the end of an action and its effect are seen together.
func (a *App) lookNow(p *program.Program) {
	ctx, cancel := context.WithTimeout(context.Background(), statusWait)
	defer cancel()
	var st statusAnswer
	n := a.beginLook()
	if p.Run(ctx, nil, &st, "status") != nil {
		return
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	if n > a.looked {
		a.status, a.looked = st, n
	}
}

// Mount mounts a space at the usual folder.
func (a *App) Mount(name string) error {
	if s, err := a.space(name); err != nil || !s.CanMount {
		return err
	}
	return a.start(name, "Mounting", func(ctx context.Context, p *program.Program) (string, error) {
		var out struct {
			Warnings []program.Message `json:"warnings"`
			About    string            `json:"about"`
		}
		err := p.Run(ctx, nil, &out, "mount", "--", name)
		var about []string
		for _, w := range out.Warnings {
			about = append(about, w.Error())
		}
		if out.About != "" {
			about = append(about, out.About)
		}
		return strings.Join(about, "\n\n"), err
	})
}

// Unmount waits for the upload, and stops nothing by force.
func (a *App) Unmount(name string) error {
	if s, err := a.space(name); err != nil || !s.CanUnmount {
		return err
	}
	return a.start(name, "Unmounting", func(ctx context.Context, p *program.Program) (string, error) {
		return "", p.Run(ctx, nil, new(struct{}), "unmount", "--", name)
	})
}

// Sync waits until all that was saved is uploaded.
func (a *App) Sync(name string) error {
	if s, err := a.space(name); err != nil || !s.CanSync {
		return err
	}
	return a.start(name, "Uploading", func(ctx context.Context, p *program.Program) (string, error) {
		return "", p.Run(ctx, nil, new(struct{}), "sync", "--", name)
	})
}

// SyncAll is Sync for all that can.
func (a *App) SyncAll() {
	for _, s := range a.State().Spaces {
		if s.CanSync {
			_ = a.Sync(s.Name)
		}
	}
}

// cleanup runs one cleanup command of ospacefs for a space, without waiting for its end.
func (a *App) cleanup(name, busy string, args ...string) error {
	if _, err := a.space(name); err != nil {
		return err
	}
	return a.start(name, busy, func(ctx context.Context, p *program.Program) (string, error) {
		var out struct {
			FreedNow int64 `json:"freed_now_bytes,omitempty"`
		}
		err := p.Run(ctx, nil, &out, append([]string{"cleanup", name}, args...)...)
		if err != nil {
			return "", err
		}
		if out.FreedNow > 0 {
			return fmt.Sprintf("Freed now: %s.", bytesText(out.FreedNow)), nil
		}
		return "", nil
	})
}

// CleanupOn switches the cleanup of a space on, on this computer.
func (a *App) CleanupOn(name string) error {
	return a.cleanup(name, "Turning the cleanup on", "--on")
}

// CleanupOff switches the cleanup of a space off.
func (a *App) CleanupOff(name string) error {
	return a.cleanup(name, "Turning the cleanup off", "--off")
}

// CleanupNow frees now what has waited long enough. The click is the yes that the command wants.
func (a *App) CleanupNow(name string) error {
	return a.cleanup(name, "Freeing now", "--now", "--yes")
}

// CleanupTake takes the cleanup of a space over from another computer.
func (a *App) CleanupTake(name string) error {
	return a.cleanup(name, "Taking over the cleanup", "--take")
}

// CleanupClearAlarm allows the cleanup again after the alarm with this ID.
func (a *App) CleanupClearAlarm(name, id string) error {
	s, err := a.space(name)
	if err != nil {
		return err
	}
	if id == "" || s.Alarm != id {
		return &program.Message{Code: "other-alarm", Text: "This alarm is not there any more."}
	}
	return a.cleanup(name, "Clearing the alarm", "--clear-alarm", id)
}

// CleanupSeen marks a message of the cleanup of a space as seen.
func (a *App) CleanupSeen(name, id string) error {
	if id == "" {
		return &program.Message{Code: "other-news", Text: "This message is not there any more."}
	}
	return a.cleanup(name, "Noting the message", "--seen", id)
}

// Open shows the folder of a mounted space. The path comes from its daemon.
func (a *App) Open(name string) error {
	s, err := a.space(name)
	if err != nil {
		return err
	}
	if !s.CanOpen || !filepath.IsAbs(s.Folder) {
		return &program.Message{Code: "not-mounted", Text: "This space is not mounted."}
	}
	return a.open(s.Folder)
}

func openFolder(folder string) error {
	cmd := exec.Command("/usr/bin/xdg-open", folder) // it can wait for a file manager
	if err := cmd.Start(); err != nil {
		return &program.Message{Code: "no-file-manager", Text: "The folder cannot be opened: " + err.Error(), Next: "It is at " + folder}
	}
	go func() { _ = cmd.Wait() }()
	return nil
}

// Create makes a new space. It returns when it is there or cannot be made.
func (a *App) Create(name string) error {
	if s, err := a.space(name); err == nil && s.Name != "" { // ospacefs has no objection if it is empty
		return &program.Message{Code: "exists", Text: "There is a space with this name already.", Next: buttons["exists"]}
	}
	a.mu.Lock()
	p := a.program
	if p == nil || a.creating != "" {
		defer a.mu.Unlock()
		if p == nil {
			return a.noProgram()
		}
		return &program.Message{Code: "busy", Text: "Another space is being made.", Next: "Wait until that has ended."}
	}
	a.creating = name
	a.mu.Unlock()
	a.changed()
	ctx, cancel := context.WithTimeout(context.Background(), actionWait)
	defer cancel()
	var out struct{ About string }
	err := p.Run(ctx, nil, &out, "create", "--", name)
	a.update(func() {
		a.creating = ""
		if err == nil {
			if !slices.Contains(a.names, name) {
				a.names = append(a.names, name)
			}
			a.acts[name] = &action{about: out.About}
		}
	})
	if err == nil {
		poke(a.relist)
	}
	return err
}

// Settings returns the saved values.
func (a *App) Settings() Settings {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.settings
}

// Save checks the values and saves them if they work, or anyway if the user says so. The secret goes only into the standard input of
// ospacefs.
func (a *App) Save(in Input) error {
	a.mu.Lock()
	p, no := a.program, a.noProgram()
	a.mu.Unlock()
	if p == nil {
		return no
	}
	values, err := in.values()
	if err != nil {
		return err
	}
	data, err := json.Marshal(values)
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(context.Background(), checkWait)
	defer cancel()
	args := []string{"setup", "--stdin"}
	if in.SaveAnyway {
		args = append(args, "--save-anyway")
	}
	var out struct {
		Warnings []*program.Message `json:"warnings"`
	}
	m := message(p.Run(ctx, data, &out, args...))
	if m == nil {
		a.readSettings(ctx, p)
		a.update(func() {
			a.setup, a.listErr, a.warning = false, nil, nil
			if len(out.Warnings) > 0 {
				a.warning = out.Warnings[0]
			}
			a.names, a.sizes, a.listed = nil, map[string]int64{}, time.Time{} // of another bucket perhaps
		})
		poke(a.relist)
		return nil
	}
	if in.Secret != "" { // ospacefs does not say it, but this is the last place to look
		clean := *m
		clean.Text = strings.ReplaceAll(m.Text, in.Secret, "***")
		clean.Next = strings.ReplaceAll(m.Next, in.Secret, "***")
		m = &clean
	}
	return m
}

// Refresh looks at everything again.
func (a *App) Refresh() {
	poke(a.wake)
	poke(a.relist)
}

// Dismiss forgets what was said about a space.
func (a *App) Dismiss(name string) {
	a.update(func() {
		if act := a.acts[name]; act != nil && act.busy == "" {
			delete(a.acts, name)
		}
	})
}

// SetTheme takes system, light or dark.
func (a *App) SetTheme(theme string) error {
	if !slices.Contains(themes, theme) {
		return &program.Message{Code: "bad-theme", Text: "There is no such look."}
	}
	a.update(func() { a.prefs.Theme = theme })
	return a.savePrefs()
}

// HintRead says that the user has read that spaces stay mounted without the app.
func (a *App) HintRead() error {
	a.update(func() { a.prefs.Hint = true })
	return a.savePrefs()
}

func (a *App) savePrefs() error {
	a.mu.Lock()
	defer a.mu.Unlock()
	data, err := json.Marshal(a.prefs)
	if err != nil {
		return err
	}
	if err := os.MkdirAll(a.dir, 0o700); err != nil {
		return err
	}
	tmp := a.prefsFile() + ".tmp"
	if err := os.WriteFile(tmp, data, 0o600); err != nil {
		return err
	}
	return os.Rename(tmp, a.prefsFile())
}

// buttons has advice for people who have buttons instead of commands. Other texts of
// ospacefs stay as they are.
var buttons = map[string]string{
	"files-open":     "Close the files and folders that are open there, also in terminals. Then click Unmount again.",
	"not-uploaded":   "Leave it mounted. It goes on uploading by itself.",
	"offline":        "Check the internet connection. Then try again.",
	"no-drive":       "Click Refresh to see which ones there are.",
	"not-created":    "Click New space and enter the same name.",
	"finishing":      "Try again when that has ended.",
	"other-version":  "Click Unmount, then Mount. Then try again.",
	"exists":         "Click Mount to use it, or choose another name.",
	"not-configured": "Enter them in the settings.",
	"unknown-drive":  "Check the internet connection and the settings. Then try again.",
	// There is no button for it yet. The path is there because a terminal can find an older
	// ospacefs first, which does not know the command.
	"cannot-upload": "You can save a copy of it in a terminal. This shows how: {ospacefs} changes list {space}",
}

// message returns err for the page.
func message(err error) *program.Message {
	if err == nil {
		return nil
	}
	var m *program.Message
	if !errors.As(err, &m) {
		return &program.Message{Code: "failed", Text: err.Error()}
	}
	if m == nil {
		return nil
	}
	if next, ok := buttons[m.Code]; ok {
		out := *m
		out.Next = next
		return &out
	}
	return m
}
