package ui

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/tejaswankalluri/open-spacefs/desktop/internal/program"
)

func until(t *testing.T, a *App, what string, ok func(State) bool) State {
	t.Helper()
	for end := time.Now().Add(30 * time.Second); ; time.Sleep(10 * time.Millisecond) {
		s := a.State()
		if ok(s) {
			return s
		}
		if time.Now().After(end) {
			data, _ := json.MarshalIndent(s, "", " ")
			t.Fatalf("never %s:\n%s", what, data)
		}
	}
}

func (s State) space(name string) Space {
	i := slices.IndexFunc(s.Spaces, func(s Space) bool { return s.Name == name })
	if i < 0 {
		return Space{}
	}
	return s.Spaces[i]
}

func listed(s State) bool { return s.Ready && !s.Listed.IsZero() }

func codeOf(err error) string {
	if m := message(err); m != nil {
		return m.Code
	}
	return ""
}

// A space that hangs holds up nothing else, neither the page nor another space.
func TestNothingWaitsForASpace(t *testing.T) {
	f := newFake(t)
	f.says("spaces list", `{"spaces":["a","b"],"sizes":{}}`)
	f.put("mount -- a", reply{Out: []byte(`{}`), Wait: 4 * time.Second})
	f.fails("mount -- b", "offline", "No connection.", "Run: ospacefs x")
	a, _ := serve(t, f)
	until(t, a, "listed", listed)
	start := time.Now()
	if err := a.Mount("a"); err != nil {
		t.Fatal(err)
	}
	if err := a.Mount("b"); err != nil {
		t.Fatal(err)
	}
	s := until(t, a, "failed", func(s State) bool { return s.space("b").Error != nil })
	if e := s.space("b").Error; e.Text != "No connection." || strings.Contains(e.Next, "ospacefs") {
		t.Errorf("%+v", e)
	}
	if s.space("a").Busy == "" || s.space("a").CanMount || time.Since(start) > 3*time.Second {
		t.Errorf("after %v: %+v", time.Since(start), s.space("a"))
	}
	if err := a.start("a", "x", nil); codeOf(err) != "busy" { // between two looks at the state
		t.Error(err)
	}
	if err := a.Mount("a"); err != nil || len(f.calls("mount", "--", "a")) > 1 {
		t.Errorf("mounted twice: %v", err)
	}
	a.Dismiss("b")
	if a.State().space("b").Error != nil {
		t.Error("the error is still there")
	}
}

// A look that began before an action does not hide what the action did.
func TestOldLook(t *testing.T) {
	f := newFake(t)
	f.says("spaces list", `{"spaces":["a"],"sizes":{}}`)
	f.says("mount -- a", `{}`)
	a, _ := serve(t, f)
	until(t, a, "listed", listed)
	f.put("status", reply{Out: []byte(`{"mounts":null}`), Wait: time.Second})
	before := len(f.calls("status"))
	poke(a.wake)
	for len(f.calls("status")) == before {
		time.Sleep(5 * time.Millisecond)
	}
	time.Sleep(50 * time.Millisecond) // it has read its answer by now
	f.says("status", `{"mounts":[{"space":"a","alive":true,"mountpoint":"/m","status":{"online":true,"pending":0}}]}`)
	if err := a.Mount("a"); err != nil {
		t.Fatal(err)
	}
	until(t, a, "mounted", func(s State) bool { return s.space("a").CanUnmount })
	for end := time.Now().Add(1500 * time.Millisecond); time.Now().Before(end); time.Sleep(20 * time.Millisecond) {
		if s := a.State().space("a"); !s.CanUnmount {
			t.Fatalf("%+v", s)
		}
	}
}

// An action can end when its space is not the same any more: with another bucket.
func TestActionOfAnotherBucket(t *testing.T) {
	f := newFake(t)
	f.says("spaces list", `{"spaces":["a","b"],"sizes":{}}`)
	f.says("setup --stdin", `{}`)
	f.says("create -- a", `{}`)
	f.says("create -- b", `{"about":"new"}`)
	a, _ := serve(t, f)
	until(t, a, "listed", listed)
	ended := make(chan struct{})
	for _, name := range []string{"a", "b"} {
		if err := a.start(name, "Mounting", func(context.Context, *program.Program) (string, error) { <-ended; return "", errors.New("x") }); err != nil {
			t.Fatal(err)
		}
	}
	f.says("spaces list", `{"spaces":[],"sizes":{}}`)
	if err := a.Save(Input{Service: "r2", Account: strings.Repeat("ab", 16), Bucket: "other", AccessKey: "k", Secret: "s"}); err != nil {
		t.Fatal(err)
	}
	until(t, a, "empty", func(s State) bool { return listed(s) && len(s.Spaces) == 0 })
	f.says("spaces list", `{"spaces":["a","b"],"sizes":{}}`)
	for _, name := range []string{"a", "b"} {
		if err := a.Create(name); err != nil {
			t.Fatal(err)
		}
	}
	a.Dismiss("a")
	before := len(f.calls("status"))
	close(ended)
	for len(f.calls("status")) < before+2 {
		time.Sleep(5 * time.Millisecond)
	}
	time.Sleep(300 * time.Millisecond)
	if s := a.State(); s.space("a").Error != nil || s.space("b").Error != nil || s.space("b").About != "new" {
		t.Errorf("%+v", s.Spaces)
	}
}

// What was known stays when the bucket cannot be asked.
func TestListFails(t *testing.T) {
	f := newFake(t)
	f.says("spaces list", `{"spaces":["a"],"sizes":{"a":{"bytes":7}}}`)
	a, _ := serve(t, f)
	until(t, a, "listed", listed)
	f.fails("spaces list", "offline", "No connection.", "")
	a.Refresh()
	s := until(t, a, "failed", func(s State) bool { return s.ListError != nil })
	if b := s.space("a").Bytes; b == nil || *b != 7 || *s.Bytes != 7 || s.Setup {
		t.Errorf("%+v", s)
	}
}

func TestSecret(t *testing.T) {
	const secret = "Zq7/secret+9x"
	f := newFake(t)
	f.fails("setup --stdin", "check-secret", "It is wrong: "+secret, "Not "+secret)
	a, url := serve(t, f)
	until(t, a, "listed", listed)
	post := func(more string) string {
		r, err := http.Post(url+"/api/setup", "application/json", strings.NewReader(`{"service":"r2","account":"`+strings.Repeat("ab", 16)+`","bucket":"my-files","accessKeyID":"AKID","secret":"`+secret+`"`+more+`}`))
		if err != nil {
			t.Fatal(err)
		}
		defer r.Body.Close()
		data, _ := io.ReadAll(r.Body)
		return string(data)
	}
	if said := post(""); strings.Contains(said, secret) || !strings.Contains(said, "It is wrong: ***") {
		t.Error(said)
	}
	f.says("setup --stdin", `{"status":"unchecked","warnings":[{"code":"variable-set","text":"A variable is set."}]}`)
	if said := post(`,"saveAnyway":true`); strings.Contains(said, "error") {
		t.Error(said)
	}
	if s := a.State(); s.Warning == nil || s.Warning.Text != "A variable is set." {
		t.Errorf("%+v", s.Warning)
	}
	calls := f.calls("setup")
	if len(calls) != 2 || !slices.Equal(calls[1].Args, []string{"--json", "setup", "--stdin", "--save-anyway"}) || slices.Contains(calls[0].Args, "--save-anyway") {
		t.Fatalf("%q", calls)
	}
	for _, c := range calls {
		if strings.Contains(strings.Join(c.Args, " "), secret) || !strings.Contains(c.Stdin, `"secret_access_key":"`+secret+`"`) {
			t.Errorf("%q", c)
		}
	}
	for _, what := range []string{"state", "settings"} {
		r, err := http.Get(url + "/api/" + what)
		if err != nil {
			t.Fatal(err)
		}
		data, _ := io.ReadAll(r.Body)
		r.Body.Close()
		if strings.Contains(string(data), secret) || strings.Contains(string(data), "***") {
			t.Errorf("%s: %s", what, data)
		}
	}
	if !a.Settings().HasKey {
		t.Error("it does not say that a secret is saved")
	}
	err := filepath.WalkDir(a.dir, func(path string, d os.DirEntry, err error) error {
		if data, _ := os.ReadFile(path); strings.Contains(string(data), secret) {
			t.Errorf("the secret is in %s", path)
		}
		return err
	})
	if err != nil {
		t.Error(err)
	}
}

func TestValues(t *testing.T) {
	id := strings.Repeat("0123456789abcdef", 2)
	r2URL := "https://" + id + ".r2.cloudflarestorage.com"
	for _, c := range []struct {
		in             Input
		endpoint, code string
	}{
		{Input{Service: "r2", Account: " " + strings.ToUpper(id) + "\n"}, r2URL, ""},
		{Input{Service: "r2", Account: r2URL + "/my-files"}, r2URL + "/my-files", ""},
		{Input{Service: "r2", Account: "123"}, "", "bad-endpoint"},
		{Input{Service: "r2"}, "", "bad-endpoint"},
		{Input{Service: "s3", Region: "eu-central-1"}, "https://s3.eu-central-1.amazonaws.com", ""},
		{Input{Service: "s3", Endpoint: "https://s3.example.com"}, "https://s3.example.com", ""},
		{Input{Service: "s3"}, "", "bad-region"},
		{Input{Service: "s3", Region: "evil.com/"}, "", "bad-region"},
		{Input{Service: "x"}, "", "bad-service"},
	} {
		c.in.Bucket, c.in.AccessKey = "b", "k"
		v, err := c.in.values()
		if codeOf(err) != c.code || v.Endpoint != c.endpoint {
			t.Errorf("%+v: %+v, %v", c.in, v, err)
		}
	}
	if _, err := (Input{Service: "r2", Account: id, AccessKey: "k"}).values(); codeOf(err) != "bad-bucket" {
		t.Error("the saved bucket would stay without a word")
	}
	s := Settings{Endpoint: r2URL, Region: "auto"}
	if s.service(); s.Service != r2 || s.Account != id || s.Endpoint != "" {
		t.Errorf("%+v", s)
	}
	s = Settings{Endpoint: "https://s3.example.com", Region: "x"}
	if s.service(); s.Service != s3 || s.Endpoint == "" || s.Region != "x" {
		t.Errorf("%+v", s)
	}
}

func TestDescribe(t *testing.T) {
	var st statusAnswer
	if err := json.Unmarshal([]byte(`{"mounts":[
	 {"space":"dead","alive":false},
	 {"space":"unknown","alive":null,"error":"no answer"},
	 {"space":"ending","alive":true,"finishing":true,"status":{"online":true,"pending":2}},
	 {"space":"fine","alive":true,"mountpoint":"/m","status":{"online":true,"pending":0,"cleanup":{"on":false,"waiting_bytes":1234,"alarm":"alarm42","elsewhere_until":"2099-01-01T00:00:00Z"}}},
	 {"space":"busy","alive":true,"mountpoint":"/m","status":{"online":true,"pending":1}},
	 {"space":"counting","alive":true,"mountpoint":"/m","status":{"online":true}},
	 {"space":"away","alive":true,"mountpoint":"/m","status":{"online":false,"pending":0}},
	 {"space":"stuck","alive":true,"mountpoint":"/m","status":{"online":true,"pending":3,"needs_you":[{"text":"Do it.","next":"Now."},{"code":"log-end-lost","text":"A change was lost.","next":"When you have read this: ospacefs cleanup stuck --seen abc123"}]}},
	 {"space":"old","alive":true,"mountpoint":"/m","daemon":{"pending":{"files":3}}},
	 {"space":"mute","alive":true,"mountpoint":"/m","error":"no answer"}],
	 "waiting":[{"space":"left","text":"2 changes wait."}],
	 "unsaved":[{"space":"names","files":1,"dir":"/lost"}]}`), &st); err != nil {
		t.Fatal(err)
	}
	const mount, unmount, open, sync = 1, 2, 4, 8
	want := map[string]struct {
		state, text string
		can         int
	}{
		"dead": {Attention, "Its ospacefsd has ended", mount}, "unknown": {Unknown, "Not known whether it is mounted", 0},
		"ending": {Uploading, "Unmounted, and still uploading", 0}, "fine": {Uploaded, "Everything is uploaded", unmount | open | sync},
		"busy": {Uploading, "Uploading, 1 change left", unmount | open | sync}, "counting": {Uploading, "Uploading", unmount | open | sync},
		"away": {Offline, "No connection to the bucket", unmount | open | sync}, "stuck": {Attention, "Needs you", unmount | open | sync},
		"old": {Uploading, "Uploading, 3 changes left", unmount | open}, "mute": {Unknown, "Its ospacefsd does not answer", unmount | open},
		"left": {Attention, "Not mounted", mount}, "names": {Attention, "Not mounted", mount}, "plain": {Unmounted, "Not mounted", mount},
	}
	got := merge([]string{"plain", "names", "fine"}, map[string]int64{"plain": 5}, st, "ospacefs")
	if len(got) != len(want) || !slices.IsSortedFunc(got, func(a, b Space) int { return strings.Compare(a.Name, b.Name) }) {
		t.Errorf("%d spaces", len(got))
	}
	for _, s := range got {
		can := 0
		for bit, b := range map[int]bool{mount: s.CanMount, unmount: s.CanUnmount, open: s.CanOpen, sync: s.CanSync} {
			if b {
				can |= bit
			}
		}
		if w := want[s.Name]; s.State != w.state || s.Text != w.text || can != w.can {
			t.Errorf("%s: %s, %q, %d", s.Name, s.State, s.Text, can)
		}
		if s.State == Attention && s.Name != "dead" && len(s.Notes) == 0 {
			t.Errorf("%s does not say why", s.Name)
		}
		if s.Name == "fine" {
			if s.CleanupWaiting == nil || *s.CleanupWaiting != 1234 || s.CleanupOn == nil || *s.CleanupOn {
				t.Errorf("fine: cleanup waiting/on = %v/%v, want 1234/false", s.CleanupWaiting, s.CleanupOn)
			}
			if s.Alarm != "alarm42" || !s.LeaseElsewhere {
				t.Errorf("fine: alarm/elsewhere = %q/%v, want alarm42/true", s.Alarm, s.LeaseElsewhere)
			}
		} else if s.CleanupWaiting != nil || s.CleanupOn != nil {
			t.Errorf("%s: cleanup is there, want nothing", s.Name)
		}
		if s.Name == "stuck" {
			seen := false
			for _, n := range s.Notes {
				seen = seen || n.ID == "abc123"
			}
			if !seen {
				t.Errorf("stuck: seen id was not taken from %v", s.Notes)
			}
		}
	}
}

// People without a terminal read no command where the app can say it in another way. Where
// it cannot yet, the path is that of the ospacefs that the app uses.
func TestOwnTexts(t *testing.T) {
	f := newFake(t)
	f.says("spaces list", `{"spaces":["notes","odd"],"sizes":{}}`)
	const needs = `[
	 {"code":"cannot-upload","text":"A change of \"a.txt\" cannot be uploaded. It is kept on this computer.","next":"To save a copy or to give it up, see: ospacefs changes list notes"},
	 {"code":"cannot-upload","text":"A change of \"b.txt\" cannot be uploaded. It is kept on this computer.","next":"To save a copy or to give it up, see: ospacefs changes list notes"},
	 {"code":"other","text":"More.","next":"Another one."}]`
	f.says("status", `{"mounts":[{"space":"notes","alive":true,"mountpoint":"/m","status":{"online":true,"pending":2,"needs_you":`+needs+`}}]}`)
	f.fails("mount -- odd", "unknown-drive", "What is it?", "Check the connection and the settings: ospacefs config verify")
	a, _ := serve(t, f)
	notes := until(t, a, "mounted", func(s State) bool { return listed(s) && len(s.space("notes").Notes) > 0 }).space("notes").Notes
	want := []Note{
		{Text: `A change of "a.txt" cannot be uploaded. It is kept on this computer.`},
		{Text: `A change of "b.txt" cannot be uploaded. It is kept on this computer.`, Next: "You can save a copy of it in a terminal. This shows how: " + a.program.Path + " changes list notes"},
		{Text: "More.", Next: "Another one."},
	}
	if !slices.Equal(notes, want) || !filepath.IsAbs(a.program.Path) {
		t.Errorf("%q", notes)
	}
	if err := a.Mount("odd"); err != nil {
		t.Fatal(err)
	}
	s := until(t, a, "ended", func(s State) bool { return s.space("odd").Error != nil }).space("odd")
	if s.Error.Text != "What is it?" || s.Error.Next != "Check the internet connection and the settings. Then try again." {
		t.Errorf("%+v", s.Error)
	}
}

// The file with the look can be changed by hand, and the look goes into the page.
func TestThemeOfTheFile(t *testing.T) {
	for in, want := range map[string]string{`"dark"`: "dark", `"\"><b>"`: "system", `""`: "system", `7`: "system"} {
		a := New(nil, t.TempDir())
		if err := os.WriteFile(a.prefsFile(), []byte(`{"theme":`+in+`}`), 0o600); err != nil {
			t.Fatal(err)
		}
		if got := New(nil, a.dir).State().Theme; got != want {
			t.Errorf("%s: %q", in, got)
		}
	}
}

// The page cannot reach anything but the few calls, and nothing from outside.
func TestHandler(t *testing.T) {
	f := newFake(t)
	a, _ := serve(t, f)
	until(t, a, "listed", listed)
	through := Only(a.Handler())(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { t.Error("Wails was asked") }))
	ask := func(method, path, body string) *httptest.ResponseRecorder {
		w := httptest.NewRecorder()
		through.ServeHTTP(w, httptest.NewRequest(method, path, strings.NewReader(body)))
		if w.Header().Get("Content-Security-Policy") != policy {
			t.Errorf("%s has no policy", path)
		}
		return w
	}
	for _, c := range []struct {
		method, path, body string
		code               int
	}{
		{"GET", "/", "", 200}, {"GET", "/app.js", "", 200}, {"GET", "/api/state", "", 200},
		{"POST", "/wails/runtime", "{}", 405}, {"GET", "/wails/runtime.js", "", 404}, {"GET", "/api/mount?name=a", "", 404}, {"GET", "/nothing", "", 404},
		{"POST", "/api/mount", "", 400}, {"POST", "/api/mount", `{"name":"../x"}`, 409}, {"POST", "/api/open", `{"name":"/etc"}`, 409}, {"POST", "/api/theme", `{"name":"\"><x"}`, 409},
		{"POST", "/api/cleanup-on", `{"name":"../x"}`, 409}, {"POST", "/api/cleanup-clear-alarm", `{"name":"x","id":""}`, 409}, {"POST", "/api/cleanup-seen", `{"name":"x","id":""}`, 409},
	} {
		if w := ask(c.method, c.path, c.body); w.Code != c.code {
			t.Errorf("%s %s %s: %d %s", c.method, c.path, c.body, w.Code, w.Body)
		}
	}
	if w := ask("POST", "/api/theme", `{"name":"dark"}`); w.Code != 200 {
		t.Error(w.Code, w.Body)
	}
	if again := New(nil, a.dir); !strings.Contains(ask("GET", "/", "").Body.String(), `<html lang="en" data-theme="dark">`) || again.State().Theme != "dark" {
		t.Error("the look is not remembered")
	}
}

func TestMenu(t *testing.T) {
	f := newFake(t)
	f.says("status", `{"mounts":[{"space":"b","alive":true,"mountpoint":"/m","status":{"online":true,"pending":2}}]}`)
	f.says("spaces list", `{"spaces":["a","b"],"sizes":{}}`)
	f.fails("mount -- a", "offline", "No connection.", "")
	a := New([]string{f.program()}, t.TempDir())
	shown := make(chan bool, 10)
	show := Show{Window: func() { shown <- true }, Quit: func() {}}
	if got := Text(a.Menu(show)); got != "Looking for your spaces\n\nOpen window *\nQuit *\n" {
		t.Error(got)
	}
	run(t, a)
	until(t, a, "listed", listed)
	items := a.Menu(show)
	if got, want := Text(items), "a: Not mounted (Mount *; )\nb: Uploading, 2 changes left (Open folder *; Sync now *; Unmount *; )\n\nSync all *\nNew space *\nOpen window *\n\nQuit *\n"; got != want {
		t.Errorf("got\n%s", got)
	}
	items[0].Items[0].Do()
	select {
	case <-shown:
	case <-time.After(10 * time.Second):
		t.Error("nobody sees that it has failed")
	}
	if got := a.Menu(show)[0].Label; got != "a: Needs you" {
		t.Error(got)
	}
	f.says("mount -- a", `{}`)
	items[0].Items[0].Do()
	until(t, a, "done", func(s State) bool { return s.space("a").Busy == "" })
	time.Sleep(50 * time.Millisecond)
	if len(shown) > 0 {
		t.Error("the window came without a reason")
	}
	f.says("status", `{"mounts":null}`)
	f.says("spaces list", `{"spaces":[],"sizes":{}}`)
	a.Refresh()
	until(t, a, "empty", func(s State) bool { return len(s.Spaces) == 0 })
	if got := a.Menu(show)[0]; got.Label != "No spaces yet" || got.Do != nil {
		t.Error(got)
	}
	f.fails("spaces list", "not-configured", "x", "")
	a.Refresh()
	until(t, a, "setup", func(s State) bool { return s.Setup })
	if got := Text(a.Menu(show)); got != "Connect your bucket *\n\nQuit *\n" {
		t.Error(got)
	}
}

// The path that is opened comes from the daemon, never from the page.
func TestOpen(t *testing.T) {
	f := newFake(t)
	f.says("status", `{"mounts":[{"space":"b","alive":true,"mountpoint":"/home/me/b","status":{"online":true}},{"space":"c","alive":true,"mountpoint":"--help","status":{"online":true}}]}`)
	a := New([]string{f.program()}, t.TempDir())
	var opened []string
	a.open = func(folder string) error { opened = append(opened, folder); return nil }
	run(t, a)
	until(t, a, "ready", listed)
	if err := a.Open("b"); err != nil {
		t.Error(err)
	}
	if err := a.Open("c"); codeOf(err) != "not-mounted" {
		t.Error(err)
	}
	if err := a.Open("/etc"); codeOf(err) != "unknown" {
		t.Error(err)
	}
	if !reflect.DeepEqual(opened, []string{"/home/me/b"}) {
		t.Error(opened)
	}
}

// Without ospacefs the app says it, and goes on when it is there.
func TestProgramComesLater(t *testing.T) {
	f := newFake(t)
	away := f.program() + ".away"
	if err := os.Rename(f.program(), away); err != nil {
		t.Fatal(err)
	}
	a, _ := serve(t, f)
	s := until(t, a, "a problem", func(s State) bool { return s.Ready })
	if s.Problem == nil || s.Problem.Code != "no-program" {
		t.Fatalf("%+v", s.Problem)
	}
	if err := a.Create("x"); codeOf(err) != "no-program" {
		t.Error(err)
	}
	if err := os.Rename(away, f.program()); err != nil {
		t.Fatal(err)
	}
	a.Refresh()
	until(t, a, "listed", func(s State) bool { return listed(s) && s.Problem == nil })
	if err := message((*program.Message)(nil)); err != nil {
		t.Error(err)
	}
}
