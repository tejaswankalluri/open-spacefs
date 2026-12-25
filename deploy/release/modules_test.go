package main

import (
	"encoding/json"
	"os"
	"os/exec"
	"strings"
	"testing"
)

// The desktop app is a module of its own, so that whoever installs only the command gets
// nothing of what a window needs.
func TestCommandHasNothingOfTheApp(t *testing.T) {
	out := func(args ...string) []byte {
		t.Helper()
		cmd := exec.Command("go", args...)
		cmd.Dir, cmd.Env = "../..", append(os.Environ(), "GOWORK=off")
		data, err := cmd.Output()
		if err != nil {
			t.Fatalf("go %v: %v", args, err)
		}
		return data
	}
	requires := func(file string) (paths []string) {
		var mod struct{ Require []struct{ Path string } }
		if err := json.Unmarshal(out("mod", "edit", "-json", file), &mod); err != nil {
			t.Fatal(err)
		}
		for _, r := range mod.Require {
			paths = append(paths, r.Path)
		}
		return paths
	}
	command, app := requires("go.mod"), requires("desktop/go.mod")
	if !strings.Contains(strings.Join(app, " "), "wailsapp/wails") {
		t.Fatal("the app does not use Wails, so this test proves nothing")
	}
	deps := string(out("list", "-deps", "./..."))
	for _, name := range []string{"wailsapp", "ebitengine/purego", "godbus", "go-ole", "open-spacefs/desktop"} {
		if strings.Contains(strings.Join(command, " "), name) {
			t.Errorf("go.mod has %s", name)
		}
		if strings.Contains(deps, name) {
			t.Errorf("a package of the command needs %s", name)
		}
	}
}
