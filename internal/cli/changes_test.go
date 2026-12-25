package cli

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/tejaswankalluri/open-spacefs/internal/control"
	"github.com/tejaswankalluri/open-spacefs/internal/daemonctl"
	"github.com/tejaswankalluri/open-spacefs/internal/maybe"
	"github.com/tejaswankalluri/open-spacefs/internal/messages"
)

var twoChanges = []control.Change{
	{ID: "aaa", Path: "Taxes/2026.ods", Type: "file", Op: "write", At: time.Now(), Size: maybe.Exactly(2_000_000), HasContent: true, Reason: messages.Message{Text: "The rest is gone."}},
	{ID: "bbb", Path: "new\x1b", Type: "folder", Op: "create", New: true, With: []string{"ccc"}, Reason: messages.Message{Text: "Does not fit."}},
	{ID: "ccc", Type: "file", Op: "rename", Reason: messages.Message{Text: "Does not fit."}},
}

func TestChanges(t *testing.T) {
	w := newWorld(t)
	w.daemon(scenario{Replies: map[string][]control.Reply{
		control.CallChanges: {{Result: mustJSON(twoChanges), End: true}},
		control.CallDiscard: {{Result: mustJSON(struct{}{}), End: true}},
	}})
	for _, args := range [][]string{{"save", "photos", t.TempDir()}, {"discard", "photos", "aaa", "--yes"}} {
		w.run(ExitNotMounted, append([]string{"changes"}, args...), "ospacefs mount photos")
	}
	w.run(ExitRuntime, []string{"changes", "list", "photos"}, "knows nothing about a space")
	w.mount()
	text := w.run(ExitOK, []string{"changes", "list", "photos"},
		"3 changes of photos cannot be uploaded", `aaa  "Taxes/2026.ods", changed, 2.0 MB, last changed on `, "The rest is gone.",
		`bbb  "new\x1b", a folder, new`, "together with: ccc", "ccc  a file whose name is not known, renamed or moved",
		"ospacefs changes save photos FOLDER", "ospacefs changes discard photos ID")
	if strings.Contains(text, "\x1b") {
		t.Errorf("a name controls the terminal: %q", text)
	}
	var l changesList
	if err := json.Unmarshal([]byte(w.run(ExitOK, []string{"--json", "changes", "list", w.at})), &l); err != nil || !l.Mounted || l.Space != "photos" || len(l.Changes) != 3 || l.Changes[1].With[0] != "ccc" {
		t.Errorf("%+v, %v", l, err)
	}

	w.run(ExitUsage, []string{"changes", "discard", "photos", "--yes"})
	w.run(ExitUsage, []string{"changes", "discard", "photos", "aaa"}, "nobody can be asked here", "Nothing was given up")
	w.run(ExitRuntime, []string{"changes", "discard", "photos", "all", "--yes"}, "has this ID", "ospacefs changes list photos")
	w.run(ExitRuntime, []string{"changes", "discard", "photos", "aaa", "bbb", "--yes"}, "belongs to this one")
	for _, line := range w.noted() {
		if strings.Contains(line, "call "+control.CallDiscard) {
			t.Error("something was given up")
		}
	}
	w.run(ExitOK, []string{"changes", "discard", "photos", "ccc", "bbb", "ccc", "--yes"}, `Given up: "new\x1b"`)
	w.run(ExitUsage, []string{"changes", "save", "photos", w.at}, "is in the space photos itself")
	w.run(ExitUsage, []string{"changes", "save", "photos", w.at + "/nowhere"}, "there is no folder")
}

// A script that saves and then gives up must not go on if a copy is missing or not complete.
func TestSaveIncomplete(t *testing.T) {
	elsewhere := t.TempDir()
	change := func(id string) control.Change {
		return control.Change{ID: id, Path: id, Type: "file", HasContent: true}
	}
	saved := func(s control.Saved) control.Reply { return control.Reply{Result: mustJSON(s), End: true} }
	for _, c := range []struct {
		name  string
		reply control.Reply
		code  int
		want  string
		json  string
	}{
		{"complete", saved(control.Saved{File: "/x/a", Size: 5, Complete: true, Missing: maybe.Exactly(0)}), ExitOK, "are still in the list", `"complete": true`},
		{"a part", saved(control.Saved{File: "/x/a", Size: 5, List: "/x/l", Missing: maybe.Exactly(3)}), ExitRuntime, "only 2 B of 5 B could be read", `"complete": false`},
		{"nobody knows", saved(control.Saved{File: "/x/a", Size: 5, List: "/x/l"}), ExitRuntime, "not known how much is missing", `"missing": null`},
		{"no answer", control.Reply{End: true}, ExitRuntime, "", `"saved": []`},
		{"not at all", control.Reply{Error: &messages.Message{Code: "cannot-save", Text: "No room."}, End: true}, ExitRuntime, "NOT SAVED: \"b\"", `"code": "cannot-save"`},
	} {
		t.Run(c.name, func(t *testing.T) {
			w := newWorld(t)
			w.daemon(scenario{Replies: map[string][]control.Reply{
				control.CallChanges: {{Result: mustJSON([]control.Change{change("a"), change("b")}), End: true}}, control.CallSave: {c.reply},
			}})
			w.mount()
			w.run(c.code, []string{"changes", "save", "photos", elsewhere}, c.want)
			w.run(ExitUsage, []string{"changes", "save", "photos", w.at}, "is in the space photos itself")
			text := w.run(c.code, []string{"--json", "changes", "save", "photos", elsewhere}, c.json)
			var out struct{ Saved, Failed []struct{ ID string } }
			if err := json.Unmarshal([]byte(text), &out); err != nil || len(out.Saved)+len(out.Failed) != map[bool]int{false: 2, true: 1}[c.name == "no answer"] {
				t.Errorf("%v: %s", err, text)
			}
		})
	}
}

// While an unmounted space still uploads, its folder can be gone.
func TestSaveWithoutMountpoint(t *testing.T) {
	dir := t.TempDir()
	if got, err := outside(dir, &daemonctl.Entry{Space: "photos", MountPoint: filepath.Join(dir, "gone")}); err != nil || got != dir {
		t.Errorf("%q, %v", got, err)
	}
}

// The question says whether there is a complete copy.
func TestDiscardAsks(t *testing.T) {
	copied := filepath.Join(t.TempDir(), "copy")
	if err := os.WriteFile(copied, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	for _, c := range []struct {
		name, copy string
		content    bool
		want, not  string
	}{
		{"none", "", true, "NO COMPLETE COPY", "A complete copy"},
		{"one", copied, true, "A complete copy was saved as", "NO COMPLETE COPY"},
		{"deleted since", copied + "x", true, "NO COMPLETE COPY", "A complete copy"},
		{"no content", "", false, "without this change", "COPY"},
	} {
		in, err := os.Open(os.DevNull) // the answer is no
		if err != nil {
			t.Fatal(err)
		}
		var errb bytes.Buffer
		err = new(ChangesDiscardCmd).sure(&Context{Stdin: in, Stderr: &errb}, "photos", []control.Change{{ID: "a", Path: "a", Type: "file", HasContent: c.content, Copy: c.copy}})
		in.Close()
		if text := errb.String(); err == nil || !strings.Contains(text, c.want) || strings.Contains(text, c.not) {
			t.Errorf("%s: %v: %s", c.name, err, text)
		}
	}
}

// While the space is not mounted, there is what the last daemon has noted.
func TestChangesUnmounted(t *testing.T) {
	for _, c := range []struct {
		name  string
		files map[string]string
		code  int
		want  string
	}{
		{"noted", map[string]string{"unsent": "", "last-status.json": string(mustJSON(control.Status{At: time.Now(), Pending: maybe.Exactly(3), Changes: twoChanges}))}, ExitOK, "photos is not mounted. This is what was known on "},
		{"all is uploaded", map[string]string{"last-status.json": string(mustJSON(control.Status{At: time.Date(2026, 3, 4, 5, 6, 0, 0, time.Local), Pending: maybe.Exactly(0), Changes: twoChanges}))}, ExitOK, "known on 4 Mar 05:06.\nThere is no change of photos that cannot"},
		{"it could not tell", map[string]string{"unsent": "", "last-status.json": string(mustJSON(control.Status{At: time.Now(), Pending: maybe.Exactly(3)}))}, ExitNotMounted, "it is not known what its last mount has left"},
		{"only waiting", map[string]string{"unsent": "", "last-status.json": string(mustJSON(control.Status{At: time.Now(), Pending: maybe.Exactly(3), Changes: []control.Change{}}))}, ExitOK, "3 changes are saved on this computer and not uploaded yet. To upload"},
		{"killed", map[string]string{"unsent": ""}, ExitNotMounted, "it is not known what its last mount has left"},
	} {
		t.Run(c.name, func(t *testing.T) {
			w := newWorld(t)
			w.put("drive.json", `{"format": 1, "space": "photos"}`)
			for name, data := range c.files {
				w.put(name, data)
			}
			text := w.run(c.code, []string{"changes", "list", "photos"}, c.want)
			if c.name == "noted" && (!strings.Contains(text, "aaa") || !strings.Contains(text, "ospacefs mount photos") || strings.Contains(text, "changes discard")) {
				t.Error(text)
			}
		})
	}
}
