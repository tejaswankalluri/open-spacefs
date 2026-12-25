package cli

import (
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/tejaswankalluri/open-spacefs/internal/control"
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

// While the space is not mounted, there is what the last daemon has noted.
func TestChangesUnmounted(t *testing.T) {
	for _, c := range []struct {
		name  string
		files map[string]string
		code  int
		want  string
	}{
		{"noted", map[string]string{"unsent": "", "last-status.json": string(mustJSON(control.Status{At: time.Now(), Pending: maybe.Exactly(3), Changes: twoChanges}))}, ExitOK, "photos is not mounted. This is what was known on "},
		{"all is uploaded", map[string]string{"last-status.json": string(mustJSON(control.Status{At: time.Now(), Pending: maybe.Exactly(0), Changes: twoChanges}))}, ExitOK, "There is no change of photos that cannot"},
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
