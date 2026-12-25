package cli

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/tejaswankalluri/open-spacefs/internal/config"
	"github.com/tejaswankalluri/open-spacefs/internal/control"
	"github.com/tejaswankalluri/open-spacefs/internal/daemonctl"
	"github.com/tejaswankalluri/open-spacefs/internal/localstate"
	"github.com/tejaswankalluri/open-spacefs/internal/maybe"
	"github.com/tejaswankalluri/open-spacefs/internal/messages"
	"github.com/tejaswankalluri/open-spacefs/internal/metalog"
	"github.com/tejaswankalluri/open-spacefs/internal/spaces"
	"github.com/tejaswankalluri/open-spacefs/internal/store"
	"github.com/tejaswankalluri/open-spacefs/internal/wal"
)

func result(st control.Status) []control.Reply {
	return []control.Reply{{Result: mustJSON(st), End: true}}
}

func left(n int) control.Reply {
	return control.Reply{Progress: &control.Progress{Phase: control.PhaseUpload, Done: int64(12 - n), Total: 12}}
}

func (w *world) mount(args ...string) {
	w.t.Helper()
	w.run(ExitOK, append([]string{"mount", "photos", "--at", w.at}, args...), "mounted photos at "+w.at)
}

// put writes a file into the folder of the drive, or of another one if given.
func (w *world) put(name, data string, folder ...string) (dir string) {
	w.t.Helper()
	dir = localstate.Dir(w.state, address(&config.Config{Storage: w.bucket.Storage("")}, "photos"))
	if len(folder) > 0 {
		dir = filepath.Join(localstate.Drives(w.state), folder[0])
	}
	path := filepath.Join(dir, name)
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		w.t.Fatal(err)
	}
	if err := os.WriteFile(path, []byte(data), 0o600); err != nil {
		w.t.Fatal(err)
	}
	return dir
}

// A drive of the new format from the mount to its end.
func TestNewDrive(t *testing.T) {
	w := newWorld(t)
	w.daemon(scenario{
		Start: []control.StartEvent{
			{Progress: &control.Progress{Phase: control.PhaseCatchUp, Done: 1, Total: 14}},
			{Warning: &messages.Message{Code: "old-files", Text: "14 old files.", Next: "Copy them."}},
		},
		Replies: map[string][]control.Reply{
			control.CallStatus: result(control.Status{
				Pending: maybe.Exactly(12), Oldest: time.Now().Add(-40 * time.Second),
				NeedsYou: []messages.Message{{Text: "1 change cannot be uploaded.", Next: "See it."}},
				Events:   []control.Event{{Path: "Notes.txt", Message: messages.Message{Text: "Changed twice."}}},
				Stored:   &control.Stored{Bytes: maybe.Exactly(int64(3_100_000_000))},
				Details:  map[string]any{"segment": 7, "bytes": 8560524},
			}),
			control.CallSync: result(control.Status{Pending: maybe.Exactly(3)}),
			control.CallStop: append([]control.Reply{left(12)}, result(control.Status{Pending: maybe.Exactly(0)})...),
		},
		Dies: control.CallStop,
	})
	w.run(ExitOK, []string{"mount", "photos", "--at", w.at},
		"reading what is new in the bucket, 1 of 14", "14 old files.\nCopy them.", "mounted photos", "never open them on two computers")
	if got := w.noted(); len(got) != 1 || !strings.Contains(got[0], "-mount "+w.at+" -space photos -admin-addr ") {
		t.Errorf("arguments %q", got)
	}
	w.run(ExitAlreadyMounted, []string{"mount", "photos", "--at", w.at}, "already mounted")
	if text := w.run(ExitOK, []string{"status"}, "new format", "cannot be reached", "12 changes, oldest 40 s ago", "Needs you: 1 change cannot be uploaded.\n    See it.",
		"Not checked yet", "Notes.txt: Changed twice.", "3.1 GB"); strings.Contains(text, "segment") {
		t.Error("technical values for everybody")
	}
	w.run(ExitOK, []string{"status", "--details"}, "segment: 7", "bytes: 8560524")
	var out struct {
		Mounts []struct{ Status control.Status }
	}
	if err := json.Unmarshal([]byte(w.run(ExitOK, []string{"--json", "status"})), &out); err != nil || len(out.Mounts) != 1 || out.Mounts[0].Status.Pending != maybe.Exactly(12) {
		t.Errorf("%+v, %v", out, err)
	}
	w.run(ExitRuntime, []string{"sync", "photos", "--wait", "3s"}, "3 changes are saved on this computer and not uploaded yet", "The bucket cannot be reached")
	w.run(ExitUsage, []string{"sync", "photos", "--wait", "0s"})
	w.run(ExitOK, []string{"unmount", "photos"}, "uploading, 12 changes left", "unmounted photos", "Everything is uploaded.")
	if got := w.noted(); !slices.Equal(got[len(got)-2:], []string{"call sync 3s", "call stop 5m0s"}) {
		t.Errorf("calls %q", got)
	}
	if w.entry() != nil {
		t.Error("the entry is still there")
	}
	w.run(ExitNotMounted, []string{"sync", "photos"}, "not mounted")
}

// The text for people who use a drive for the first time comes only then.
func TestSecondMount(t *testing.T) {
	w := newWorld(t)
	w.put(localstate.AdmittedFile, string(mustJSON(localstate.Admitted{LogID: localstate.LogID(metalog.NewID())})))
	w.daemon(scenario{})
	if text := w.run(ExitOK, []string{"mount", "photos", "--at", w.at}, "mounted"); strings.Contains(text, "two computers") {
		t.Error(text)
	}
}

func TestMountFails(t *testing.T) {
	w := newWorld(t)
	w.daemon(scenario{Start: []control.StartEvent{{Error: &messages.Message{Code: "locked", Text: "Locked.", Next: "Go on."}}}})
	text := w.run(ExitDaemonFailed, []string{"--json", "mount", "photos", "--at", w.at}, "Locked.\nGo on.")
	w.daemon(scenario{Start: []control.StartEvent{{Error: &messages.Message{Code: "locked", Text: "Locked."}}}})
	var errb bytes.Buffer
	if Run([]string{"--config", w.config, "mount", "photos", "--at", w.at}, io.Discard, &errb); strings.Contains(errb.String(), "waiting") {
		t.Errorf("it had ended already: %s", errb.String())
	}
	var out struct{ Error messages.Message }
	if err := json.Unmarshal([]byte(text), &out); err != nil || out.Error.Code != "locked" {
		t.Errorf("%s: %v", text, err)
	}
	if w.entry() != nil {
		t.Error("the entry is still there")
	}
}

func TestMountGivenUp(t *testing.T) {
	w := newWorld(t)
	w.daemon(scenario{Hangs: true, Slow: true, Start: []control.StartEvent{{Progress: &control.Progress{Phase: control.PhaseOpen}}}})
	go func() {
		for range 1000 {
			if len(w.noted()) > 0 {
				break
			}
			time.Sleep(10 * time.Millisecond)
		}
		_ = syscall.Kill(os.Getpid(), syscall.SIGINT) // Ctrl-C
	}()
	w.run(ExitDaemonFailed, []string{"mount", "photos", "--at", w.at}, "waiting for ospacefsd to stop", "Stopped before the end")
	if e, err := daemonctl.LoadEntry("photos"); e != nil || err != nil {
		t.Errorf("left %+v, %v", e, err)
	}
}

func TestUnmountNew(t *testing.T) {
	for _, c := range []struct {
		name    string
		sc      scenario
		code    int
		says    string
		mounted bool // the daemon goes on
	}{
		{"some left", scenario{
			Replies: map[string][]control.Reply{control.CallStop: result(control.Status{Pending: maybe.Exactly(12)})}, Dies: control.CallStop,
		}, ExitOK, "12 changes are saved on this computer and not uploaded yet. Mount the drive again", false},
		{"nobody knows", scenario{
			Replies: map[string][]control.Reply{control.CallStop: {{Result: json.RawMessage(`{}`), End: true}}}, Dies: control.CallStop,
		}, ExitOK, "There may be changes on this computer", false},
		{"it dies", scenario{Replies: map[string][]control.Reply{control.CallStop: {left(12)}}, Dies: control.CallStop}, ExitOK, "There may be changes on this computer", false},
		{"files are open", scenario{
			Replies: map[string][]control.Reply{control.CallStop: {{Error: &messages.Message{Code: "files-open", Text: "Still in use by: gedit."}, End: true}}},
		}, ExitRuntime, "Still in use by: gedit.", true},
		// All is uploaded, it says, but then it dies before its last word.
		{"it dies after a result", scenario{
			Replies: map[string][]control.Reply{control.CallStop: {{Result: mustJSON(control.Status{Pending: maybe.Exactly(0)})}}}, Dies: control.CallStop,
		}, ExitOK, "There may be changes on this computer", false},
		{"it does not end", scenario{
			Replies: map[string][]control.Reply{control.CallStop: result(control.Status{Pending: maybe.Exactly(0)})},
		}, ExitRuntime, "still running", true},
		{"it breaks off", scenario{Replies: map[string][]control.Reply{control.CallStop: {left(12)}}}, ExitRuntime, "does not answer", true},
		{"it ends without a result", scenario{Replies: map[string][]control.Reply{control.CallStop: {{End: true}}}}, ExitRuntime, "does not answer", true},
	} {
		t.Run(c.name, func(t *testing.T) {
			defer func(d time.Duration) { endWait = d }(endWait)
			if c.name == "it does not end" {
				endWait = 200 * time.Millisecond
			}
			w := newWorld(t)
			w.daemon(c.sc)
			w.mount()
			w.run(c.code, []string{"unmount", "photos"}, c.says)
			if e := w.entry(); (e != nil && e.Running()) != c.mounted || (e != nil) != c.mounted {
				t.Errorf("entry %+v, want it mounted: %v", e, c.mounted)
			}
		})
	}
}

// ospacefs was killed while the daemon started, so nobody knows how to reach it.
func TestUnmountUnknown(t *testing.T) {
	for _, format := range []string{daemonctl.FormatNew, ""} {
		w := newWorld(t)
		w.daemon(scenario{})
		w.mount()
		calls := filepath.Join(t.TempDir(), "calls")
		bin, _, _ := strings.Cut(os.Getenv("PATH"), ":")
		for _, name := range []string{"umount", "fusermount3"} {
			if err := os.WriteFile(filepath.Join(bin, name), []byte("#!/bin/sh\necho x >> "+calls+"\n"), 0o700); err != nil {
				t.Fatal(err)
			}
		}
		e := w.entry()
		e.Socket, e.Format = "", format
		if err := daemonctl.SaveEntry(e); err != nil {
			t.Fatal(err)
		}
		text := w.run(ExitOK, []string{"--json", "unmount", "photos"})
		if !strings.Contains(text, `"pending": null`) {
			t.Error(text)
		}
		if e.Running() || w.entry() != nil {
			t.Error("it goes on")
		}
		// An old drive uploads nothing at the next mount.
		var out bytes.Buffer
		if err := (&UnmountCmd{}).unmounted(&Context{Globals: &Globals{}, Stdout: &out}, e, control.Status{}); err != nil ||
			!strings.Contains(out.String(), "There may be changes") || strings.Contains(out.String(), "ospacefs mount") != (format != "") {
			t.Errorf("format %q: %s, %v", format, out.String(), err)
		}
		if _, err := os.Stat(calls); err == nil {
			t.Error("unmounted something without a look at what it is")
		}
	}
}

// After a crash status shows the drive and what may be left, until somebody unmounts it.
func TestCrash(t *testing.T) {
	w := newWorld(t)
	w.daemon(scenario{})
	w.mount()
	w.put(localstate.UnsentFile, "")
	e := w.entry()
	if err := syscall.Kill(e.PID, syscall.SIGKILL); err != nil {
		t.Fatal(err)
	}
	for range 500 {
		if !e.Running() {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if text := w.run(ExitOK, []string{"status"}, "ospacefsd has ended. There may be changes", "ospacefs mount photos"); strings.Contains(text, "photos  not mounted") {
		t.Errorf("two entries for one drive: %s", text)
	}
	w.run(ExitNotMounted, []string{"sync", "photos"}, "not mounted")
	w.run(ExitOK, []string{"unmount", "photos"}, "unmounted photos", "There may be changes")
	if text := w.run(ExitOK, []string{"status"}, "There may be changes"); strings.Contains(text, "has ended") {
		t.Error(text)
	}
}

// Drives of two buckets can have the same name.
func TestStatusOfNamesakes(t *testing.T) {
	for _, old := range []bool{true, false} {
		w := newWorld(t)
		w.daemon(scenario{Old: old, Replies: map[string][]control.Reply{control.CallStatus: result(control.Status{})}})
		w.mount()
		w.put(localstate.DriveFile, `{"format":1,"bucket":"attic","space":"photos"}`, "photos-0ther")
		w.put(localstate.UnsentFile, "", "photos-0ther")
		text := w.run(ExitOK, []string{"status"}, "photos  not mounted. There may be changes", "is another drive", "folder 0ther, for the bucket attic")
		if strings.Contains(text, "ospacefs mount photos") {
			t.Error(text)
		}
		if !old { // its own mark is there while it is mounted
			w.put(localstate.UnsentFile, "")
			if text := w.run(ExitOK, []string{"status"}); strings.Count(text, "not mounted") != 1 {
				t.Error(text)
			}
		}
	}
}

// Old drives stay as they are.
func TestOldDrive(t *testing.T) {
	w := newWorld(t)
	w.daemon(scenario{Old: true})
	if text := w.run(ExitOK, []string{"mount", "photos", "--at", w.at}); strings.Contains(text, "two computers") {
		t.Error(text)
	}
	w.run(ExitOK, []string{"status"}, "alive", "cache hits")
	w.run(ExitRuntime, []string{"sync", "photos"}, "drive of the old format")
	fakeDetect(spaces.Info{Kind: spaces.None}, nil)
	parts.create = func(context.Context, store.Backend, string) (spaces.Info, error) {
		t.Error("made a drive over a mounted one")
		return spaces.Info{}, nil
	}
	w.run(ExitRuntime, []string{"create", "photos"}, "is mounted on this computer in the old format")
	if text := w.run(ExitOK, []string{"unmount", "photos"}, "unmounted photos"); strings.Contains(text, "uploaded") {
		t.Errorf("a claim that nobody has checked: %s", text)
	}
}

func fakeDetect(info spaces.Info, err error) {
	parts.detect = func(_ context.Context, _ store.Backend, _ string, a localstate.Address) (spaces.Info, error) {
		info.Name = a.Space
		return info, err
	}
}

func TestCreate(t *testing.T) {
	fresh := spaces.Info{Name: "photos", Kind: spaces.V3, Untouched: maybe.Yes, HasOldFiles: maybe.No}
	for _, c := range []struct {
		name      string
		before    spaces.Info
		detectErr error
		after     spaces.Info // of create
		createErr error
		made      bool
		code      int
		says      string
	}{
		{name: "new", before: spaces.Info{Kind: spaces.None}, after: fresh, made: true, says: `"photos" is ready`},
		{name: "go on", before: spaces.Info{Kind: spaces.Begun}, after: fresh, made: true, says: `"photos" is ready`},
		{name: "again", before: fresh, says: "Nothing was saved in it yet"},
		{name: "there", before: spaces.Info{Kind: spaces.V3}, code: ExitRuntime, says: "already"},
		{name: "old", before: spaces.Info{Kind: spaces.Old}, code: ExitRuntime, says: "old format"},
		{name: "gone", before: spaces.Info{Kind: spaces.Gone}, code: ExitRuntime, says: "Check the settings first"},
		{name: "unknown", code: ExitRuntime, says: "cannot tell"},
		{name: "no network", detectErr: context.DeadlineExceeded, code: ExitRuntime, says: "cannot be reached"},
		{name: "a check fails", before: spaces.Info{Kind: spaces.None}, createErr: store.ErrConditionalWritesUnsupported, made: true, code: ExitRuntime, says: "ignores a safety check"},
		{name: "an old client was faster", before: spaces.Info{Kind: spaces.None}, after: spaces.Info{Name: "photos", Kind: spaces.OldLocked}, made: true, code: ExitRuntime, says: "Choose another name"},
		{name: "nothing came of it", before: spaces.Info{Kind: spaces.None}, after: spaces.Info{Name: "photos", Kind: spaces.None}, made: true, code: ExitRuntime, says: "not finished"},
	} {
		t.Run(c.name, func(t *testing.T) {
			w := newWorld(t)
			made := false
			fakeDetect(c.before, c.detectErr)
			parts.create = func(context.Context, store.Backend, string) (spaces.Info, error) {
				made = true
				return c.after, c.createErr
			}
			text := w.run(c.code, []string{"create", "photos"}, c.says)
			if made != c.made || strings.Contains(text, "is ready") != (c.code == ExitOK && c.made) {
				t.Errorf("made %v, want %v: %s", made, c.made, text)
			}
		})
	}
	w := newWorld(t)
	for _, name := range []string{"Photos", "a b", "-a", "a-", "a/b", "..", "ä", strings.Repeat("a", 64)} {
		w.run(ExitUsage, []string{"create", "--", name}, "cannot be the name")
	}
	defer func(old string) { goos = old }(goos)
	goos = "darwin"
	w.run(ExitRuntime, []string{"create", "photos"}, "on a Mac yet")
}

func TestForget(t *testing.T) {
	w := newWorld(t)
	locked := ""
	var lockErr error
	parts.lock = func(dir string) (io.Closer, error) { locked = dir; return io.NopCloser(nil), lockErr }
	w.run(ExitRuntime, []string{"forget", "photos"}, "knows nothing")
	w.run(ExitUsage, []string{"forget", "../photos"}, "invalid")

	dir := w.put(localstate.UnsentFile, "")
	w.put(localstate.StatusFile, string(mustJSON(control.Status{Pending: maybe.Exactly(3)})))
	w.run(ExitRuntime, []string{"forget", "photos"}, "3 changes are saved on this computer", "nothing was removed", "--keep-copy")
	w.put(localstate.StatusFile, string(mustJSON(control.Status{Pending: maybe.Exactly(0)}))) // of an earlier end
	w.run(ExitRuntime, []string{"forget", "photos"}, "There may be changes")
	lockErr = wal.ErrLocked
	w.run(ExitRuntime, []string{"forget", "photos", "--keep-copy"}, "in use by another ospacefs")
	lockErr = nil
	if _, err := os.Stat(dir); err != nil || locked != dir {
		t.Fatalf("%v, locked %q, not %q", err, locked, dir)
	}

	w.put(localstate.DriveFile, `{"format":2,"bucket":"b","space":"photos"}`, "photos-newer")
	w.run(ExitRuntime, []string{"forget", "photos", "--folder", "newer"}, "newer version of ospacefs")
	w.run(ExitOK, []string{"forget", "photos", "--folder", "newer", "--keep-copy"}, localstate.Forgotten(w.state))

	w.put(localstate.DriveFile, `{"format":1,"bucket":"b","space":"photos"}`, "photos-other") // the same name in another bucket
	w.run(ExitUsage, []string{"forget", "photos"}, "--folder other")
	w.run(ExitOK, []string{"forget", "photos", "--folder", "other"}, "still in the bucket")
	if _, err := os.Stat(filepath.Join(localstate.Drives(w.state), "photos-other")); !errors.Is(err, os.ErrNotExist) {
		t.Error("the folder is still there")
	}
	text := w.run(ExitOK, []string{"forget", "photos", "--keep-copy"}, localstate.Forgotten(w.state))
	moved := strings.TrimSpace(text[strings.LastIndex(text, " in ")+4:])
	if _, err := os.Stat(filepath.Join(moved, localstate.UnsentFile)); err != nil {
		t.Error(err)
	}

	w.put(localstate.DriveFile, "{}")
	w.daemon(scenario{})
	w.mount()
	w.run(ExitAlreadyMounted, []string{"forget", "photos", "--keep-copy"}, "is mounted")
}

func TestStatusShowsWhatWaits(t *testing.T) {
	w := newWorld(t)
	w.run(ExitOK, []string{"status"}, "no mounts")
	w.put(localstate.DriveFile, "{}", "clean-1")
	w.run(ExitOK, []string{"status"}, "no mounts")
	w.put(localstate.UnsentFile, "", "music-1")
	w.put(localstate.StatusFile, `{"pending":3}`, "music-1")
	w.put(localstate.UnsentFile, "", "films-1")
	w.run(ExitOK, []string{"status"}, "music  not mounted. 3 changes are saved", "ospacefs mount music", "films  not mounted. There may be changes")
	if text := w.run(ExitOK, []string{"status", "films"}); strings.Contains(text, "music") {
		t.Error(text)
	}
	w.run(ExitNotMounted, []string{"status", "clean"})
	// The last status is older than the mark, which a later daemon has left.
	w.put(localstate.UnsentFile, "", "books-1")
	w.put(localstate.StatusFile, `{"pending":0}`, "books-1")
	w.run(ExitOK, []string{"status", "books"}, "books  not mounted. There may be changes")
	// With a damaged entry it may be mounted.
	if _, err := daemonctl.EnsureDirs(); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(w.state, "mounts", "books.json"), nil, 0o600); err != nil {
		t.Fatal(err)
	}
	if text := w.run(ExitOK, []string{"status"}, "books  unknown: "); strings.Contains(text, "books  not mounted") {
		t.Error(text)
	}
	var out struct{ Waiting []waitingRow }
	if err := json.Unmarshal([]byte(w.run(ExitOK, []string{"--json", "status"})), &out); err != nil || len(out.Waiting) != 2 {
		t.Errorf("%+v, %v", out, err)
	}
}

// What is at the mount point may be unmounted by force only for an old drive.
func TestCareful(t *testing.T) {
	w := newWorld(t)
	cfg := &config.Config{Storage: w.bucket.Storage("")}
	c := &MountCmd{Space: "photos"}
	calls := filepath.Join(t.TempDir(), "calls")
	bin, _, _ := strings.Cut(os.Getenv("PATH"), ":")
	if err := os.WriteFile(filepath.Join(bin, "mount"), []byte("#!/bin/sh\necho x >> "+calls+"\necho x on "+w.at+" type fuse\n"), 0o700); err != nil {
		t.Fatal(err)
	}
	if c.careful(t.Context(), cfg, w.state, filepath.Join(t.TempDir(), "free"), maybe.No) {
		t.Error("careful with a folder that is not there")
	}
	if err := os.Remove(calls); err != nil {
		t.Fatal(err)
	}
	if !c.careful(t.Context(), cfg, w.state, w.at, maybe.Yes) {
		t.Error("not careful with a drive that was used in the new format")
	}
	if _, err := os.Stat(calls); err == nil {
		t.Error("it has looked at the mount point for nothing")
	}
	for kind := spaces.Unknown; kind <= spaces.Gone; kind++ {
		fakeDetect(spaces.Info{Kind: kind}, nil)
		if got, want := c.careful(t.Context(), cfg, w.state, w.at, maybe.No), kind != spaces.Old && kind != spaces.None; got != want {
			t.Errorf("%v: %v", kind, got)
		}
	}
	fakeDetect(spaces.Info{Kind: spaces.Old}, errors.New("no network"))
	if !c.careful(t.Context(), cfg, w.state, w.at, maybe.No) {
		t.Error("not careful although the format is not known")
	}
	fakeDetect(spaces.Info{Kind: spaces.Old}, nil)
	if !c.careful(t.Context(), cfg, w.state, w.at, maybe.Yes) || !c.careful(t.Context(), cfg, w.state, w.at, maybe.Unknown) {
		t.Error("not careful with a drive that was used in the new format")
	}
	if daemonctl.Occupied(t.TempDir()) || !daemonctl.Occupied(w.at) {
		t.Error("Occupied")
	}
}
