package daemonctl

import (
	"encoding/json"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestRegistryRoundTrip(t *testing.T) {
	t.Setenv("XDG_STATE_HOME", t.TempDir())
	e := &Entry{
		Space:      "demo",
		PID:        os.Getpid(),
		MountPoint: "/tmp/mp",
		AdminAddr:  "127.0.0.1:9",
		LogPath:    "/tmp/x.log",
		StartedAt:  time.Now().UTC().Truncate(time.Second),
	}
	if err := SaveEntry(e); err != nil {
		t.Fatal(err)
	}
	got, err := LoadEntry("demo")
	if err != nil || got == nil {
		t.Fatalf("load: %v %v", got, err)
	}
	if got.Space != e.Space || got.PID != e.PID || got.AdminAddr != e.AdminAddr {
		t.Fatalf("got %+v", got)
	}
	ents, err := ListEntries()
	if err != nil || len(ents) != 1 {
		t.Fatalf("list: %v %v", ents, err)
	}
	if err := DeleteEntry("demo"); err != nil {
		t.Fatal(err)
	}
	got, err = LoadEntry("demo")
	if err != nil || got != nil {
		t.Fatalf("after delete: %v %v", got, err)
	}
}

func TestScrubStale(t *testing.T) {
	t.Setenv("XDG_STATE_HOME", t.TempDir())
	e := &Entry{Space: "dead", PID: 1 << 30, MountPoint: "/x", AdminAddr: "127.0.0.1:1"}
	if err := SaveEntry(e); err != nil {
		t.Fatal(err)
	}
	if err := ScrubStale(); err != nil {
		t.Fatal(err)
	}
	got, _ := LoadEntry("dead")
	if got != nil {
		t.Fatal("expected scrubbed")
	}
}

func TestDefaultMountPoint(t *testing.T) {
	p, err := DefaultMountPoint("m2bench")
	if err != nil {
		t.Fatal(err)
	}
	if filepath.Base(p) != "m2bench" || filepath.Base(filepath.Dir(p)) != "OpenSpaceFS" {
		t.Fatalf("path = %s", p)
	}
}

func TestEntryJSON(t *testing.T) {
	e := Entry{Space: "s", PID: 1}
	b, err := json.Marshal(e)
	if err != nil {
		t.Fatal(err)
	}
	var back Entry
	if err := json.Unmarshal(b, &back); err != nil || back.Space != "s" {
		t.Fatal(err)
	}
}
