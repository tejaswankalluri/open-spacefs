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

func TestIsMountPointInAcceptsResolvedSymlinks(t *testing.T) {
	// The kernel stores the symlink-resolved path (macOS: /tmp/x is listed as
	// /private/tmp/x) while callers pass the unresolved one. Real symlinks
	// reproduce that on every platform.
	root, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	realDir := filepath.Join(root, "real")
	if err := os.MkdirAll(filepath.Join(realDir, "mnt1"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(filepath.Join(realDir, "mnt2"), 0o755); err != nil {
		t.Fatal(err)
	}
	link := filepath.Join(root, "link")
	if err := os.Symlink(realDir, link); err != nil {
		t.Fatal(err)
	}
	out := "127.0.0.1:/ on " + filepath.Join(realDir, "mnt1") + " (nfs, nodev, nosuid, mounted by apple)\n" +
		"/dev/disk1s4s1 on / (apfs, sealed, local, read-only, journaled)\n"
	if !isMountPointIn(filepath.Join(link, "mnt1"), out) {
		t.Error("unresolved path should match resolved table entry")
	}
	if !isMountPointIn(filepath.Join(realDir, "mnt1"), out) {
		t.Error("resolved path should match directly")
	}
	if isMountPointIn(filepath.Join(link, "mnt2"), out) {
		t.Error("different mountpoint should not match")
	}
	// Prefix trap: a mount of ".../mp2" must not match a query for ".../mp".
	mp := filepath.Join(t.TempDir(), "mp")
	out2 := "127.0.0.1:/ on " + mp + "2 (nfs)\n"
	if isMountPointIn(mp, out2) {
		t.Error("prefix mountpoint should not match")
	}
}
