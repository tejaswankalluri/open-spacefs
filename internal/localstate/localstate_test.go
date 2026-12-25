package localstate

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/tejaswankalluri/open-spacefs/internal/metalog"
)

// The names of folders that exist must stay the same in all later versions.
func TestNameNeverChanges(t *testing.T) {
	a := Address{Endpoint: "https://abc.r2.cloudflarestorage.com", Bucket: "files", Prefix: "home", Space: "photos"}
	if got, want := a.Name(), "photos-bea5e438"; got != want {
		t.Errorf("name %q, want %q", got, want)
	}
	same := a
	same.Endpoint, same.Prefix = "https://ABC.r2.cloudflarestorage.com/", "/home/"
	if same.ID() != a.ID() {
		t.Error("another way to write the address has another name")
	}
	for _, other := range []Address{
		{a.Endpoint + "x", a.Bucket, a.Prefix, a.Space}, {a.Endpoint, "other", a.Prefix, a.Space},
		{a.Endpoint, a.Bucket, "", a.Space}, {a.Endpoint, a.Bucket, a.Prefix, "photos2"},
		{a.Endpoint, "fileshome", "", a.Space},
	} {
		if other.ID() == a.ID() {
			t.Errorf("%+v has the same ID", other)
		}
	}
}

func TestSocketPathIsShort(t *testing.T) {
	a := Address{Endpoint: "https://x", Bucket: strings.Repeat("b", 63), Space: strings.Repeat("s", 63)}
	for _, run := range []string{"", "/run/user/1000"} {
		t.Setenv("XDG_RUNTIME_DIR", run)
		if p := Socket("/home/somebody-with-a-long-name/.local/state/open-spacefs", a); len(p) > 100 {
			t.Errorf("%d bytes: %s", len(p), p)
		}
	}
}

func TestDriveFile(t *testing.T) {
	dir := t.TempDir()
	want := Drive{Format, Address{"https://x", "b", "", "photos"}, LogID(metalog.NewID())}
	data, err := json.Marshal(want)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, DriveFile), data, 0o600); err != nil {
		t.Fatal(err)
	}
	var got Drive
	if err := Read(dir, DriveFile, &got); err != nil || got != want {
		t.Errorf("%s: %+v, %v", data, got, err)
	}
	var a Admitted
	if err := json.Unmarshal([]byte(`{"log_id":"12"}`), &a); err == nil {
		t.Error("a short ID was read")
	}
	a = Admitted{want.LogID, time.Now()}
	if data, err := json.Marshal(a); err != nil || !strings.Contains(string(data), `"log_id":"`) {
		t.Errorf("%s, %v", data, err)
	}
}
