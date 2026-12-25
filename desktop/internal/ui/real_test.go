package ui

import (
	"context"
	"encoding/json"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/tejaswankalluri/open-spacefs/internal/store/s3test"
)

// From before testenv changes them: the compiler needs them.
var (
	realEnv = os.Environ()
	here, _ = os.Getwd()
)

// The app with the real ospacefs and a bucket on this computer: all that it understands of
// the answers is looked after here.
func TestReal(t *testing.T) {
	if _, err := os.Stat("/dev/fuse"); err != nil || testing.Short() {
		t.Skip("needs FUSE and builds ospacefs")
	}
	exe := filepath.Join(t.TempDir(), "ospacefs")
	build := exec.Command("go", "build", "-o", exe, "./cmd/ospacefs")
	build.Dir, build.Env = filepath.Join(here, "../../.."), append(realEnv, "GOWORK=off")
	if out, err := build.CombinedOutput(); err != nil {
		t.Fatalf("%v: %s", err, out)
	}
	b := s3test.New(t, "")
	st := b.Storage("")
	const secret = "Zq7-very/secret+9x"
	a := New([]string{exe}, t.TempDir())
	var opened string
	a.open = func(folder string) error { opened = folder; return nil }
	run(t, a)
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
		defer cancel()
		if a.program != nil && a.State().space("photos").CanUnmount {
			t.Log(a.program.Run(ctx, nil, new(struct{}), "unmount", "--", "photos"))
		}
	})

	s := until(t, a, "ready", func(s State) bool { return s.Ready })
	if !s.Setup || s.Problem != nil {
		t.Fatalf("%+v", s)
	}
	in := Input{Service: s3, Endpoint: st.Endpoint, Region: st.Region, Bucket: st.Bucket, AccessKey: "wrong", Secret: secret}
	if err := a.Save(in); codeOf(err) != "check-key-id" && codeOf(err) != "check-key" {
		t.Fatal(err)
	}
	if !a.State().Setup || a.Settings().HasKey {
		t.Error("it was saved")
	}
	in.AccessKey = st.AccessKeyID
	if err := a.Save(in); err != nil {
		t.Fatal(err)
	}
	want := Settings{Service: s3, Endpoint: st.Endpoint, Region: st.Region, Bucket: st.Bucket, HasKey: true}
	if got := a.Settings(); got != want {
		t.Errorf("%+v", got)
	}
	in.AccessKey, in.Secret = "", "" // the form shows neither of them again
	if err := a.Save(in); err != nil {
		t.Fatal(err)
	}
	if s = until(t, a, "listed", listed); s.Setup || len(s.Spaces) != 0 || s.ListError != nil {
		t.Errorf("%+v", s)
	}

	if err := a.Create("Not a name"); err == nil || codeOf(err) == "failed" && message(err).Text == "" {
		t.Error(err)
	}
	if err := a.Create("photos"); err != nil {
		t.Fatal(err)
	}
	if err := a.Create("photos"); codeOf(err) != "exists" {
		t.Error(codeOf(err), err)
	}
	if sp := a.State().space("photos"); !sp.CanMount || sp.About == "" {
		t.Errorf("%+v", sp)
	}
	if err := a.Mount("photos"); err != nil {
		t.Fatal(err)
	}
	sp := until(t, a, "mounted", func(s State) bool { return s.space("photos").Busy == "" }).space("photos")
	if !sp.CanOpen || !sp.CanSync || !sp.CanUnmount || sp.Error != nil || sp.State != Uploaded {
		t.Fatalf("%+v", sp)
	}
	if err := a.Open("photos"); err != nil || opened != sp.Folder {
		t.Error(opened, err)
	}
	if err := os.WriteFile(filepath.Join(sp.Folder, "a.txt"), []byte(strings.Repeat("hello ", 1000)), 0o600); err != nil {
		t.Fatal(err)
	}
	b.SetDown(true)
	if err := os.WriteFile(filepath.Join(sp.Folder, "b.txt"), []byte("x"), 0o600); err != nil {
		t.Fatal(err)
	}
	until(t, a, "waiting", func(s State) bool {
		a.Watch()
		sp := s.space("photos")
		return sp.Left != nil && *sp.Left > 0
	})
	b.SetDown(false)
	if err := a.Sync("photos"); err != nil {
		t.Fatal(err)
	}
	if sp = until(t, a, "synced", func(s State) bool { return s.space("photos").Busy == "" }).space("photos"); sp.Error != nil || sp.State != Uploaded {
		t.Fatalf("%+v", sp)
	}
	a.Refresh()
	until(t, a, "measured", func(s State) bool {
		n := s.space("photos").Bytes
		return n != nil && *n >= 6000 && *s.Bytes == *n
	})

	// Another app finds it mounted, since nothing depends on the first.
	again := New([]string{exe}, t.TempDir())
	run(t, again)
	until(t, again, "mounted", func(s State) bool { return s.space("photos").CanOpen })

	open, err := os.Open(filepath.Join(sp.Folder, "a.txt"))
	if err != nil {
		t.Fatal(err)
	}
	defer open.Close()
	if err := a.Unmount("photos"); err != nil {
		t.Fatal(err)
	}
	sp = until(t, a, "refused", func(s State) bool { return s.space("photos").Busy == "" }).space("photos")
	if sp.Error == nil || sp.Error.Code != "files-open" || !strings.Contains(sp.Error.Next, "click Unmount") || !sp.CanUnmount {
		t.Errorf("%+v, %+v", sp, sp.Error)
	}
	open.Close()
	if err := a.Unmount("photos"); err != nil {
		t.Fatal(err)
	}
	sp = until(t, a, "unmounted", func(s State) bool { return s.space("photos").Busy == "" }).space("photos")
	if sp.Error != nil || !sp.CanMount || sp.CanOpen {
		t.Errorf("%+v, %+v", sp, sp.Error)
	}

	// The secret is in the file of the settings, and nowhere else.
	for _, v := range []any{a.State(), a.Settings()} {
		if data, _ := json.Marshal(v); strings.Contains(string(data), secret) {
			t.Errorf("%s", data)
		}
	}
	for _, dir := range []string{filepath.Dir(os.Getenv("HOME")), a.dir} {
		err := filepath.WalkDir(dir, func(path string, d fs.DirEntry, err error) error {
			if err != nil || !d.Type().IsRegular() || filepath.Base(path) == "config.yaml" {
				return err
			}
			if data, err := os.ReadFile(path); err != nil || strings.Contains(string(data), secret) {
				t.Errorf("%s: the secret, or %v", path, err)
			}
			return nil
		})
		if err != nil {
			t.Error(err)
		}
	}
}
