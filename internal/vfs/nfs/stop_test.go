package nfs

// What happens with changes that are not uploaded when the daemon ends.

import (
	"bytes"
	"errors"
	"io"
	"io/fs"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/tejaswankalluri/open-spacefs/internal/scaletest"
	"github.com/tejaswankalluri/open-spacefs/internal/vfs/writes"
)

// kept returns the files below dir without the folder with the time.
func kept(t *testing.T, dir string) map[string]string {
	t.Helper()
	files := map[string]string{}
	err := filepath.WalkDir(dir, func(p string, d fs.DirEntry, err error) error {
		if err != nil || d.IsDir() {
			return err
		}
		data, err := os.ReadFile(p)
		rel, _ := filepath.Rel(dir, p)
		_, name, _ := strings.Cut(filepath.ToSlash(rel), "/")
		files[name] = string(data)
		return err
	})
	if err != nil && !os.IsNotExist(err) {
		t.Fatal(err)
	}
	return files
}

func wantKept(t *testing.T, dir string, want map[string]string) {
	t.Helper()
	if got := kept(t, dir); !maps.Equal(got, want) {
		t.Errorf("in the folder: %q\nwant %q", got, want)
	}
}

func change(t *testing.T, fx *fixture, path string, off int64, data string) {
	t.Helper()
	rpcRound(t, fx, path, os.O_RDWR, off, io.SeekStart, []byte(data))
}

// stopInBackground returns when Stop has begun. The channel is closed when it is done.
func stopInBackground(fx *fixture, o writes.StopOptions) chan struct{} {
	done := make(chan struct{})
	go func() {
		defer close(done)
		fx.b.w.Stop(o)
	}()
	for {
		if _, err := fx.b.w.OpenWrite("/no such file", os.O_RDWR); errors.Is(err, syscall.EIO) {
			return done
		}
		time.Sleep(time.Millisecond)
	}
}

func within(t *testing.T, done <-chan struct{}, d time.Duration) {
	t.Helper()
	select {
	case <-done:
	case <-time.After(d):
		t.Fatal("Stop does not return")
	}
}

func TestStopWithoutNetwork(t *testing.T) {
	long := strings.Repeat("0123456789", int(testBS)/5) // two blocks
	fx, st := seedFaulty(t, map[string][]byte{"a": []byte("former"), "long": []byte(long)})
	st.Inject(&scaletest.Fault{Op: scaletest.OpPut})
	st.Inject(&scaletest.Fault{Op: scaletest.OpGet})
	create(t, fx, "/d/new")
	change(t, fx, "/d/new", 0, "all of it")
	change(t, fx, "/d/new", testBS*2, "after a hole")
	create(t, fx, "/empty")
	change(t, fx, "/long", testBS, long[:testBS-1]+"x") // what is before it cannot be read

	p := fx.b.w.Pending()
	slices.Sort(p.Names)
	if p.Files != 3 || p.Bytes < testBS+9+12 || !slices.Equal(p.Names, []string{"d/new", "empty", "long"}) ||
		time.Since(p.Oldest) < 0 || time.Since(p.Oldest) > time.Minute {
		t.Errorf("pending: %+v", p)
	}
	dir := filepath.Join(t.TempDir(), "unsaved")
	within(t, stopInBackground(fx, writes.StopOptions{Dir: dir, Patience: 300 * time.Millisecond}), 20*time.Second)
	wantKept(t, dir, map[string]string{
		"d/new":           "all of it" + strings.Repeat("\x00", int(testBS)*2-9) + "after a hole",
		"empty":           "",
		"long.incomplete": strings.Repeat("\x00", int(testBS)) + long[:testBS-1] + "x",
	})
	if p := fx.b.w.Pending(); p.Error == "" || p.Failed.IsZero() {
		t.Errorf("no reason: %+v", p)
	}
	st.ClearFaults()
	if got, _ := stored(t, st, "a"); string(got) != "former" {
		t.Errorf("a: %q", got)
	}
	if _, err := fx.b.Create("/late"); err == nil {
		t.Error("a new file after the stop")
	}
}

// The bucket can be read, but not written.
func TestStopCompletesTheCopies(t *testing.T) {
	long := strings.Repeat("0123456789", int(testBS)/5)
	fx, st := seedFaulty(t, map[string][]byte{"long": []byte(long)})
	st.Inject(&scaletest.Fault{Op: scaletest.OpPut})
	change(t, fx, "/long", testBS+1, "x")
	dir := t.TempDir()
	within(t, stopInBackground(fx, writes.StopOptions{Dir: dir, Patience: 100 * time.Millisecond}), 20*time.Second)
	wantKept(t, dir, map[string]string{"long": long[:testBS+1] + "x" + long[testBS+2:]})
}

// The parts that are missing in a file that a program was not done with are filled in, but
// it stays incomplete.
func TestHalfStaysIncomplete(t *testing.T) {
	old := strings.Repeat("o", int(testBS)*2)
	fx, st := seedFaulty(t, map[string][]byte{"a": []byte(old)})
	fx.b.w.InUse = func(*writes.Entry) bool { return true }
	st.Inject(&scaletest.Fault{Op: scaletest.OpPut})
	change(t, fx, "/a", testBS, "x")
	dir := t.TempDir()
	within(t, stopInBackground(fx, writes.StopOptions{Dir: dir, Patience: 100 * time.Millisecond}), 20*time.Second)
	wantKept(t, dir, map[string]string{"a.incomplete": old[:testBS] + "x" + old[testBS+1:]})
}

// One file that cannot be completed does not keep the others from it.
func TestStopWithADamagedFile(t *testing.T) {
	files, want := map[string][]byte{}, map[string]string{}
	for _, name := range []string{"bad", "a", "b", "c", "d", "e"} {
		data := bytes.Repeat([]byte(name), int(testBS)+10)[:testBS+10]
		files[name] = data
		want[name] = string(data[:testBS]) + "x" + string(data[testBS+1:])
	}
	fx, st := seedFaulty(t, files)
	bad := payloadKey(files["bad"][:testBS])
	st.Inject(&scaletest.Fault{Op: scaletest.OpPut})
	st.Inject(&scaletest.Fault{Op: scaletest.OpGet, Match: func(key string) bool { return strings.HasSuffix(key, bad) }})
	for name := range files {
		change(t, fx, "/"+name, testBS, "x")
	}
	want["bad.incomplete"] = strings.Repeat("\x00", int(testBS)) + want["bad"][testBS:]
	delete(want, "bad")
	dir := t.TempDir()
	within(t, stopInBackground(fx, writes.StopOptions{Dir: dir, Patience: 100 * time.Millisecond}), 20*time.Second)
	if got := kept(t, dir); !maps.Equal(got, want) {
		t.Errorf("kept %q", slices.Sorted(maps.Keys(got)))
	}
}

// Only the owner may read what is kept, and a hole at the end is part of the file.
func TestKeptFile(t *testing.T) {
	fx, st := seedFaulty(t, nil)
	st.Inject(&scaletest.Fault{Op: scaletest.OpPut})
	create(t, fx, "/d/a")
	ent := write(t, fx, "/d/a", "data")
	if err := fx.b.w.Truncate(ent, testBS+100); err != nil {
		t.Fatal(err)
	}
	dir := filepath.Join(t.TempDir(), "unsaved")
	within(t, stopInBackground(fx, writes.StopOptions{Dir: dir, Patience: 100 * time.Millisecond}), 20*time.Second)
	wantKept(t, dir, map[string]string{"d/a": "data" + strings.Repeat("\x00", int(testBS)+96)})
	err := filepath.WalkDir(dir, func(p string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		info, err := d.Info()
		if err == nil && info.Mode().Perm()&0o077 != 0 {
			t.Errorf("%s: %v", p, info.Mode())
		}
		return err
	})
	if err != nil {
		t.Error(err)
	}
}

// The copy is there before anything is uploaded, and gone when that has worked. Uploads
// that go on have more time than the patience.
func TestStopUploads(t *testing.T) {
	fx, st := seedFaulty(t, nil)
	want := map[string]string{}
	st.Inject(&scaletest.Fault{Op: scaletest.OpPut})
	for _, name := range []string{"a", "b/c", "d", "e", "f"} {
		create(t, fx, "/"+name)
		change(t, fx, "/"+name, 0, "data of "+name)
		want[name] = "data of " + name
	}
	time.Sleep(200 * time.Millisecond) // the sweeper fails
	st.ClearFaults()
	st.SetLatency(scaletest.OpPut, 150*time.Millisecond)
	dir := t.TempDir()
	started := time.Now()
	done := stopInBackground(fx, writes.StopOptions{Dir: dir, Patience: 500 * time.Millisecond})
	time.Sleep(100 * time.Millisecond)
	if got := kept(t, dir); len(got) < 4 {
		t.Errorf("kept during the first upload: %q", got)
	}
	within(t, done, 20*time.Second)
	if time.Since(started) < 700*time.Millisecond {
		t.Error("too fast to prove anything")
	}
	if left, _ := os.ReadDir(dir); len(left) > 0 {
		t.Errorf("left: %q", kept(t, dir))
	}
	for name, data := range want {
		wantStored(t, st, name, data)
	}
}

func TestStopGivesUp(t *testing.T) {
	fx, st := seedFaulty(t, nil)
	st.SetLatency(scaletest.OpPut, time.Second)
	create(t, fx, "/a")
	change(t, fx, "/a", 0, "data")
	giveUp := make(chan struct{})
	close(giveUp)
	dir := t.TempDir()
	started := time.Now()
	within(t, stopInBackground(fx, writes.StopOptions{Dir: dir, Patience: time.Minute, GiveUp: giveUp}), 20*time.Second)
	if d := time.Since(started); d > 900*time.Millisecond {
		t.Errorf("took %v", d)
	}
	wantKept(t, dir, map[string]string{"a": "data"})
}

// A copy still runs. What is there of the new file must not replace the former one.
func TestStopDuringACopy(t *testing.T) {
	fx, st := seedFaulty(t, map[string][]byte{"a": []byte("former"), "log": []byte("line 1\n")})
	fh, err := fx.b.OpenFile("/a", os.O_RDWR, 0)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := fh.Write([]byte("half of the")); err != nil {
		t.Fatal(err)
	}
	change(t, fx, "/log", 7, "line 2\n")
	dir := t.TempDir()
	done := stopInBackground(fx, writes.StopOptions{Dir: dir, Patience: 2 * time.Second})
	for end := time.Now().Add(5 * time.Second); len(kept(t, dir)) < 2 && time.Now().Before(end); {
		time.Sleep(time.Millisecond)
	}
	if _, err := fh.Write([]byte(" new file")); err == nil {
		t.Error("a write is accepted that nobody will store")
	}
	if _, err := fx.b.OpenFile("/log", os.O_RDWR, 0); err == nil { // so does the next write of an NFS client begin
		t.Error("the log can still be written")
	}
	within(t, done, 20*time.Second)
	if got, _ := stored(t, st, "a"); string(got) != "former" {
		t.Errorf("a in the bucket: %q", got)
	}
	for name, data := range kept(t, dir) {
		if !strings.HasPrefix(name, "a") || !strings.HasSuffix(name, ".incomplete") || !strings.HasPrefix(data, "half of the") {
			t.Errorf("kept %s: %q", name, data)
		}
	}
	if n := len(kept(t, dir)); n != 1 {
		t.Errorf("%d files kept", n)
	}
	// Each state of a file that was only appended to is a good one.
	wantStored(t, st, "log", "line 1\nline 2\n")
}

func TestStopWithAFileInUse(t *testing.T) {
	fx, st := seedFaulty(t, map[string][]byte{"a": []byte("former")})
	fx.b.w.InUse = func(*writes.Entry) bool { return true }
	st.Inject(&scaletest.Fault{Op: scaletest.OpPut})
	change(t, fx, "/a", 0, "half")
	time.Sleep(150 * time.Millisecond)
	dir := t.TempDir()
	done := stopInBackground(fx, writes.StopOptions{Dir: dir, Patience: time.Second})
	st.ClearFaults()
	within(t, done, 20*time.Second)
	wantKept(t, dir, map[string]string{"a.incomplete": "halfer"})
	if got, _ := stored(t, st, "a"); string(got) != "former" {
		t.Errorf("a in the bucket: %q", got)
	}
}

// Neither the disk nor the network takes the file. Then the daemon must not end.
func TestStopWaitsIfNothingCanBeKept(t *testing.T) {
	fx, st := seedFaulty(t, nil)
	st.Inject(&scaletest.Fault{Op: scaletest.OpPut})
	create(t, fx, "/a")
	change(t, fx, "/a", 0, "data")
	dir := filepath.Join(t.TempDir(), "file")
	if err := os.WriteFile(dir, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	done := stopInBackground(fx, writes.StopOptions{Dir: dir, Patience: 50 * time.Millisecond})
	select {
	case <-done:
		t.Fatal("the file is lost")
	case <-time.After(700 * time.Millisecond):
	}
	if p := fx.b.w.Pending(); p.Files != 1 || p.Error == "" {
		t.Errorf("pending: %+v", p)
	}
	st.ClearFaults()
	within(t, done, 20*time.Second)
	wantStored(t, st, "a", "data")
}

// A program that writes on in spite of the errors does not keep Stop from ending.
func TestStopWithADeafProgram(t *testing.T) {
	fx, st := seedFaulty(t, map[string][]byte{"log": []byte("line\n")})
	st.SetLatency(scaletest.OpPut, 60*time.Millisecond) // a write comes during each upload
	ent, err := fx.b.w.OpenWrite("/log", os.O_RDWR)
	if err != nil {
		t.Fatal(err)
	}
	want := "line\n"
	quit, quitted := make(chan struct{}), make(chan struct{})
	go func() {
		defer close(quitted)
		for off := ent.Size(); ; off += 5 {
			if _, err := fx.b.w.WriteAt(ent, []byte("line\n"), off); err == nil {
				want += "line\n"
			}
			select {
			case <-quit:
				return
			case <-time.After(10 * time.Millisecond):
			}
		}
	}()
	time.Sleep(100 * time.Millisecond)
	dir := t.TempDir()
	within(t, stopInBackground(fx, writes.StopOptions{Dir: dir, Patience: 500 * time.Millisecond}), 5*time.Second)
	close(quit)
	<-quitted
	if got, _ := stored(t, st, "log"); !strings.HasPrefix(string(got), want) && !strings.HasPrefix(kept(t, dir)["log"], want) {
		t.Errorf("%d bytes written, stored %d, kept %d", len(want), len(got), len(kept(t, dir)["log"]))
	}
}

// The blocks get there, but the last step always fails. That is no progress.
func TestStopWithoutProgress(t *testing.T) {
	fx, st := seedFaulty(t, nil)
	st.Inject(&scaletest.Fault{Op: scaletest.OpPut, Match: isManifest})
	create(t, fx, "/a")
	change(t, fx, "/a", 0, "data")
	before := st.Snapshot().Of(scaletest.OpPut)
	time.Sleep(time.Second)
	if n := st.Snapshot().Of(scaletest.OpPut) - before; n > 20 { // 100 sweeps
		t.Errorf("%d uploads in a second", n)
	}
	// Stop tries it again more often than its patience lasts, as in the daemon.
	dir := t.TempDir()
	within(t, stopInBackground(fx, writes.StopOptions{Dir: dir, Patience: 600 * time.Millisecond, MaxWait: 100 * time.Millisecond}), 5*time.Second)
	wantKept(t, dir, map[string]string{"a": "data"})
}
