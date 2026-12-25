//go:build linux

package main

import (
	"bufio"
	"bytes"
	"crypto/md5"
	"crypto/sha256"
	"encoding/hex"
	"encoding/xml"
	"fmt"
	"io"
	"math/rand/v2"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/minio/minio-go/v7"

	"github.com/tejaswankalluri/open-spacefs/internal/cli"
	"github.com/tejaswankalluri/open-spacefs/internal/daemonctl"
	"github.com/tejaswankalluri/open-spacefs/proto"
)

// These tests stop real daemons with real FUSE drives. Only the bucket is not real.

// TestMain also plays the daemon and ospacefs.
func TestMain(m *testing.M) {
	minio.DefaultRetryUnit, minio.DefaultRetryCap = 5*time.Millisecond, 20*time.Millisecond
	switch filepath.Base(os.Args[0]) {
	case "ospacefsd":
		main()
		return
	case "ospacefs":
		cli.Main()
	}
	os.Exit(m.Run())
}

const (
	testBucket = "bkt"
	testSpace  = "photos"
)

// bucket is an S3 server with just what the daemon uses.
type bucket struct {
	srv *httptest.Server

	mu      sync.Mutex
	objects map[string][]byte
	down    bool          // no answers: connections break
	delay   time.Duration // what every PUT of a block takes
	hang    bool          // no answer to HEAD of a block, ever
}

func newBucket(t *testing.T) *bucket {
	b := &bucket{objects: map[string][]byte{}}
	b.srv = httptest.NewServer(b)
	t.Cleanup(b.srv.Close)
	return b
}

func (b *bucket) set(down bool, delay time.Duration) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.down, b.delay = down, delay
}

func (b *bucket) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	name, key, _ := strings.Cut(strings.TrimPrefix(r.URL.Path, "/"), "/")
	b.mu.Lock()
	down, delay, hang := b.down, b.delay, b.hang
	b.mu.Unlock()
	if hang && r.Method == http.MethodHead && strings.Contains(key, "/blocks/") {
		<-r.Context().Done()
		return
	}
	if down {
		if c, _, err := w.(http.Hijacker).Hijack(); err == nil {
			c.Close()
		}
		return
	}
	refuse := func(status int, code string) {
		w.WriteHeader(status)
		fmt.Fprintf(w, "<Error><Code>%s</Code></Error>", code)
	}
	switch {
	case name != testBucket:
		refuse(http.StatusNotFound, "NoSuchBucket")
	case key == "" && r.URL.Query().Get("list-type") == "2":
		b.list(w, r.URL.Query().Get("prefix"))
	case key == "": // is there such a bucket?
	case r.Method == http.MethodPut:
		data, err := body(r)
		if err != nil {
			refuse(http.StatusBadRequest, "IncompleteBody")
			return
		}
		if strings.Contains(key, "/blocks/") {
			time.Sleep(delay)
		}
		b.mu.Lock()
		b.objects[key] = data
		b.mu.Unlock()
		w.Header().Set("ETag", etag(data))
	case r.Method == http.MethodDelete:
		b.mu.Lock()
		delete(b.objects, key)
		b.mu.Unlock()
		w.WriteHeader(http.StatusNoContent)
	default:
		b.mu.Lock()
		data, ok := b.objects[key]
		b.mu.Unlock()
		if !ok {
			refuse(http.StatusNotFound, "NoSuchKey")
			return
		}
		w.Header().Set("ETag", etag(data))
		http.ServeContent(w, r, "", time.Unix(1, 0), bytes.NewReader(data))
	}
}

func etag(data []byte) string {
	sum := md5.Sum(data)
	return `"` + hex.EncodeToString(sum[:]) + `"`
}

// body undoes the framing that minio-go uses without TLS.
func body(r *http.Request) ([]byte, error) {
	if !strings.HasPrefix(r.Header.Get("X-Amz-Content-Sha256"), "STREAMING-") {
		return io.ReadAll(r.Body)
	}
	var out []byte
	for br := bufio.NewReader(r.Body); ; {
		line, err := br.ReadString('\n')
		if err != nil {
			return nil, err
		}
		size, _, _ := strings.Cut(strings.TrimSpace(line), ";")
		n, err := strconv.ParseInt(size, 16, 64)
		if err != nil {
			return nil, err
		}
		chunk := make([]byte, n+2)
		if _, err := io.ReadFull(br, chunk); err != nil {
			return nil, err
		}
		if n == 0 {
			return out, nil
		}
		out = append(out, chunk[:n]...)
	}
}

func (b *bucket) list(w http.ResponseWriter, prefix string) {
	type content struct {
		Key, LastModified, ETag string
		Size                    int
	}
	var res struct {
		XMLName  xml.Name `xml:"ListBucketResult"`
		Contents []content
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	for k, data := range b.objects {
		if strings.HasPrefix(k, prefix) {
			res.Contents = append(res.Contents, content{k, "2026-01-02T03:04:05Z", etag(data), len(data)})
		}
	}
	sort.Slice(res.Contents, func(i, j int) bool { return res.Contents[i].Key < res.Contents[j].Key })
	_ = xml.NewEncoder(w).Encode(res)
}

// file returns what the bucket has under a path of the drive.
func (b *bucket) file(t *testing.T, path string) (data []byte, ok bool) {
	t.Helper()
	b.mu.Lock()
	defer b.mu.Unlock()
	for k, raw := range b.objects {
		if !strings.HasSuffix(k, ".manifest.json") {
			continue
		}
		man, err := proto.Decode(bytes.NewReader(raw))
		if err != nil {
			t.Fatal(err)
		}
		if man.Path != path {
			continue
		}
		for _, bl := range man.Blocks {
			data = append(data, b.objects[proto.BlockKey(testSpace, bl.Key)]...)
		}
		return data, true
	}
	return nil, false
}

// rig is a computer with ospacefs and a bucket.
type rig struct {
	t       *testing.T
	b       *bucket
	config  string
	cache   string
	mnt     string
	entries []*daemonctl.Entry
}

func newRig(t *testing.T) *rig {
	t.Helper()
	if _, err := exec.LookPath("fusermount3"); err != nil {
		t.Skip("no FUSE on this computer")
	}
	if f, err := os.OpenFile("/dev/fuse", os.O_RDWR, 0); err != nil {
		t.Skip("no FUSE on this computer")
	} else {
		f.Close()
	}
	dir := t.TempDir()
	r := &rig{t: t, b: newBucket(t), config: filepath.Join(dir, "config.yaml"), cache: filepath.Join(dir, "cache"), mnt: filepath.Join(dir, "mnt")}
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(exe, filepath.Join(dir, "ospacefsd")); err != nil {
		t.Fatal(err)
	}
	t.Setenv("PATH", dir+":"+os.Getenv("PATH"))
	t.Setenv("HOME", dir)
	t.Setenv("XDG_STATE_HOME", filepath.Join(dir, "state"))
	for _, kv := range os.Environ() { // nothing of a real setup
		if k, _, _ := strings.Cut(kv, "="); strings.HasPrefix(k, "SPACEFS_") {
			t.Setenv(k, "")
			os.Unsetenv(k)
		}
	}
	conf := fmt.Sprintf(`storage:
  endpoint: %s
  region: us-east-1
  bucket: %s
  access_key_id: test
  secret_access_key: test-secret
cache:
  dir: %s
  block_size: 524288
`, r.b.srv.URL, testBucket, r.cache)
	if err := os.WriteFile(r.config, []byte(conf), 0o600); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		for _, e := range r.entries {
			if e.Running() {
				_ = syscall.Kill(e.PID, syscall.SIGKILL)
			}
		}
		_ = exec.Command("fusermount3", "-u", "-z", r.mnt).Run()
	})
	return r
}

// run runs an ospacefs command.
func (r *rig) run(args ...string) (string, int) {
	var out bytes.Buffer
	code := cli.Run(append([]string{"--config", r.config}, args...), &out, &out)
	return out.String(), code
}

func (r *rig) mount() (string, *daemonctl.Entry) {
	r.t.Helper()
	out, code := r.run("mount", testSpace, "--at", r.mnt)
	if code != 0 {
		r.t.Fatalf("mount: %d, %s\n%s", code, out, r.log())
	}
	e, err := daemonctl.LoadEntry(testSpace)
	if err != nil || e == nil {
		r.t.Fatal(e, err)
	}
	r.entries = append(r.entries, e)
	return out, e
}

func (r *rig) log() string {
	data, _ := os.ReadFile(filepath.Join(os.Getenv("XDG_STATE_HOME"), "open-spacefs", "logs", testSpace+".log"))
	return string(data)
}

func (r *rig) path(name string) string { return filepath.Join(r.mnt, name) }

func noise(n int) []byte {
	out := make([]byte, n)
	c := rand.NewChaCha8([32]byte{byte(n)})
	_, _ = c.Read(out)
	return out
}

// write writes like a program: it returns the error of close.
func write(path string, data []byte, sync bool) error {
	f, err := os.Create(path)
	if err != nil {
		return err
	}
	if _, err := f.Write(data); err != nil {
		f.Close()
		return err
	}
	if sync {
		if err := f.Sync(); err != nil {
			f.Close()
			return fmt.Errorf("fsync: %w", err)
		}
	}
	return f.Close()
}

func (r *rig) wantStored(name string, want []byte) {
	r.t.Helper()
	if got, ok := r.b.file(r.t, name); !ok || !bytes.Equal(got, want) {
		r.t.Errorf("%s in the bucket: %v, %d bytes, want %d", name, ok, len(got), len(want))
	}
}

func (r *rig) wantFile(path string, want []byte) {
	r.t.Helper()
	if got, err := os.ReadFile(path); err != nil || !bytes.Equal(got, want) {
		r.t.Errorf("%s: %d bytes, %v, want %d", path, len(got), err, len(want))
	}
}

// What close or fsync has reported as saved is in the bucket, whatever comes then.
func TestSavedIsStored(t *testing.T) {
	r := newRig(t)
	_, e := r.mount()
	r.b.set(false, 20*time.Millisecond)
	small, large := noise(3000), noise(5<<20)
	if err := write(r.path("small"), small, false); err != nil {
		t.Fatal(err)
	}
	f, err := os.Create(r.path("large"))
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	if _, err := f.Write(large); err != nil {
		t.Fatal(err)
	}
	if err := f.Sync(); err != nil {
		t.Fatal(err)
	}
	if err := syscall.Kill(e.PID, syscall.SIGKILL); err != nil {
		t.Fatal(err)
	}
	r.wantStored("small", small)
	r.wantStored("large", large)
}

// Without a network the program is told, and the drive shows what is stored.
func TestNotSavedIsReported(t *testing.T) {
	r := newRig(t)
	r.mount()
	data := noise(3000)
	for _, name := range []string{"cut", "emptied", "moved", "target"} {
		if err := write(r.path(name), data, false); err != nil {
			t.Fatal(err)
		}
	}
	r.b.set(true, 0)
	for what, do := range map[string]func() error{
		"close":           func() error { return write(r.path("new"), data, false) },
		"fsync":           func() error { return write(r.path("synced"), data, true) },
		"truncate":        func() error { return os.Truncate(r.path("cut"), 100) },
		"truncate to 0":   func() error { return os.Truncate(r.path("cut"), 0) },
		"open to rewrite": func() error { return write(r.path("emptied"), nil, false) },
		"rename":          func() error { return os.Rename(r.path("moved"), r.path("target")) },
	} {
		if err := do(); err == nil {
			t.Errorf("%s reports success", what)
		}
	}
	r.b.set(false, 0)
	time.Sleep(time.Second) // the kernel remembers attributes for that long
	for _, name := range []string{"cut", "emptied", "moved", "target"} {
		r.wantFile(r.path(name), data)
		r.wantStored(name, data)
	}
}

// ftruncate is reported by close, like a write.
func TestTruncateOfOpenFile(t *testing.T) {
	r := newRig(t)
	r.mount()
	data := noise(3000)
	if err := write(r.path("a"), data, false); err != nil {
		t.Fatal(err)
	}
	f, err := os.OpenFile(r.path("a"), os.O_RDWR, 0)
	if err != nil {
		t.Fatal(err)
	}
	if err := f.Truncate(100); err != nil {
		t.Fatal(err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}
	r.wantStored("a", data[:100])
}

// unsaved returns the files in the folder for them, without the name with the time.
func (r *rig) unsaved() map[string][]byte {
	r.t.Helper()
	files := map[string][]byte{}
	names, err := filepath.Glob(filepath.Join(r.cache, "unsaved", testSpace, "*", "*"))
	if err != nil {
		r.t.Fatal(err)
	}
	for _, name := range names {
		data, err := os.ReadFile(name)
		if os.IsNotExist(err) {
			continue // just now
		}
		if err != nil {
			r.t.Fatal(err)
		}
		files[filepath.Base(name)] = data
	}
	return files
}

func (r *rig) wantRun(code int, args []string, parts ...string) string {
	r.t.Helper()
	out, got := r.run(args...)
	if got != code {
		r.t.Errorf("%v: code %d, want %d\n%s", args, got, code, out)
	}
	for _, p := range parts {
		if !strings.Contains(out, p) {
			r.t.Errorf("%v: %q is not in\n%s", args, p, out)
		}
	}
	return out
}

func patience(t *testing.T, d time.Duration) {
	was := daemonctl.Patience
	daemonctl.Patience = d
	t.Cleanup(func() { daemonctl.Patience = was })
}

// Without a network, unmount changes nothing. With --force the files are in a folder.
func TestUnmountWithoutNetwork(t *testing.T) {
	r := newRig(t)
	patience(t, 500*time.Millisecond)
	_, e := r.mount()
	r.wantRun(0, []string{"status"}, "alive")
	r.b.set(true, 0)
	data := noise(3000)
	if err := write(r.path("report"), data, false); err == nil {
		t.Fatal("close reports success")
	}
	r.wantRun(0, []string{"status"}, "not uploaded: 1 file, 3.0 kB, the oldest for", ": report (last error: ")
	r.wantRun(1, []string{"unmount", testSpace}, "1 file (3.0 kB) of photos not uploaded", "  report\n", "--force", "last error")
	if !e.Running() || !daemonctl.IsMountPoint(r.mnt) {
		t.Fatal("the drive is gone")
	}
	r.wantFile(r.path("report"), data)

	r.wantRun(0, []string{"unmount", testSpace, "--force"}, "  report\n", "unmounted photos. 1 file did not get into the bucket: "+r.cache)
	if e.Running() || daemonctl.IsMountPoint(r.mnt) {
		t.Error("the drive is still there")
	}
	if got := r.unsaved(); len(got) != 1 || !bytes.Equal(got["report"], data) {
		t.Errorf("kept: %d files, %d bytes\n%s", len(got), len(got["report"]), r.log())
	}

	// Nothing happens to it by itself.
	r.b.set(false, 0)
	where := "photos  1 file that did not get into the bucket: " + r.cache
	r.wantRun(0, []string{"status"}, "no mounts", where)
	if out, _ := r.mount(); !strings.Contains(out, where) {
		t.Errorf("mount: %s", out)
	}
	r.wantRun(0, []string{"--json", "status"}, `"unsaved"`)
	r.wantRun(0, []string{"unmount", testSpace}, "unmounted photos\n")
	r.wantRun(0, []string{"cache", "clear", "--space", testSpace}, where)
	if got := r.unsaved(); !bytes.Equal(got["report"], data) {
		t.Error("the file is gone")
	}
	if _, ok := r.b.file(t, "report"); ok {
		t.Error("it was uploaded")
	}
}

// The daemon is killed while unmount waits, for example since the memory has run out.
func TestKillDuringUnmount(t *testing.T) {
	r := newRig(t)
	_, e := r.mount()
	r.b.set(true, 0)
	if err := write(r.path("report"), noise(3000), false); err == nil {
		t.Fatal("close reports success")
	}
	go func() {
		time.Sleep(500 * time.Millisecond)
		_ = syscall.Kill(e.PID, syscall.SIGKILL)
	}()
	r.wantRun(1, []string{"unmount", testSpace}, "unmounted photos", "may be lost:\n  report\n")
	if daemonctl.IsMountPoint(r.mnt) {
		t.Error("the drive is still there")
	}
}

// The network comes back while unmount waits.
func TestUnmountWaits(t *testing.T) {
	r := newRig(t)
	r.mount()
	r.b.set(true, 0)
	data := noise(1 << 20)
	if err := write(r.path("a"), data, false); err == nil {
		t.Fatal("close reports success")
	}
	go func() {
		time.Sleep(300 * time.Millisecond)
		r.b.set(false, 300*time.Millisecond)
	}()
	r.wantRun(0, []string{"unmount", testSpace}, "uploading, 1 file (", "unmounted photos\n")
	r.wantStored("a", data)
	if got := r.unsaved(); len(got) != 0 {
		t.Errorf("kept: %d", len(got))
	}
}

func TestUnmountInUse(t *testing.T) {
	r := newRig(t)
	_, e := r.mount()
	if err := write(r.path("a"), noise(10), false); err != nil {
		t.Fatal(err)
	}
	// Another program has it open. In this process it would hang: to start a program, Go
	// waits until its copy of the file is closed, and that waits for the bucket, which is
	// in this process too.
	prog := exec.Command("sh", "-c", `exec 3>>"$0"; echo open; read x; echo more >&3`, r.path("a"))
	in, err := prog.StdinPipe()
	if err != nil {
		t.Fatal(err)
	}
	out, err := prog.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err := prog.Start(); err != nil {
		t.Fatal(err)
	}
	defer prog.Process.Kill()
	if _, err := io.ReadFull(out, make([]byte, 5)); err != nil {
		t.Fatal(err)
	}
	for _, args := range [][]string{{"unmount", testSpace}, {"unmount", testSpace, "--force"}} {
		r.wantRun(1, args, "still has a file or folder in "+r.mnt+" open")
	}
	if !e.Running() {
		t.Fatal("the daemon is gone")
	}
	in.Close()
	if err := prog.Wait(); err != nil {
		t.Fatal(err)
	}
	r.wantRun(0, []string{"unmount", testSpace}, "unmounted photos\n")
	if got, _ := r.b.file(t, "a"); len(got) != 15 || string(got[10:]) != "more\n" {
		t.Errorf("in the bucket: %q", got)
	}
}

// The system ends the daemon, with SIGTERM or without a warning.
func TestDaemonIsStopped(t *testing.T) {
	r := newRig(t)
	_, e := r.mount()
	former := noise(3000)
	if err := write(r.path("open"), former, false); err != nil {
		t.Fatal(err)
	}
	f, err := os.OpenFile(r.path("open"), os.O_RDWR, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	r.b.set(true, 0)
	data := noise(3000)
	if err := write(r.path("closed"), data, false); err == nil {
		t.Fatal("close reports success")
	}
	if err := syscall.Kill(e.PID, syscall.SIGTERM); err != nil {
		t.Fatal(err)
	}
	for end := time.Now().Add(5 * time.Second); !bytes.Equal(r.unsaved()["closed"], data); time.Sleep(10 * time.Millisecond) {
		if time.Now().After(end) {
			t.Errorf("not kept without a network: %d files", len(r.unsaved()))
			break
		}
	}
	if _, err := f.Write(data[:100]); err == nil {
		err = f.Close()
		if err == nil {
			t.Error("a program was told that its change is saved")
		}
	}
	r.b.set(false, 0)
	for end := time.Now().Add(20 * time.Second); e.Running() && time.Now().Before(end); {
		time.Sleep(50 * time.Millisecond)
	}
	if e.Running() {
		t.Fatalf("still running\n%s", r.log())
	}
	r.wantStored("closed", data)
	r.wantStored("open", former)
	if got := r.unsaved(); len(got) != 0 {
		t.Errorf("kept although uploaded: %d", len(got))
	}
}

// What a killed daemon has left is moved aside. If that is not possible, it stays where it
// is, and the drive can be used.
func TestMountAfterAKill(t *testing.T) {
	r := newRig(t)
	staging := filepath.Join(r.cache, "staging", "spaces", testSpace)
	inTheWay := filepath.Join(r.cache, "unsaved")
	for _, name := range []string{filepath.Join(staging, "some-id.staging"), inTheWay} {
		must(t, os.MkdirAll(filepath.Dir(name), 0o700))
		must(t, os.WriteFile(name, []byte("changes"), 0o600))
	}
	const said = "1 file that did not get into the bucket: "
	if out, _ := r.mount(); !strings.Contains(out, said+staging) {
		t.Errorf("mount: %s", out)
	}
	r.wantFile(filepath.Join(staging, "some-id.aside"), []byte("changes"))
	r.wantRun(0, []string{"status"}, said+staging)
	r.wantRun(0, []string{"unmount", testSpace}, "unmounted photos\n")
	must(t, os.Remove(inTheWay))
	if out, _ := r.mount(); !strings.Contains(out, said+inTheWay) {
		t.Errorf("mount: %s", out)
	}
	if got := r.unsaved(); string(got["some-id.incomplete"]) != "changes" {
		t.Errorf("kept: %q", got)
	}
}

// A name that is too long with the ending .incomplete.
func TestLongName(t *testing.T) {
	r := newRig(t)
	patience(t, 500*time.Millisecond)
	r.mount()
	name := strings.Repeat("é", 125) // 250 bytes
	data := noise(3000)
	must(t, write(r.path(name), data, false))
	r.b.set(true, 0)
	f := open(t, r.path(name), os.O_WRONLY|os.O_APPEND)
	_, err := f.WriteString("more")
	must(t, err)
	if f.Close() == nil {
		t.Fatal("close reports success")
	}
	r.wantRun(0, []string{"unmount", testSpace, "--force"}, "1 file did not get into the bucket: ")
	got := r.unsaved()
	var kept []byte
	for k, v := range got {
		if !strings.HasSuffix(k, ".path.txt") {
			kept = v
		}
	}
	if !bytes.HasSuffix(kept, []byte("more")) {
		t.Errorf("kept: %d files, %d bytes\n%s", len(got), len(kept), r.log())
	}
}

// A bucket that does not answer while the mount cleans up holds it up for some seconds
// only, and the next mount cleans up.
func TestMountWithUnusedBlocks(t *testing.T) {
	r := newRig(t)
	set := func(hang bool) {
		r.b.mu.Lock()
		defer r.b.mu.Unlock()
		r.b.hang = hang
	}
	left := func() (n int) {
		r.b.mu.Lock()
		defer r.b.mu.Unlock()
		for key := range r.b.objects {
			if strings.Contains(key, "/blocks/") {
				n++
			}
		}
		return n
	}
	r.b.mu.Lock()
	for i := range 50 {
		data := fmt.Append(nil, "block ", i)
		r.b.objects[proto.BlockKey(testSpace, fmt.Sprintf("%x", sha256.Sum256(data)))] = data
	}
	r.b.mu.Unlock()

	for _, hang := range []bool{true, false} {
		set(hang)
		began := time.Now()
		if out, code := r.run("mount", testSpace, "--at", r.mnt); code != 0 {
			t.Fatalf("mount: code %d after %v\n%s\n%s", code, time.Since(began), out, r.log())
		}
		if took := time.Since(began); took > 30*time.Second {
			t.Errorf("the mount took %v", took)
		}
		if n := left(); (n == 50) != hang || !hang && n != 0 {
			t.Errorf("%d blocks are left, hang %v", n, hang)
		}
		if out, code := r.run("unmount", testSpace); code != 0 {
			t.Fatalf("unmount: code %d\n%s", code, out)
		}
	}
}
