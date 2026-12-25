//go:build linux

package main

import (
	"bufio"
	"bytes"
	"crypto/md5"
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

// TestMain also plays the daemon.
func TestMain(m *testing.M) {
	if filepath.Base(os.Args[0]) == "ospacefsd" {
		minio.DefaultRetryUnit, minio.DefaultRetryCap = 5*time.Millisecond, 20*time.Millisecond
		main()
		return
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
	down, delay := b.down, b.delay
	b.mu.Unlock()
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
