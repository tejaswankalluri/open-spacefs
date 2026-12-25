//go:build linux

package fusefs

import (
	"bufio"
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"maps"
	"math/rand/v2"
	"os"
	"os/exec"
	"path"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/tejaswankalluri/open-spacefs/internal/drive"
	"github.com/tejaswankalluri/open-spacefs/internal/ingest"
	"github.com/tejaswankalluri/open-spacefs/internal/metalog"
	"github.com/tejaswankalluri/open-spacefs/internal/store"
)

// diskStore is a store that outlives the process. Only one process uses it at a
// time.
type diskStore struct {
	dir string
	mu  sync.Mutex
}

func (s *diskStore) path(key string) string {
	return filepath.Join(s.dir, strings.ReplaceAll(key, "/", "%"))
}

func etag(b []byte) string {
	h := sha256.Sum256(b)
	return `"` + hex.EncodeToString(h[:8]) + `"`
}

func (s *diskStore) load(key string) ([]byte, store.ObjectInfo, error) {
	b, err := os.ReadFile(s.path(key))
	if errors.Is(err, os.ErrNotExist) {
		return nil, store.ObjectInfo{}, fmt.Errorf("%s: %w", key, store.ErrNotFound)
	}
	return b, store.ObjectInfo{Key: key, Size: int64(len(b)), ETag: etag(b)}, err
}

func (s *diskStore) save(key string, b []byte) (string, error) {
	f, err := os.CreateTemp(s.dir, ".new-*")
	if err != nil {
		return "", err
	}
	_, err = f.Write(b)
	return etag(b), errors.Join(err, f.Close(), os.Rename(f.Name(), s.path(key)))
}

func (s *diskStore) Probe(context.Context) error { return nil }
func (s *diskStore) Close() error                { return nil }

func (s *diskStore) Put(_ context.Context, key string, r io.Reader, _ int64) error {
	b, err := io.ReadAll(r)
	if err == nil {
		s.mu.Lock()
		defer s.mu.Unlock()
		_, err = s.save(key, b)
	}
	return err
}

func (s *diskStore) Get(ctx context.Context, key string, off, n int64) (io.ReadCloser, error) {
	r, _, err := s.GetWithInfo(ctx, key, off, n)
	return r, err
}

func (s *diskStore) GetWithInfo(_ context.Context, key string, off, n int64) (io.ReadCloser, store.ObjectInfo, error) {
	b, i, err := s.load(key)
	if err != nil {
		return nil, i, err
	}
	b = b[min(off, int64(len(b))):]
	if n > 0 {
		b = b[:min(n, int64(len(b)))]
	}
	return io.NopCloser(bytes.NewReader(b)), i, nil
}

func (s *diskStore) Stat(_ context.Context, key string) (store.ObjectInfo, error) {
	_, i, err := s.load(key)
	return i, err
}

func (s *diskStore) PutIfAbsent(_ context.Context, key string, b []byte) (string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, _, err := s.load(key); err == nil {
		return "", store.ErrPreconditionFailed
	}
	return s.save(key, b)
}

func (s *diskStore) PutIfMatch(_ context.Context, key string, b []byte, tag string) (string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, i, err := s.load(key); err != nil || i.ETag != tag {
		return "", store.ErrPreconditionFailed
	}
	return s.save(key, b)
}

func (s *diskStore) Delete(_ context.Context, key string) error {
	if err := os.Remove(s.path(key)); !errors.Is(err, os.ErrNotExist) {
		return err
	}
	return nil
}

func (s *diskStore) List(ctx context.Context, prefix string) ([]store.ObjectInfo, error) {
	return s.ListAfter(ctx, prefix, "", 0)
}

func (s *diskStore) ListAfter(_ context.Context, prefix, after string, limit int) (out []store.ObjectInfo, err error) {
	es, err := os.ReadDir(s.dir)
	if err != nil {
		return nil, err
	}
	var keys []string
	for _, e := range es {
		if k := strings.ReplaceAll(e.Name(), "%", "/"); strings.HasPrefix(k, prefix) && k > after && !strings.HasPrefix(k, ".new-") {
			keys = append(keys, k)
		}
	}
	slices.Sort(keys)
	for _, k := range keys {
		if limit > 0 && len(out) == limit {
			break
		}
		_, i, err := s.load(k)
		if err != nil {
			return nil, err
		}
		out = append(out, i)
	}
	return out, nil
}

// slowLog takes some time for a segment, as a real store does. Meanwhile a program can
// change the same files again.
type slowLog struct{ store.Backend }

func (s slowLog) PutIfAbsent(ctx context.Context, key string, b []byte) (string, error) {
	if strings.Contains(key, "/log/") {
		time.Sleep(40 * time.Millisecond)
	}
	return s.Backend.PutIfAbsent(ctx, key, b)
}

// lander is for OnEvent, which ingest calls about a conflict when it knows what became
// of a commit but has not stored it yet. It takes its time, so that a program can go
// on meanwhile, and at one of the calls it kills the process.
type lander struct{ left atomic.Int32 }

func (l *lander) event(e ingest.Event) {
	if e.Kind != ingest.Conflict {
		return
	}
	if l.left.Add(-1) == 0 {
		time.AfterFunc(time.Duration(rand.IntN(12_000))*time.Microsecond, func() { _ = syscall.Kill(os.Getpid(), syscall.SIGKILL) })
	}
	time.Sleep(10 * time.Millisecond)
}

// quarrel writes to the file "shared" until the process ends. Two drives that do so
// have conflicts all the time.
func quarrel(d *drive.Drive, who string) {
	ctx := context.Background()
	for i := 0; ; i++ {
		var h *drive.Handle
		a, err := d.Lookup(ctx, drive.RootID, "shared")
		if err == nil {
			h, err = d.OpenFile(ctx, a.ID, drive.Flags{Write: true, Trunc: true})
		} else {
			a, h, err = d.Create(ctx, drive.RootID, "shared", 0o644, drive.Flags{Write: true})
		}
		if err == nil {
			_, _ = h.WriteAt(ctx, []byte(fmt.Sprint(who, i)), 0)
			_ = h.Close()
			d.Forget(a.ID, 1)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

const childEnv = "FUSEFS_TEST_CHILD"

func TestMain(m *testing.M) {
	if os.Getenv(mapperEnv) != "" {
		runMapper()
		return
	}
	if s := os.Getenv(childEnv); s != "" {
		child(strings.Split(s, "|"))
	}
	os.Exit(m.Run())
}

// child mounts a drive and waits to be killed.
func child(args []string) {
	fatal := func(err error) {
		if err != nil {
			fmt.Println("child:", err)
			os.Exit(1)
		}
	}
	l := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelWarn}))
	fs := New(Options{FSName: args[3], Logger: l})
	_, _ = metalog.CreateRoot(context.Background(), &diskStore{dir: args[0]}, "s") // it may be there
	var b store.Backend = &diskStore{dir: args[0]}
	landing := args[4] != ""
	if landing {
		b = slowLog{b}
	}
	c := drive.Config{
		Backend: b, Space: "s", Dir: args[1], OnChange: fs.Changed, Logger: l,
		Ingest: func(c *ingest.Config) {
			c.Interval, c.Linger, c.CreditEvery = 20*time.Millisecond, 5*time.Millisecond, -1
		},
	}
	if landing {
		var l lander
		l.left.Store(1 + rand.Int32N(4))
		c.OnEvent = l.event
	}
	d, err := drive.Open(context.Background(), c)
	fatal(err)
	quarrels := func() {}
	if landing {
		c.Dir, c.OnChange, c.OnEvent = args[1]+"-other", nil, nil
		c.Poll, c.PollIdle = 50*time.Millisecond, 50*time.Millisecond
		other, err := drive.Open(context.Background(), c)
		fatal(err)
		quarrels = func() {
			go quarrel(d, "here")
			go quarrel(other, "there")
			// Conflicts can end, such as when a fault has hit that file.
			time.AfterFunc(6*time.Second, func() { _ = syscall.Kill(os.Getpid(), syscall.SIGKILL) })
		}
	}
	m, err := fs.Mount(args[2], d)
	fatal(err)
	fmt.Println("ready")
	quarrels()  // which can kill it at once
	go func() { // so that no child outlives a test that was killed
		_, _ = io.Copy(io.Discard, os.Stdin)
		os.Exit(3)
	}()
	fatal(m.Wait(context.Background()))
	fatal(d.Close(context.Background()))
	os.Exit(0)
}

type victim struct {
	cmd *exec.Cmd
	in  io.Closer
	dir string
}

func startVictim(t *testing.T, objects, state, dir string, mode ...string) *victim {
	t.Helper()
	exe, err := os.Executable()
	ok(t, err)
	v := &victim{cmd: exec.Command(exe), dir: dir}
	v.cmd.Env = append(os.Environ(), childEnv+"="+strings.Join([]string{objects, state, dir, fmt.Sprintf("ospacefs-test-%d-%d", os.Getpid(), rand.Uint32()), strings.Join(mode, "")}, "|"))
	v.cmd.Stderr = os.Stderr
	v.in, err = v.cmd.StdinPipe()
	ok(t, err)
	out, err := v.cmd.StdoutPipe()
	ok(t, err)
	ok(t, v.cmd.Start())
	line, err := bufio.NewReader(out).ReadString('\n')
	if line != "ready\n" {
		v.kill(t)
		t.Fatalf("child said %q, %v", line, err)
	}
	return v
}

func (v *victim) kill(t *testing.T) {
	t.Helper()
	_ = v.cmd.Process.Kill()
	_ = v.cmd.Wait()
	_ = v.in.Close()
	b, _ := os.ReadFile("/proc/mounts")
	if strings.Contains(string(b), " "+v.dir+" ") {
		if out, err := exec.Command("fusermount3", "-uz", v.dir).CombinedOutput(); err != nil {
			t.Errorf("unmount: %v %s", err, out)
		}
	}
}

// diskTree returns the content of all files below dir, and "" for folders.
func diskTree(dir string) (map[string]string, error) {
	out := map[string]string{}
	err := filepath.Walk(dir, func(p string, i os.FileInfo, err error) error {
		if err != nil || p == dir {
			return err
		}
		rel, _ := filepath.Rel(dir, p)
		if i.IsDir() {
			out[rel+"/"] = ""
			return nil
		}
		b, err := os.ReadFile(p)
		out[rel] = string(b)
		return err
	})
	return out, err
}

// TestKill kills the process with SIGKILL while a program works. After that all
// calls that had returned have to have happened, and the one that was cut off
// either has or has not.
func TestKill(t *testing.T) {
	if _, err := os.Stat("/dev/fuse"); err != nil {
		t.Skip("no /dev/fuse")
	}
	rounds := few(6, 2)
	objects, state, dir := t.TempDir(), t.TempDir(), t.TempDir()
	seed := rand.Uint64()
	t.Log("seed", seed)
	r := rand.New(rand.NewPCG(seed, 0))
	have := map[string]string{} // as diskTree
	total := 0
	for round := range rounds {
		v := startVictim(t, objects, state, dir)
		func() {
			defer v.kill(t)
			got, err := diskTree(dir)
			ok(t, err)
			if !maps.Equal(got, have) {
				t.Fatalf("round %d: %s", round, differ(got, have))
			}
			time.AfterFunc(time.Duration(50+r.IntN(1500))*time.Millisecond, func() { _ = v.cmd.Process.Kill() })
			for i := 0; ; i++ {
				next, err := killStep(r, dir, have, fmt.Sprintf("%d-%d ", round, i))
				if err == nil {
					have = next
					total++
					continue
				}
				if !errors.Is(err, syscall.ENOTCONN) && !errors.Is(err, syscall.ECONNABORTED) && !errors.Is(err, syscall.EIO) {
					t.Fatalf("round %d, step %d: %v", round, i, err)
				}
				v.kill(t)
				// Only what comes after a restart says whether the last step happened.
				v2 := startVictim(t, objects, state, dir)
				defer v2.kill(t)
				got, err := diskTree(dir)
				ok(t, err)
				if !maps.Equal(got, have) && !maps.Equal(got, next) {
					t.Fatalf("round %d, after step %d:\nwithout the last step: %s\nwith it: %s", round, i, differ(got, have), differ(got, next))
				}
				have = got
				return
			}
		}()
	}
	t.Log(total, "steps")
	if total < 20 {
		t.Error("too little happened")
	}
}

// TestKillAtLanding kills the process just after a commit has landed, while a
// program goes on writing to the new files in it. Then a restart finds changes that
// were made on top of a version whose outcome may be stored only in part. Many files
// make that take longer: ingest stores a record for each before the last one, which
// makes them count.
func TestKillAtLanding(t *testing.T) {
	if _, err := os.Stat("/dev/fuse"); err != nil {
		t.Skip("no /dev/fuse")
	}
	rounds := few(12, 3)
	objects, state, dir := t.TempDir(), t.TempDir(), t.TempDir()
	have := map[string]string{}
	writes := 0
	check := func(round int, next map[string]string) {
		v := startVictim(t, objects, state, dir)
		defer v.kill(t)
		hangs := time.AfterFunc(20*time.Second, func() {
			t.Errorf("round %d: a file cannot be read", round)
			_ = v.cmd.Process.Kill() // which ends the read
		})
		got, err := diskTree(dir)
		if ok(t, err); !hangs.Stop() {
			t.FailNow()
		}
		maps.DeleteFunc(got, func(name, _ string) bool { return strings.HasPrefix(name, "shared") })
		if !maps.Equal(got, have) && !maps.Equal(got, next) {
			t.Fatalf("round %d, after %d writes:\nwithout the last one: %s\nwith it: %s", round, writes, differ(got, have), differ(got, next))
		}
		have = got
	}
	for round := range rounds {
		v := startVictim(t, objects, state, dir, "landing")
		// put makes one call that changes something.
		put := func(name string, off int, data string) (map[string]string, error) {
			next := maps.Clone(have)
			if _, ok := have[name]; !ok {
				f, err := os.OpenFile(filepath.Join(dir, name), os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o644)
				next[name] = ""
				if err != nil {
					return next, err
				}
				_ = f.Close()
				have = maps.Clone(next)
			}
			next[name] = have[name][:off] + data
			f, err := os.OpenFile(filepath.Join(dir, name), os.O_WRONLY, 0)
			if err != nil {
				return next, err
			}
			defer f.Close()
			_, err = f.WriteAt([]byte(data), int64(off))
			return next, err
		}
		var next map[string]string
		var err error
		for i := 0; err == nil; i++ { // each file is new, and written to three times more
			for j := max(0, i-90); j <= i && err == nil; j += 30 {
				name := fmt.Sprintf("d%d/f%d", round, j)
				if _, ok := have[path.Dir(name)+"/"]; !ok {
					next = maps.Clone(have)
					next[path.Dir(name)+"/"] = ""
					if err = os.Mkdir(filepath.Join(dir, path.Dir(name)), 0o755); err != nil {
						break
					}
					have = next
				}
				// The start is not written again, so that nothing hides what is wrong there.
				if next, err = put(name, len(have[name]), fmt.Sprintf("%s after %d\n", name, writes)); err == nil {
					have = next
					writes++
				}
			}
		}
		v.kill(t)
		t.Logf("round %d: %d writes, %d files", round, writes, len(have))
		if !errors.Is(err, syscall.ENOTCONN) && !errors.Is(err, syscall.ECONNABORTED) && !errors.Is(err, syscall.EIO) {
			t.Fatalf("round %d: %v", round, err)
		}
		check(round, next)
	}
	t.Log(writes, "writes")
}

func differ(got, want map[string]string) string {
	var out []string
	for k, v := range want {
		if g, ok := got[k]; !ok {
			out = append(out, fmt.Sprintf("%s is missing", k))
		} else if g != v {
			out = append(out, fmt.Sprintf("%s has %d bytes %.30q, want %d %.30q", k, len(g), g, len(v), v))
		}
	}
	for k := range got {
		if _, ok := want[k]; !ok {
			out = append(out, fmt.Sprintf("%s should not be there", k))
		}
	}
	slices.Sort(out)
	return strings.Join(out[:min(10, len(out))], "; ")
}

// killStep makes one system call that changes something, so that there are no
// states in between. It returns what the tree is after it.
func killStep(r *rand.Rand, dir string, have map[string]string, tag string) (map[string]string, error) {
	next := maps.Clone(have)
	var files, dirs []string
	for k := range have {
		if strings.HasSuffix(k, "/") {
			dirs = append(dirs, k)
		} else {
			files = append(files, k)
		}
	}
	slices.Sort(files)
	slices.Sort(dirs)
	parent := ""
	if len(dirs) > 0 && r.IntN(3) > 0 {
		parent = dirs[r.IntN(len(dirs))]
	}
	name := parent + fmt.Sprintf("n%d", r.IntN(1000))
	op := r.IntN(12)
	if len(files) == 0 && op > 2 {
		op = 0
	}
	switch {
	case op == 0 && have[name+"/"] == "" && len(dirs) < 20:
		if _, ok := have[name+"/"]; ok {
			return next, nil
		}
		if _, ok := have[name]; ok {
			return next, nil
		}
		next[name+"/"] = ""
		return next, os.Mkdir(filepath.Join(dir, name), 0o755)
	case op <= 2:
		if _, ok := have[name+"/"]; ok {
			return next, nil
		}
		if _, ok := have[name]; ok {
			return next, nil
		}
		next[name] = ""
		f, err := os.OpenFile(filepath.Join(dir, name), os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o644)
		if err == nil {
			_ = f.Close() // changes nothing
		}
		return next, err
	case op <= 8: // one write, at most as large as one request
		p := files[r.IntN(len(files))]
		b := bytes.Repeat([]byte(tag), 1+r.IntN(3))
		if r.IntN(4) == 0 {
			b = bytes.Repeat([]byte(tag), 1+r.IntN(15_000))
		}
		b = b[:min(len(b), 128<<10)]
		off := 0
		if n := len(have[p]); n > 0 {
			off = r.IntN(n+1) / 4096 * 4096
		}
		data := []byte(have[p])
		if len(data) < off+len(b) {
			data = append(data, make([]byte, off+len(b)-len(data))...)
		}
		copy(data[off:], b)
		next[p] = string(data)
		f, err := os.OpenFile(filepath.Join(dir, p), os.O_WRONLY, 0)
		if err != nil {
			return next, err
		}
		_, err = f.WriteAt(b, int64(off))
		_ = f.Close()
		return next, err
	case op == 9:
		p := files[r.IntN(len(files))]
		delete(next, p)
		return next, os.Remove(filepath.Join(dir, p))
	case op == 10:
		p := files[r.IntN(len(files))]
		n := r.IntN(len(have[p]) + 1)
		next[p] = have[p][:n]
		return next, os.Truncate(filepath.Join(dir, p), int64(n))
	default:
		p, q := files[r.IntN(len(files))], files[r.IntN(len(files))]
		if r.IntN(2) == 0 {
			q = name
			if _, ok := have[q+"/"]; ok {
				return next, nil
			}
		}
		if p != q {
			next[q] = have[p]
			delete(next, p)
		}
		return next, os.Rename(filepath.Join(dir, p), filepath.Join(dir, q))
	}
}
