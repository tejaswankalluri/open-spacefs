//go:build linux

package fusefs

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/jacobsa/fuse"
	"github.com/jacobsa/fuse/fuseops"
	"github.com/jacobsa/fuse/fuseutil"

	"errors"
	"github.com/tejaswankalluri/open-spacefs/internal/checkpoint"
	"github.com/tejaswankalluri/open-spacefs/internal/chunkcache"
	"github.com/tejaswankalluri/open-spacefs/internal/drive"
	"github.com/tejaswankalluri/open-spacefs/internal/ingest"
	"github.com/tejaswankalluri/open-spacefs/internal/metalog"
	"github.com/tejaswankalluri/open-spacefs/internal/scaletest"
	"github.com/tejaswankalluri/open-spacefs/internal/store"
	"github.com/tejaswankalluri/open-spacefs/internal/wal"
	"strings"
	"sync/atomic"
)

// TestInsertion saves a large file again with a few bytes inserted, which moves all
// that follows. Only the chunks around them may be uploaded.
func TestInsertion(t *testing.T) {
	size := few(64, 32) << 20
	b := newStore()
	m, o := start(t, b, t.TempDir(), tune{}), start(t, b, t.TempDir(), tune{})
	all := func(at int64) []byte {
		r := scaletest.Random(1, int64(size))
		if at >= 0 {
			r = scaletest.WithInsert(1, int64(size), at, []byte("some bytes"))
		}
		p, err := io.ReadAll(r)
		ok(t, err)
		return p
	}
	check := func(what, name string, want []byte, most int64, save func()) {
		t.Helper()
		m.flush()
		before := b.Snapshot()
		save()
		m.flush()
		s := b.Snapshot().Diff(before)
		t.Logf("%-34s %6.2f MiB in %d PUTs", what, float64(s.BytesUp)/(1<<20), s.Of(scaletest.OpPut))
		if s.BytesUp > most {
			t.Errorf("%s: %d bytes went up", what, s.BytesUp)
		}
		within(t, what+" on the other machine", func() error {
			got, err := os.ReadFile(o.path(name))
			if err == nil && !bytes.Equal(got, want) {
				err = fmt.Errorf("%d bytes, not what was saved", len(got))
			}
			return err
		})
	}
	replace := func(p []byte) func() {
		return func() {
			ok(t, os.WriteFile(m.path("f.tmp"), p, 0o644))
			ok(t, os.Rename(m.path("f.tmp"), m.path("f")))
		}
	}
	inPlace := func(p []byte) func() { return func() { ok(t, os.WriteFile(m.path("f"), p, 0o644)) } }
	orig, first, middle := all(-1), all(0), all(int64(size)/2)
	// The chunk of the change and the next, which are 16 MiB at most, and seldom that.
	// Besides, the end of a file that is still being written goes up with each commit
	// that comes in between, here every 20 ms: see TestPieces in internal/drive.
	most := int64(size) * 3 / 8
	check("first save", "f", orig, 2*int64(size), inPlace(orig))
	check("10 bytes at the start, by rename", "f", first, most, replace(first))
	check("back again, by rename", "f", orig, most, replace(orig))
	check("10 bytes in the middle, by rename", "f", middle, most, replace(middle))
	check("back again, in place", "f", orig, most, inPlace(orig))
	fresh := append([]byte("other bytes"), orig...)
	check("11 bytes at the start, in place", "f", fresh, most, inPlace(fresh))
	mid := append(append(append([]byte(nil), orig[:size/3]...), "new"...), orig[size/3:]...)
	check("3 bytes at a third, in place", "f", mid, most, inPlace(mid))
	check("a copy", "copy", mid, most, func() {
		out, err := exec.Command("cp", m.path("f"), m.path("copy")).CombinedOutput()
		if err != nil {
			t.Fatalf("cp: %s", out)
		}
	})
}

// The rest measures, and runs only with FUSEFS_MEASURE set.

func measure(t *testing.T) {
	if os.Getenv("FUSEFS_MEASURE") == "" {
		t.Skip("set FUSEFS_MEASURE")
	}
}

const rtt = 450 * time.Millisecond

func real(c *drive.Config) {
	c.Poll, c.PollIdle = 0, 0
	c.Ingest = func(i *ingest.Config) { i.CreditEvery = -1 }
	c.Cache = chunkcache.Options{DiskBytes: 1 << 30, RAMBytes: 256 << 20}
	c.WAL = wal.Options{MaxBytes: 1 << 30}
}

func sh(t *testing.T, dir, name string, args ...string) (string, time.Duration) {
	t.Helper()
	c := exec.Command(name, args...)
	c.Dir = dir
	c.Env = append(os.Environ(), "GIT_CONFIG_GLOBAL=/dev/null", "LC_ALL=C")
	began := time.Now()
	out, err := c.CombinedOutput()
	if err != nil {
		t.Fatalf("%s %v: %v\n%s", name, args, err, out)
	}
	return string(out), time.Since(began)
}

// TestMeasureList measures listings of large folders.
func TestMeasureList(t *testing.T) {
	measure(t)
	for _, n := range []int{10_000, 100_000} {
		state := t.TempDir()
		m := start(t, newStore(), state, tune{drive: real})
		ok(t, os.Mkdir(m.path("many"), 0o755))
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
		dir, err := m.d.Resolve(ctx, "many")
		ok(t, err)
		var wg sync.WaitGroup
		for w := range 16 { // not through the mount, which takes longer
			wg.Go(func() {
				for i := w; i < n; i += 16 {
					a, h, err := m.d.Create(ctx, dir.ID, fmt.Sprintf("a file with a name %06d", i), 0o644, drive.Flags{Excl: true})
					if err != nil {
						t.Error(err)
						return
					}
					_ = h.Close()
					m.d.Forget(a.ID, 1)
				}
			})
		}
		wg.Wait()
		ok(t, m.d.Flush(ctx))
		cancel()
		for range 2 {
			for _, args := range [][]string{{"-l"}, {"-f"}} {
				m = m.again()
				time.Sleep(time.Second)
				var ds []time.Duration
				for range 4 {
					_, d := sh(t, m.dir, "ls", append(args, "many")...)
					ds = append(ds, d.Round(time.Millisecond))
				}
				t.Logf("ls %s of %d files: %v", args[0], n, ds)
			}
		}
		m.stop()
	}
}

// TestMeasurePending lists large folders before and after they are uploaded.
func TestMeasurePending(t *testing.T) {
	measure(t)
	for _, n := range []int{10_000, 20_000, 50_000} {
		b := newStore()
		var down atomic.Bool
		m := start(t, noLog{b, &down}, t.TempDir(), tune{drive: real})
		ok(t, os.Mkdir(m.path("many"), 0o755))
		down.Store(true)
		began := time.Now()
		for i := range n {
			ok(t, os.WriteFile(m.path(fmt.Sprintf("many/a file with a name %06d", i)), nil, 0o644))
		}
		made := time.Since(began)
		list := func(what string) {
			t.Helper()
			for _, arg := range []string{"-f", "-l"} {
				var ds []time.Duration
				for range 3 {
					_, d := sh(t, m.dir, "ls", arg, "many")
					ds = append(ds, d.Round(time.Millisecond))
				}
				t.Logf("%s, ls %s of %d files: %v", what, arg, n, ds)
			}
		}
		t.Logf("%d files made in %v", n, made.Round(time.Millisecond))
		list("not uploaded")
		down.Store(false)
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
		ok(t, m.d.Flush(ctx))
		cancel()
		time.Sleep(2 * time.Second)
		list("uploaded")
		m.stop()
	}
}

// TestMeasureMany makes many files while they are uploaded, by one program through the
// mount and by 16 at once past it, and says how long each part of them took.
func TestMeasureMany(t *testing.T) {
	measure(t)
	const n, parts = 100_000, 5
	for _, workers := range []int{1, 16} {
		b := newStore()
		b.SetAllLatency(rtt)
		m := start(t, b, t.TempDir(), tune{drive: real})
		ok(t, os.Mkdir(m.path("many"), 0o755))
		ctx, cancel := context.WithTimeout(context.Background(), 4*time.Minute)
		dir, err := m.d.Resolve(ctx, "many")
		ok(t, err)
		put := func(i int) error {
			name := fmt.Sprintf("a file with a name %06d", i)
			if workers == 1 {
				return os.WriteFile(m.path("many/"+name), nil, 0o644)
			}
			a, h, err := m.d.Create(ctx, dir.ID, name, 0o644, drive.Flags{Excl: true})
			if err != nil {
				return err
			}
			m.d.Forget(a.ID, 1)
			return h.Close()
		}
		var took []time.Duration
		for part := range parts {
			began := time.Now()
			var wg sync.WaitGroup
			for w := range workers {
				wg.Go(func() {
					for i := part*n/parts + w; i < (part+1)*n/parts; i += workers {
						if err := put(i); err != nil {
							t.Error(err)
							return
						}
					}
				})
			}
			wg.Wait()
			took = append(took, time.Since(began).Round(10*time.Millisecond))
		}
		began := time.Now()
		pending := m.d.Status(ctx).Upload.Pending
		ok(t, m.d.Flush(ctx))
		t.Logf("%d at once: %d files in %d parts: %v; %d changes left then, uploaded %v later", workers, n, parts, took, pending, time.Since(began).Round(10*time.Millisecond))
		cancel()
		m.stop()
	}
}

// noLog is a store that takes no segments while down is set.
type noLog struct {
	store.Backend
	down *atomic.Bool
}

func (n noLog) PutIfAbsent(ctx context.Context, key string, body []byte) (string, error) {
	if n.down.Load() && strings.Contains(key, "/log/") {
		return "", errors.New("dial tcp: network is unreachable")
	}
	return n.Backend.PutIfAbsent(ctx, key, body)
}

func TestMeasureSmall(t *testing.T) {
	measure(t)
	const n = 10_000
	b := newStore()
	b.SetAllLatency(rtt)
	state := t.TempDir()
	m := start(t, b, state, tune{drive: real})
	ok(t, os.Mkdir(m.path("many"), 0o755))
	data := bytes.Repeat([]byte("x"), 4096)
	began := time.Now()
	for i := range n {
		copy(data, fmt.Sprintf("%08d", i))
		f, err := os.Create(m.path(fmt.Sprintf("many/%05d", i)))
		ok(t, err)
		_, err = f.Write(data)
		ok(t, err)
		ok(t, f.Close())
	}
	t.Logf("create + write 4 KiB + close: %v each", time.Since(began)/n)
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	ok(t, m.d.Flush(ctx))
	t.Logf("all uploaded after %v", time.Since(began))
	m.stop()

	m = start(t, b, state, tune{drive: real})
	_, d := sh(t, m.dir, "ls", "-l", "many")
	t.Logf("ls -l of %d files, local index, nothing in the kernel: %v", n, d)
	_, d = sh(t, m.dir, "ls", "-l", "many")
	t.Logf("again: %v", d)
	began = time.Now()
	for range 100_000 {
		_, err := os.Lstat(m.path("many/00007"))
		ok(t, err)
	}
	t.Logf("stat, cached by the kernel: %v", time.Since(began)/100_000)
	began = time.Now()
	for range 20_000 {
		f, err := os.Open(m.path("many/00007"))
		ok(t, err)
		_ = f.Close()
	}
	t.Logf("open + close: %v", time.Since(began)/20_000)
	m.stop()
	m = start(t, b, state, tune{drive: real})
	began = time.Now()
	for i := range n {
		_, err := os.Lstat(m.path(fmt.Sprintf("many/%05d", i)))
		ok(t, err)
	}
	t.Logf("stat, not cached by the kernel: %v", time.Since(began)/n)
}

func TestMeasureGit(t *testing.T) {
	measure(t)
	src := t.TempDir()
	for i := range 10_000 {
		p := filepath.Join(src, fmt.Sprintf("d%02d/e%d/f%d.txt", i%50, i%7, i))
		ok(t, os.MkdirAll(filepath.Dir(p), 0o755))
		ok(t, os.WriteFile(p, fmt.Appendf(nil, "file %d\n", i), 0o644))
	}
	sh(t, src, "git", "init", "-q")
	sh(t, src, "git", "add", ".")
	sh(t, src, "git", "-c", "user.name=t", "-c", "user.email=t@example.com", "commit", "-qm", "x")
	b := newStore()
	b.SetAllLatency(rtt)
	m := start(t, b, t.TempDir(), tune{drive: real})
	_, d := sh(t, m.dir, "git", "clone", "-q", "--no-hardlinks", src, "c")
	t.Logf("git clone: %v", d)
	for i := range 4 {
		out, d := sh(t, m.path("c"), "git", "status", "--short")
		t.Logf("git status, %d: %v %s", i+1, d, out)
	}
}

func TestMeasureLarge(t *testing.T) {
	measure(t)
	const size = 512 // MiB
	b := newStore()
	b.SetAllLatency(rtt)
	state, src := t.TempDir(), filepath.Join(t.TempDir(), "src")
	f, err := os.Create(src)
	ok(t, err)
	_, err = io.Copy(f, scaletest.Random(3, size<<20))
	ok(t, err)
	ok(t, f.Close())
	speed := func(d time.Duration) string { return fmt.Sprintf("%.0f MB/s", float64(size<<20)/1e6/d.Seconds()) }
	sh(t, "/", "cat", src)
	_, d := sh(t, "/", "dd", "if="+src, "of="+filepath.Join(filepath.Dir(src), "plain"), "bs=1M")
	t.Logf("write %d MiB to the disk below: %s", size, speed(d))
	ok(t, os.Remove(filepath.Join(filepath.Dir(src), "plain")))
	m := start(t, b, state, tune{drive: real})
	_, d = sh(t, "/", "dd", "if="+src, "of="+m.path("f"), "bs=1M")
	t.Logf("write %d MiB until close: %s", size, speed(d))
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	began := time.Now()
	ok(t, m.d.Flush(ctx))
	t.Logf("uploaded %v after that", time.Since(began))
	m.stop()
	m = start(t, b, state, tune{drive: real})
	_, d = sh(t, "/", "dd", "if="+m.path("f"), "of=/dev/null", "bs=1M")
	t.Logf("read, first time after a restart: %s", speed(d))
	m.stop()
	m = start(t, b, state, tune{drive: real})
	for i := range 3 {
		before := b.Snapshot().BytesDown
		_, d = sh(t, "/", "dd", "if="+m.path("f"), "of=/dev/null", "bs=1M")
		t.Logf("read %d, warm chunk cache: %s, %d MiB from the store", i+1, speed(d), (b.Snapshot().BytesDown-before)>>20)
	}
	_, d = sh(t, "/", "cmp", src, m.path("f"))
	t.Logf("cmp: %v", d)
}

// TestMeasureMount compares a first mount of the drive with checkpoint.Mount.
func TestMeasureMount(t *testing.T) {
	measure(t)
	b := newStore()
	_, err := metalog.CreateRoot(context.Background(), b, "s")
	ok(t, err)
	c := drive.Config{Backend: b, Space: "s", Host: "h", Dir: t.TempDir(), Upkeep: 20 * time.Millisecond,
		Policy: checkpoint.Policy{Segments: 8, Backlog: 8, Records: 1 << 30, Spread: time.Millisecond},
		Ingest: func(i *ingest.Config) { i.Interval, i.Linger, i.CreditEvery = time.Millisecond, time.Millisecond, -1 }}
	d, err := drive.Open(context.Background(), c)
	ok(t, err)
	for i := range 40 {
		a, err := d.Mkdir(context.Background(), drive.RootID, fmt.Sprint("d", i), 0o755)
		ok(t, err)
		for j := range 250 {
			_, h, err := d.Create(context.Background(), a.ID, fmt.Sprint("f", j), 0o644, drive.Flags{})
			ok(t, err)
			_, err = h.WriteAt(context.Background(), []byte("x"), 0)
			ok(t, err)
			ok(t, h.Close())
		}
		ok(t, d.Flush(context.Background()))
	}
	time.Sleep(time.Second)
	c.Policy = checkpoint.Policy{}
	s := d.Status(context.Background())
	ok(t, d.Close(context.Background()))
	t.Logf("%d files, checkpoint %d, log up to %d", s.Checkpoint.Files, s.Checkpoint.Checkpoint, s.Position.Seq)
	b.SetAllLatency(rtt)
	show := func(what string, fn func()) {
		before := b.Snapshot()
		began := time.Now()
		fn()
		d := time.Since(began)
		s := b.Snapshot().Diff(before)
		t.Logf("%-28s %v = %.1f round trips; %d GET, %d LIST, %d HEAD, %d PUT", what, d.Round(time.Millisecond), float64(d)/float64(rtt),
			s.Of(scaletest.OpGet), s.Of(scaletest.OpList), s.Of(scaletest.OpStat), s.Of(scaletest.OpPut))
	}
	ctx := context.Background()
	for range 2 {
		show("checkpoint.Mount", func() {
			st, l, err := checkpoint.Mount(ctx, checkpoint.Config{Store: checkpoint.Store{Backend: b, Space: "s"}, Dir: t.TempDir()})
			ok(t, err)
			_ = l.Close(ctx)
			_ = st.Close()
		})
	}
	for range 2 {
		c.Dir = t.TempDir()
		var d *drive.Drive
		show("drive.Open, new", func() { d, err = drive.Open(ctx, c); ok(t, err) })
		_ = d.Close(ctx)
		show("drive.Open, again", func() { d, err = drive.Open(ctx, c); ok(t, err) })
		_ = d.Close(ctx)
	}
}

// TestMeasureRead reads one file through more and more layers.
func TestMeasureRead(t *testing.T) {
	measure(t)
	const size = 256 << 20
	b := newStore()
	state := t.TempDir()
	m := start(t, b, state, tune{drive: real})
	f, err := os.Create(m.path("f"))
	ok(t, err)
	_, err = io.CopyBuffer(struct{ io.Writer }{f}, scaletest.Random(3, size), make([]byte, 1<<20))
	ok(t, err)
	ok(t, f.Close())
	m.flush()
	for range 2 { // everything into the chunk cache
		m = m.again()
		sh(t, "/", "cat", m.path("f"))
	}
	cpu := func() time.Duration {
		var u syscall.Rusage
		ok(t, syscall.Getrusage(syscall.RUSAGE_SELF, &u))
		return time.Duration(u.Utime.Nano() + u.Stime.Nano())
	}
	show := func(what string, fn func()) {
		before, c, began := b.Snapshot().BytesDown, cpu(), time.Now()
		fn()
		d := time.Since(began)
		t.Logf("%-32s %5.0f MB/s, %v CPU here, %d MiB from the store", what, size/1e6/d.Seconds(), (cpu() - c).Round(time.Millisecond), (b.Snapshot().BytesDown-before)>>20)
	}
	for range 2 {
		m = m.again()
		show("Drive.ReadAt, 1 MiB each", func() {
			ctx := context.Background()
			a, err := m.d.Resolve(ctx, "f")
			ok(t, err)
			h, err := m.d.OpenFile(ctx, a.ID, drive.Flags{})
			ok(t, err)
			defer h.Close()
			p := make([]byte, 1<<20)
			for off := int64(0); off < size; off += int64(len(p)) {
				_, err := h.ReadAt(ctx, p, off)
				ok(t, err)
			}
		})
		m = m.again()
		show("dd through the mount", func() { sh(t, "/", "dd", "if="+m.path("f"), "of=/dev/null", "bs=1M") })
		show("dd, from the kernel", func() { sh(t, "/", "dd", "if="+m.path("f"), "of=/dev/null", "bs=1M") })
	}
}

// plainFS is one file named f that is served from a local file, and nothing else.
type plainFS struct {
	fuseutil.NotImplementedFileSystem
	f    *os.File
	size uint64
}

func (p *plainFS) attrs(id fuseops.InodeID) fuseops.InodeAttributes {
	if id == fuseops.RootInodeID {
		return fuseops.InodeAttributes{Nlink: 1, Mode: os.ModeDir | 0o755, Uid: uint32(os.Getuid())}
	}
	return fuseops.InodeAttributes{Nlink: 1, Mode: 0o644, Size: p.size, Uid: uint32(os.Getuid())}
}
func (p *plainFS) StatFS(context.Context, *fuseops.StatFSOp) error { return nil }
func (p *plainFS) LookUpInode(_ context.Context, op *fuseops.LookUpInodeOp) error {
	if op.Name != "f" {
		return syscall.ENOENT
	}
	op.Entry = fuseops.ChildInodeEntry{Child: 2, Attributes: p.attrs(2)}
	return nil
}
func (p *plainFS) GetInodeAttributes(_ context.Context, op *fuseops.GetInodeAttributesOp) error {
	op.Attributes = p.attrs(op.Inode)
	return nil
}
func (p *plainFS) OpenFile(context.Context, *fuseops.OpenFileOp) error { return nil }
func (p *plainFS) ReadFile(_ context.Context, op *fuseops.ReadFileOp) (err error) {
	op.BytesRead, err = p.f.ReadAt(op.Dst, op.Offset)
	if err == io.EOF {
		err = nil
	}
	return err
}

// TestMeasurePlain is what the kernel and the library allow for.
func TestMeasurePlain(t *testing.T) {
	measure(t)
	const size = 256 << 20
	path := filepath.Join(t.TempDir(), "src")
	f, err := os.Create(path)
	ok(t, err)
	defer f.Close()
	_, err = io.Copy(f, scaletest.Random(3, size))
	ok(t, err)
	dir := t.TempDir()
	m, err := fuse.Mount(dir, fuseutil.NewFileSystemServer(&plainFS{f: f, size: size}), &fuse.MountConfig{
		FSName: "ospacefs-test-plain", EnableAsyncReads: true, DisableWritebackCaching: true})
	ok(t, err)
	defer func() {
		ok(t, fuse.Unmount(dir))
		ok(t, m.Join(context.Background()))
	}()
	for range 3 {
		_, d := sh(t, "/", "dd", "if="+path, "of=/dev/null", "bs=1M")
		t.Logf("the file itself: %.0f MB/s", size/1e6/d.Seconds())
		_, d = sh(t, "/", "dd", "if="+filepath.Join(dir, "f"), "of=/dev/null", "bs=1M")
		t.Logf("through a mount that does nothing: %.0f MB/s", size/1e6/d.Seconds())
	}
}

// TestMeasureWrite writes one file with and without the upload at the same time.
func TestMeasureWrite(t *testing.T) {
	measure(t)
	const size = 256 << 20
	src := filepath.Join(t.TempDir(), "src")
	f, err := os.Create(src)
	ok(t, err)
	_, err = io.Copy(f, scaletest.Random(3, size))
	ok(t, err)
	ok(t, f.Close())
	cpu := func() time.Duration {
		var u syscall.Rusage
		ok(t, syscall.Getrusage(syscall.RUSAGE_SELF, &u))
		return time.Duration(u.Utime.Nano() + u.Stime.Nano())
	}
	dd := func(what, to string) {
		c := cpu()
		_, d := sh(t, "/", "dd", "if="+src, "of="+to, "bs=1M")
		t.Logf("%-34s %4.0f MB/s, %v CPU here", what, size/1e6/d.Seconds(), (cpu() - c).Round(time.Millisecond))
	}
	for range 2 {
		dd("to the disk", src+"2")
		ok(t, os.Remove(src+"2"))
		m := start(t, newStore(), t.TempDir(), tune{drive: real})
		dd("through the mount, uploading", m.path("f"))
		m.stop()
		c := &cable{Backend: newStore()}
		m = start(t, c, t.TempDir(), tune{drive: real})
		c.cut.Store(true)
		dd("through the mount, no network", m.path("f"))
		c.cut.Store(false)
		m.flush()
		m.stop()
	}
}
