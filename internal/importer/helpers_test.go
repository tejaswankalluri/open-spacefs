package importer

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math/rand/v2"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/tejaswankalluri/open-spacefs/internal/chunkcache"
	"github.com/tejaswankalluri/open-spacefs/internal/chunker"
	"github.com/tejaswankalluri/open-spacefs/internal/fscore"
	"github.com/tejaswankalluri/open-spacefs/internal/meta"
	"github.com/tejaswankalluri/open-spacefs/internal/metalog"
	"github.com/tejaswankalluri/open-spacefs/internal/pack"
	"github.com/tejaswankalluri/open-spacefs/internal/pipeline"
	"github.com/tejaswankalluri/open-spacefs/internal/readpath"
	"github.com/tejaswankalluri/open-spacefs/internal/store"
	"github.com/tejaswankalluri/open-spacefs/proto"
)

const (
	space     = "sp"
	blockSize = 512 << 10 // the smallest the old format allows
)

func TestMain(m *testing.M) {
	slog.SetDefault(slog.New(slog.NewTextHandler(io.Discard, nil))) // the old code logs every step
	os.Exit(m.Run())
}

// some returns n, or about n/by with -short or the race detector.
func some(n, by int) int {
	if testing.Short() || raceEnabled {
		return max(n/by, 1)
	}
	return n
}

func must[T any](t testing.TB) func(T, error) T {
	return func(v T, err error) T {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
		return v
	}
}

func check(t testing.TB, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func wantErr(t testing.TB, err, want error) {
	t.Helper()
	if !errors.Is(err, want) {
		t.Fatalf("got error %v, want %v", err, want)
	}
}

func newRand(seed uint64) *rand.Rand { return rand.New(rand.NewPCG(seed, 14)) }

func randomBytes(rng *rand.Rand, n int) []byte {
	b := make([]byte, n)
	for i := 0; i < n; i += 8 {
		v := rng.Uint64()
		for j := i; j < min(i+8, n); j++ {
			b[j] = byte(v)
			v >>= 8
		}
	}
	return b
}

// fenced fails the test on any write outside the new drive, and on any DELETE. Only
// GoBack may delete, see deleter.
type fenced struct {
	store.Backend
	t testing.TB
}

func (g fenced) check(what, key string) {
	if !strings.HasPrefix(key, metalog.Prefix(space)) {
		g.t.Errorf("%s of %s, which is not in the new drive", what, key)
	}
}

func (g fenced) Put(ctx context.Context, key string, r io.Reader, size int64) error {
	g.check("PUT", key)
	return g.Backend.Put(ctx, key, r, size)
}

func (g fenced) PutIfAbsent(ctx context.Context, key string, body []byte) (string, error) {
	g.check("PUT", key)
	return g.Backend.PutIfAbsent(ctx, key, body)
}

func (g fenced) PutIfMatch(ctx context.Context, key string, body []byte, etag string) (string, error) {
	g.check("PUT", key)
	return g.Backend.PutIfMatch(ctx, key, body, etag)
}

func (g fenced) Delete(ctx context.Context, key string) error {
	g.t.Errorf("DELETE of %s", key)
	return errors.New("no")
}

// oldClient is the real write path of storage v1 and v2.
type oldClient struct {
	t       testing.TB
	b       store.Backend
	dir     string
	staging *pipeline.Staging
	flusher *pipeline.Flusher
	gc      *pipeline.GC
	c, cdc  *pipeline.Committer
	ids     map[string]string // path to file ID
}

var cdcSizes = chunker.Options{MinSize: 512 << 10, TargetSize: 1 << 20, MaxSize: 2 << 20}

func newOldClient(t testing.TB, b store.Backend) *oldClient {
	t.Helper()
	o := &oldClient{t: t, b: b, dir: t.TempDir(), ids: map[string]string{}}
	o.staging = must[*pipeline.Staging](t)(pipeline.NewStaging(pipeline.Options{Dir: filepath.Join(o.dir, "staging")}))
	o.flusher = must[*pipeline.Flusher](t)(pipeline.NewFlusher(b, 4, nil))
	o.gc = pipeline.NewGC(b, 0, pipeline.NewSpaceRefs(b, space, time.Second))
	o.c = must[*pipeline.Committer](t)(pipeline.NewCommitter(b, o.flusher, o.gc))
	o.cdc = must[*pipeline.Committer](t)(pipeline.NewCommitter(b, o.flusher, o.gc))
	check(t, o.cdc.EnableCDC(cdcSizes))
	t.Cleanup(func() { o.gc.Close(); o.flusher.Close() })
	return o
}

// write stores a file as v1, or as v2 if cdc is set.
func (o *oldClient) write(path string, data []byte, cdc bool) {
	o.t.Helper()
	id := o.ids[path]
	base := int64(0)
	if id == "" {
		id = uuid.NewString()
		o.ids[path] = id
	} else {
		base = o.manifest(id).Size
	}
	var s *pipeline.Session
	c := o.c
	if cdc {
		c = o.cdc
		s = must[*pipeline.Session](o.t)(o.staging.OpenCDC(space, id, path, cdcSizes, base))
	} else {
		s = must[*pipeline.Session](o.t)(o.staging.Open(space, id, path, blockSize, base))
	}
	check(o.t, s.Truncate(0))
	for off := 0; off < len(data); off += 128 << 10 {
		must[int64](o.t)(s.WriteAt(data[off:min(off+128<<10, len(data))], int64(off)))
	}
	if cdc {
		must[*pipeline.CommitResult](o.t)(c.CommitCDC(context.Background(), s))
	} else {
		must[*pipeline.CommitResult](o.t)(c.Commit(context.Background(), s))
	}
	check(o.t, s.Release())
	o.staging.Forget(s)
}

func (o *oldClient) manifest(id string) *proto.Manifest {
	o.t.Helper()
	return must[*proto.Manifest](o.t)(fscore.FetchManifest(context.Background(), o.b, space, id))
}

// change rewrites a manifest, as the old client does for a rename.
func (o *oldClient) change(id string, fn func(*proto.Manifest)) {
	o.t.Helper()
	m := o.manifest(id)
	m.Version++
	fn(m)
	putManifest(o.t, o.b, id, m)
}

func (o *oldClient) rename(from, to string) {
	o.t.Helper()
	o.change(o.ids[from], func(m *proto.Manifest) { m.Path = to })
	o.ids[to] = o.ids[from]
	delete(o.ids, from)
}

func (o *oldClient) remove(path string) {
	o.t.Helper()
	id := o.ids[path]
	delete(o.ids, path)
	var keys []string
	for _, b := range o.manifest(id).Blocks {
		keys = append(keys, b.Key)
	}
	check(o.t, o.b.Delete(context.Background(), proto.ManifestKey(space, id)))
	o.gc.EnqueueUnlink(space, keys)
}

func putManifest(t testing.TB, b store.Backend, id string, m *proto.Manifest) {
	t.Helper()
	var buf bytes.Buffer
	check(t, m.Encode(&buf))
	put(t, b, proto.ManifestKey(space, id), buf.Bytes())
}

func put(t testing.TB, b store.Backend, key string, data []byte) {
	t.Helper()
	check(t, b.Put(context.Background(), key, bytes.NewReader(data), int64(len(data))))
}

func get(t testing.TB, b store.Backend, key string) []byte {
	t.Helper()
	rc := must[io.ReadCloser](t)(b.Get(context.Background(), key, 0, 0))
	defer rc.Close()
	return must[[]byte](t)(io.ReadAll(rc))
}

// putFile stores a small file without the pipeline.
func putFile(t testing.TB, b store.Backend, id, path string, data []byte, mtime int64) {
	t.Helper()
	m := &proto.Manifest{Version: 1, FileUUID: id, Space: space, Path: path, Size: int64(len(data)), BlockSize: blockSize, MtimeUnix: mtime}
	for off := 0; off < len(data); off += blockSize {
		part := data[off:min(off+blockSize, len(data))]
		h := pack.Sum(part).String()
		put(t, b, proto.BlockKey(space, h), part)
		m.Blocks = append(m.Blocks, proto.Block{Idx: int64(len(m.Blocks)), Off: int64(off), Key: h, Len: int64(len(part))})
	}
	putManifest(t, b, id, m)
}

type file struct {
	data  []byte
	mtime int64 // seconds
}

// drive is what a drive holds: files by path.
type drive map[string]file

// oldDriveOf reads the old drive with the old client's code. It also returns the
// times of the folders.
func oldDriveOf(t testing.TB, b store.Backend) (drive, map[string]int64) {
	t.Helper()
	db := must[*meta.DB](t)(meta.Open(filepath.Join(t.TempDir(), "meta.db")))
	defer db.Close()
	tr := must[*fscore.Tree](t)(fscore.LoadSpace(context.Background(), b, db, space))
	files, folders := drive{}, map[string]int64{}
	var walk func(*fscore.Node)
	walk = func(n *fscore.Node) {
		path := strings.TrimPrefix(n.AbsPath(), "/")
		at := tr.Attributes(n)
		if n.IsDir {
			if !at.Mtime.IsZero() {
				folders[path] = at.Mtime.Unix()
			}
			if at.Mode.Perm() != folderMode {
				t.Fatalf("old folder with mode %o", at.Mode)
			}
			for _, k := range must[[]*fscore.Node](t)(tr.ReadDir(n.Inode)) {
				walk(k)
			}
			return
		}
		if at.Mode.Perm() != fileMode {
			t.Fatalf("old file with mode %o", at.Mode)
		}
		r := must[*fscore.FileReader](t)(fscore.OpenReader(context.Background(), b, n.File))
		data := make([]byte, at.Size)
		if len(data) > 0 {
			if n, err := r.ReadAt(data, 0); n != len(data) {
				t.Fatalf("old client reads %d of %d bytes: %v", n, len(data), err)
			}
		}
		files[path] = file{data, at.Mtime.Unix()}
	}
	walk(tr.Root())
	return files, folders
}

// replica is the new drive as metalog's own reference state sees it.
type replica struct {
	*metalog.MemState
	t testing.TB
	b store.Backend
}

func replicaOf(t testing.TB, b store.Backend) *replica {
	t.Helper()
	r := &replica{metalog.NewMemState(), t, b}
	l := must[*metalog.Log](t)(metalog.Open(context.Background(), metalog.Config{Backend: b, Space: space, State: r}))
	check(t, l.CatchUp(context.Background()))
	check(t, l.Close(context.Background()))
	return r
}

func (r *replica) view(fn func(metalog.View) error) {
	r.t.Helper()
	check(r.t, r.View(context.Background(), fn))
}

func (r *replica) status() (s Status) {
	r.view(func(v metalog.View) (err error) { s, err = StatusOf(v); return err })
	return s
}

func (r *replica) lookup(path string) (n *metalog.Inode, c *metalog.Content) {
	r.t.Helper()
	r.view(func(v metalog.View) error {
		ino := uint64(metalog.RootIno)
		for _, name := range strings.Split(path, "/") {
			if path == "" {
				break
			}
			var err error
			if ino, err = v.Child(ino, name); err != nil || ino == 0 {
				return err
			}
		}
		var err error
		if n, err = v.Inode(ino); err != nil {
			return err
		}
		c, err = v.Content(ino)
		return err
	})
	return n, c
}

// want checks that the new drive has exactly these files, with these bytes and
// times, and only the folders they need. folders may be nil.
func (r *replica) want(files drive, folders map[string]int64) {
	r.t.Helper()
	cache := must[*chunkcache.Cache](r.t)(chunkcache.Open(chunkcache.Options{RAMBytes: 64 << 20}))
	defer cache.Close()
	fetch := must[*readpath.Fetcher](r.t)(readpath.New(readpath.Options{Space: space, Backend: r.b, Cache: cache}))
	defer fetch.Close()

	kids := map[string]map[string]bool{"": {}}
	for path, f := range files {
		n, c := r.lookup(path)
		if n == nil {
			r.t.Errorf("%q is missing", path)
			continue
		}
		if n.Type != metalog.TypeFile || n.Mode != fileMode || n.Mtime != f.mtime*1e9 || c.Size != int64(len(f.data)) {
			r.t.Errorf("%q: %+v, want %d bytes and time %d", path, n, len(f.data), f.mtime)
			continue
		}
		h := must[*readpath.File](r.t)(fetch.Open(*c))
		got := make([]byte, len(f.data)+1)
		k, err := h.ReadAt(context.Background(), got, 0)
		h.Close()
		if err != io.EOF || !bytes.Equal(got[:k], f.data) {
			r.t.Errorf("%q: read %d of %d bytes: %v", path, k, len(f.data), err)
		}
		for path != "" {
			dir := ""
			if i := strings.LastIndexByte(path, '/'); i >= 0 {
				dir = path[:i]
			}
			if kids[dir] == nil {
				kids[dir] = map[string]bool{}
			}
			kids[dir][path] = true
			path = dir
		}
	}
	for dir, names := range kids {
		n, _ := r.lookup(dir)
		if n == nil || n.Type != metalog.TypeDir || n.Mode != folderMode {
			r.t.Errorf("folder %q: %+v", dir, n)
			continue
		}
		r.view(func(v metalog.View) error {
			got, err := v.ChildCount(n.Ino)
			if err == nil && got != int64(len(names)) {
				r.t.Errorf("folder %q has %d entries, want %d", dir, got, len(names))
			}
			return err
		})
		if folders != nil && n.Mtime != folders[dir]*1e9 {
			r.t.Errorf("folder %q has time %d, want %d", dir, n.Mtime, folders[dir]*1e9)
		}
	}
}

// snapshot returns all objects of the old drive.
func snapshot(t testing.TB, b store.Backend) map[string]string {
	t.Helper()
	out := map[string]string{}
	for _, o := range must[[]store.ObjectInfo](t)(b.List(context.Background(), "")) {
		if !strings.HasPrefix(o.Key, metalog.Prefix(space)) {
			out[o.Key] = o.ETag + o.ModTime.String()
		}
	}
	return out
}

func wantSame(t testing.TB, before, after map[string]string) {
	t.Helper()
	for k, v := range before {
		if after[k] != v {
			t.Errorf("old object %s was changed", k)
		}
	}
	if len(before) != len(after) {
		t.Errorf("%d old objects, there were %d", len(after), len(before))
	}
}

func options(t testing.TB, b store.Backend) Options {
	return Options{Space: space, Backend: fenced{b, t}, Host: "test", retryDelay: time.Microsecond, grace: time.Microsecond, unfenced: true}
}

// events counts the moments at which something can happen to an import.
type events struct {
	mu sync.Mutex
	n  int
	fn func(n int, what string)
}

func (e *events) hook(o *Options) {
	at := func(what string) {
		e.mu.Lock()
		e.n++
		n := e.n
		e.mu.Unlock()
		if e.fn != nil {
			e.fn(n, what)
		}
	}
	o.step = at
	o.Progress = func(p Progress) { at(fmt.Sprintf("%s %d/%d", p.Phase, p.Done, p.Total)) }
}
