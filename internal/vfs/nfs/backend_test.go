package nfs

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"testing"
	"time"

	nfsfile "github.com/willscott/go-nfs/file"

	"github.com/tejaswankalluri/open-spacefs/internal/cache"
	"github.com/tejaswankalluri/open-spacefs/internal/fscore"
	"github.com/tejaswankalluri/open-spacefs/internal/meta"
	"github.com/tejaswankalluri/open-spacefs/internal/pipeline"
	"github.com/tejaswankalluri/open-spacefs/internal/store"
	"github.com/tejaswankalluri/open-spacefs/proto"
)

const testBS = int64(512 << 10) // proto minimum block size

type fixture struct {
	b        *backend
	store    store.Backend
	payloads map[string][]byte // path -> original bytes
	db       *meta.DB
	gc       *pipeline.GC
	staging  *pipeline.Staging
	flusher  *pipeline.Flusher
}

func seed(t *testing.T, files map[string][]byte) *fixture {
	return seedWithStore(t, files, nil)
}

// seedWithStore builds the standard fixture over a caller-supplied backend
// (nil ⇒ fresh memory store), letting tests interpose proxy behavior beneath
// the entire write stack (flusher, committer, GC, backend).
func seedWithStore(t *testing.T, files map[string][]byte, be store.Backend) *fixture {
	t.Helper()
	st := be
	if st == nil {
		st = store.NewMemory()
	}
	t.Cleanup(func() { st.Close() })
	mdb, err := meta.Open(filepath.Join(t.TempDir(), "meta.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { mdb.Close() })

	// Tree is built directly from rows; meta DB integration lives in fscore tests.
	var rows []meta.FileRow
	now := time.Now().Unix()
	i := uint64(0)
	for path, data := range files {
		i++
		uuid := fmt.Sprintf("uuid-%d", i)
		m := &proto.Manifest{
			Version: 1, FileUUID: uuid, Space: "s", Path: path,
			Size: int64(len(data)), BlockSize: testBS, MtimeUnix: now,
		}
		for off := int64(0); off < int64(len(data)) || off == 0; off += testBS {
			end := off + testBS
			if end > int64(len(data)) {
				end = int64(len(data))
			}
			chunk := data[off:end]
			sum := sha256.Sum256(chunk)
			key := hex.EncodeToString(sum[:])
			idx := int64(len(m.Blocks))
			m.Blocks = append(m.Blocks, proto.Block{Idx: idx, Key: key, Len: end - off})
			if err := st.Put(t.Context(), proto.BlockKey("s", key),
				bytes.NewReader(chunk), int64(len(chunk))); err != nil {
				t.Fatal(err)
			}
		}
		var buf bytes.Buffer
		if err := m.Encode(&buf); err != nil {
			t.Fatal(err)
		}
		if err := st.Put(t.Context(), proto.ManifestKey("s", uuid), &buf, int64(buf.Len())); err != nil {
			t.Fatal(err)
		}
		rows = append(rows, meta.FileRow{
			FileUUID: uuid, Space: "s", Path: path,
			Size: int64(len(data)), Mtime: now, MVersion: 1,
		})
	}

	tree, err := fscore.Build(rows)
	if err != nil {
		t.Fatal(err)
	}
	fx := mountTree(t, st, tree, mdb, 0, 10*time.Millisecond)
	fx.payloads = files

	// Mirror daemon behavior: rows must exist in meta for rename/chtimes.
	for _, r := range rows {
		if err := mdb.UpsertFile(r); err != nil {
			t.Fatal(err)
		}
	}
	return fx
}

// mountTree builds the drive over a bucket. The GC waits for grace, and reads which blocks
// are in use every so often at most.
func mountTree(t *testing.T, st store.Backend, tree *fscore.Tree, mdb *meta.DB, grace, every time.Duration) *fixture {
	t.Helper()
	blockCache, err := cache.Open(cache.Options{
		Dir: filepath.Join(t.TempDir(), "cache"), BudgetBytes: 64 << 20, MaxReadahead: 4,
	}, mdb)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { blockCache.Close() })
	b := newBackend("s", tree, st, blockCache, 4)

	// Full write stack with fast timings so sweeper-driven commits land
	// inside test deadlines.
	staging, err := pipeline.NewStaging(pipeline.Options{
		Dir: filepath.Join(t.TempDir(), "staging"), RamPoolBytes: 16 << 20,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		for _, s := range staging.Sessions() {
			_ = s.Release()
		}
	})
	flusher, err := pipeline.NewFlusher(st, 2, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(flusher.Close)
	gc := pipeline.NewGC(st, grace, pipeline.NewSpaceRefs(st, "s", every, 0))
	t.Cleanup(gc.Close)
	committer, err := pipeline.NewCommitter(st, flusher, gc)
	if err != nil {
		t.Fatal(err)
	}
	b.enableWrites(Deps{
		DB:         mdb,
		Staging:    staging,
		Flusher:    flusher,
		Committer:  committer,
		Journal:    nil,
		GC:         gc,
		BlockSize:  testBS,
		CommitIdle: 80 * time.Millisecond,
		SweepEvery: 15 * time.Millisecond,
		AppendAge:  150 * time.Millisecond,
	})

	return &fixture{
		b: b, store: st, db: mdb,
		gc: gc, staging: staging, flusher: flusher,
	}
}

func TestStatAndReadDirShape(t *testing.T) {
	fx := seed(t, map[string][]byte{
		"top.txt":      []byte("t"),
		"d/nested.mov": bytes.Repeat([]byte{9}, 1000),
	})
	root, err := fx.b.Stat("/")
	if err != nil || !root.IsDir() {
		t.Fatalf("root stat = %v %v", root, err)
	}
	kids, err := fx.b.ReadDir("/")
	if err != nil {
		t.Fatal(err)
	}
	if len(kids) != 2 || kids[0].Name() != "d" || kids[1].Name() != "top.txt" {
		t.Fatalf("kids = %+v", kids)
	}
	fi, err := fx.b.Stat("/d/nested.mov")
	if err != nil || fi.Size() != 1000 || fi.Mode()&os.ModeDir != 0 {
		t.Fatalf("file stat = %+v %v", fi, err)
	}
	if _, ok := fi.Sys().(*nfsfile.FileInfo); !ok {
		t.Fatal("Sys() must expose go-nfs file.FileInfo for uid/gid/fileid")
	}
}

func TestOpenAndPositionedReads(t *testing.T) {
	data := make([]byte, int(2*testBS)+7777)
	for i := range data {
		data[i] = byte(i * 31)
	}
	fx := seed(t, map[string][]byte{"media/big.bin": data})

	fh, err := fx.b.Open("/media/big.bin")
	if err != nil {
		t.Fatal(err)
	}
	defer fh.Close()

	full := make([]byte, len(data))
	n, rerr := fh.ReadAt(full, 0)
	if rerr != nil && rerr != io.EOF || n != len(data) {
		t.Fatalf("full read n=%d err=%v", n, rerr)
	}
	if !bytes.Equal(full, data) {
		t.Fatal("full read mismatch")
	}
	for _, off := range []int{0, int(testBS) - 10, int(testBS), 2*int(testBS) + 7000} {
		want := 4096
		if off+want > len(data) {
			want = len(data) - off
		}
		got := make([]byte, want)
		rn, rerr := fh.ReadAt(got, int64(off))
		if rn != want {
			t.Fatalf("off=%d: n=%d want=%d err=%v", off, rn, want, rerr)
		}
		if !bytes.Equal(got, data[off:off+want]) {
			t.Fatalf("off=%d mismatch", off)
		}
	}
	// EOF semantics at exactly size.
	if n, _ := fh.ReadAt(make([]byte, 8), int64(len(data))); n != 0 {
		t.Fatalf("at-eof n=%d", n)
	}
}

// TestTempFileAndSymlinkUnsupported pins the two ops v1 does not serve.
func TestTempFileAndSymlinkUnsupported(t *testing.T) {
	fx := seed(t, map[string][]byte{"a.txt": []byte("a")})
	if _, err := fx.b.TempFile("/", "p"); err == nil {
		t.Error("TempFile should be unsupported")
	}
	if err := fx.b.Symlink("/a.txt", "/l"); err == nil {
		t.Error("Symlink should be unsupported")
	}
}

func TestMissingPaths(t *testing.T) {
	fx := seed(t, map[string][]byte{"a.txt": []byte("a")})
	if _, err := fx.b.Stat("/ghost"); !os.IsNotExist(err) {
		t.Errorf("stat ghost: %v", err)
	}
	if _, err := fx.b.Open("/ghost"); !os.IsNotExist(err) {
		t.Errorf("open ghost: %v", err)
	}
	if _, err := fx.b.ReadDir("/a.txt"); err == nil {
		t.Error("readdir on file should fail")
	}
}

func TestChrootAndJoin(t *testing.T) {
	fx := seed(t, map[string][]byte{"a": []byte("a")})
	sub, err := fx.b.Chroot("/whatever")
	if err != nil || sub.Root() != "/" {
		t.Fatalf("chroot: %v", err)
	}
	if got := fx.b.Join("/a", "b"); got != "/a/b" {
		t.Errorf("join = %q", got)
	}
}
