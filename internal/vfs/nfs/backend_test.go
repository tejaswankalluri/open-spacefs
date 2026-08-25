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
	"github.com/tejaswankalluri/open-spacefs/internal/store"
	"github.com/tejaswankalluri/open-spacefs/proto"
)

const testBS = int64(512 << 10) // proto minimum block size

type fixture struct {
	b        *backend
	store    store.Backend
	payloads map[string][]byte // path -> original bytes
}

func seed(t *testing.T, files map[string][]byte) *fixture {
	t.Helper()
	st := store.NewMemory()
	t.Cleanup(func() { st.Close() })
	cacheDir := filepath.Join(t.TempDir(), "cache")
	mdb, err := meta.Open(filepath.Join(t.TempDir(), "meta.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { mdb.Close() })
	blockCache, err := cache.Open(cache.Options{
		Dir: cacheDir, BudgetBytes: 64 << 20, MaxReadahead: 4,
	}, mdb)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { blockCache.Close() })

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
	return &fixture{b: newBackend("s", tree, st, blockCache, 4), store: st, payloads: files}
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

func TestReadOnlyEnforcement(t *testing.T) {
	fx := seed(t, map[string][]byte{"a.txt": []byte("a")})
	if _, err := fx.b.Create("/b.txt"); err != errReadOnly {
		t.Errorf("Create: %v", err)
	}
	if _, err := fx.b.OpenFile("/a.txt", os.O_RDWR, 0); err != errReadOnly {
		t.Errorf("OpenFile RDWR: %v", err)
	}
	if err := fx.b.Remove("/a.txt"); err != errReadOnly {
		t.Errorf("Remove: %v", err)
	}
	if err := fx.b.Rename("/a.txt", "/b.txt"); err != errReadOnly {
		t.Errorf("Rename: %v", err)
	}
	if err := fx.b.MkdirAll("/z", 0o755); err != errReadOnly {
		t.Errorf("MkdirAll: %v", err)
	}
	fh, err := fx.b.Open("/a.txt")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := fh.Write([]byte("x")); err != errReadOnly {
		t.Errorf("Write through handle: %v", err)
	}
	if err := fh.Truncate(0); err != errReadOnly {
		t.Errorf("Truncate: %v", err)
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
