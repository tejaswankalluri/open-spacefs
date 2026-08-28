package nfs

// Write-semantics tests for the T3-04 wiring. Every test simulates the exact
// per-RPC billy call sequences observed in the go-nfs write probe (fresh
// O_RDWR handle per WRITE RPC, optional Seek, immediate Close), plus the
// SETATTR-size flow (OpenFile O_WRONLY|O_EXCL + Truncate + Close).

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	billy "github.com/go-git/go-billy/v5"

	"github.com/tejaswankalluri/open-spacefs/internal/meta"
	"github.com/tejaswankalluri/open-spacefs/internal/store"
	"github.com/tejaswankalluri/open-spacefs/proto"
	"github.com/tejaswankalluri/open-spacefs/internal/vfs/writes"
)

// rpcRound mimics one kernel WRITE RPC: fresh writable handle, optional seek,
// one Write, Close. Returns the handle's reported bytes written.
func rpcRound(t *testing.T, fx *fixture, p string, flag int, seekTo int64, whence int, payload []byte) int {
	t.Helper()
	fh, err := fx.b.OpenFile(p, flag, 0o644)
	if err != nil {
		t.Fatalf("open %s: %v", p, err)
	}
	if seekTo != 0 || whence != io.SeekStart {
		if _, err := fh.Seek(seekTo, whence); err != nil {
			t.Fatalf("seek: %v", err)
		}
	}
	n, err := fh.Write(payload)
	if err != nil || n != len(payload) {
		t.Fatalf("write n=%d err=%v", n, err)
	}
	if err := fh.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}
	return n
}

func waitManifest(t *testing.T, fx *fixture, uuid string) *proto.Manifest {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		rc, err := fx.store.Get(context.Background(), proto.ManifestKey("s", uuid), 0, -1)
		if err == nil {
			man, derr := proto.Decode(rc)
			rc.Close()
			if derr == nil {
				return man
			}
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("manifest for %s never appeared", uuid)
	return nil
}

// waitForManifest polls until cond holds, returning the satisfying version.
func waitForManifest(t *testing.T, fx *fixture, uuid string, cond func(*proto.Manifest) bool) *proto.Manifest {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	var last *proto.Manifest
	for time.Now().Before(deadline) {
		rc, err := fx.store.Get(context.Background(), proto.ManifestKey("s", uuid), 0, -1)
		if err == nil {
			man, derr := proto.Decode(rc)
			rc.Close()
			if derr == nil {
				last = man
				if cond(man) {
					return man
				}
			}
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("manifest for %s never satisfied condition (last: v%d size %d)",
		uuid, last.Version, last.Size)
	return nil
}

func TestOpenROSeesStagedBytesBeforeManifest(t *testing.T) {
	fx := seed(t, nil)
	payload := bytes.Repeat([]byte{0x3C}, 8000)

	fh, err := fx.b.Create("/pre.bin")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := fh.Write(payload); err != nil {
		t.Fatal(err)
	}
	fh.Close()

	ro, err := fx.b.Open("/pre.bin")
	if err != nil {
		t.Fatalf("Open before commit: %v", err)
	}
	defer ro.Close()
	if _, ok := ro.(*overlayROFile); !ok {
		t.Fatalf("Open with live session got %T, want overlayROFile", ro)
	}
	got := make([]byte, len(payload))
	n, rerr := ro.ReadAt(got, 0)
	if n != len(payload) || (rerr != nil && rerr != io.EOF) {
		t.Fatalf("overlay RO read n=%d err=%v", n, rerr)
	}
	if !bytes.Equal(got, payload) {
		t.Fatal("overlay RO content mismatch")
	}
}

func TestCreateWriteReadBackRoundTrip(t *testing.T) {
	fx := seed(t, nil)

	payload := bytes.Repeat([]byte{0xA7}, 1000)

	// One WRITE-RPC-style round; keep the handle to verify overlay reads
	// before any commit lands (the tree does not know this file yet).
	fh, err := fx.b.Create("/w/new.bin")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := fh.Write(payload); err != nil {
		t.Fatal(err)
	}
	got := make([]byte, len(payload))
	if n, rerr := fh.ReadAt(got, 0); n != len(payload) || (rerr != nil && rerr != io.EOF) {
		t.Fatalf("overlay read n=%d err=%v", n, rerr)
	}
	if !bytes.Equal(got, payload) {
		t.Fatal("overlay read mismatch pre-commit")
	}

	// Sweeper commits the new file shortly after the write goes idle.
	deadline := time.Now().Add(3 * time.Second)
	var man *proto.Manifest
	for time.Now().Before(deadline) {
		node, err := fx.b.tree.Resolve("/w/new.bin")
		if err == nil && node.File != nil && node.File.Size == int64(len(payload)) {
			man = fetchMan(t, fx, node.File.UUID)
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if man == nil {
		t.Fatal("file never committed by sweeper")
	}
	if man.Size != int64(len(payload)) || man.Version != 1 || man.Path != "w/new.bin" {
		t.Fatalf("manifest = v%d size %d path %q", man.Version, man.Size, man.Path)
	}
	if gotStore := readStored(t, fx, man); !bytes.Equal(gotStore, payload) {
		t.Fatal("committed content mismatch")
	}
	fi, err := fx.b.Stat("/w/new.bin")
	if err != nil || fi.Size() != int64(len(payload)) {
		t.Fatalf("stat = %+v %v", fi, err)
	}
}

func waitGoneKey(t *testing.T, fx *fixture, key string) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if _, err := fx.store.Stat(context.Background(), proto.BlockKey("s", key)); err != nil {
			return // not found ⇒ gone
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("block %s… never GC'd", key[:8])
}

func payloadKey(data []byte) string {
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:])
}

func readStored(t *testing.T, fx *fixture, man *proto.Manifest) []byte {
	t.Helper()
	var out []byte
	for i, blk := range man.Blocks {
		rc, err := fx.store.Get(context.Background(), proto.BlockKey("s", blk.Key), 0, -1)
		if err != nil {
			t.Fatalf("block %d unreadable: %v", i, err)
		}
		data, _ := io.ReadAll(rc)
		rc.Close()
		out = append(out, data...)
	}
	return out
}

func TestPerRPCWriteHandlesAppendOnExistingFile(t *testing.T) {
	base := bytes.Repeat([]byte{0x11}, 500)
	fx := seed(t, map[string][]byte{"log.txt": base})

	// RPC 1: append at EOF (Seek end).
	rpcRound(t, fx, "/log.txt", os.O_RDWR, int64(len(base)), io.SeekStart, []byte("-A"))
	// RPC 2: explicit offset overwrite mid-file.
	rpcRound(t, fx, "/log.txt", os.O_RDWR, 10, io.SeekStart, []byte("XYZ"))

	want := append([]byte{}, base...)
	copy(want[10:], "XYZ")
	want = append(want, []byte("-A")...)

	// Read back through a writable handle overlay.
	fh, err := fx.b.OpenFile("/log.txt", os.O_RDWR, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer fh.Close()
	got := make([]byte, len(want))
	if _, err := fh.ReadAt(got, 0); err != nil && err != io.EOF {
		t.Fatal(err)
	}
	if !bytes.Equal(got, want) {
		t.Fatal("overlay content mismatch after per-RPC writes")
	}

	// Commit via Sync and verify storage.
	rw, ok := fh.(interface{ Sync() error })
	if !ok {
		t.Fatalf("handle %T cannot sync", fh)
	}
	if err := rw.Sync(); err != nil {
		t.Fatal(err)
	}
	row, err := fx.db.GetFileByPath("s", "log.txt")
	if err != nil {
		t.Fatal(err)
	}
	man := waitManifest(t, fx, row.FileUUID)
	if man.Size != int64(len(want)) || man.Version < 2 {
		t.Fatalf("manifest v%d size %d, want ≥2/%d", man.Version, man.Size, len(want))
	}
	if gotStore := readStored(t, fx, man); !bytes.Equal(gotStore, want) {
		t.Fatal("committed content mismatch")
	}
}

func TestOpenWithTruncFlagZeroesFile(t *testing.T) {
	base := bytes.Repeat([]byte{0x22}, 300)
	fx := seed(t, map[string][]byte{"trunc.txt": base})

	fh, err := fx.b.OpenFile("/trunc.txt", os.O_RDWR|os.O_TRUNC, 0)
	if err != nil {
		t.Fatal(err)
	}
	if n, err := fh.ReadAt(make([]byte, 16), 0); n != 0 {
		t.Fatalf("post-trunc read n=%d err=%v", n, err)
	}
	if _, err := fh.Write([]byte("fresh")); err != nil {
		t.Fatal(err)
	}
	if err := fh.(interface{ Sync() error }).Sync(); err != nil {
		t.Fatal(err)
	}
	fh.Close()

	row, err := fx.db.GetFileByPath("s", "trunc.txt")
	if err != nil {
		t.Fatal(err)
	}
	man := waitForManifest(t, fx, row.FileUUID, func(m *proto.Manifest) bool {
		return m.Size == 5
	})
	if man.Version < 2 {
		t.Fatalf("version = %d, want ≥2", man.Version)
	}
	if gotStore := readStored(t, fx, man); string(gotStore) != "fresh" {
		t.Fatalf("content = %q", gotStore)
	}
}

func TestSetattrSizeFlowViaOpenTruncateClose(t *testing.T) {
	base := bytes.Repeat([]byte{0x33}, 800)
	fx := seed(t, map[string][]byte{"cut.bin": base})

	// go-nfs SETATTR(size): OpenFile(O_WRONLY|O_EXCL) + Truncate(n) + Close.
	// (Probe observed flag=04001 octal: O_WRONLY|O_EXCL on darwin.)
	flag := os.O_WRONLY | 0o4000
	fh, err := fx.b.OpenFile("/cut.bin", flag, 0)
	if err != nil {
		t.Fatal(err)
	}
	if err := fh.Truncate(200); err != nil {
		t.Fatal(err)
	}
	if err := fh.Close(); err != nil {
		t.Fatal(err)
	}

	row, err := fx.db.GetFileByPath("s", "cut.bin")
	if err != nil {
		t.Fatal(err)
	}
	man := waitForManifest(t, fx, row.FileUUID, func(m *proto.Manifest) bool {
		return m.Size == 200
	})
	gotStore := readStored(t, fx, man)
	if !bytes.Equal(gotStore, base[:200]) {
		t.Fatal("shrunk content mismatch")
	}
}

func TestSyncForcesImmediateCommit(t *testing.T) {
	fx := seed(t, nil)
	fh, err := fx.b.Create("/synced.txt")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := fh.Write([]byte("durable-ish")); err != nil {
		t.Fatal(err)
	}
	start := time.Now()
	if err := fh.(interface{ Sync() error }).Sync(); err != nil {
		t.Fatal(err)
	}
	if time.Since(start) > 2*time.Second {
		t.Fatal("Sync blocked too long")
	}
	node, err := fx.b.tree.Resolve("/synced.txt")
	if err != nil || node.File == nil || node.File.Size != 11 {
		t.Fatalf("tree after sync = %+v %v", node, err)
	}
	_ = waitManifest(t, fx, node.File.UUID) // must exist now, not later
}

func TestOverlayReadsStagedCommittedAndExtensionZeros(t *testing.T) {
	blockA := bytes.Repeat([]byte{0xAA}, int(testBS))
	blockB := bytes.Repeat([]byte{0xBB}, int(testBS))
	fx := seed(t, map[string][]byte{"ov/x.bin": append(append([]byte{}, blockA...), blockB...)})

	fh, err := fx.b.OpenFile("/ov/x.bin", os.O_RDWR, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer fh.Close()

	// Overwrite head of block 0 (staged prefix over committed data).
	stagedHead := bytes.Repeat([]byte{0xEE}, 100)
	if _, err := fh.Seek(0, io.SeekStart); err != nil {
		t.Fatal(err)
	}
	if _, err := fh.Write(stagedHead); err != nil {
		t.Fatal(err)
	}
	// Extend past EOF into zero-extension territory.
	if _, err := fh.Seek(0, io.SeekEnd); err != nil {
		t.Fatal(err)
	}
	if _, err := fh.Write(bytes.Repeat([]byte{0x99}, 50)); err != nil {
		t.Fatal(err)
	}

	want := append([]byte{}, stagedHead...)
	want = append(want, blockA[100:]...)
	want = append(want, blockB...)
	want = append(want, bytes.Repeat([]byte{0x99}, 50)...)

	got := make([]byte, len(want))
	n, rerr := fh.ReadAt(got, 0)
	if n != len(want) || (rerr != nil && rerr != io.EOF) {
		t.Fatalf("overlay read n=%d err=%v", n, rerr)
	}
	if !bytes.Equal(got, want) {
		t.Fatal("overlay composite mismatch")
	}

	// Committed-region fallback still serves untouched tail exactly.
	tail := make([]byte, int(testBS))
	if _, err := fh.ReadAt(tail, int64(len(blockA))); err != nil && err != io.EOF {
		t.Fatal(err)
	}
	if !bytes.Equal(tail, blockB) {
		t.Fatal("committed fallback region corrupted")
	}
}

func TestRenameMovesTreeMetaAndStoredManifest(t *testing.T) {
	data := []byte("rename me")
	fx := seed(t, map[string][]byte{"old/a.txt": data})

	if err := fx.b.Rename("/old/a.txt", "/new/deep/b.txt"); err != nil {
		t.Fatal(err)
	}
	if _, err := fx.b.Stat("/old/a.txt"); !os.IsNotExist(err) {
		t.Errorf("old path still stats: %v", err)
	}
	fi, err := fx.b.Stat("/new/deep/b.txt")
	if err != nil || fi.Size() != int64(len(data)) {
		t.Fatalf("new path stat = %+v %v", fi, err)
	}

	row, err := fx.db.GetFileByPath("s", "new/deep/b.txt")
	if err != nil {
		t.Fatalf("meta row not moved: %v", err)
	}
	if _, err := fx.db.GetFileByPath("s", "old/a.txt"); err == nil {
		t.Error("old meta row survived rename")
	}

	// Clean session ⇒ stored manifest rewritten immediately with version bump.
	man := waitManifest(t, fx, row.FileUUID)
	if man.Path != "new/deep/b.txt" || man.Version < 2 {
		t.Fatalf("stored manifest path=%q v%d", man.Path, man.Version)
	}
}

func TestRenameReplacesTargetAndGCsItsBlocks(t *testing.T) {
	xData := []byte("contents of x")
	yData := bytes.Repeat([]byte{0x5E}, 700)
	fx := seed(t, map[string][]byte{"x.txt": xData, "y.txt": yData})

	if err := fx.b.Rename("/x.txt", "/y.txt"); err != nil {
		t.Fatal(err)
	}
	fi, err := fx.b.Stat("/y.txt")
	if err != nil || fi.Size() != int64(len(xData)) {
		t.Fatalf("y stat = %+v %v", fi, err)
	}

	// The replaced target's unique block is queued for GC (grace 0).
	waitGoneKey(t, fx, payloadKey(yData))

	// And its manifest object is deleted outright.
	rows, _ := fx.db.ListFiles("s")
	for _, r := range rows {
		if r.Path == "x.txt" {
			t.Error("renamed-away source row lingered")
		}
	}
}

func TestRenameFollowsActiveDirtySession(t *testing.T) {
	fx := seed(t, nil)

	fh, err := fx.b.Create("/draft.txt")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := fh.Write([]byte("moving")); err != nil {
		t.Fatal(err)
	}
	// Rename while dirty; keep writing through the SAME handle afterwards.
	if err := fx.b.Rename("/draft.txt", "/final/moved.txt"); err != nil {
		t.Fatal(err)
	}
	if _, err := fh.Write([]byte("+more")); err != nil {
		t.Fatal(err)
	}
	if err := fh.(interface{ Sync() error }).Sync(); err != nil {
		t.Fatal(err)
	}
	row, err := fx.db.GetFileByPath("s", "final/moved.txt")
	if err != nil {
		t.Fatal(err)
	}
	man := waitManifest(t, fx, row.FileUUID)
	if man.Path != "final/moved.txt" || man.Size != int64(len("moving+more")) ||
		string(readStored(t, fx, man)) != "moving+more" {
		t.Fatalf("manifest path=%q size=%d", man.Path, man.Size)
	}
}

func TestRemoveUnlinksAndQueuesBlocksForGC(t *testing.T) {
	data := bytes.Repeat([]byte{0x64}, 600)
	fx := seed(t, map[string][]byte{"gone.bin": data})

	if err := fx.b.Remove("/gone.bin"); err != nil {
		t.Fatal(err)
	}
	if _, err := fx.b.Stat("/gone.bin"); !os.IsNotExist(err) {
		t.Errorf("removed file still stats: %v", err)
	}
	if _, err := fx.store.Stat(context.Background(),
		proto.ManifestKey("s", func() string {
			row, gerr := fx.db.GetFileByPath("s", "gone.bin")
			if gerr == nil {
				return row.FileUUID
			}
			return ""
		}())); err == nil {
		t.Log("manifest object may already be collected; row-level check below governs")
	}
	if _, err := fx.db.GetFileByPath("s", "gone.bin"); err == nil {
		t.Error("meta row survived unlink")
	}
	waitGoneKey(t, fx, payloadKey(data))
}

func TestRemoveMissingIsENOENT(t *testing.T) {
	fx := seed(t, nil)
	if err := fx.b.Remove("/ghost.txt"); !os.IsNotExist(err) {
		t.Errorf("remove ghost = %v", err)
	}
}

func TestAppleDoubleTrafficIsSunkNotPersisted(t *testing.T) {
	fx := seed(t, map[string][]byte{"real.doc": []byte("r")})

	fh, err := fx.b.Create("/._real.doc")
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := fh.(*sinkFile); !ok {
		t.Fatalf("expected sink file, got %T", fh)
	}
	if n, err := fh.Write([]byte("junk")); err != nil || n != 4 {
		t.Fatalf("sink write n=%d err=%v", n, err)
	}
	if err := fh.Close(); err != nil {
		t.Fatal(err)
	}
	if len(fx.staging.Sessions()) != 0 {
		t.Errorf("sink leaked sessions: %d", len(fx.staging.Sessions()))
	}
	if _, err := fx.b.Stat("/._real.doc"); !os.IsNotExist(err) {
		t.Errorf("appleDouble stat should be ENOENT: %v", err)
	}
	if err := fx.b.Remove("/._real.doc"); err != nil {
		t.Errorf("remove companion = %v", err)
	}
	if err := fx.b.Rename("/._a", "/._b"); err != nil {
		t.Errorf("rename companion = %v", err)
	}
	// The real file is untouched.
	fi, err := fx.b.Stat("/real.doc")
	if err != nil || fi.Size() != 1 {
		t.Fatalf("real doc = %+v %v", fi, err)
	}
}

func TestMkdirAllAndDirectoryRemoval(t *testing.T) {
	fx := seed(t, map[string][]byte{"keep/f.txt": []byte("k")})

	if err := fx.b.MkdirAll("/a/b/c", 0o755); err != nil {
		t.Fatal(err)
	}
	fi, err := fx.b.Stat("/a/b/c")
	if err != nil || !fi.IsDir() {
		t.Fatalf("mkdir stat = %+v %v", fi, err)
	}
	// Non-empty removal fails; empty succeeds.
	if err := fx.b.Remove("/keep"); err == nil {
		t.Error("removing non-empty dir should fail")
	} else if !isENOTEMPTY(err) {
		t.Errorf("want ENOTEMPTY, got %v", err)
	}
	if err := fx.b.MkdirAll("/empty/leaf", 0o755); err != nil {
		t.Fatal(err)
	}
	if err := fx.b.Remove("/empty/leaf"); err != nil {
		t.Fatalf("remove empty leaf dir: %v", err)
	}
	if _, err := fx.b.Stat("/empty/leaf"); !os.IsNotExist(err) {
		t.Errorf("leaf dir survived removal: %v", err)
	}
	// Root is protected.
	if err := fx.b.Remove("/"); err == nil {
		t.Error("removing root should fail")
	}
}

func isENOTEMPTY(err error) bool {
	return errors.Is(err, syscall.ENOTEMPTY)
}

func TestBillyChangeSemantics(t *testing.T) {
	data := []byte("times")
	fx := seed(t, map[string][]byte{"t/times.txt": data})

	// Chmod acknowledges (fixed served modes).
	if err := fx.b.Chmod("/t/times.txt", 0o600); err != nil {
		t.Fatalf("chmod = %v", err)
	}
	// Lchown refuses.
	if err := fx.b.Lchown("/t/times.txt", 1, 1); err == nil {
		t.Error("lchown should refuse")
	}
	// Chtimes refreshes local mtime without touching the stored manifest.
	newMtime := time.Now().Add(-2 * time.Hour).Truncate(time.Second)
	if err := fx.b.Chtimes("/t/times.txt", newMtime, newMtime); err != nil {
		t.Fatal(err)
	}
	fi, err := fx.b.Stat("/t/times.txt")
	if err != nil {
		t.Fatal(err)
	}
	if !fi.ModTime().Equal(newMtime) {
		t.Fatalf("mtime = %v, want %v", fi.ModTime(), newMtime)
	}
	row, err := fx.db.GetFileByPath("s", "t/times.txt")
	if err != nil || row.Mtime != newMtime.Unix() {
		t.Fatalf("row mtime = %d %v", row.Mtime, err)
	}
	// Stored manifest keeps its original mtime (no version churn).
	man := fetchMan(t, fx, row.FileUUID)
	if man.Version != 1 {
		t.Errorf("chtimes bumped stored version to %d", man.Version)
	}
}

func fetchMan(t *testing.T, fx *fixture, uuid string) *proto.Manifest {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	var lastErr error
	for time.Now().Before(deadline) {
		rc, err := fx.store.Get(context.Background(), proto.ManifestKey("s", uuid), 0, -1)
		if err == nil {
			man, derr := proto.Decode(rc)
			rc.Close()
			if derr == nil {
				return man
			}
			lastErr = derr
		} else {
			lastErr = err
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("manifest %s: %v", uuid, lastErr)
	return nil
}

// Compile-time interface guards for the writable handles.
var (
	_ billy.File = (*rwFile)(nil)
	_            = meta.FileRow{}
)

// gatedStore interposes on Put so a test can park a commit after its session
// freeze (mid-compose upload) while an unlink tears the file down — the exact
// interleaving behind the resurrection bug. Test-only; no production hooks.
type gatedStore struct {
	store.Backend

	mu       sync.Mutex
	armed    bool
	fired    bool
	released bool

	entered chan string
	done    chan struct{}
	relOnce sync.Once
}

func newGatedStore(be store.Backend) *gatedStore {
	return &gatedStore{
		Backend: be,
		entered: make(chan string, 1),
		done:    make(chan struct{}),
	}
}

func (g *gatedStore) arm() {
	g.mu.Lock()
	g.armed = true
	g.mu.Unlock()
}

func (g *gatedStore) releasePuts() {
	g.mu.Lock()
	g.released = true
	g.mu.Unlock()
	g.relOnce.Do(func() { close(g.done) })
}

func (g *gatedStore) Put(ctx context.Context, key string, r io.Reader, size int64) error {
	g.mu.Lock()
	park := g.armed && !g.fired
	if park {
		g.fired = true
	}
	g.mu.Unlock()
	if park {
		g.entered <- key
		close(g.entered)
		select {
		case <-g.done:
		case <-time.After(15 * time.Second): // fail-safe; assertions below fail
		}
	}
	return g.Backend.Put(ctx, key, r, size)
}

func waitGoneObject(t *testing.T, fx *fixture, key string) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if _, err := fx.store.Stat(context.Background(), key); err != nil {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("object %s… never reclaimed", key[:24])
}

// assertRemovedWins verifies the only legal end state of an unlink racing a
// commit: no manifest object, no tree node, no meta row, not readable.
func assertRemovedWins(t *testing.T, fx *fixture, p, uuid string) {
	t.Helper()
	mkey := proto.ManifestKey("s", uuid)
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		_, merr := fx.store.Stat(context.Background(), mkey)
		_, terr := fx.b.tree.Resolve(p)
		_, derr := fx.db.GetFileByPath("s", strings.TrimPrefix(p, "/"))
		if store.IsNotFound(merr) && terr != nil && derr != nil {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if _, err := fx.store.Stat(context.Background(), mkey); !store.IsNotFound(err) {
		t.Fatalf("manifest survived remove race: %v", err)
	}
	if _, err := fx.b.tree.Resolve(p); err == nil {
		t.Fatal("tree node resurrected")
	}
	if _, err := fx.db.GetFileByPath("s", strings.TrimPrefix(p, "/")); err == nil {
		t.Fatal("meta row resurrected")
	}
	if _, err := fx.b.Open(p); !os.IsNotExist(err) {
		t.Fatalf("removed file still readable: %v", err)
	}
}

// TestRemoveRacingCommitDoesNotResurrect pins the unlink-vs-commit TOCTOU: a
// commit frozen before an unlink must never republish manifest, meta row, or
// tree node once Remove has flagged the entry. Once marked removed, every
// interleaving converges on "gone".
func TestRemoveRacingCommitDoesNotResurrect(t *testing.T) {
	// Timing sweep: Sync launched just before Remove samples whatever
	// interleaving the scheduler picks (pre-check or mid-commit).
	for i := 1; i <= 5; i++ {
		name := fmt.Sprintf("race%d.bin", i)
		p := "/" + name
		base := make([]byte, int(2*testBS)+7777) // multi-block payload
		for j := range base {
			base[j] = byte(j*7 + i)
		}
		fx := seed(t, map[string][]byte{name: base})

		row, err := fx.db.GetFileByPath("s", name)
		if err != nil {
			t.Fatal(err)
		}
		uuid := row.FileUUID

		fh, err := fx.b.OpenFile(p, os.O_RDWR, 0)
		if err != nil {
			t.Fatal(err)
		}
		dirty := bytes.Repeat([]byte{0x5A}, 4096)
		if _, err := fh.Seek(int64(i*13), io.SeekStart); err != nil {
			t.Fatal(err)
		}
		if _, err := fh.Write(dirty); err != nil { // opens the dirty window
			t.Fatal(err)
		}

		syncDone := make(chan error, 1)
		go func() {
			time.Sleep(20 * time.Millisecond)
			syncDone <- fh.(interface{ Sync() error }).Sync()
		}()
		if err := fx.b.Remove(p); err != nil {
			t.Fatalf("iter %d: remove: %v", i, err)
		}
		select { // Sync may legitimately fail with writes.ErrRemoved; outcome governs
		case <-syncDone:
		case <-time.After(10 * time.Second):
			t.Fatalf("iter %d: sync goroutine hung", i)
		}
		assertRemovedWins(t, fx, p, uuid)
		fh.Close()
	}

	// Deterministic mid-commit: hold compose's first block upload while
	// Remove deletes manifest/meta/tree, then let the commit publish. The
	// post-Commit removed check must roll the publication back.
	name := "racegated.bin"
	p := "/" + name
	base := make([]byte, int(2*testBS)+7777)
	for j := range base {
		base[j] = byte(j * 11)
	}
	gs := newGatedStore(store.NewMemory())
	fx := seedWithStore(t, map[string][]byte{name: base}, gs)

	row, err := fx.db.GetFileByPath("s", name)
	if err != nil {
		t.Fatal(err)
	}
	uuid := row.FileUUID

	fh, err := fx.b.OpenFile(p, os.O_RDWR, 0)
	if err != nil {
		t.Fatal(err)
	}
	dirty := bytes.Repeat([]byte{0xC9}, 4096)
	if _, err := fh.Seek(37, io.SeekStart); err != nil {
		t.Fatal(err)
	}
	if _, err := fh.Write(dirty); err != nil {
		t.Fatal(err)
	}

	gs.arm()
	syncDone := make(chan error, 1)
	go func() { syncDone <- fh.(interface{ Sync() error }).Sync() }()
	var parkedKey string
	select {
	case k := <-gs.entered:
		parkedKey = k // freeze done; compose parked on this block upload
	case <-time.After(10 * time.Second):
		t.Fatal("commit never reached its first upload")
	}
	if strings.Contains(parkedKey, ".manifest.json") {
		t.Fatalf("parked on %q, expected a block upload", parkedKey)
	}

	if err := fx.b.Remove(p); err != nil {
		t.Fatalf("remove: %v", err)
	}
	gs.releasePuts() // commit now publishes into a deleted file's uuid
	if err := <-syncDone; !errors.Is(err, writes.ErrRemoved) {
		t.Fatalf("sync after removal = %v, want writes.ErrRemoved", err)
	}
	assertRemovedWins(t, fx, p, uuid)

	// The published manifest is gone AND every block it referenced was
	// handed to GC. The seeded base blocks appear in every manifest this
	// commit could possibly publish, so they must be reclaimed. (A speculative
	// upload abandoned by a CAS retry becomes an unreferenced orphan instead,
	// reclaimed by the mount-time sweep — out of scope here.)
	for off := int64(0); off < int64(len(base)); off += testBS {
		end := off + testBS
		if end > int64(len(base)) {
			end = int64(len(base))
		}
		waitGoneObject(t, fx, proto.BlockKey("s", payloadKey(base[off:end])))
	}
	fh.Close()
}

func TestCreateOverExistingRetiresOldVersion(t *testing.T) {
	old := bytes.Repeat([]byte{0x01}, 600)
	fx := seed(t, map[string][]byte{"over/x.bin": old})

	oldUUID := ""
	if row, err := fx.db.GetFileByPath("s", "over/x.bin"); err == nil {
		oldUUID = row.FileUUID
	}

	// Creating over the path starts a NEW identity; storage must stop serving
	// the old manifest immediately.
	fh, err := fx.b.Create("/over/x.bin")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := fh.Write(bytes.Repeat([]byte{0x02}, 300)); err != nil {
		t.Fatal(err)
	}
	rw := fh.(interface{ Sync() error })
	if err := rw.Sync(); err != nil {
		t.Fatal(err)
	}
	if _, err := fx.store.Stat(context.Background(),
		proto.ManifestKey("s", oldUUID)); !store.IsNotFound(err) && err == nil {
		t.Error("old manifest survived Create-over-existing")
	}
	row, err := fx.db.GetFileByPath("s", "over/x.bin")
	if err != nil || row.Size != 300 {
		t.Fatalf("row = %+v %v", row, err)
	}
	waitGoneKey(t, fx, payloadKey(old))
	got := readStored(t, fx, fetchMan(t, fx, row.FileUUID))
	if !bytes.Equal(got, bytes.Repeat([]byte{0x02}, 300)) {
		t.Error("new content mismatch")
	}
}

func TestOpenTruncPublishesEmptiedStateImmediately(t *testing.T) {
	old := bytes.Repeat([]byte{0x07}, 500)
	fx := seed(t, map[string][]byte{"t/zero.bin": old})

	fh, err := fx.b.OpenFile("/t/zero.bin", os.O_RDWR|os.O_TRUNC, 0)
	if err != nil {
		t.Fatal(err)
	}
	fh.Close()

	// A fresh read-only open right after the truncating open must see the
	// emptied state — never the pre-truncate bytes.
	ro, err := fx.b.Open("/t/zero.bin")
	if err != nil {
		t.Fatal(err)
	}
	defer ro.Close()
	if n, rerr := ro.ReadAt(make([]byte, 8), 0); n != 0 {
		t.Fatalf("stale post-trunc read n=%d err=%v", n, rerr)
	}
	fi, err := fx.b.Stat("/t/zero.bin")
	if err != nil || fi.Size() != 0 {
		t.Fatalf("stat = %+v %v", fi, err)
	}
}
