package pipeline

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"io"
	"sync"
	"testing"
	"time"

	"github.com/tejaswankalluri/open-spacefs/internal/store"
	"github.com/tejaswankalluri/open-spacefs/proto"
)

const (
	testPath = "media/doc.bin"
	// cbs is a proto-legal block size (>= 512 KiB) so committed manifests pass
	// proto.Validate; the 4 KiB unit size in the other test files never does.
	cbs = int64(512) << 10
)

func newTestCommitter(t *testing.T, grace time.Duration, refs RefChecker) (*Committer, *Flusher, *GC, store.Backend) {
	t.Helper()
	mem := store.NewMemory()
	f, err := NewFlusher(mem, 2, nil)
	if err != nil {
		t.Fatal(err)
	}
	gc := NewGC(mem, grace, refs)
	c, err := NewCommitter(mem, f, gc)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { gc.Close(); f.Close() })
	return c, f, gc, mem
}

// seedRemote uploads a manifest with the given per-block payloads directly to
// storage, bypassing the pipeline (simulates data committed earlier).
func seedRemote(t *testing.T, b store.Backend, space, uuid, path string, payloads [][]byte) *proto.Manifest {
	t.Helper()
	man := &proto.Manifest{
		Version:   1,
		FileUUID:  uuid,
		Space:     space,
		Path:      path,
		Size:      int64(len(payloads)) * cbs,
		BlockSize: cbs,
		MtimeUnix: time.Now().Add(-time.Hour).Unix(),
	}
	for i, p := range payloads {
		sum := sha256.Sum256(p)
		key := hex.EncodeToString(sum[:])
		if err := b.Put(context.Background(), proto.BlockKey(space, key), bytes.NewReader(p), int64(len(p))); err != nil {
			t.Fatal(err)
		}
		man.Blocks = append(man.Blocks, proto.Block{Idx: int64(i), Key: key, Len: int64(len(p))})
	}
	var buf bytes.Buffer
	if err := man.Encode(&buf); err != nil {
		t.Fatal(err)
	}
	if err := b.Put(context.Background(), proto.ManifestKey(space, uuid), bytes.NewReader(buf.Bytes()), int64(buf.Len())); err != nil {
		t.Fatal(err)
	}
	return man
}

func fetchRemote(t *testing.T, b store.Backend, space, uuid string) *proto.Manifest {
	t.Helper()
	rc, err := b.Get(context.Background(), proto.ManifestKey(space, uuid), 0, -1)
	if err != nil {
		t.Fatalf("manifest missing: %v", err)
	}
	defer rc.Close()
	man, err := proto.Decode(rc)
	if err != nil {
		t.Fatal(err)
	}
	return man
}

// readAllBlocks concatenates a manifest's block payloads in order.
func readAllBlocks(t *testing.T, b store.Backend, space string, man *proto.Manifest) []byte {
	t.Helper()
	var out []byte
	for i, blk := range man.Blocks {
		rc, err := b.Get(context.Background(), proto.BlockKey(space, blk.Key), 0, -1)
		if err != nil {
			t.Fatalf("block %d (%s…) unreadable: %v", i, blk.Key[:8], err)
		}
		data, _ := io.ReadAll(rc)
		rc.Close()
		if int64(len(data)) != blk.Len {
			t.Fatalf("block %d has %d bytes, manifest says %d", i, len(data), blk.Len)
		}
		out = append(out, data...)
	}
	return out
}

func waitGone(t *testing.T, b store.Backend, space, key string) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if _, err := b.Stat(context.Background(), proto.BlockKey(space, key)); store.IsNotFound(err) {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("superseded block %s… was never deleted", key[:8])
}

func TestCommitNewFile(t *testing.T) {
	st := newTestStaging(t, 1<<20)
	s, _ := st.Open("demo", "new1", testPath, cbs, 0)
	// Unaligned start: block 0 gains a dense zero head.
	payload := make([]byte, 2*cbs+1000)
	for i := range payload {
		payload[i] = byte(i%251 + 1)
	}
	if _, err := s.WriteAt(payload, 3000); err != nil {
		t.Fatal(err)
	}

	c, _, _, mem := newTestCommitter(t, 0, nil)
	res, err := c.Commit(context.Background(), s)
	if err != nil {
		t.Fatal(err)
	}
	if res.Manifest.Version != 1 || res.Manifest.Size != 3000+int64(len(payload)) {
		t.Fatalf("manifest v%d size %d", res.Manifest.Version, res.Manifest.Size)
	}
	if len(res.Superseded) != 0 {
		t.Errorf("new file reported superseded keys: %v", res.Superseded)
	}
	want := append(make([]byte, 3000), payload...)
	if got := readAllBlocks(t, mem, "demo", res.Manifest); !bytes.Equal(got, want) {
		t.Fatal("committed content mismatch")
	}
	// Committed blocks are marked uploaded: the next commit skips them unless
	// they are rewritten.
	for idx := range res.Manifest.Blocks {
		if _, ok := s.UploadedKey(int64(idx)); !ok {
			t.Errorf("block %d not marked uploaded after commit", idx)
		}
	}
	// The session stays alive: go-nfs gives no close signal, the app may keep
	// writing.
	if got, ok := st.Lookup("demo", "new1"); !ok || got != s {
		t.Error("session released by Commit")
	}
}

func TestCommitEditReusesUnchangedBlocksAndGCsOld(t *testing.T) {
	base := [][]byte{
		blockPayload(t, 10, int(cbs)),
		blockPayload(t, 20, int(cbs)),
		blockPayload(t, 30, int(cbs)),
	}
	st := newTestStaging(t, 1<<20)
	s, _ := st.Open("sp", "edit1", testPath, cbs, int64(3*cbs))
	c, _, gc, mem := newTestCommitter(t, 30*time.Millisecond, nil)
	defer gc.Close()

	seeded := seedRemote(t, mem, "sp", "edit1", testPath, base)
	oldMid := seeded.Blocks[1].Key

	newMid := blockPayload(t, 99, int(cbs))
	if _, err := s.WriteAt(newMid, cbs); err != nil {
		t.Fatal(err)
	}
	res, err := c.Commit(context.Background(), s)
	if err != nil {
		t.Fatal(err)
	}
	if res.Manifest.Version != 2 {
		t.Fatalf("version = %d, want 2", res.Manifest.Version)
	}
	if res.Manifest.Blocks[0].Key != seeded.Blocks[0].Key ||
		res.Manifest.Blocks[2].Key != seeded.Blocks[2].Key {
		t.Error("untouched blocks were not reused")
	}
	sum := sha256.Sum256(newMid)
	if res.Manifest.Blocks[1].Key != hex.EncodeToString(sum[:]) {
		t.Error("middle block not content-addressed to the new bytes")
	}
	if len(res.Superseded) != 1 || res.Superseded[0] != oldMid {
		t.Fatalf("superseded = %v, want exactly the old middle block", res.Superseded)
	}
	waitGone(t, mem, "sp", oldMid)
	got := readAllBlocks(t, mem, "sp", res.Manifest)
	if !bytes.Equal(got[cbs:2*cbs], newMid) {
		t.Error("committed middle block content mismatch")
	}
}

func TestCommitMergesStagedPrefixWithBaseSuffix(t *testing.T) {
	baseBlock := bytes.Repeat([]byte{0x5A}, int(cbs))
	st := newTestStaging(t, 1<<20)
	s, _ := st.Open("sp", "merge1", testPath, cbs, cbs)
	c, _, gc, mem := newTestCommitter(t, 0, nil)
	defer gc.Close()

	seedRemote(t, mem, "sp", "merge1", testPath, [][]byte{baseBlock})

	prefix := bytes.Repeat([]byte{0xEE}, 100)
	if _, err := s.WriteAt(prefix, 0); err != nil {
		t.Fatal(err)
	}
	res, err := c.Commit(context.Background(), s)
	if err != nil {
		t.Fatal(err)
	}
	if len(res.Manifest.Blocks) != 1 || res.Manifest.Blocks[0].Len != cbs {
		t.Fatalf("blocks = %+v", res.Manifest.Blocks)
	}
	want := append(append([]byte{}, prefix...), baseBlock[100:]...)
	if got := readAllBlocks(t, mem, "sp", res.Manifest); !bytes.Equal(got, want) {
		t.Fatal("merged block does not combine staged prefix with committed suffix")
	}
}

func TestCommitTruncateShrinkMaterializesAndGCsTail(t *testing.T) {
	base := [][]byte{
		blockPayload(t, 1, int(cbs)),
		blockPayload(t, 2, int(cbs)),
		blockPayload(t, 3, int(cbs)),
	}
	st := newTestStaging(t, 1<<20)
	s, _ := st.Open("sp", "shrink1", testPath, cbs, int64(3*cbs))
	c, _, gc, mem := newTestCommitter(t, 20*time.Millisecond, nil)
	defer gc.Close()

	seeded := seedRemote(t, mem, "sp", "shrink1", testPath, base)

	shrunk := cbs + cbs/2
	if err := s.Truncate(int64(shrunk)); err != nil {
		t.Fatal(err)
	}
	res, err := c.Commit(context.Background(), s)
	if err != nil {
		t.Fatal(err)
	}
	if res.Manifest.Size != int64(shrunk) || len(res.Manifest.Blocks) != 2 {
		t.Fatalf("size=%d blocks=%d", res.Manifest.Size, len(res.Manifest.Blocks))
	}
	if res.Manifest.Blocks[0].Key != seeded.Blocks[0].Key {
		t.Error("surviving full block must be reused verbatim")
	}
	got := readAllBlocks(t, mem, "sp", res.Manifest)
	if int64(len(got)) != int64(shrunk) {
		t.Fatalf("committed length %d, want %d", len(got), shrunk)
	}
	if !bytes.Equal(got[:cbs], base[0]) ||
		!bytes.Equal(got[cbs:], base[1][:cbs/2]) {
		t.Error("shrunk content mismatch")
	}
	waitGone(t, mem, "sp", seeded.Blocks[1].Key)
	waitGone(t, mem, "sp", seeded.Blocks[2].Key)
}

func TestCommitExtendMaterializesZeroHoles(t *testing.T) {
	base := [][]byte{blockPayload(t, 7, int(cbs))}
	st := newTestStaging(t, 1<<20)
	s, _ := st.Open("sp", "grow1", testPath, cbs, cbs)
	c, _, gc, mem := newTestCommitter(t, 0, nil)
	defer gc.Close()

	seedRemote(t, mem, "sp", "grow1", testPath, base)

	if err := s.Truncate(2*cbs + cbs/2); err != nil {
		t.Fatal(err)
	}
	res, err := c.Commit(context.Background(), s)
	if err != nil {
		t.Fatal(err)
	}
	if len(res.Manifest.Blocks) != 3 {
		t.Fatalf("blocks = %d, want 3", len(res.Manifest.Blocks))
	}
	got := readAllBlocks(t, mem, "sp", res.Manifest)
	extLen := cbs + cbs/2
	if !bytes.Equal(got[:cbs], base[0]) {
		t.Error("original block disturbed by extension")
	}
	if !bytes.Equal(got[cbs:], make([]byte, extLen)) {
		t.Error("extension area is not zeros")
	}
}

func TestCommitNoDirtyIsNoOp(t *testing.T) {
	base := [][]byte{blockPayload(t, 4, int(cbs))}
	mem := store.NewMemory()
	f, err := NewFlusher(mem, 1, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	gc := NewGC(mem, 0, nil)
	defer gc.Close()
	c, err := NewCommitter(mem, f, gc)
	if err != nil {
		t.Fatal(err)
	}

	seeded := seedRemote(t, mem, "sp", "noop1", testPath, base)

	st := newTestStaging(t, 1<<20)
	s, _ := st.Open("sp", "noop1", testPath, cbs, cbs)
	res, err := c.Commit(context.Background(), s)
	if err != nil {
		t.Fatal(err)
	}
	if res.Manifest.Version != seeded.Version {
		t.Errorf("version bumped on no-op commit: %d → %d",
			seeded.Version, res.Manifest.Version)
	}
	if len(res.Superseded) != 0 {
		t.Errorf("superseded on no-op: %v", res.Superseded)
	}
}

// conflictBackend runs a one-shot hook after the first successful Put of the
// target manifest key — simulating another writer landing between our PUT and
// our confirmation read.
type conflictBackend struct {
	*store.Memory
	hook     func()
	once     sync.Once
	manifest string // key that arms the hook
}

func (c *conflictBackend) Put(ctx context.Context, key string, r io.Reader, size int64) error {
	err := c.Memory.Put(ctx, key, r, size)
	if err == nil && c.hook != nil && key == c.manifest {
		c.once.Do(c.hook)
	}
	return err
}

func TestCommitCASConflictRebases(t *testing.T) {
	base := [][]byte{
		blockPayload(t, 10, int(cbs)),
		blockPayload(t, 20, int(cbs)),
	}
	mem := store.NewMemory()

	competitorBlock := blockPayload(t, 77, int(cbs))
	cb := &conflictBackend{Memory: mem, manifest: proto.ManifestKey("sp", "cas1")}
	cb.hook = func() {
		// Landed right after our v2 PUT: competitor commits v3 touching only
		// block 1's slot with different content.
		sum := sha256.Sum256(competitorBlock)
		ck := hex.EncodeToString(sum[:])
		if err := mem.Put(context.Background(), proto.BlockKey("sp", ck),
			bytes.NewReader(competitorBlock), int64(len(competitorBlock))); err != nil {
			t.Errorf("competitor block put: %v", err)
			return
		}
		m := &proto.Manifest{
			Version:   3,
			FileUUID:  "cas1",
			Space:     "sp",
			Path:      testPath,
			Size:      2 * cbs,
			BlockSize: cbs,
			MtimeUnix: time.Now().Unix(),
			Blocks: []proto.Block{
				{Idx: 0, Key: payloadKey(base[0]), Len: cbs},
				{Idx: 1, Key: ck, Len: cbs},
			},
		}
		var buf bytes.Buffer
		if err := m.Encode(&buf); err != nil {
			t.Errorf("competitor encode: %v", err)
			return
		}
		if err := mem.Put(context.Background(), proto.ManifestKey("sp", "cas1"),
			bytes.NewReader(buf.Bytes()), int64(buf.Len())); err != nil {
			t.Errorf("competitor put: %v", err)
		}
	}

	f, err := NewFlusher(cb, 2, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	gc := NewGC(cb, 0, nil)
	defer gc.Close()
	c, err := NewCommitter(cb, f, gc)
	if err != nil {
		t.Fatal(err)
	}

	seedRemote(t, mem, "sp", "cas1", testPath, base)

	st := newTestStaging(t, 1<<20)
	s, _ := st.Open("sp", "cas1", testPath, cbs, int64(2*cbs))
	ours := blockPayload(t, 55, int(cbs))
	if _, err := s.WriteAt(ours, cbs); err != nil {
		t.Fatal(err)
	}

	res, err := c.Commit(context.Background(), s)
	if err != nil {
		t.Fatalf("commit after conflict: %v", err)
	}
	if res.Manifest.Version != 4 {
		t.Fatalf("final version = %d, want 4 (rebased over competitor v3)", res.Manifest.Version)
	}
	// Last-writer-wins at file level: our staged block wins its slot, the
	// competitor's untouched block 0 survives.
	sum := sha256.Sum256(ours)
	if res.Manifest.Blocks[1].Key != hex.EncodeToString(sum[:]) {
		t.Error("our staged block lost the rebase")
	}
	if res.Manifest.Blocks[0].Key != payloadKey(base[0]) {
		t.Error("untouched block 0 changed during rebase")
	}
	got := readAllBlocks(t, cb, "sp", res.Manifest)
	want := append(append([]byte{}, base[0]...), ours...)
	if !bytes.Equal(got, want) {
		t.Error("post-rebase content mismatch")
	}
}

// payloadKey is the content key a block payload hashes to.
func payloadKey(payload []byte) string {
	sum := sha256.Sum256(payload)
	return hex.EncodeToString(sum[:])
}

// --- GC safety valves ---

type mapRefs struct {
	mu sync.Mutex
	m  map[string]bool
}

func (r *mapRefs) Referenced(k string) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.m[k]
}

func TestGCRetainsReferencedBlocks(t *testing.T) {
	shared := blockPayload(t, 42, int(cbs))
	zsum := sha256.Sum256(shared)
	zkey := hex.EncodeToString(zsum[:])

	st := newTestStaging(t, 1<<20)
	refs := &mapRefs{m: map[string]bool{zkey: true}}
	c, _, gc, mem := newTestCommitter(t, 10*time.Millisecond, refs)
	defer gc.Close()

	// Two files share block content Z.
	other := blockPayload(t, 43, int(cbs))
	seedRemote(t, mem, "sp", "refb", "media/refb.bin", [][]byte{shared})
	seedRemote(t, mem, "sp", "refa", "media/refa.bin", [][]byte{shared, other})

	s, _ := st.Open("sp", "refa", "media/refa.bin", cbs, 2*cbs)
	repl := blockPayload(t, 44, int(cbs))
	if _, err := s.WriteAt(repl, 0); err != nil {
		t.Fatal(err)
	}
	res, err := c.Commit(context.Background(), s)
	if err != nil {
		t.Fatal(err)
	}
	if len(res.Superseded) != 1 || res.Superseded[0] != zkey {
		t.Fatalf("superseded = %v, want [Z]", res.Superseded)
	}
	time.Sleep(50 * time.Millisecond)
	if _, err := mem.Stat(context.Background(), proto.BlockKey("sp", zkey)); err != nil {
		t.Fatal("referenced block was deleted despite RefChecker")
	}

	// File B stops referencing Z; a fresh GC round may now collect it.
	refs.mu.Lock()
	delete(refs.m, zkey)
	refs.mu.Unlock()
	gc.Enqueue("sp", []string{zkey})
	waitGone(t, mem, "sp", zkey)
}

// TestGCCollectsAfterStaleSpaceRefs is the Finder-unlink regression: a warm
// SpaceRefs snapshot still lists the deleted file's blocks, grace is short
// (so due fires before the TTL would expire), and GC must still delete after
// Enqueue invalidates the cache — previously candidates were dropped forever.
func TestGCCollectsAfterStaleSpaceRefs(t *testing.T) {
	payload := blockPayload(t, 7, int(cbs))
	sum := sha256.Sum256(payload)
	key := hex.EncodeToString(sum[:])

	mem := store.NewMemory()
	seedRemote(t, mem, "sp", "victim", "media/victim.bin", [][]byte{payload})

	refs := NewSpaceRefs(mem, "sp", time.Hour) // long TTL ⇒ stale without Invalidate
	if !refs.Referenced(key) {
		t.Fatal("expected key referenced before unlink")
	}

	// Unlink: drop the manifest the way removeFile does, then enqueue blocks.
	if err := mem.Delete(context.Background(), proto.ManifestKey("sp", "victim")); err != nil {
		t.Fatal(err)
	}
	gc := NewGC(mem, 5*time.Millisecond, refs)
	defer gc.Close()
	gc.Enqueue("sp", []string{key})
	waitGone(t, mem, "sp", key)
}

func TestCommitFreezesViewAgainstConcurrentWrites(t *testing.T) {
	mem := store.NewMemory()
	rec := newRecording(mem)
	rec.gate = make(chan struct{})
	rec.gateArmed.Store(true)

	f, err := NewFlusher(rec, 2, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	gc := NewGC(mem, 0, nil)
	defer gc.Close()
	c, err := NewCommitter(rec, f, gc)
	if err != nil {
		t.Fatal(err)
	}

	st := newTestStaging(t, 1<<22)
	s, _ := st.Open("sp", "frozen1", testPath, cbs, 0)
	first := blockPayload(t, 9, int(cbs))
	if _, err := s.WriteAt(first, 0); err != nil {
		t.Fatal(err)
	}

	done := make(chan *CommitResult, 1)
	errCh := make(chan error, 1)
	go func() {
		res, cerr := c.Commit(context.Background(), s)
		if cerr != nil {
			errCh <- cerr
			return
		}
		done <- res
	}()

	// Wait until the commit is parked inside PutBlock, then extend the file.
	time.Sleep(50 * time.Millisecond)
	extra := blockPayload(t, 8, 100)
	if _, err := s.WriteAt(extra, cbs); err != nil {
		t.Fatal(err)
	}
	close(rec.gate) // let the commit proceed

	select {
	case <-done:
	case err := <-errCh:
		t.Fatalf("commit: %v", err)
	case <-time.After(5 * time.Second):
		t.Fatal("commit deadlocked")
	}

	man := fetchRemote(t, mem, "sp", "frozen1")
	if man.Size != cbs {
		t.Fatalf("manifest size %d, want frozen %d (writes after freeze belong to the next commit)",
			man.Size, cbs)
	}
	if len(man.Blocks) != 1 {
		t.Fatalf("blocks = %d, want 1", len(man.Blocks))
	}
	// The follow-up commit picks up the concurrent extension.
	if _, err := c.Commit(context.Background(), s); err != nil {
		t.Fatal(err)
	}
	man2 := fetchRemote(t, mem, "sp", "frozen1")
	if man2.Size != cbs+100 || len(man2.Blocks) != 2 {
		t.Fatalf("second commit: size=%d blocks=%d, want %d/2",
			man2.Size, len(man2.Blocks), cbs+100)
	}
}

func TestCommitEmptyNewFile(t *testing.T) {
	st := newTestStaging(t, 1<<20)
	s, _ := st.Open("sp", "empty1", testPath, cbs, 0)
	c, _, _, mem := newTestCommitter(t, 0, nil)
	res, err := c.Commit(context.Background(), s)
	if err != nil {
		t.Fatal(err)
	}
	if res.Manifest.Version != 1 || res.Manifest.Size != 0 || len(res.Manifest.Blocks) != 0 {
		t.Fatalf("empty-file manifest = v%d size %d blocks %d",
			res.Manifest.Version, res.Manifest.Size, len(res.Manifest.Blocks))
	}
	_ = fetchRemote(t, mem, "sp", "empty1") // decodes + validates remotely stored doc
}

// A file is emptied and written anew while a block of the old content is being uploaded.
// The upload must not count for the new bytes.
func TestOldUploadIsNotTheNewBlock(t *testing.T) {
	rec := newRecording(store.NewMemory())
	rec.gate = make(chan struct{})
	rec.gateArmed.Store(true)
	f, err := NewFlusher(rec, 2, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	gc := NewGC(rec, time.Hour, nil)
	defer gc.Close()
	c, err := NewCommitter(rec, f, gc)
	if err != nil {
		t.Fatal(err)
	}
	s, _ := newTestStaging(t, 1<<22).Open("sp", "again", testPath, cbs, 0)
	if _, err := s.WriteAt(blockPayload(t, 1, int(cbs)), 0); err != nil {
		t.Fatal(err)
	}
	if err := f.Submit(s, 0); err != nil {
		t.Fatal(err)
	}
	for f.Stats().InFlightMax == 0 {
		time.Sleep(time.Millisecond)
	}
	time.Sleep(20 * time.Millisecond) // it has the old bytes now
	if err := s.Truncate(0); err != nil {
		t.Fatal(err)
	}
	want := blockPayload(t, 2, int(cbs))
	if _, err := s.WriteAt(want, 0); err != nil {
		t.Fatal(err)
	}
	rec.gateArmed.Store(false)
	close(rec.gate)
	if err := f.WaitIdle(t.Context()); err != nil {
		t.Fatal(err)
	}
	if _, err := c.Commit(t.Context(), s); err != nil {
		t.Fatal(err)
	}
	if got := readAllBlocks(t, rec, "sp", fetchRemote(t, rec, "sp", "again")); !bytes.Equal(got, want) {
		t.Error("the bucket has the old content")
	}
}
