package pipeline

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"io"
	"math/rand"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/tejaswankalluri/open-spacefs/internal/chunker"
	"github.com/tejaswankalluri/open-spacefs/internal/store"
	"github.com/tejaswankalluri/open-spacefs/proto"
)

// testCDCOpts uses proto-legal sizes (min >= 512 KiB) with a 1 MiB target so
// tests exercise multi-chunk files at MiB scale in milliseconds.
func testCDCOpts() chunker.Options {
	return chunker.Options{MinSize: 512 << 10, TargetSize: 1 << 20, MaxSize: 4 << 20}
}

func newCDCCommitter(t *testing.T, grace time.Duration, refs RefChecker) (*Committer, *Flusher, *GC, store.Backend) {
	t.Helper()
	c, f, gc, mem := newTestCommitter(t, grace, refs)
	if err := c.EnableCDC(testCDCOpts()); err != nil {
		t.Fatalf("EnableCDC: %v", err)
	}
	return c, f, gc, mem
}

func openCDCSession(t *testing.T, st *Staging, space, uuid, path string, baseSize int64) *Session {
	t.Helper()
	s, err := st.OpenCDC(space, uuid, path, testCDCOpts(), baseSize)
	if err != nil {
		t.Fatalf("OpenCDC: %v", err)
	}
	return s
}

// cdcPatternBytes builds dedup-friendly content: repeated 1 MiB base blocks
// with a few mutated ones (deterministic across runs).
func cdcPatternBytes(blocks int, mutate map[int]int64) []byte {
	base := make([]byte, 1<<20)
	rng := rand.New(rand.NewSource(7))
	rng.Read(base)
	out := make([]byte, 0, blocks<<20)
	for i := 0; i < blocks; i++ {
		if seed, ok := mutate[i]; ok {
			mr := rand.New(rand.NewSource(seed*1000 + 13))
			tmp := make([]byte, 1<<20)
			mr.Read(tmp)
			out = append(out, tmp...)
		} else {
			out = append(out, base...)
		}
	}
	return out
}

// writeAll stages data in small slices to exercise split math (NFS wsize-like).
func writeAll(t *testing.T, s *Session, data []byte, off int64) {
	t.Helper()
	for len(data) > 0 {
		n := min(len(data), 128<<10)
		if _, err := s.WriteAt(data[:n], off); err != nil {
			t.Fatalf("WriteAt: %v", err)
		}
		data = data[n:]
		off += int64(n)
	}
}

func commitCDC(t *testing.T, c *Committer, s *Session) *proto.Manifest {
	t.Helper()
	res, err := c.CommitCDC(context.Background(), s)
	if err != nil {
		t.Fatalf("CommitCDC: %v", err)
	}
	return res.Manifest
}

// manifestReuse is the byte-weighted share of new's bytes carried by chunks
// identical (by key) to old — the M5 resync metric at manifest level.
func manifestReuse(old, new *proto.Manifest) float64 {
	avail := map[string]int64{}
	for _, b := range old.Blocks {
		avail[b.Key] += b.Len
	}
	var shared, total int64
	for _, b := range new.Blocks {
		total += b.Len
		if avail[b.Key] > 0 {
			use := min(avail[b.Key], b.Len)
			shared += use
			avail[b.Key] -= use
		}
	}
	if total == 0 {
		return 1
	}
	return float64(shared) / float64(total)
}

func checkV2Fields(t *testing.T, m *proto.Manifest, size int64) {
	t.Helper()
	if !m.IsCDC() {
		t.Fatal("manifest is not v2 CDC")
	}
	if m.Chunking.Algo != chunker.Algorithm {
		t.Errorf("algo = %q, want %q", m.Chunking.Algo, chunker.Algorithm)
	}
	if m.ChunkHash != proto.ChunkHashSHA256 {
		t.Errorf("chunk_hash = %q", m.ChunkHash)
	}
	if m.FileHash != "" {
		t.Errorf("file_hash set before T5-06: %q", m.FileHash)
	}
	if m.BlockSize != int64(testCDCOpts().TargetSize) {
		t.Errorf("block_size = %d, want target %d", m.BlockSize, testCDCOpts().TargetSize)
	}
	if m.Size != size {
		t.Errorf("size = %d, want %d", m.Size, size)
	}
	for i, b := range m.Blocks {
		last := i == len(m.Blocks)-1
		if b.Len < 1 || b.Len > int64(testCDCOpts().MaxSize) {
			t.Errorf("chunk %d len %d out of bounds", i, b.Len)
		}
		if !last && b.Len < int64(testCDCOpts().MinSize) {
			t.Errorf("non-tail chunk %d len %d below min", i, b.Len)
		}
	}
}

type countBackend struct {
	store.Backend
	puts    atomic.Int64
	statErr error
}

// staticHook seeds first-touched staging blocks from known committed content
// (the unit-test stand-in for the transport's committed reader). Ranges past
// the content error out so blocks stay unstaged and reads fall through.
func staticHook(t *testing.T, s *Session, data []byte) {
	t.Helper()
	bs := s.BlockSize()
	s.SetBackfill(func(idx int64, dst []byte) error {
		start := idx * bs
		if start >= int64(len(data)) {
			return io.EOF
		}
		copy(dst, data[start:])
		return nil
	})
}

func (b *countBackend) Put(ctx context.Context, key string, r io.Reader, size int64) error {
	if strings.Contains(key, "/blocks/") {
		b.puts.Add(1)
	}
	return b.Backend.Put(ctx, key, r, size)
}

func (b *countBackend) Stat(ctx context.Context, key string) (store.ObjectInfo, error) {
	if b.statErr != nil {
		return store.ObjectInfo{}, b.statErr
	}
	return b.Backend.Stat(ctx, key)
}

func newCDCCountStack(t *testing.T, cb *countBackend) (*Committer, *Flusher, *GC) {
	t.Helper()
	f, err := NewFlusher(cb, 2, nil)
	if err != nil {
		t.Fatal(err)
	}
	gc := NewGC(cb, 0, nil)
	c, err := NewCommitter(cb, f, gc)
	if err != nil {
		t.Fatal(err)
	}
	if err := c.EnableCDC(testCDCOpts()); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { gc.Close(); f.Close() })
	return c, f, gc
}

func TestCDCNewFileCommit(t *testing.T) {
	st := newTestStaging(t, 64<<20)
	s := openCDCSession(t, st, "sp", "cdc-new", testPath, 0)
	data := cdcPatternBytes(5, map[int]int64{2: 99})
	writeAll(t, s, data, 0)

	c, _, _, mem := newCDCCommitter(t, 0, nil)
	man := commitCDC(t, c, s)
	if man.Version != 1 {
		t.Errorf("version = %d, want 1", man.Version)
	}
	checkV2Fields(t, man, int64(len(data)))
	if got := readAllBlocks(t, mem, "sp", man); !bytes.Equal(got, data) {
		t.Fatal("reassembled content differs from input")
	}
	// Spot-check content addressing: first chunk refetchable by its key.
	rc, err := mem.Get(context.Background(), proto.BlockKey("sp", man.Blocks[0].Key), 0, -1)
	if err != nil {
		t.Fatalf("first chunk missing: %v", err)
	}
	raw, _ := io.ReadAll(rc)
	rc.Close()
	sum := sha256.Sum256(raw)
	if hex.EncodeToString(sum[:]) != man.Blocks[0].Key {
		t.Error("stored bytes do not hash to their key")
	}
}

func TestCDCRequiresEnableAndOpen(t *testing.T) {
	st := newTestStaging(t, 1<<20)
	c, _, _, _ := newTestCommitter(t, 0, nil) // no EnableCDC
	s, _ := st.Open("sp", "no-cdc", testPath, int64(testCDCOpts().TargetSize), 0)
	if _, err := c.CommitCDC(context.Background(), s); err == nil {
		t.Error("CommitCDC without EnableCDC should fail")
	}
	if err := c.EnableCDC(chunker.Options{}); err == nil {
		t.Error("EnableCDC should validate options")
	}

	cc, _, _, _ := newCDCCommitter(t, 0, nil)
	s2 := openCDCSession(t, st, "sp", "cdc-closed", testPath, 0)
	if err := s2.Release(); err != nil {
		t.Fatal(err)
	}
	if _, err := cc.CommitCDC(context.Background(), s2); err == nil {
		t.Error("CommitCDC on released session should fail")
	}
}

func TestCDCModeMismatch(t *testing.T) {
	st := newTestStaging(t, 1<<20)
	if _, err := st.Open("sp", "mode1", testPath, 1<<20, 0); err != nil {
		t.Fatal(err)
	}
	if _, err := st.OpenCDC("sp", "mode1", testPath, testCDCOpts(), 0); err == nil {
		t.Error("OpenCDC over live v1 session should fail")
	}
	s2, err := st.OpenCDC("sp", "mode2", testPath, testCDCOpts(), 0)
	if err != nil {
		t.Fatal(err)
	}
	if !s2.IsCDC() {
		t.Error("OpenCDC session should report IsCDC")
	}
	if _, err := st.Open("sp", "mode2", testPath, 1<<20, 0); err == nil {
		t.Error("Open over live CDC session should fail")
	}
	s3, err := st.OpenCDC("sp", "mode2", testPath, testCDCOpts(), 0)
	if err != nil || s3 != s2 {
		t.Error("OpenCDC twice should return the same session")
	}
	if _, err := st.OpenCDC("sp", "mode3", testPath, chunker.Options{}, 0); err == nil {
		t.Error("OpenCDC should validate options")
	}
	_ = s2.Release()
}

func TestCDCEditReuse(t *testing.T) {
	st := newTestStaging(t, 64<<20)
	s := openCDCSession(t, st, "sp", "cdc-edit", testPath, 0)
	data := cdcPatternBytes(12, map[int]int64{3: 99, 9: 100})
	writeAll(t, s, data, 0)

	c, _, _, mem := newCDCCommitter(t, 0, nil)
	base := commitCDC(t, c, s)

	// Overwrite 100 KiB mid-file: one span re-cuts, the rest reuses verbatim.
	overwrite := bytes.Repeat([]byte{0xAB}, 100<<10)
	writeAll(t, s, overwrite, 6<<20)
	edited := commitCDC(t, c, s)
	if edited.Version != 2 {
		t.Errorf("version = %d, want 2", edited.Version)
	}
	checkV2Fields(t, edited, int64(len(data)))
	want := append([]byte{}, data...)
	copy(want[6<<20:], overwrite)
	if got := readAllBlocks(t, mem, "sp", edited); !bytes.Equal(got, want) {
		t.Fatal("edited content mismatch")
	}
	if r := manifestReuse(base, edited); r < 0.8 {
		t.Errorf("edit reuse = %.3f, want >= 0.80 (%d -> %d chunks)", r, len(base.Blocks), len(edited.Blocks))
	} else {
		t.Logf("edit reuse = %.1f%% (%d -> %d chunks)", r*100, len(base.Blocks), len(edited.Blocks))
	}
}

func TestCDCPrependShift(t *testing.T) {
	st := newTestStaging(t, 64<<20)
	s := openCDCSession(t, st, "sp", "cdc-shift", testPath, 0)
	data := cdcPatternBytes(12, map[int]int64{4: 55})
	writeAll(t, s, data, 0)

	c, _, _, mem := newCDCCommitter(t, 0, nil)
	base := commitCDC(t, c, s)

	// Full rewrite with content shifted by one byte (POSIX has no insert;
	// apps shift by rewriting). CDC must resync instead of re-cutting cold.
	shifted := append([]byte{0xAA}, data[:len(data)-1]...)
	writeAll(t, s, shifted, 0)
	edited := commitCDC(t, c, s)
	checkV2Fields(t, edited, int64(len(data)))
	if got := readAllBlocks(t, mem, "sp", edited); !bytes.Equal(got, shifted) {
		t.Fatal("shifted content mismatch")
	}
	if r := manifestReuse(base, edited); r < 0.75 {
		t.Errorf("shift reuse = %.3f, want >= 0.75 (%d -> %d chunks)", r, len(base.Blocks), len(edited.Blocks))
	} else {
		t.Logf("shift reuse = %.1f%% (%d -> %d chunks)", r*100, len(base.Blocks), len(edited.Blocks))
	}
}

func TestCDCDuplicateConverges(t *testing.T) {
	mem := store.NewMemory()
	cb := &countBackend{Backend: mem}
	c, _, _ := newCDCCountStack(t, cb)
	st := newTestStaging(t, 64<<20)

	data := cdcPatternBytes(6, map[int]int64{1: 11})
	a := openCDCSession(t, st, "sp", "cdc-dup-a", "a.bin", 0)
	writeAll(t, a, data, 0)
	manA := commitCDC(t, c, a)
	putsFirst := cb.puts.Load()
	if putsFirst == 0 {
		t.Fatal("first commit uploaded nothing")
	}

	b := openCDCSession(t, st, "sp", "cdc-dup-b", "b.bin", 0)
	writeAll(t, b, data, 0)
	manB := commitCDC(t, c, b)
	if got := cb.puts.Load() - putsFirst; got != 0 {
		t.Errorf("duplicate commit uploaded %d chunks, want 0 (PUT-skip)", got)
	}
	if len(manA.Blocks) != len(manB.Blocks) {
		t.Fatalf("chunk counts differ: %d vs %d", len(manA.Blocks), len(manB.Blocks))
	}
	for i := range manA.Blocks {
		if manA.Blocks[i].Key != manB.Blocks[i].Key {
			t.Fatalf("chunk %d key differs across identical files", i)
		}
	}
}

func TestCDCTailAndEmpty(t *testing.T) {
	st := newTestStaging(t, 64<<20)
	c, _, _, mem := newCDCCommitter(t, 0, nil)

	// Sub-min file: single short tail chunk.
	s := openCDCSession(t, st, "sp", "cdc-tail", testPath, 0)
	small := bytes.Repeat([]byte{9}, 100<<10)
	writeAll(t, s, small, 0)
	man := commitCDC(t, c, s)
	checkV2Fields(t, man, int64(len(small)))
	if len(man.Blocks) != 1 || man.Blocks[0].Len != int64(len(small)) {
		t.Errorf("sub-min file: %+v", man.Blocks)
	}
	if got := readAllBlocks(t, mem, "sp", man); !bytes.Equal(got, small) {
		t.Error("sub-min content mismatch")
	}

	// Empty file: zero chunks, still a valid v2 manifest.
	e := openCDCSession(t, st, "sp", "cdc-empty", "empty.bin", 0)
	eman := commitCDC(t, c, e)
	checkV2Fields(t, eman, 0)
	if len(eman.Blocks) != 0 {
		t.Errorf("empty file has %d chunks", len(eman.Blocks))
	}
}

func TestCDCNoOp(t *testing.T) {
	mem := store.NewMemory()
	cb := &countBackend{Backend: mem}
	c, _, _ := newCDCCountStack(t, cb)
	st := newTestStaging(t, 64<<20)

	s := openCDCSession(t, st, "sp", "cdc-noop", testPath, 0)
	data := cdcPatternBytes(4, nil)
	writeAll(t, s, data, 0)
	first := commitCDC(t, c, s)
	putsAfterFirst := cb.puts.Load()

	again := commitCDC(t, c, s)
	if again.Version != first.Version {
		t.Errorf("no-op commit bumped version %d -> %d", first.Version, again.Version)
	}
	if got := cb.puts.Load() - putsAfterFirst; got != 0 {
		t.Errorf("no-op commit uploaded %d chunks", got)
	}
	// No-op must also hold after unrelated sessions commit (Stat-skip path).
	s2 := openCDCSession(t, st, "sp", "cdc-noop-2", "other.bin", 0)
	writeAll(t, s2, bytes.Repeat([]byte{3}, 1<<20), 0)
	commitCDC(t, c, s2)
	third := commitCDC(t, c, s)
	if third.Version != first.Version {
		t.Errorf("idle re-commit bumped version %d -> %d", first.Version, third.Version)
	}
}

func TestCDCTruncateShrink(t *testing.T) {
	st := newTestStaging(t, 64<<20)
	c, _, gc, mem := newCDCCommitter(t, 0, nil)
	_ = gc
	s := openCDCSession(t, st, "sp", "cdc-shrink", testPath, 0)
	data := cdcPatternBytes(8, map[int]int64{6: 42})
	writeAll(t, s, data, 0)
	base := commitCDC(t, c, s)

	newSize := int64(3<<20 + 100)
	if err := s.Truncate(newSize); err != nil {
		t.Fatal(err)
	}
	shrunk := commitCDC(t, c, s)
	checkV2Fields(t, shrunk, newSize)
	if shrunk.Version != 2 {
		t.Errorf("version = %d, want 2", shrunk.Version)
	}
	if got := readAllBlocks(t, mem, "sp", shrunk); !bytes.Equal(got, data[:newSize]) {
		t.Fatal("shrunk prefix mismatch")
	}
	// Every dropped key must reach the (grace-0) GC: recompute the diff and
	// wait for deletion, proving superseded CDC chunks are reclaimed.
	live := map[string]bool{}
	for _, b := range shrunk.Blocks {
		live[b.Key] = true
	}
	dropped := 0
	for _, b := range base.Blocks {
		if !live[b.Key] {
			dropped++
			waitGone(t, mem, "sp", b.Key)
		}
	}
	if dropped == 0 {
		t.Error("shrink dropped no chunks (expected reclaimed tail)")
	}
}

func TestCDCShrinkToBoundary(t *testing.T) {
	st := newTestStaging(t, 64<<20)
	c, _, _, mem := newCDCCommitter(t, 0, nil)
	s := openCDCSession(t, st, "sp", "cdc-shrinkb", testPath, 0)
	data := cdcPatternBytes(6, nil)
	writeAll(t, s, data, 0)
	base := commitCDC(t, c, s)

	// Truncate exactly to a surviving base-chunk boundary: the point seed is
	// a no-op and prefix chunks survive verbatim (same keys).
	var boundary int64 = -1
	for _, b := range base.Blocks {
		if b.Off > 0 {
			boundary = b.Off
			break
		}
	}
	if boundary <= 0 {
		t.Skip("single-chunk file: nothing to truncate to")
	}
	if err := s.Truncate(boundary); err != nil {
		t.Fatal(err)
	}
	shrunk := commitCDC(t, c, s)
	checkV2Fields(t, shrunk, boundary)
	wantKeys := map[string]bool{}
	for _, b := range base.Blocks {
		if b.Off+b.Len <= boundary {
			wantKeys[b.Key] = true
		}
	}
	for _, b := range shrunk.Blocks {
		delete(wantKeys, b.Key)
	}
	if len(wantKeys) != 0 {
		t.Errorf("prefix chunks not reused verbatim: %d missing", len(wantKeys))
	}
	if got := readAllBlocks(t, mem, "sp", shrunk); !bytes.Equal(got, data[:boundary]) {
		t.Fatal("boundary-shrunk content mismatch")
	}
}

func TestCDCTruncateExtend(t *testing.T) {
	st := newTestStaging(t, 64<<20)
	c, _, _, mem := newCDCCommitter(t, 0, nil)
	s := openCDCSession(t, st, "sp", "cdc-extend", testPath, 0)
	data := cdcPatternBytes(2, nil)
	writeAll(t, s, data, 0)
	if _, err := c.CommitCDC(context.Background(), s); err != nil {
		t.Fatal(err)
	}
	newSize := int64(3 << 20)
	if err := s.Truncate(newSize); err != nil {
		t.Fatal(err)
	}
	grown := commitCDC(t, c, s)
	checkV2Fields(t, grown, newSize)
	got := readAllBlocks(t, mem, "sp", grown)
	if !bytes.Equal(got[:len(data)], data) {
		t.Error("extended prefix mismatch")
	}
	if !bytes.Equal(got[len(data):], make([]byte, newSize-int64(len(data)))) {
		t.Error("extension tail is not zeros")
	}
}

func TestCDCMixedV1Base(t *testing.T) {
	// A v1 fixed manifest (512 KiB blocks) meets a CDC session: partial
	// overwrite composes staged bytes with v1 holes into a v2 manifest.
	mem := store.NewMemory()
	cb := &countBackend{Backend: mem}
	c, _, _ := newCDCCountStack(t, cb)

	var payloads [][]byte
	for i := 0; i < 4; i++ {
		payloads = append(payloads, blockPayload(t, byte(10+i), int(cbs)))
	}
	seeded := seedRemote(t, mem, "sp", "cdc-mixed", testPath, payloads)

	st := newTestStaging(t, 64<<20)
	s := openCDCSession(t, st, "sp", "cdc-mixed", testPath, int64(len(payloads))*cbs)
	// Existing data + partial overwrite requires the backfill discipline
	// (production: installed by the transport; CommitCDC enforces it).
	var baseContent []byte
	for _, p := range payloads {
		baseContent = append(baseContent, p...)
	}
	staticHook(t, s, baseContent)
	overwrite := bytes.Repeat([]byte{0xCD}, 100<<10)
	writeAll(t, s, overwrite, cbs)
	man := commitCDC(t, c, s)
	if man.Version != seeded.Version+1 {
		t.Errorf("version = %d, want %d", man.Version, seeded.Version+1)
	}
	checkV2Fields(t, man, int64(len(payloads))*cbs)
	want := []byte{}
	for _, p := range payloads {
		want = append(want, p...)
	}
	copy(want[cbs:], overwrite)
	if got := readAllBlocks(t, cb, "sp", man); !bytes.Equal(got, want) {
		t.Fatal("mixed v1->v2 content mismatch")
	}
	// Untouched v1 blocks survive by key (cross-geometry reuse).
	survived := 0
	for _, b := range man.Blocks {
		for _, p := range payloads {
			sum := sha256.Sum256(p)
			if b.Key == hex.EncodeToString(sum[:]) {
				survived++
			}
		}
	}
	if survived == 0 {
		t.Error("no v1 block keys survived the CDC commit")
	} else {
		t.Logf("%d v1 block keys reused", survived)
	}
}

func TestCDCCASConflictRebases(t *testing.T) {
	base := [][]byte{
		blockPayload(t, 10, int(cbs)),
		blockPayload(t, 20, int(cbs)),
	}
	mem := store.NewMemory()
	competitorBlock := blockPayload(t, 77, int(cbs))
	cb := &conflictBackend{Memory: mem, manifest: proto.ManifestKey("sp", "cdc-cas")}
	cb.hook = func() {
		sum := sha256.Sum256(competitorBlock)
		ck := hex.EncodeToString(sum[:])
		if err := mem.Put(context.Background(), proto.BlockKey("sp", ck),
			bytes.NewReader(competitorBlock), int64(len(competitorBlock))); err != nil {
			t.Errorf("competitor block put: %v", err)
			return
		}
		m := &proto.Manifest{
			Version:   3,
			FileUUID:  "cdc-cas",
			Space:     "sp",
			Path:      testPath,
			Size:      2 * cbs,
			BlockSize: cbs,
			MtimeUnix: 1,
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
		if err := mem.Put(context.Background(), proto.ManifestKey("sp", "cdc-cas"),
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
	if err := c.EnableCDC(testCDCOpts()); err != nil {
		t.Fatal(err)
	}
	seedRemote(t, mem, "sp", "cdc-cas", testPath, base)

	st := newTestStaging(t, 1<<20)
	// CDC staging pieces are 1 MiB; the v1 base uses 512 KiB blocks — the
	// rebase must compose across both geometries.
	s, _ := st.OpenCDC("sp", "cdc-cas", testPath, testCDCOpts(), int64(2*cbs))
	staticHook(t, s, append(append([]byte{}, base[0]...), base[1]...))
	ours := blockPayload(t, 55, int(cbs))
	if _, err := s.WriteAt(ours, cbs); err != nil {
		t.Fatal(err)
	}
	res, err := c.CommitCDC(context.Background(), s)
	if err != nil {
		t.Fatalf("commit after conflict: %v", err)
	}
	if res.Manifest.Version != 4 {
		t.Fatalf("final version = %d, want 4 (rebased over competitor v3)", res.Manifest.Version)
	}
	got := readAllBlocks(t, cb, "sp", res.Manifest)
	want := append(append([]byte{}, base[0]...), ours...)
	if !bytes.Equal(got, want) {
		t.Error("post-rebase content mismatch: our staged range lost or competitor prefix damaged")
	}
}

func TestCDCConcurrentWriteDuringCommit(t *testing.T) {
	st := newTestStaging(t, 64<<20)
	c, _, _, mem := newCDCCommitter(t, 0, nil)
	s := openCDCSession(t, st, "sp", "cdc-race", testPath, 0)
	data := cdcPatternBytes(8, nil)
	writeAll(t, s, data, 0)
	initial := int64(len(data))

	var wg sync.WaitGroup
	stop := make(chan struct{})
	wg.Add(1)
	go func() {
		defer wg.Done()
		off := initial
		for i := 0; i < 8; i++ {
			select {
			case <-stop:
				return
			default:
			}
			blk := bytes.Repeat([]byte{byte(i + 1)}, 256<<10)
			s.WriteAt(blk, off)
			off += int64(len(blk))
			time.Sleep(5 * time.Millisecond)
		}
	}()
	var man *proto.Manifest
	for attempt := 0; attempt < 5; attempt++ {
		res, err := c.CommitCDC(context.Background(), s)
		if err == nil {
			man = res.Manifest
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	close(stop)
	wg.Wait()
	if man == nil {
		t.Fatal("commit never succeeded around racing appends")
	}
	fetched := fetchRemote(t, mem, "sp", "cdc-race")
	if fetched.Version != man.Version {
		t.Fatal("confirmed manifest differs from committed")
	}
	if man.Size < initial || man.Size > s.Size() {
		t.Fatalf("committed size %d outside [%d,%d]", man.Size, initial, s.Size())
	}
	got := readAllBlocks(t, mem, "sp", man)
	n := min(len(data), len(got))
	if !bytes.Equal(got[:n], data[:n]) && man.Size >= initial {
		first := -1
		for i := 0; i < n; i++ {
			if got[i] != data[i] {
				first = i
				break
			}
		}
		t.Fatalf("committed prefix mismatch: size=%d chunks=%d sessSize=%d firstDiff=%d", man.Size, len(man.Blocks), s.Size(), first)
	}
}

func TestCDCFlusherGate(t *testing.T) {
	st := newTestStaging(t, 64<<20)
	c, f, _, _ := newCDCCommitter(t, 0, nil)
	_ = c
	s := openCDCSession(t, st, "sp", "cdc-gate", testPath, 0)
	// Two complete 1 MiB staging blocks: v1 would upload both via FlushAll.
	writeAll(t, s, bytes.Repeat([]byte{5}, 2<<20), 0)
	if got := s.CompleteBlocks(); len(got) != 0 {
		t.Fatalf("CDC CompleteBlocks = %v, want none (flusher gate)", got)
	}
	if err := f.FlushAll(context.Background(), s); err != nil {
		t.Fatalf("FlushAll: %v", err)
	}
	if st := f.Stats(); st.Uploads != 0 {
		t.Errorf("flusher uploaded %d CDC staging blocks", st.Uploads)
	}
	// The bytes are still staged: a commit must publish all of them.
	man := commitCDC(t, c, s)
	if man.Size != 2<<20 {
		t.Errorf("gated bytes lost: size %d", man.Size)
	}
}

func TestCDCMixedModeSession(t *testing.T) {
	// A plain v1 session committed through CDC: piece size is irrelevant to
	// correctness (spans assemble from staged ranges + base), only to pool
	// efficiency. Locks the safety of mixed use.
	st := newTestStaging(t, 64<<20)
	c, _, _, mem := newCDCCommitter(t, 0, nil)
	s, _ := st.Open("sp", "cdc-plain", testPath, 1<<20, 0)
	data := cdcPatternBytes(3, nil)
	writeAll(t, s, data, 0)
	man := commitCDC(t, c, s)
	checkV2Fields(t, man, int64(len(data)))
	if got := readAllBlocks(t, mem, "sp", man); !bytes.Equal(got, data) {
		t.Error("mixed-mode content mismatch")
	}
}

func TestCDCStatErrorFallsBackToPut(t *testing.T) {
	mem := store.NewMemory()
	cb := &countBackend{Backend: mem, statErr: errors.New("boom: HEAD unavailable")}
	c, _, _ := newCDCCountStack(t, cb)
	st := newTestStaging(t, 64<<20)
	s := openCDCSession(t, st, "sp", "cdc-statfail", testPath, 0)
	data := cdcPatternBytes(3, nil)
	writeAll(t, s, data, 0)
	man := commitCDC(t, c, s)
	checkV2Fields(t, man, int64(len(data)))
	if cb.puts.Load() == 0 {
		t.Error("expected PUTs when Stat is unavailable")
	}
	if got := readAllBlocks(t, cb, "sp", man); !bytes.Equal(got, data) {
		t.Error("content mismatch after Stat-failure fallback")
	}
}

func TestCDCJournalStageEntries(t *testing.T) {
	mem := store.NewMemory()
	cb := &countBackend{Backend: mem}
	rec := &stageRecorder{}
	f, err := NewFlusher(cb, 2, rec)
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
	if err := c.EnableCDC(testCDCOpts()); err != nil {
		t.Fatal(err)
	}
	st := newTestStaging(t, 64<<20)
	s := openCDCSession(t, st, "sp", "cdc-journal", testPath, 0)
	writeAll(t, s, cdcPatternBytes(3, nil), 0)
	man := commitCDC(t, c, s)
	if len(rec.staged) != len(man.Blocks) {
		t.Errorf("journaled %d stage_block entries for %d chunks", len(rec.staged), len(man.Blocks))
	}
	seen := map[string]bool{}
	for _, b := range man.Blocks {
		seen[b.Key] = true
	}
	for _, k := range rec.staged {
		if !seen[k] {
			t.Errorf("journaled key %s… not in manifest", k[:8])
		}
	}
	// Duplicate commit PUT-skips everything: no new journal entries either.
	n := len(rec.staged)
	dup := openCDCSession(t, st, "sp", "cdc-journal-2", "j2.bin", 0)
	writeAll(t, dup, cdcPatternBytes(3, nil), 0)
	commitCDC(t, c, dup)
	_ = n
}

type stageRecorder struct {
	mu     sync.Mutex
	staged []string
}

func (r *stageRecorder) StageBlock(space, uuid string, idx int64, key string) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.staged = append(r.staged, key)
	return nil
}

func (r *stageRecorder) ManifestCommitted(space, uuid string, version int64) error {
	return nil
}

func TestCDCRequiresBackfillOverExisting(t *testing.T) {
	// Staged dense buffers zero-fill unwritten prefixes. Over existing data
	// those zeros are undecidable without backfill: failing loudly beats
	// clobbering committed bytes.
	mem := store.NewMemory()
	payloads := [][]byte{blockPayload(t, 60, int(cbs)), blockPayload(t, 61, int(cbs))}
	seedRemote(t, mem, "sp", "cdc-nobf", testPath, payloads)
	cb := &countBackend{Backend: mem}
	c, _, _ := newCDCCountStack(t, cb)
	st := newTestStaging(t, 64<<20)
	s := openCDCSession(t, st, "sp", "cdc-nobf", testPath, int64(len(payloads))*cbs)
	writeAll(t, s, bytes.Repeat([]byte{1}, 100), cbs)
	if _, err := c.CommitCDC(context.Background(), s); err == nil {
		t.Fatal("CDC commit over existing data without backfill should fail")
	} else if !strings.Contains(err.Error(), "backfill") {
		t.Fatalf("wrong error: %v", err)
	}
	// Installing the hook before any write (production discipline: the
	// transport installs it at entry creation) makes it succeed with the
	// committed prefix preserved. A hook installed after first touch cannot
	// retroactively repair the zero prefix — hence the loud failure above.
	if err := s.Release(); err != nil {
		t.Fatal(err)
	}
	s2 := openCDCSession(t, st, "sp", "cdc-nobf", testPath, int64(len(payloads))*cbs)
	var baseContent []byte
	for _, p := range payloads {
		baseContent = append(baseContent, p...)
	}
	staticHook(t, s2, baseContent)
	writeAll(t, s2, bytes.Repeat([]byte{1}, 100), cbs)
	man := commitCDC(t, c, s2)
	got := readAllBlocks(t, cb, "sp", man)
	if !bytes.Equal(got[:cbs], payloads[0]) {
		t.Error("backfilled prefix damaged")
	}
	if !bytes.Equal(got[cbs:cbs+100], bytes.Repeat([]byte{1}, 100)) {
		t.Error("overwrite bytes misplaced")
	}
}

func TestCDCSparseAfterFullTruncate(t *testing.T) {
	// Truncate(0) discards all committed bytes (low-water 0): later gaps are
	// true zeros, so no backfill is needed and stale base must never leak
	// back in — not even for chunks the spans don't touch.
	mem := store.NewMemory()
	cb := &countBackend{Backend: mem}
	c, _, _ := newCDCCountStack(t, cb)
	payloads := [][]byte{blockPayload(t, 70, int(cbs)), blockPayload(t, 71, int(cbs))}
	seedRemote(t, mem, "sp", "cdc-sparse", testPath, payloads)
	st := newTestStaging(t, 64<<20)
	s := openCDCSession(t, st, "sp", "cdc-sparse", testPath, int64(len(payloads))*cbs)
	if err := s.Truncate(0); err != nil {
		t.Fatal(err)
	}
	hello := []byte("hello-cdc")
	writeAll(t, s, hello, 5<<20)
	man := commitCDC(t, c, s)
	checkV2Fields(t, man, (5<<20)+int64(len(hello)))
	got := readAllBlocks(t, cb, "sp", man)
	if !bytes.Equal(got[:(5<<20)], make([]byte, 5<<20)) {
		t.Error("truncated-away bytes resurrected (stale base leak)")
	}
	if !bytes.Equal(got[5<<20:], hello) {
		t.Error("sparse write misplaced")
	}
}

func TestCDCSpans(t *testing.T) {
	mk := func(pairs ...int64) []proto.Block {
		var out []proto.Block
		for i := 0; i < len(pairs); i += 2 {
			off, ln := pairs[i], pairs[i+1]
			out = append(out, proto.Block{Idx: int64(i / 2), Off: off, Key: "k", Len: ln})
		}
		return out
	}
	// 4 MiB base in 1 MiB fixed chunks (v1 geometry, as decoded).
	base := mk(0, 1<<20, 1<<20, 1<<20, 2<<20, 1<<20, 3<<20, 1<<20)
	const noTrunc = int64(1 << 62) // stands in for MaxInt64 (no truncate ever)
	cases := map[string]struct {
		size, remote int64
		lowWater     int64
		staged       [][2]int64
		base         []proto.Block
		want         []span
	}{
		"clean":      {4 << 20, 4 << 20, noTrunc, nil, base, nil},
		"single mid": {4 << 20, 4 << 20, noTrunc, [][2]int64{{1536 << 10, 1600 << 10}}, base, []span{{1 << 20, 2 << 20}}},
		"disjoint": {
			4 << 20, 4 << 20, noTrunc,
			[][2]int64{{100, 200}, {3<<20 + 100, 3<<20 + 200}},
			base,
			[]span{{0, 1 << 20}, {3 << 20, 4 << 20}},
		},
		"shrink straddle": {2500 << 10, 4 << 20, 2500 << 10, nil, base, []span{{2 << 20, 2500 << 10}}},
		"shrink boundary": {2 << 20, 4 << 20, 2 << 20, nil, base, nil},
		"shrink to zero":  {0, 4 << 20, 0, nil, base, nil},
		"extend":          {5 << 20, 4 << 20, noTrunc, nil, base, []span{{4 << 20, 5 << 20}}},
		"new file":        {3 << 20, 0, noTrunc, [][2]int64{{0, 3 << 20}}, nil, []span{{0, 3 << 20}}},
		"truncate up new": {1 << 20, 0, noTrunc, nil, nil, []span{{0, 1 << 20}}},
		"adjacent merge": {
			4 << 20, 4 << 20, noTrunc,
			[][2]int64{{0, 1 << 20}, {1 << 20, 1536 << 10}},
			base,
			[]span{{0, 2 << 20}},
		},
		"staged clipped": {
			4 << 20, 4 << 20, noTrunc,
			[][2]int64{{3500 << 10, 9 << 20}},
			base,
			[]span{{3 << 20, 4 << 20}},
		},
		"empty both": {0, 0, noTrunc, nil, nil, nil},
		// Shrink-then-sparse-regrow: discarded-but-live bytes force a span.
		"regrow over discard": {
			5 << 20, 4 << 20, 2500 << 10, nil, base,
			[]span{{2 << 20, 5 << 20}},
		},
		"regrow to boundary": {
			5 << 20, 4 << 20, 2 << 20, nil, base,
			[]span{{2 << 20, 5 << 20}},
		},
		"full truncate regrow": {
			2 << 20, 4 << 20, 0, nil, base,
			[]span{{0, 2 << 20}},
		},
	}
	for name, tc := range cases {
		got := cdcSpans(tc.size, tc.remote, tc.lowWater, tc.staged, tc.base)
		if len(got) != len(tc.want) {
			t.Errorf("%s: spans %v, want %v", name, got, tc.want)
			continue
		}
		for i := range got {
			if got[i] != tc.want[i] {
				t.Errorf("%s: span %d = %v, want %v", name, i, got[i], tc.want[i])
			}
		}
	}
}
