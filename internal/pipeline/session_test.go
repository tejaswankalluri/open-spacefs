package pipeline

import (
	"bytes"
	"errors"
	"io"
	"os"
	"path/filepath"
	"testing"
)

const testBlockSize = 4096

func newTestStaging(t *testing.T, pool int64) *Staging {
	t.Helper()
	st, err := NewStaging(Options{
		Dir:          filepath.Join(t.TempDir(), "staging"),
		RamPoolBytes: pool,
	})
	if err != nil {
		t.Fatalf("NewStaging: %v", err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(st.opts.Dir) })
	return st
}

func mustOpen(t *testing.T, st *Staging, baseSize int64) *Session {
	t.Helper()
	s, err := st.Open("sp", "u1", "u1.bin", testBlockSize, baseSize)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	return s
}

func TestWriteAtSplitsAcrossBlocks(t *testing.T) {
	st := newTestStaging(t, 1<<20)
	s := mustOpen(t, st, 0)

	// One write spanning blocks 0..2 with unaligned start and end. The
	// unwritten head of block 0 is an implicit zero hole (dense buffer).
	payload := make([]byte, testBlockSize+2000)
	for i := range payload {
		payload[i] = byte(i % 251)
	}
	n, err := s.WriteAt(payload, 3000)
	if err != nil || n != int64(len(payload)) {
		t.Fatalf("WriteAt = %d, %v", n, err)
	}
	if got := s.Size(); got != 3000+int64(len(payload)) {
		t.Errorf("Size = %d, want %d", got, 3000+int64(len(payload)))
	}
	dirty := s.DirtyBlocks()
	if len(dirty) != 3 || dirty[0] != 0 || dirty[2] != 2 {
		t.Errorf("DirtyBlocks = %v", dirty)
	}
	if c := s.CompleteBlocks(); len(c) != 2 || c[0] != 0 || c[1] != 1 {
		t.Errorf("CompleteBlocks = %v, want [0 1]", c)
	}

	// Completing the tail block makes everything eligible.
	full := make([]byte, testBlockSize)
	if _, err := s.WriteAt(full, 2*testBlockSize); err != nil {
		t.Fatalf("second WriteAt: %v", err)
	}
	if c := s.CompleteBlocks(); len(c) != 3 {
		t.Errorf("CompleteBlocks = %v, want [0 1 2]", c)
	}
}

func TestReadAtOverlay(t *testing.T) {
	st := newTestStaging(t, 1<<20)
	base := make([]byte, testBlockSize*2) // committed data in blocks 0 and 1
	for i := range base {
		base[i] = 0xAA
	}
	s := mustOpen(t, st, int64(len(base)))

	// Unstaged base range falls through to the committed data.
	buf := make([]byte, 16)
	if _, err := s.ReadAt(buf, 0); !errors.Is(err, ErrNotStaged) {
		t.Fatalf("unstaged base read err=%v, want ErrNotStaged", err)
	}

	// Stage the tail of block 0; the read continues into block 1 only up to
	// the staged prefix, then reports the fall-through.
	staged := []byte{1, 2, 3, 4, 5}
	if _, err := s.WriteAt(staged, testBlockSize-3); err != nil {
		t.Fatal(err)
	}
	out := make([]byte, 10)
	n, err := s.ReadAt(out, testBlockSize-3)
	if n != len(staged) || !errors.Is(err, ErrNotStaged) {
		t.Fatalf("staged-boundary read: n=%d err=%v, want n=5 ErrNotStaged", n, err)
	}
	if !bytes.Equal(out[:n], staged) {
		t.Errorf("staged prefix = %v, want %v", out[:n], staged)
	}

	// Extend past the committed EOF: the new span reads as zeros without
	// anything being staged there.
	if err := s.Truncate(testBlockSize * 3); err != nil {
		t.Fatal(err)
	}
	ext := make([]byte, 32)
	if _, err := s.ReadAt(ext, testBlockSize*3-40); err != nil {
		t.Fatalf("extension read: %v", err)
	}
	if !bytes.Equal(ext, make([]byte, 32)) {
		t.Error("extension read not zero-filled")
	}

	// EOF clamp.
	short := make([]byte, 64)
	n, err = s.ReadAt(short, s.Size()-4)
	if n != 4 || !errors.Is(err, io.EOF) {
		t.Errorf("EOF read: n=%d err=%v, want n=4 io.EOF", n, err)
	}
}

func TestTruncateShrinkAndExtend(t *testing.T) {
	st := newTestStaging(t, 1<<20)
	s := mustOpen(t, st, 0)

	body := bytes.Repeat([]byte{7}, testBlockSize*2)
	if _, err := s.WriteAt(body, 0); err != nil {
		t.Fatal(err)
	}

	if err := s.Truncate(testBlockSize + 100); err != nil {
		t.Fatalf("Truncate shrink: %v", err)
	}
	if got := s.Size(); got != testBlockSize+100 {
		t.Errorf("size after shrink = %d", got)
	}
	if d := s.DirtyBlocks(); len(d) != 2 || d[0] != 0 || d[1] != 1 {
		// Block 1 survives holding the cut tail [4096..4196).
		t.Errorf("DirtyBlocks after shrink = %v, want [0 1]", d)
	}
	out := make([]byte, testBlockSize+110)
	n, err := s.ReadAt(out, 0)
	if n != testBlockSize+100 || !errors.Is(err, io.EOF) {
		t.Fatalf("read after shrink: n=%d err=%v", n, err)
	}
	if out[testBlockSize+99] != 7 {
		t.Error("shrunk tail byte wrong")
	}

	if err := s.Truncate(testBlockSize * 3); err != nil {
		t.Fatalf("Truncate extend: %v", err)
	}
	ext := make([]byte, 16)
	if _, err := s.ReadAt(ext, testBlockSize*3-16); err != nil {
		t.Fatalf("extended read: %v", err)
	}
	if !bytes.Equal(ext, make([]byte, 16)) {
		t.Error("extended region should read as zeros")
	}
}

func TestSpillRoundTripAndPoolBound(t *testing.T) {
	st := newTestStaging(t, testBlockSize/2) // pool fits half a block
	s := mustOpen(t, st, 0)

	payload := bytes.Repeat([]byte{0x5C}, testBlockSize*2)
	if _, err := s.WriteAt(payload, 0); err != nil {
		t.Fatal(err)
	}
	// Two full resident blocks cannot fit a half-block pool; both must have
	// spilled (or be mid-flight), leaving at most one block resident.
	if r := st.ResidentBytes(); r > testBlockSize {
		t.Errorf("ResidentBytes = %d after spill pressure, want <= %d", r, testBlockSize)
	}
	got := make([]byte, len(payload))
	if _, err := s.ReadAt(got, 0); err != nil {
		t.Fatalf("post-spill ReadAt: %v", err)
	}
	if !bytes.Equal(got, payload) {
		t.Fatal("data corrupted through spill round trip")
	}
	// Write into an already-spilled block forces readback + re-spill.
	if _, err := s.WriteAt([]byte{9, 9, 9}, 17); err != nil {
		t.Fatalf("writeback to spilled block: %v", err)
	}
	got[17] = 9
	got[18] = 9
	got[19] = 9
	got2 := make([]byte, len(payload))
	if _, err := s.ReadAt(got2, 0); err != nil {
		t.Fatalf("post-readback ReadAt: %v", err)
	}
	if !bytes.Equal(got2, got) {
		t.Fatal("readback mutation corrupted data")
	}
	if err := s.Release(); err != nil {
		t.Fatalf("Release: %v", err)
	}
	if r := st.ResidentBytes(); r != 0 {
		t.Errorf("ResidentBytes = %d after Release, want 0", r)
	}
	if _, err := os.Stat(filepath.Join(st.opts.Dir, "spaces", "sp", "u1.staging")); !os.IsNotExist(err) {
		t.Errorf("staging file survived Release: %v", err)
	}
}

func TestGrowPreservesBytesAcrossGeometricCap(t *testing.T) {
	// Production block size is 4 MiB; NFS WRITE RPCs are 32 KiB. Geometric
	// cap hits 128 KiB exactly at the 4th RPC (offset 96 KiB). A 5th RPC
	// reallocates to 256 KiB and used to copy only len(buf)=96 KiB.
	const (
		blockSize = 4 << 20
		wsize     = 32 << 10
		nWrites   = 8 // 256 KiB: crosses 128 KiB cap and the next realloc
	)
	st := newTestStaging(t, 16<<20)
	s, err := st.Open("sp", "u1", "u1.bin", blockSize, 0)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	src := make([]byte, nWrites*wsize)
	for i := range src {
		src[i] = byte(i % 251)
	}
	for off := 0; off < len(src); off += wsize {
		if _, err := s.WriteAt(src[off:off+wsize], int64(off)); err != nil {
			t.Fatalf("WriteAt @%d: %v", off, err)
		}
	}
	got := make([]byte, len(src))
	if _, err := s.ReadAt(got, 0); err != nil {
		t.Fatalf("ReadAt: %v", err)
	}
	if bytes.Equal(got, src) {
		return
	}
	for i := range src {
		if got[i] != src[i] {
			t.Fatalf("first mismatch at byte %d (1-based %d): got %d want %d",
				i, i+1, got[i], src[i])
		}
	}
}

func TestRewriteReDirtiesUploadedBlock(t *testing.T) {
	st := newTestStaging(t, 1<<20)
	s := mustOpen(t, st, 0)

	data := bytes.Repeat([]byte{1}, testBlockSize)
	if _, err := s.WriteAt(data, 0); err != nil {
		t.Fatal(err)
	}
	if restaged := s.markUploaded(0, genOf(s, 0), &Claim{id: blockID{key: "deadbeef"}}); restaged {
		t.Fatal("fresh upload reported restage")
	}
	if k, ok := s.UploadedKey(0); !ok || k != "deadbeef" {
		t.Fatalf("UploadedKey = %q,%v", k, ok)
	}
	// Overwrite: key must vanish (state back to dirty).
	if _, err := s.WriteAt([]byte{2, 2}, 5); err != nil {
		t.Fatal(err)
	}
	if _, ok := s.UploadedKey(0); ok {
		t.Error("rewritten block still reports uploaded key")
	}
	if c := s.CompleteBlocks(); len(c) != 1 {
		t.Errorf("CompleteBlocks after rewrite = %v, want [0]", c)
	}
}

func TestSessionRegistryLookupAndForget(t *testing.T) {
	st := newTestStaging(t, 1<<20)
	s := mustOpen(t, st, 0)
	if got, ok := st.Lookup("sp", "u1"); !ok || got != s {
		t.Fatalf("Lookup = %v,%v", got, ok)
	}
	if err := s.Release(); err != nil {
		t.Fatal(err)
	}
	if _, ok := st.Lookup("sp", "u1"); ok {
		t.Error("released session still lookup-able")
	}
	// Re-open after release starts fresh state.
	s2, err := st.Open("sp", "u1", "u1.bin", testBlockSize, 42)
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	if got := s2.Size(); got != 42 {
		t.Errorf("reopened size = %d, want 42", got)
	}
}

// --- helpers ---

func genOf(s *Session, idx int64) uint32 {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.blocks[idx].gen
}
