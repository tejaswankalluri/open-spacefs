package scaletest

import (
	"crypto/sha256"
	"errors"
	"io"
	"testing"
	"time"

	"github.com/tejaswankalluri/open-spacefs/internal/chunker"
	"github.com/tejaswankalluri/open-spacefs/internal/store"
)

// The tests below hold the v3 targets of ADR-020. Each is complete except for
// a notWired step, which stands for a package that does not exist yet. The
// enabling task deletes the Skip and replaces that step. A test that loses
// only its Skip fails.

var errNotWired = errors.New("v3 step not wired up yet")

func notWired(store.Backend) error { return errNotWired }

func v3Chunks() chunker.Options {
	return chunker.Options{MinSize: 256 << 10, TargetSize: 1 << 20, MaxSize: 4 << 20}
}

// chunkSet cuts r at the v3 geometry and maps each distinct chunk to its size.
func chunkSet(t *testing.T, r io.Reader) map[[sha256.Size]byte]int64 {
	t.Helper()
	c, err := chunker.New(v3Chunks())
	if err != nil {
		t.Fatal(err)
	}
	set := map[[sha256.Size]byte]int64{}
	if err := c.SplitFunc(r, func(_ int64, data []byte) error {
		set[sha256.Sum256(data)] = int64(len(data))
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	return set
}

func TestV3SmallFilesUnder100Requests(t *testing.T) {
	t.Skip("needs T6-09 (streaming ingest into packs)")
	files := FileSet{Seed: 10, Count: 10_000, Size: 5 << 10, PerDir: 100}
	b := Wrap(store.NewMemory())
	ingest := notWired // write files.Data(i) to files.Path(i) for all i, then drain
	if err := ingest(b); err != nil {
		t.Fatal(err)
	}
	s := b.Snapshot()
	AssertBudget(t, "10k small files", s, Budget{Requests: 99})
	if payload := int64(files.Count) * int64(files.Size); s.BytesUp < payload {
		t.Errorf("uploaded %d bytes of %d: the files are not in the store", s.BytesUp, payload)
	}
}

func TestV3ColdMountUnder100Requests(t *testing.T) {
	t.Skip("needs T6-11 (paged checkpoints and on-demand folders)")
	files := FileSet{Seed: 11, Count: 50_000, Size: 16, PerDir: 500}
	b := Wrap(store.NewMemory())
	populate := notWired // ingest files, then write a checkpoint
	if err := populate(b); err != nil {
		t.Fatal(err)
	}
	b.Reset()
	mount := notWired // mount with empty local state and look up the path below
	if err := mount(b); err != nil {
		t.Fatalf("mount and look up %s: %v", files.Path(files.Count-1), err)
	}
	AssertBudget(t, "50k-file cold mount", b.Snapshot(), Budget{Requests: 99, Ops: map[Op]int64{OpPut: 0}})
}

func TestV3InsertReuploadsUnder1Percent(t *testing.T) {
	t.Skip("needs T6-09 (streaming ingest with the T6-08 dedup index)")
	// The chunker alone needs 1.2 MB of new bytes for this seed and offset,
	// which leaves 1.4 MB for a second chunk, pack overhead and metadata.
	const size = 256 * mib
	b := Wrap(store.NewMemory())
	write := notWired // ingest Random(12, size) as one file, then drain
	if err := write(b); err != nil {
		t.Fatal(err)
	}
	b.Reset()
	rewrite := notWired // rewrite it whole from WithInsert(12, size, size/3, []byte{1}), then drain
	if err := rewrite(b); err != nil {
		t.Fatal(err)
	}
	s := b.Snapshot()
	AssertBudget(t, "1-byte insert", s, Budget{BytesUp: size/100 - 1})
	if s.BytesUp == 0 {
		t.Error("the changed chunk was not uploaded")
	}
}

func TestV3UploadConcurrency8(t *testing.T) {
	t.Skip("needs T6-09 (parallel pack uploads)")
	b := Wrap(store.NewMemory())
	b.SetLatency(OpPut, 50*time.Millisecond) // long enough for uploads to overlap
	ingest := notWired                       // ingest Random(13, 192*mib) as one file (12 packs), then drain
	if err := ingest(b); err != nil {
		t.Fatal(err)
	}
	if peak := b.Snapshot().Ops[OpPut].Peak; peak != 8 {
		t.Errorf("peak concurrent PUTs = %d, want 8", peak)
	}
}
