package scaletest

import (
	"bytes"
	"crypto/sha256"
	"errors"
	"io"
	"testing"
	"time"

	"github.com/tejaswankalluri/open-spacefs/internal/chunker"
	"github.com/tejaswankalluri/open-spacefs/internal/store"
)

// The tests below hold the v3 targets of ADR-020. Each is complete except for
// the notWired steps, which stand for packages that do not exist yet. The
// enabling task deletes the Skip and replaces those steps. A test that loses
// only its Skip fails, and so does a step that does nothing.

// openFile returns the content of a file as read through v3.
type openFile func(path string) (io.Reader, error)

func notWired(*Instrumented) (openFile, error) { return nil, errors.New("v3 step not wired up yet") }

// assertContent reads path through open and compares it with want.
func assertContent(t *testing.T, open openFile, path string, want io.Reader) {
	t.Helper()
	got, err := open(path)
	if err != nil {
		t.Fatalf("open %s: %v", path, err)
	}
	gotHash, wantHash := sha256.New(), sha256.New()
	n, err := io.Copy(gotHash, got)
	if err != nil {
		t.Fatalf("read %s: %v", path, err)
	}
	m, err := io.Copy(wantHash, want)
	if err != nil {
		t.Fatal(err)
	}
	if n != m || !bytes.Equal(gotHash.Sum(nil), wantHash.Sum(nil)) {
		t.Errorf("%s: read %d bytes that differ from the %d written", path, n, m)
	}
}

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
	// Write files.Data(i) to files.Path(i) for all i and drain. The returned
	// openFile must read from b with empty local state.
	ingest := notWired
	open, err := ingest(b)
	if err != nil {
		t.Fatal(err)
	}
	s := b.Snapshot()
	AssertBudget(t, "10k small files", s, Budget{Requests: 99})
	if payload := int64(files.Count) * int64(files.Size); s.BytesUp < payload {
		t.Errorf("uploaded %d bytes of %d: the files are not in the store", s.BytesUp, payload)
	}
	for i := 0; i < files.Count; i += 1111 {
		assertContent(t, open, files.Path(i), bytes.NewReader(files.Data(i)))
	}
}

func TestV3ColdMountUnder100Requests(t *testing.T) {
	t.Skip("needs T6-11 (paged checkpoints and on-demand folders)")
	files := FileSet{Seed: 11, Count: 50_000, Size: 16, PerDir: 500}
	b := Wrap(store.NewMemory())
	populate := notWired // ingest files, then write a checkpoint
	if _, err := populate(b); err != nil {
		t.Fatal(err)
	}
	b.Reset()
	mount := notWired // mount with empty local state
	open, err := mount(b)
	if err != nil {
		t.Fatal(err)
	}
	// Reading one file is part of the budget: a lazy mount must find it.
	last := files.Count - 1
	assertContent(t, open, files.Path(last), bytes.NewReader(files.Data(last)))
	s := b.Snapshot()
	AssertBudget(t, "50k-file cold mount", s, Budget{Requests: 99, Ops: map[Op]int64{OpPut: 0}})
	if s.Requests() == 0 || s.BytesDown == 0 {
		t.Errorf("the mount did not read the store: %s", s)
	}
}

func TestV3InsertReuploadsUnder1Percent(t *testing.T) {
	t.Skip("needs T6-09 (streaming ingest with the T6-08 dedup index)")
	// The chunker alone needs 1.2 MB of new bytes for this seed and offset,
	// which leaves 1.4 MB for a second chunk, pack overhead and metadata.
	const size = 256 * mib
	b := Wrap(store.NewMemory())
	write := notWired // ingest Random(12, size) as "big.bin", then drain
	if _, err := write(b); err != nil {
		t.Fatal(err)
	}
	b.Reset()
	edited := func() io.Reader { return WithInsert(12, size, size/3, []byte{1}) }
	rewrite := notWired // rewrite "big.bin" whole from edited(), then drain
	open, err := rewrite(b)
	if err != nil {
		t.Fatal(err)
	}
	s := b.Snapshot()
	AssertBudget(t, "1-byte insert", s, Budget{BytesUp: size/100 - 1})
	if s.BytesUp == 0 {
		t.Error("the changed chunk was not uploaded")
	}
	assertContent(t, open, "big.bin", edited())
}

func TestV3UploadConcurrency8(t *testing.T) {
	t.Skip("needs T6-09 (parallel pack uploads)")
	const size = 192 * mib // 12 packs
	b := Wrap(store.NewMemory())
	gate := b.SetGate(&Gate{Op: OpPut, Match: IsPack, Want: 8, Timeout: time.Minute, Linger: 2 * time.Second})
	ingest := notWired // ingest Random(13, size) as "big.bin", then drain
	open, err := ingest(b)
	if err != nil {
		t.Fatal(err)
	}
	if err := gate.Check(); err != nil {
		t.Error(err)
	}
	AssertBudget(t, "large file", b.Snapshot(), Budget{Requests: 99})
	assertContent(t, open, "big.bin", Random(13, size))
}
