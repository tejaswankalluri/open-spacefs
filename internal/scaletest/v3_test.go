package scaletest

import (
	"bytes"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strings"
	"testing"
	"time"

	"github.com/tejaswankalluri/open-spacefs/internal/chunker"
	"github.com/tejaswankalluri/open-spacefs/internal/pack"
	"github.com/tejaswankalluri/open-spacefs/internal/store"
)

// The tests below hold the v3 targets of ADR-020. Each is complete except for
// the notWired steps, which stand for packages that do not exist yet. The
// enabling task deletes the Skip and replaces those steps. A test that loses
// only its Skip fails, and so does a step that does nothing.

// openFile returns the content of a file as read through v3.
type openFile func(path string) (io.Reader, error)

// step is one run of a v3 client over b. Everything it keeps locally, such as
// the WAL, the namespace DB, the dedup index and the chunk cache, belongs in
// stateDir and nowhere else: two steps with different directories stand for two
// machines. A step has drained and closed its client when it returns, except
// that openFile still works.
type step func(b *Instrumented, stateDir string) (openFile, error)

func notWired(*Instrumented, string) (openFile, error) {
	return nil, errors.New("v3 step not wired up yet")
}

// checkContent reads path through open and compares it with want.
func checkContent(open openFile, path string, want io.Reader) error {
	got, err := open(path)
	if err != nil {
		return fmt.Errorf("open %s: %w", path, err)
	}
	gotHash, wantHash := sha256.New(), sha256.New()
	n, err := io.Copy(gotHash, got)
	if err != nil {
		return fmt.Errorf("read %s: %w", path, err)
	}
	m, err := io.Copy(wantHash, want)
	if err != nil {
		return err
	}
	if n != m || !bytes.Equal(gotHash.Sum(nil), wantHash.Sum(nil)) {
		return fmt.Errorf("%s: read %d bytes that differ from the %d written", path, n, m)
	}
	return nil
}

func isPackKey(key string) bool { return strings.Contains(key, "/packs/") }

// checkColdMount populates a store, mounts it with empty local state and reads
// the last file, all of which has to fit the budget. A second cold mount without
// access to anything but packs must then fail, and so must a third one that can
// read all but metadata packs. This proves that the namespace came from the store,
// and not from the populating client or a page cache that the process shares.
func checkColdMount(t TB, newDir func() string, files FileSet, populate, mount step) {
	t.Helper()
	b := Wrap(store.NewMemory())
	if _, err := populate(b, newDir()); err != nil {
		t.Errorf("populate: %v", err)
		return
	}
	last := files.Count - 1
	mountAndRead := func() error {
		open, err := mount(b, newDir())
		if err != nil {
			return fmt.Errorf("mount: %w", err)
		}
		return checkContent(open, files.Path(last), bytes.NewReader(files.Data(last)))
	}

	b.Reset()
	if err := mountAndRead(); err != nil {
		t.Errorf("%v", err)
	}
	s := b.Snapshot()
	AssertBudget(t, "cold mount", s, Budget{Requests: 99, Ops: map[Op]int64{OpPut: 0}})
	if s.BytesDown == 0 {
		t.Errorf("the mount did not read the store: %s", s)
	}

	metadata := func(key string) bool { return !isPackKey(key) }
	get := b.Inject(&Fault{Op: OpGet, Match: metadata})
	list := b.Inject(&Fault{Op: OpList, Match: metadata})
	if err := mountAndRead(); err == nil {
		t.Errorf("a cold mount worked without reading ROOT or the log: the namespace is not from the store")
	} else if get.Fired()+list.Fired() == 0 {
		t.Errorf("the second cold mount failed before reading any metadata: %v", err)
	}
	b.ClearFaults()
	pages := b.Inject(&Fault{Op: OpGet, Match: b.IsMetaPack})
	if err := mountAndRead(); err == nil {
		t.Errorf("a cold mount worked without reading metadata packs: the pages are not from the store")
	} else if pages.Fired() == 0 {
		t.Errorf("the third cold mount failed before reading any metadata pack: %v", err)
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
	t.Skip("needs T6-09 (streaming ingest into packs) and T6-12 (read path)")
	files := FileSet{Seed: 10, Count: 10_000, Size: 5 << 10, PerDir: 100}
	b := Wrap(store.NewMemory())
	var ingest step = notWired // write files.Data(i) to files.Path(i) for all i
	if _, err := ingest(b, t.TempDir()); err != nil {
		t.Fatal(err)
	}
	s := b.Snapshot()
	AssertBudget(t, "10k small files", s, Budget{Requests: 99})
	if payload := int64(files.Count) * int64(files.Size); s.BytesUp < payload {
		t.Errorf("uploaded %d bytes of %d: the files are not in the store", s.BytesUp, payload)
	}
	var mount step = notWired
	open, err := mount(b, t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < files.Count; i += 1111 {
		if err := checkContent(open, files.Path(i), bytes.NewReader(files.Data(i))); err != nil {
			t.Error(err)
		}
	}
}

func TestV3ColdMountUnder100Requests(t *testing.T) {
	t.Skip("needs T6-11 (paged checkpoints and on-demand folders) and T6-12 (read path)")
	files := FileSet{Seed: 11, Count: 50_000, Size: 16, PerDir: 500}
	var populate step = notWired // ingest files, then write a checkpoint
	var mount step = notWired
	checkColdMount(t, t.TempDir, files, populate, mount)
}

func TestV3InsertReuploadsUnder1Percent(t *testing.T) {
	t.Skip("needs T6-09 (streaming ingest with the T6-08 dedup index) and T6-12 (read path)")
	// The chunker alone needs 1.2 MB of new bytes for this seed and offset,
	// which leaves 1.4 MB for a second chunk, pack overhead and metadata.
	const size = 256 * mib
	b := Wrap(store.NewMemory())
	writer := t.TempDir()     // one client, so its dedup index survives
	var write step = notWired // ingest Random(12, size) as "big.bin"
	if _, err := write(b, writer); err != nil {
		t.Fatal(err)
	}
	b.Reset()
	edited := func() io.Reader { return WithInsert(12, size, size/3, []byte{1}) }
	var rewrite step = notWired // rewrite "big.bin" whole from edited()
	if _, err := rewrite(b, writer); err != nil {
		t.Fatal(err)
	}
	s := b.Snapshot()
	AssertBudget(t, "1-byte insert", s, Budget{BytesUp: size/100 - 1})
	if s.BytesUp == 0 {
		t.Error("the changed chunk was not uploaded")
	}
	var mount step = notWired
	open, err := mount(b, t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	if err := checkContent(open, "big.bin", edited()); err != nil {
		t.Error(err)
	}
}

func TestV3UploadConcurrency8(t *testing.T) {
	t.Skip("needs T6-09 (parallel pack uploads) and T6-12 (read path)")
	const size = 192 * mib // 12 packs
	b := Wrap(store.NewMemory())
	gate := b.SetGate(&Gate{Op: OpPut, Match: IsDataPack, Want: 8, Timeout: time.Minute, Linger: 2 * time.Second})
	var ingest step = notWired // ingest Random(13, size) as "big.bin"
	if _, err := ingest(b, t.TempDir()); err != nil {
		t.Fatal(err)
	}
	if err := gate.Check(); err != nil {
		t.Error(err)
	}
	AssertBudget(t, "large file", b.Snapshot(), Budget{Requests: 99})
	var mount step = notWired
	open, err := mount(b, t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	if err := checkContent(open, "big.bin", Random(13, size)); err != nil {
		t.Error(err)
	}
}

// TestColdMountCheck runs checkColdMount against a toy client and clients that
// cheat, so that the check is known to work before v3 exists.
func TestColdMountCheck(t *testing.T) {
	const root, data, meta = "spaces/s/v3/ROOT", "spaces/s/v3/packs/1", "spaces/s/v3/packs/2"
	const header = 16
	head := func(kind pack.Kind) string { return onePack(t, kind)[:header] }
	files := FileSet{Seed: 14, Count: 20, Size: 16, PerDir: 5}
	kept := map[string]int64{} // what a cheating client remembers
	populate := func(b *Instrumented, _ string) (openFile, error) {
		var body []byte
		for i := range files.Count {
			kept[files.Path(i)] = int64(len(body))
			body = append(body, files.Data(i)...)
		}
		names, err := json.Marshal(kept)
		if err != nil {
			return nil, err
		}
		return nil, errors.Join(put(t, b, data, head(pack.KindData)+string(body)), put(t, b, meta, head(pack.KindMeta)+string(names)), put(t, b, root, meta))
	}
	get := func(b *Instrumented, key string, off, n int64) ([]byte, error) {
		rc, err := b.Get(t.Context(), key, off, n)
		if err != nil {
			return nil, err
		}
		defer rc.Close()
		return io.ReadAll(rc)
	}
	reader := func(b *Instrumented, names map[string]int64) openFile {
		return func(path string) (io.Reader, error) {
			d, err := get(b, data, header+names[path], int64(files.Size))
			return bytes.NewReader(d), err
		}
	}
	honest := func(b *Instrumented, _ string) (openFile, error) {
		at, err := get(b, root, 0, 0)
		if err != nil {
			return nil, err
		}
		doc, err := get(b, string(at), header, 0)
		if err != nil {
			return nil, err
		}
		names := map[string]int64{}
		err = json.Unmarshal(doc, &names)
		return reader(b, names), err
	}
	for _, c := range []struct {
		name  string
		mount step
		want  string // part of a failure, empty for none
	}{
		{"honest", honest, ""},
		{"local namespace", func(b *Instrumented, _ string) (openFile, error) { return reader(b, kept), nil }, "not from the store"},
		{"reads metadata but ignores the result", func(b *Instrumented, dir string) (openFile, error) {
			_, _ = honest(b, dir)
			return reader(b, kept), nil
		}, "not from the store"},
		{"pages from a cache of the process", func(b *Instrumented, _ string) (openFile, error) {
			_, err := get(b, root, 0, 0)
			return reader(b, kept), err
		}, "pages are not from the store"},
		{"fails without metadata packs, but does not read them", func(b *Instrumented, _ string) (openFile, error) {
			if _, err := get(b, root, 0, 0); err != nil {
				return nil, err
			}
			if b.matchFault(OpGet, meta) != nil {
				return nil, errors.New("guessed")
			}
			return reader(b, kept), nil
		}, "before reading any metadata pack"},
		{"all local", func(*Instrumented, string) (openFile, error) {
			return func(string) (io.Reader, error) { return bytes.NewReader(files.Data(files.Count - 1)), nil }, nil
		}, "no requests were made"},
		{"broken", notWired, "not wired up"},
	} {
		var f fakeTB
		checkColdMount(&f, t.TempDir, files, populate, c.mount)
		if got := strings.Join(f.msgs, "\n"); (c.want == "") != (got == "") || !strings.Contains(got, c.want) {
			t.Errorf("%s: want %q, got %q", c.name, c.want, got)
		}
	}
}
