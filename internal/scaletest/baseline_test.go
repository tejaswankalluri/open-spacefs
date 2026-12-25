package scaletest

import (
	"context"
	"io"
	"log/slog"
	"os"
	"path"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/tejaswankalluri/open-spacefs/internal/cache"
	"github.com/tejaswankalluri/open-spacefs/internal/chunker"
	"github.com/tejaswankalluri/open-spacefs/internal/fscore"
	"github.com/tejaswankalluri/open-spacefs/internal/meta"
	"github.com/tejaswankalluri/open-spacefs/internal/pipeline"
	"github.com/tejaswankalluri/open-spacefs/internal/store"
	"github.com/tejaswankalluri/open-spacefs/internal/vfs/writes"
	"github.com/tejaswankalluri/open-spacefs/proto"
)

// The baselines pin what the v1/v2 code costs today, in Backend calls. They
// are records, not goals: if one fails because the old code got cheaper,
// update the number. They go away with the old write path (T6-17).
//
// The daemon runs the v1 path (Staging.Open, Commit). The CDC path
// (Staging.OpenCDC, CommitCDC) is off by default. Most baselines measure the
// Committer alone. The layers above it re-read the manifest whenever they open
// the file's reader, so with the block cache on a new 5 KiB file costs more:
//
//	Committer.Commit                      4: 2 PUT, 2 GET
//	and re-opening the reader after it    5: 2 PUT, 3 GET
//	write registry or NFS backend         6: 2 PUT, 4 GET
//	real FUSE mount                       8: 2 PUT, 6 GET
//
// and about 2 GET more per file at unmount. TestBaselineRegistry covers the
// registry; the FUSE and NFS numbers were measured by hand in the T6-02 review.

const (
	space = "scale"
	mib   = int64(1) << 20
)

// large selects the sizes of the original measurements instead of quick ones.
func large() bool { return os.Getenv("SCALETEST_LARGE") != "" }

func pick(quick, full int) int {
	if large() {
		return full
	}
	return quick
}

// smallCDC is the smallest geometry the manifest format allows.
func smallCDC() chunker.Options {
	return chunker.Options{MinSize: 512 << 10, TargetSize: 1 << 20, MaxSize: 4 << 20}
}

// v1Block is the staging block size of v1 rigs, small to keep runs quick.
const v1Block = 1 << 20

const flushWorkers = 8

// rig is today's write path over an instrumented memory backend.
type rig struct {
	b       *Instrumented
	staging *pipeline.Staging
	flusher *pipeline.Flusher
	commits *pipeline.Committer
	block   int64
	cdc     *chunker.Options // nil means v1, what the daemon runs
}

func newRig(t *testing.T, block int64, cdc *chunker.Options) *rig {
	t.Helper()
	b := Wrap(store.NewMemory())
	st, err := pipeline.NewStaging(pipeline.Options{Dir: t.TempDir(), RamPoolBytes: 8 * mib})
	if err != nil {
		t.Fatal(err)
	}
	f, err := pipeline.NewFlusher(b, flushWorkers, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(f.Close)
	gc := pipeline.NewGC(b, time.Hour, nil) // nil refs: never deletes
	t.Cleanup(gc.Close)
	c, err := pipeline.NewCommitter(b, f, gc)
	if err != nil {
		t.Fatal(err)
	}
	if cdc != nil {
		if err := c.EnableCDC(*cdc); err != nil {
			t.Fatal(err)
		}
	}
	return &rig{b: b, staging: st, flusher: f, commits: c, block: block, cdc: cdc}
}

func newV1Rig(t *testing.T) *rig { return newRig(t, v1Block, nil) }

func newCDCRig(t *testing.T, opts chunker.Options) *rig { return newRig(t, 0, &opts) }

// open starts a session for a file that does not exist yet.
func (r *rig) open(t *testing.T, uuid, path string) *pipeline.Session {
	t.Helper()
	var s *pipeline.Session
	var err error
	if r.cdc != nil {
		s, err = r.staging.OpenCDC(space, uuid, path, *r.cdc, 0)
	} else {
		s, err = r.staging.Open(space, uuid, path, r.block, 0)
	}
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Release() })
	return s
}

func (r *rig) commit(t *testing.T, s *pipeline.Session) *proto.Manifest {
	t.Helper()
	do := r.commits.Commit
	if r.cdc != nil {
		do = r.commits.CommitCDC
	}
	res, err := do(t.Context(), s)
	if err != nil {
		t.Fatal(err)
	}
	return res.Manifest
}

// writeStream stages r from offset 0 in 256 KiB writes.
func writeStream(t *testing.T, s *pipeline.Session, r io.Reader) {
	t.Helper()
	buf := make([]byte, 256<<10)
	var off int64
	for {
		n, err := io.ReadFull(r, buf)
		if _, werr := s.WriteAt(buf[:n], off); werr != nil {
			t.Fatal(werr)
		}
		off += int64(n)
		if err == io.EOF || err == io.ErrUnexpectedEOF {
			return
		}
		if err != nil {
			t.Fatal(err)
		}
	}
}

// commitFiles writes and commits every file of fs, one session each.
func (r *rig) commitFiles(t *testing.T, fs FileSet) {
	t.Helper()
	for i := range fs.Count {
		s := r.open(t, fs.UUID(i), fs.Path(i))
		if _, err := s.WriteAt(fs.Data(i), 0); err != nil {
			t.Fatal(err)
		}
		r.commit(t, s)
		r.staging.Forget(s)
		if err := s.Release(); err != nil {
			t.Fatal(err)
		}
	}
}

// A small file costs 2 PUT (block, manifest) and 2 GET (manifest before and
// after). The CDC path adds 1 HEAD (does the block exist).
func TestBaselineSmallFileCommit(t *testing.T) {
	fs := FileSet{Seed: 1, Count: pick(300, 2000), Size: 5 << 10, PerDir: 100}
	n := int64(fs.Count)
	run := func(name string, r *rig, want map[Op]int64) {
		t.Run(name, func(t *testing.T) {
			r.commitFiles(t, fs)
			s := r.b.Snapshot()
			t.Logf("%d files: %s", fs.Count, s)
			AssertOps(t, "small-file commit", s, want)
			if s.Peak != 1 {
				t.Errorf("peak concurrency = %d, want 1", s.Peak)
			}
		})
	}
	run("v1", newV1Rig(t), map[Op]int64{OpPut: 2 * n, OpGet: 2 * n})
	run("CDC path, off by default", newCDCRig(t, smallCDC()), map[Op]int64{OpPut: 2 * n, OpGet: 2 * n, OpStat: n})
}

// registryHost does what the FUSE and NFS hosts do for the registry: it opens a
// file's reader on demand and keeps it until the registry invalidates it.
type registryHost struct {
	b       store.Backend
	tree    *fscore.Tree
	cache   *cache.Cache
	readers map[string]*cache.CachedReader
}

func (h *registryHost) Tree() *fscore.Tree    { return h.tree }
func (h *registryHost) Store() store.Backend  { return h.b }
func (h *registryHost) Clean(p string) string { return path.Clean("/" + p) }

func (h *registryHost) InvalidateReaders(uuid string) {
	if r := h.readers[uuid]; r != nil {
		_ = r.Release()
		delete(h.readers, uuid)
	}
}

func (h *registryHost) CommittedReader(f *fscore.FileEntry) *cache.CachedReader {
	if r := h.readers[f.UUID]; r != nil {
		return r
	}
	src, err := fscore.OpenReader(context.Background(), h.b, f)
	if err != nil {
		return nil
	}
	r, err := cache.NewCachedReader(h.cache, src, f.Space, f.UUID, src.Version(), cache.ReaderOpts{})
	if err != nil {
		return nil
	}
	h.readers[f.UUID] = r
	return r
}

// Through the write registry a new file costs 2 GET more than the Committer
// alone: its reader is opened at create, which finds no manifest, and again
// after the commit. Shutdown commits every file once more, 2 GET each, although
// nothing changed.
func TestBaselineRegistry(t *testing.T) {
	fs := FileSet{Seed: 9, Count: 50, Size: 5 << 10}
	r := newV1Rig(t)
	db, err := meta.Open(filepath.Join(t.TempDir(), "meta.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	c, err := cache.Open(cache.Options{Dir: t.TempDir(), BudgetBytes: 64 * mib}, db)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = c.Close() })
	host := &registryHost{b: r.b, tree: fscore.NewTree(), cache: c, readers: map[string]*cache.CachedReader{}}
	reg := writes.New(space, host, writes.Deps{
		DB: db, Staging: r.staging, Flusher: r.flusher, Committer: r.commits, BlockSize: v1Block,
		CommitIdle: time.Hour, SweepEvery: time.Hour, // only explicit flushes commit
	})

	for i := range fs.Count {
		ent, err := reg.Create("/" + fs.Path(i))
		if err != nil {
			t.Fatal(err)
		}
		if _, err := reg.WriteAt(ent, fs.Data(i), 0); err != nil {
			t.Fatal(err)
		}
		if err := reg.Flush(t.Context(), ent); err != nil {
			t.Fatal(err)
		}
	}
	n := int64(fs.Count)
	written := r.b.Snapshot()
	t.Logf("%d files: %s", n, written)
	AssertOps(t, "create, write, flush", written, map[Op]int64{OpPut: 2 * n, OpGet: 3 * n})
	reg.Stop(writes.StopOptions{Dir: t.TempDir(), Patience: time.Minute})
	AssertOps(t, "stop", r.b.Snapshot().Diff(written), nil)
}

// A mount reads every manifest twice: Recover, then LoadSpace. A cold and a
// warm mount cost the same.
func TestBaselineMount(t *testing.T) {
	fs := FileSet{Seed: 2, Count: pick(100, 5000), Size: 1 << 10, PerDir: 100}
	r := newV1Rig(t)
	r.commitFiles(t, fs)

	db, err := meta.Open(filepath.Join(t.TempDir(), "meta.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	n, pages := int64(fs.Count), ListPages(fs.Count) // one block per file, too
	for _, mount := range []string{"cold", "warm"} {
		r.b.Reset()
		if _, err := pipeline.Recover(t.Context(), r.b, db, space, t.TempDir(),
			pipeline.RecoverOpts{Log: slog.New(slog.DiscardHandler)}); err != nil {
			t.Fatal(err)
		}
		recovered := r.b.Snapshot()
		AssertOps(t, mount+" Recover", recovered, map[Op]int64{OpList: 2 * pages, OpGet: n})
		tree, err := fscore.LoadSpace(t.Context(), r.b, db, space)
		if err != nil {
			t.Fatal(err)
		}
		s := r.b.Snapshot()
		AssertOps(t, mount+" LoadSpace", s.Diff(recovered), map[Op]int64{OpList: pages, OpGet: n})
		t.Logf("%s mount of %d files: %s", mount, fs.Count, s)
		if _, err := tree.Resolve(fs.Path(fs.Count - 1)); err != nil {
			t.Errorf("%s mount lost a file: %v", mount, err)
		}
	}
}

// To delete a block, the GC reads every manifest of the space. The next blocks wait until
// it may do that again, or until the end.
func TestBaselineGCRefCheck(t *testing.T) {
	fs := FileSet{Seed: 3, Count: pick(100, 5000), Size: 1 << 10}
	r := newV1Rig(t)
	r.commitFiles(t, fs)
	gc := pipeline.NewGC(r.b, 0, pipeline.NewSpaceRefs(r.b, space, time.Hour, 0))
	defer gc.Close()
	full := map[Op]int64{OpList: ListPages(fs.Count), OpGet: int64(fs.Count), OpDelete: 1}

	for _, step := range []struct {
		name string
		do   func()
		want map[Op]int64
	}{
		{"first block", func() { gc.Enqueue(space, []string{"a"}) }, full},
		{"block within the interval", func() { gc.Enqueue(space, []string{"b"}) }, nil},
		{"end", gc.Close, full},
	} {
		r.b.Reset()
		step.do()
		for end := time.Now().Add(20 * time.Second); r.b.Snapshot().Of(OpDelete) < step.want[OpDelete]; time.Sleep(time.Millisecond) {
			if time.Now().After(end) {
				t.Fatalf("%s: not deleted", step.name)
			}
		}
		if step.want == nil {
			time.Sleep(50 * time.Millisecond)
		}
		s := r.b.Snapshot()
		t.Logf("%s, %d files: %s", step.name, fs.Count, s)
		AssertOps(t, step.name, s, step.want)
	}
}

// On the CDC path a session keeps its low-water mark at 0 after truncate(0), so
// every later commit re-cuts and re-checks the whole file: one HEAD per chunk
// per append. The v1 path does not care about the truncate.
func TestBaselineAppendAfterTruncate(t *testing.T) {
	block, opts, size := int64(v1Block), smallCDC(), 4*mib
	if large() {
		block, opts, size = 4*mib, chunker.DefaultOptions(), 128*mib
	}
	size += 100 << 10 // stay clear of TestBaselineCDCGrowthFails
	const appends = 3
	run := func(t *testing.T, r *rig, truncate bool) (s Snapshot, chunks int64) {
		ses := r.open(t, FileSet{Seed: 4}.UUID(0), "log.bin")
		if truncate {
			if err := ses.Truncate(0); err != nil {
				t.Fatal(err)
			}
		}
		writeStream(t, ses, Random(4, size))
		chunks = int64(len(r.commit(t, ses).Blocks))
		r.b.Reset()
		for i := range int64(appends) {
			if _, err := ses.WriteAt([]byte{1}, size+i); err != nil {
				t.Fatal(err)
			}
			man := r.commit(t, ses)
			if man.Size != size+i+1 {
				t.Fatalf("size = %d after append %d", man.Size, i)
			}
		}
		s = r.b.Snapshot()
		t.Logf("%d MiB in %d chunks, truncate=%v, %d appends: %s", size/mib, chunks, truncate, appends, s)
		return s, chunks
	}
	// Per append: last chunk and manifest up, manifest down twice.
	want := func(heads int64) map[Op]int64 {
		return map[Op]int64{OpPut: 2 * appends, OpGet: 2 * appends, OpStat: heads}
	}

	t.Run("v1", func(t *testing.T) {
		for _, truncate := range []bool{false, true} {
			s, _ := run(t, newRig(t, block, nil), truncate)
			AssertOps(t, "appends", s, want(0))
		}
	})
	t.Run("CDC path, off by default", func(t *testing.T) {
		s, _ := run(t, newCDCRig(t, opts), false)
		AssertOps(t, "appends", s, want(appends))
		s, chunks := run(t, newCDCRig(t, opts), true)
		AssertOps(t, "appends after truncate", s, want(appends*chunks))
	})
}

// Known defect of the CDC path, off by default. Only the last chunk of a
// manifest may be shorter than the minimum. When a file grows without staging
// any byte of its short last chunk, that chunk is not re-cut and is no longer
// last, so the manifest is invalid and the commit fails, also when retried.
// That takes a truncate to a larger size, a write beyond the old end, or an
// append that starts exactly on a staging-block boundary. The defect goes away
// with the old write path, so it is recorded, not fixed.
func TestBaselineCDCGrowthFails(t *testing.T) {
	writeAt := func(off int64) func(*pipeline.Session) error {
		return func(s *pipeline.Session) error { _, err := s.WriteAt([]byte{1}, off); return err }
	}
	for _, c := range []struct {
		name string
		size int64
		grow func(*pipeline.Session) error
	}{
		{"grow by truncate", 5 << 10, func(s *pipeline.Session) error { return s.Truncate(2 * mib) }},
		{"sparse write past the end", 5 << 10, writeAt(3 * mib)},
		{"append on a block boundary", mib, writeAt(mib)},
	} {
		t.Run(c.name, func(t *testing.T) {
			r := newCDCRig(t, smallCDC())
			ses := r.open(t, FileSet{Seed: 8}.UUID(0), "grow.bin")
			for seed := uint64(0); ; seed++ {
				if seed == 100 {
					t.Fatal("no seed produced a short last chunk")
				}
				writeStream(t, ses, Random(seed, c.size))
				man := r.commit(t, ses)
				if man.Blocks[len(man.Blocks)-1].Len < int64(r.cdc.MinSize) {
					break
				}
			}
			if err := c.grow(ses); err != nil {
				t.Fatal(err)
			}
			for range 2 {
				_, err := r.commits.CommitCDC(t.Context(), ses)
				if err == nil {
					t.Fatal("the commit worked: the defect is fixed, delete this case")
				}
				if !strings.Contains(err.Error(), "below chunking.min_size") {
					t.Fatalf("failed for another reason: %v", err)
				}
			}
		})
	}
}

// On the v1 path full blocks upload in the background, one per flush worker at
// a time; the daemon submits them while the file is still being written. The
// commit then only adds the manifest.
func TestBaselineV1StreamingWrite(t *testing.T) {
	const blocks = 16
	r := newV1Rig(t)
	gate := r.b.SetGate(&Gate{
		Op: OpPut, Match: func(k string, _ []byte) bool { return strings.Contains(k, "/blocks/") },
		Want: flushWorkers, Timeout: 30 * time.Second, Linger: 100 * time.Millisecond,
	})
	ses := r.open(t, FileSet{Seed: 5}.UUID(0), "stream.bin")
	writeStream(t, ses, Random(5, blocks*v1Block))
	if err := r.flusher.FlushAll(t.Context(), ses); err != nil {
		t.Fatal(err)
	}
	flushed := r.b.Snapshot()
	AssertOps(t, "background flush", flushed, map[Op]int64{OpPut: blocks})
	r.commit(t, ses)
	s := r.b.Snapshot()
	AssertOps(t, "commit", s.Diff(flushed), map[Op]int64{OpPut: 1, OpGet: 2})
	if err := gate.Check(); err != nil {
		t.Error(err)
	}
	t.Logf("%d blocks, %d workers: %s", blocks, flushWorkers, s)
}

// The CDC path, off by default, uploads one chunk at a time and only at the
// commit, so that takes at least one HEAD and one PUT round trip per chunk.
func TestBaselineCDCStreamingWriteIsSerial(t *testing.T) {
	const rtt = 10 * time.Millisecond
	size := int64(pick(8, 128)) * mib
	r := newCDCRig(t, smallCDC())
	r.b.SetAllLatency(rtt)
	ses := r.open(t, FileSet{Seed: 5}.UUID(0), "stream.bin")

	writeStream(t, ses, Random(5, size))
	if s := r.b.Snapshot(); s.Requests() != 0 {
		t.Errorf("uploads began before the commit: %s", s)
	}
	start := time.Now()
	chunks := int64(len(r.commit(t, ses).Blocks))
	elapsed := time.Since(start)
	s := r.b.Snapshot()
	t.Logf("%d MiB in %d chunks at %v per request: %v, %s", size/mib, chunks, rtt, elapsed.Round(time.Millisecond), s)
	AssertOps(t, "streaming commit", s, map[Op]int64{OpPut: chunks + 1, OpGet: 2, OpStat: chunks})
	if s.Peak != 1 {
		t.Errorf("peak concurrency = %d, want 1", s.Peak)
	}
	if least := time.Duration(s.Requests()) * rtt; elapsed < least {
		t.Errorf("commit took %v, serial round trips alone need %v", elapsed, least)
	}
}

// The v3 insert target depends on FastCDC finding its old boundaries again
// soon after an insert. This checks that much with today's chunker at the
// ADR-020 geometry, without any store.
func TestChunkerResyncsAfterInsert(t *testing.T) {
	size := int64(pick(8, 512)) * mib
	base := chunkSet(t, Random(6, size))
	for _, at := range []int64{0, size / 3} {
		var fresh, chunks int64
		for hash, n := range chunkSet(t, WithInsert(6, size, at, []byte{1})) {
			if _, ok := base[hash]; !ok {
				fresh += n
				chunks++
			}
		}
		t.Logf("insert at %d of %d MiB: %d new chunks, %d bytes (%.2f%%)",
			at, size/mib, chunks, fresh, 100*float64(fresh)/float64(size))
		if limit := 2 * int64(v3Chunks().MaxSize); fresh == 0 || fresh > limit {
			t.Errorf("insert at %d: %d new bytes, want 1..%d", at, fresh, limit)
		}
	}
}
