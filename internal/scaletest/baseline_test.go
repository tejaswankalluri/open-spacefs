package scaletest

import (
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/tejaswankalluri/open-spacefs/internal/chunker"
	"github.com/tejaswankalluri/open-spacefs/internal/fscore"
	"github.com/tejaswankalluri/open-spacefs/internal/meta"
	"github.com/tejaswankalluri/open-spacefs/internal/pipeline"
	"github.com/tejaswankalluri/open-spacefs/internal/store"
	"github.com/tejaswankalluri/open-spacefs/proto"
)

// The baselines pin what the v1/v2 code costs today, in Backend calls. They
// are records, not goals: if one fails because the old code got cheaper,
// update the number. They go away with the old write path (T6-17).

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

// rig is today's write path over an instrumented memory backend.
type rig struct {
	b       *Instrumented
	staging *pipeline.Staging
	commit  *pipeline.Committer
	opts    chunker.Options
}

func newRig(t *testing.T, opts chunker.Options) *rig {
	t.Helper()
	b := Wrap(store.NewMemory())
	st, err := pipeline.NewStaging(pipeline.Options{Dir: t.TempDir(), RamPoolBytes: 8 * mib})
	if err != nil {
		t.Fatal(err)
	}
	f, err := pipeline.NewFlusher(b, 8, nil)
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
	if err := c.EnableCDC(opts); err != nil {
		t.Fatal(err)
	}
	return &rig{b: b, staging: st, commit: c, opts: opts}
}

// open starts a session for a file that does not exist yet.
func (r *rig) open(t *testing.T, uuid, path string) *pipeline.Session {
	t.Helper()
	s, err := r.staging.OpenCDC(space, uuid, path, r.opts, 0)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Release() })
	return s
}

func (r *rig) commitCDC(t *testing.T, s *pipeline.Session) *proto.Manifest {
	t.Helper()
	res, err := r.commit.CommitCDC(t.Context(), s)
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
		r.commitCDC(t, s)
		r.staging.Forget(s)
		if err := s.Release(); err != nil {
			t.Fatal(err)
		}
	}
}

// Every small file costs 2 PUT (block, manifest), 2 GET (manifest before and
// after) and 1 HEAD (does the block exist).
func TestBaselineSmallFileCommit(t *testing.T) {
	fs := FileSet{Seed: 1, Count: pick(500, 2000), Size: 5 << 10, PerDir: 100}
	r := newRig(t, smallCDC())
	r.commitFiles(t, fs)
	s := r.b.Snapshot()
	t.Logf("%d files: %s", fs.Count, s)
	n := int64(fs.Count)
	AssertOps(t, "small-file commit", s, map[Op]int64{OpPut: 2 * n, OpGet: 2 * n, OpStat: n})
	if s.Peak != 1 {
		t.Errorf("peak concurrency = %d, want 1", s.Peak)
	}
}

// A mount reads every manifest twice: Recover, then LoadSpace. A cold and a
// warm mount cost the same.
func TestBaselineMount(t *testing.T) {
	fs := FileSet{Seed: 2, Count: pick(200, 5000), Size: 1 << 10, PerDir: 100}
	r := newRig(t, smallCDC())
	r.commitFiles(t, fs)

	db, err := meta.Open(filepath.Join(t.TempDir(), "meta.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	n := int64(fs.Count)
	for _, mount := range []string{"cold", "warm"} {
		r.b.Reset()
		if _, err := pipeline.Recover(t.Context(), r.b, db, space, t.TempDir(),
			pipeline.RecoverOpts{Log: slog.New(slog.DiscardHandler)}); err != nil {
			t.Fatal(err)
		}
		recovered := r.b.Snapshot()
		AssertOps(t, mount+" Recover", recovered, map[Op]int64{OpList: 2, OpGet: n})
		tree, err := fscore.LoadSpace(t.Context(), r.b, db, space)
		if err != nil {
			t.Fatal(err)
		}
		s := r.b.Snapshot()
		AssertOps(t, mount+" LoadSpace", s.Diff(recovered), map[Op]int64{OpList: 1, OpGet: n})
		t.Logf("%s mount of %d files: %s", mount, fs.Count, s)
		if _, err := tree.Resolve(fs.Path(fs.Count - 1)); err != nil {
			t.Errorf("%s mount lost a file: %v", mount, err)
		}
	}
}

// One GC check reads every manifest of the space, and so does the next one
// after anything else was deleted.
func TestBaselineGCRefCheck(t *testing.T) {
	fs := FileSet{Seed: 3, Count: pick(200, 5000), Size: 1 << 10}
	r := newRig(t, smallCDC())
	r.commitFiles(t, fs)
	refs := pipeline.NewSpaceRefs(r.b, space, time.Hour)
	full := map[Op]int64{OpList: 1, OpGet: int64(fs.Count)}

	for _, step := range []struct {
		name string
		want map[Op]int64
	}{
		{"first check", full},
		{"check within the TTL", nil},
		{"check after Invalidate", full},
	} {
		if step.name == "check after Invalidate" {
			refs.Invalidate()
		}
		r.b.Reset()
		if refs.Referenced("no such key") {
			t.Errorf("%s: unknown key is referenced", step.name)
		}
		s := r.b.Snapshot()
		t.Logf("%s, %d files: %s", step.name, fs.Count, s)
		AssertOps(t, step.name, s, step.want)
	}
}

// After truncate(0) a session keeps its low-water mark at 0, so every later
// commit re-cuts and re-checks the whole file: one HEAD per chunk per append.
func TestBaselineAppendAfterTruncate(t *testing.T) {
	opts, size := smallCDC(), 8*mib
	if large() {
		opts, size = chunker.DefaultOptions(), 128*mib
	}
	size += 100 << 10 // stay clear of TestBaselineAlignedAppendFails
	const appends = 3
	run := func(t *testing.T, truncate bool) (s Snapshot, chunks int64) {
		r := newRig(t, opts)
		ses := r.open(t, FileSet{Seed: 4}.UUID(0), "log.bin")
		if truncate {
			if err := ses.Truncate(0); err != nil {
				t.Fatal(err)
			}
		}
		writeStream(t, ses, Random(4, size))
		chunks = int64(len(r.commitCDC(t, ses).Blocks))
		r.b.Reset()
		for i := range int64(appends) {
			if _, err := ses.WriteAt([]byte{1}, size+i); err != nil {
				t.Fatal(err)
			}
			man := r.commitCDC(t, ses)
			if man.Size != size+i+1 {
				t.Fatalf("size = %d after append %d", man.Size, i)
			}
		}
		s = r.b.Snapshot()
		t.Logf("%d MiB in %d chunks, truncate=%v, %d appends: %s", size/mib, chunks, truncate, appends, s)
		return s, chunks
	}

	plain, _ := run(t, false)
	truncated, chunks := run(t, true)
	fixed := map[Op]int64{OpPut: 2 * appends, OpGet: 2 * appends} // last chunk + manifest; manifest twice
	want := func(heads int64) map[Op]int64 {
		return map[Op]int64{OpPut: fixed[OpPut], OpGet: fixed[OpGet], OpStat: heads}
	}
	AssertOps(t, "appends", plain, want(appends))
	AssertOps(t, "appends after truncate", truncated, want(appends*chunks))
}

// Known defect: an append that starts on a staging-block boundary does not
// re-cut the old last chunk. If that chunk is shorter than the minimum, which
// only a last chunk may be, the manifest is invalid and the commit fails. The
// defect goes away with the old write path, so it is recorded, not fixed.
func TestBaselineAlignedAppendFails(t *testing.T) {
	r := newRig(t, smallCDC())
	ses := r.open(t, FileSet{Seed: 8}.UUID(0), "aligned.bin")
	const size = mib // exactly one staging block
	for seed := uint64(0); ; seed++ {
		if seed == 100 {
			t.Fatal("no seed produced a short last chunk")
		}
		writeStream(t, ses, Random(seed, size))
		man := r.commitCDC(t, ses)
		if man.Blocks[len(man.Blocks)-1].Len < int64(r.opts.MinSize) {
			break
		}
	}
	if _, err := ses.WriteAt([]byte{1}, size); err != nil {
		t.Fatal(err)
	}
	for range 2 { // a retry does not help
		_, err := r.commit.CommitCDC(t.Context(), ses)
		if err == nil {
			t.Fatal("the append committed: the defect is fixed, delete this test")
		}
		if !strings.Contains(err.Error(), "below chunking.min_size") {
			t.Fatalf("failed for another reason: %v", err)
		}
	}
}

// A streamed file uploads one chunk at a time, so its commit takes at least
// one HEAD and one PUT round trip per chunk.
func TestBaselineStreamingWriteIsSerial(t *testing.T) {
	const rtt = 10 * time.Millisecond
	size := int64(pick(16, 128)) * mib
	r := newRig(t, smallCDC())
	r.b.SetAllLatency(rtt)
	ses := r.open(t, FileSet{Seed: 5}.UUID(0), "stream.bin")

	writeStream(t, ses, Random(5, size))
	if s := r.b.Snapshot(); s.Requests() != 0 {
		t.Errorf("uploads began before the commit: %s", s)
	}
	start := time.Now()
	chunks := int64(len(r.commitCDC(t, ses).Blocks))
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
	size := int64(pick(16, 512)) * mib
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
