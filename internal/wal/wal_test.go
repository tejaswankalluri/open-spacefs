package wal

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"maps"
	"math/rand/v2"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"
)

var bg = context.Background()

func mustOpen(t testing.TB, fs *simFS, seg, limit int64) *Log {
	t.Helper()
	l, err := Open("/wal", Options{SegmentSize: seg, MaxBytes: limit, fs: fs})
	if err != nil {
		t.Fatal(err)
	}
	return l
}

func mustAppend(t testing.TB, l *Log, payload []byte) Location {
	t.Helper()
	loc, err := l.Append(soon(t), Header{Type: 1, Offset: int64(len(payload))}, payload)
	if err != nil {
		t.Fatal(err)
	}
	return loc
}

// soon is a context that turns an append that hangs into a failure.
func soon(t testing.TB) context.Context {
	ctx, cancel := context.WithTimeout(bg, 10*time.Second)
	t.Cleanup(cancel)
	return ctx
}

func noErr(t testing.TB, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func fill(n int, b byte) []byte { return bytes.Repeat([]byte{b}, n) }

func payloads(t testing.TB, l *Log) (out [][]byte) {
	t.Helper()
	noErr(t, l.Replay(func(_ Record, p []byte) error {
		out = append(out, p)
		return nil
	}))
	return out
}

func eventually(t testing.TB, what string, cond func() bool) {
	t.Helper()
	for end := time.Now().Add(10 * time.Second); time.Now().Before(end); time.Sleep(time.Millisecond) {
		if cond() {
			return
		}
	}
	t.Fatalf("timed out waiting: %s", what)
}

func TestRealFiles(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "a", "b")
	o := Options{SegmentSize: 4096, MaxBytes: 1 << 20}
	l, err := Open(dir, o)
	noErr(t, err)
	if _, err := Open(dir, o); !errors.Is(err, ErrLocked) {
		t.Fatalf("second open: %v", err)
	}
	h := Header{Type: 7, File: [16]byte{1, 2, 3}, Offset: 1 << 40}
	parts := make([][]byte, 1500) // more than IOV_MAX
	for i := range parts {
		parts[i] = []byte{byte(i)}
	}
	loc, err := l.Append(bg, h, parts...)
	noErr(t, err)
	want := bytes.Join(parts, nil)
	empty := mustAppend(t, l, nil)
	for range 20 { // spans segments
		mustAppend(t, l, fill(900, 'x'))
	}
	noErr(t, l.Sync(bg))

	p := make([]byte, 10)
	if n, err := l.ReadAt(loc, p, 1495); n != 5 || err != io.EOF || !bytes.Equal(p[:5], want[1495:]) {
		t.Fatalf("ReadAt = %d, %v", n, err)
	}
	if b, err := l.Read(empty); err != nil || len(b) != 0 {
		t.Fatalf("empty record: %v, %v", b, err)
	}
	if _, err := l.Append(bg, h, make([]byte, l.MaxPayload()+1)); !errors.Is(err, ErrTooLarge) {
		t.Fatalf("oversized append: %v", err)
	}
	mustAppend(t, l, make([]byte, l.MaxPayload()))
	noErr(t, l.Close())
	if _, err := l.Append(bg, h); !errors.Is(err, ErrClosed) {
		t.Fatalf("append after close: %v", err)
	}
	if err := l.Close(); !errors.Is(err, ErrClosed) {
		t.Fatalf("second close: %v", err)
	}

	l, err = Open(dir, o)
	noErr(t, err)
	defer l.Close()
	recs := l.Live()
	if len(recs) != 23 || recs[0].Header != h || recs[0].Location != loc {
		t.Fatalf("reopened: %d records, first %+v", len(recs), recs[0])
	}
	if b, err := l.Read(recs[0].Location); err != nil || !bytes.Equal(b, want) {
		t.Fatalf("content after reopen: %v", err)
	}
	for _, r := range recs {
		noErr(t, l.Release(r.Seq))
	}
	if s := l.Stats(); s.Segments != 1 {
		t.Fatalf("not reclaimed: %+v", s)
	}
	if _, err := l.Read(loc); !errors.Is(err, ErrReleased) {
		t.Fatalf("read after release: %v", err)
	}
}

func TestOptionsValidated(t *testing.T) {
	for _, o := range []Options{{SegmentSize: 10}, {SegmentSize: 2 << 30}, {SegmentSize: 4096, MaxBytes: 5000}, {MaxBytes: -1}} {
		if l, err := Open(t.TempDir(), o); err == nil {
			l.Close()
			t.Errorf("accepted %+v", o)
		}
	}
}

// set replaces the contents of a file, on disk and in the page cache.
func (s *simFS) set(path string, b []byte) {
	s.names[path] = &simInode{cache: b, disk: append([]byte(nil), b...), dirty: map[int]bool{}}
	s.durable = maps.Clone(s.names)
}

func (s *simFS) get(path string) []byte { return append([]byte(nil), s.names[path].cache...) }

const seg1 = "/wal/0000000000000001.wal"

func TestTruncateAtEveryOffset(t *testing.T) {
	for _, hint := range []bool{true, false} {
		fs := newSimFS()
		l := mustOpen(t, fs, 4096, 1<<20)
		ends := []int64{segHeaderSize}
		const synced, total = 3, 6
		for i := range total {
			loc := mustAppend(t, l, fill(30+i, byte('a'+i)))
			ends = append(ends, loc.Offset+loc.Length)
			if i == synced-1 {
				noErr(t, l.Sync(bg))
			}
		}
		fs.processCrash()
		if !hint {
			delete(fs.names, "/wal/synced")
		}
		data := fs.get(seg1)
		for cut := 0; cut <= len(data); cut++ {
			c := fs.clone()
			c.set(seg1, data[:cut])
			whole := 0
			for whole < total && ends[whole+1] <= int64(cut) {
				whole++
			}
			l, err := Open("/wal", Options{SegmentSize: 4096, fs: c})
			if cut < segHeaderSize || hint && whole < synced {
				if !errors.Is(err, ErrCorrupt) {
					t.Fatalf("hint %v, cut %d: lost synced records, got %v", hint, cut, err)
				}
				if len(c.get(seg1)) != cut {
					t.Fatalf("cut %d: file changed by a failed open", cut)
				}
				continue
			}
			if err != nil {
				t.Fatalf("hint %v, cut %d: %v", hint, cut, err)
			}
			got := payloads(t, l)
			if len(got) != whole {
				t.Fatalf("cut %d: %d records, want %d", cut, len(got), whole)
			}
			if torn := l.Stats().TornBytes; torn != int64(cut)-ends[whole] {
				t.Fatalf("cut %d: TornBytes = %d", cut, torn)
			}
			loc := mustAppend(t, l, []byte("after"))
			if loc.Seq <= total {
				t.Fatalf("cut %d: seq %d reused", cut, loc.Seq)
			}
			noErr(t, l.Close())
			l = mustOpen(t, c, 4096, 1<<20)
			if got := payloads(t, l); len(got) != whole+1 || string(got[whole]) != "after" {
				t.Fatalf("cut %d: second open has %d records", cut, len(got))
			}
		}
	}
}

func TestBitFlips(t *testing.T) {
	fs := newSimFS()
	l := mustOpen(t, fs, 512, 1<<20)
	for i := range 11 {
		mustAppend(t, l, fill(60, byte(i)))
	}
	noErr(t, l.Sync(bg)) // 11 records in segments 1 to 4, all synced
	mustAppend(t, l, fill(60, 'u'))
	unsynced := l.Live()[11].Location
	fs.processCrash()
	noHint := fs.clone()
	delete(noHint.names, "/wal/synced")

	flips := func(base *simFS, path string, check func(off int, c *simFS, l *Log, err error)) {
		data := base.get(path)
		for off := range data {
			c := base.clone()
			b := append([]byte(nil), data...)
			b[off] ^= 1 << (off % 8)
			c.set(path, b)
			l, err := Open("/wal", Options{SegmentSize: 512, fs: c})
			if err != nil && !bytes.Equal(c.get(path), b) {
				t.Fatalf("%s offset %d: failed open changed the file", path, off)
			}
			check(off, c, l, err)
		}
	}
	mustBeCorrupt := func(off int, _ *simFS, _ *Log, err error) {
		var ce *CorruptError
		if !errors.As(err, &ce) || !errors.Is(err, ErrCorrupt) {
			t.Fatalf("offset %d: %v", off, err)
		}
	}
	for id := 1; id <= 3; id++ {
		flips(noHint, "/wal/"+segName(uint64(id)), mustBeCorrupt)
	}
	last := "/wal/" + segName(unsynced.Segment)
	tornFrom := int(unsynced.Offset) - frameHeaderSize
	flips(fs, last, func(off int, c *simFS, l *Log, err error) {
		if off < tornFrom {
			mustBeCorrupt(off, c, l, err)
		} else if err != nil || len(payloads(t, l)) != 11 {
			t.Fatalf("offset %d in the unsynced tail: %v", off, err)
		}
	})
	// Without the hint, the later record still proves that its predecessors had
	// been synced.
	flips(noHint, last, func(off int, c *simFS, l *Log, err error) {
		if off < tornFrom {
			mustBeCorrupt(off, c, l, err)
		}
	})
	// Damage to release marks or the hint never loses a record.
	flips(fs, "/wal/"+relName(2), func(off int, _ *simFS, l *Log, err error) {
		if err != nil || len(payloads(t, l)) != 12 {
			t.Fatalf("release file offset %d: %v", off, err)
		}
	})
	flips(fs, "/wal/synced", func(off int, _ *simFS, l *Log, err error) {
		if err != nil || len(payloads(t, l)) != 12 {
			t.Fatalf("synced file offset %d: %v", off, err)
		}
	})
}

func TestMissingOrShortenedSegment(t *testing.T) {
	fs := newSimFS()
	l := mustOpen(t, fs, 512, 1<<20)
	var locs []Location
	for i := range 12 {
		locs = append(locs, mustAppend(t, l, fill(60, byte(i))))
	}
	noErr(t, l.Close())
	for id := uint64(1); id <= 4; id++ {
		path := "/wal/" + segName(id)
		c := fs.clone()
		delete(c.names, path)
		if _, err := Open("/wal", Options{SegmentSize: 512, fs: c}); !errors.Is(err, ErrCorrupt) {
			t.Errorf("segment %d missing: %v", id, err)
		}
		c = fs.clone()
		c.set(path, c.get(path)[:segHeaderSize+frameHeaderSize+60]) // a clean record boundary
		if _, err := Open("/wal", Options{SegmentSize: 512, fs: c}); !errors.Is(err, ErrCorrupt) {
			t.Errorf("segment %d shortened: %v", id, err)
		}
	}
	// A segment that was reclaimed is not reported as missing.
	l = mustOpen(t, fs, 512, 1<<20)
	for _, loc := range locs {
		if loc.Segment == 2 {
			noErr(t, l.Release(loc.Seq))
		}
	}
	if fs.names["/wal/"+segName(2)] != nil {
		t.Fatal("dead segment still there")
	}
	fs.powerLoss(rand.New(rand.NewPCG(1, 1)))
	l = mustOpen(t, fs, 512, 1<<20)
	if n := len(l.Live()); n < 9 {
		t.Fatalf("%d live records", n)
	}
}

// A torn record whose payload quotes earlier log contents must not be taken for
// proof of corruption.
func TestTornRecordContainingLogCopy(t *testing.T) {
	fs := newSimFS()
	l := mustOpen(t, fs, 4096, 1<<20)
	mustAppend(t, l, []byte("one"))
	noErr(t, l.Sync(bg))
	mustAppend(t, l, []byte("two"))
	noErr(t, l.Sync(bg))
	mustAppend(t, l, fs.get(seg1))
	fs.processCrash()
	b := fs.get(seg1)
	fs.set(seg1, b[:len(b)-1])
	l = mustOpen(t, fs, 4096, 1<<20)
	if got := payloads(t, l); len(got) != 2 {
		t.Fatalf("%d records", len(got))
	}
}

func TestReadErrorIsNotATornTail(t *testing.T) {
	fs := newSimFS()
	l := mustOpen(t, fs, 4096, 1<<20)
	mustAppend(t, l, []byte("x"))
	noErr(t, l.Close())
	before := fs.get(seg1)
	bad := &failingReads{simFS: fs}
	_, err := Open("/wal", Options{SegmentSize: 4096, fs: bad})
	if !errors.Is(err, syscall.EIO) || errors.Is(err, ErrCorrupt) {
		t.Fatalf("got %v", err)
	}
	if !bytes.Equal(before, fs.get(seg1)) {
		t.Fatal("segment changed")
	}
}

type failingReads struct{ *simFS }

func (f *failingReads) OpenFile(path string, flag int) (file, error) {
	h, err := f.simFS.OpenFile(path, flag)
	return failingFile{h}, err
}

type failingFile struct{ file }

func (f failingFile) ReadAt(p []byte, off int64) (int, error) {
	if off >= segHeaderSize {
		return 0, syscall.EIO
	}
	return f.file.ReadAt(p, off)
}

func TestGroupCommit(t *testing.T) {
	fs := newSimFS()
	l := mustOpen(t, fs, 1<<20, 1<<22)
	mustAppend(t, l, nil)
	fs.syncDelay = 2 * time.Millisecond
	before := l.Stats().Syncs
	const workers, each = 32, 10
	var wg sync.WaitGroup
	for range workers {
		wg.Go(func() {
			for range each {
				loc, err := l.Append(bg, Header{}, []byte("x"))
				if err == nil {
					err = l.Sync(bg)
				}
				l.mu.Lock()
				synced := l.synced
				l.mu.Unlock()
				if err != nil || synced < loc.Seq {
					t.Errorf("record %d, synced to %d: %v", loc.Seq, synced, err)
				}
			}
		})
	}
	wg.Wait()
	syncs := l.Stats().Syncs - before
	t.Logf("%d Sync calls, %d disk syncs", workers*each, syncs)
	if syncs > workers*each/4 {
		t.Fatalf("%d disk syncs for %d calls: not batched", syncs, workers*each)
	}
	n := fs.syncs.Load()
	noErr(t, l.Sync(bg))
	if fs.syncs.Load() != n {
		t.Fatal("Sync with nothing new went to disk")
	}
}

func TestSyncCancel(t *testing.T) {
	fs := newSimFS()
	l := mustOpen(t, fs, 4096, 1<<20)
	mustAppend(t, l, []byte("x"))
	l.syncSem <- struct{}{} // a slow sync is running
	ctx, cancel := context.WithTimeout(bg, 5*time.Millisecond)
	defer cancel()
	if err := l.Sync(ctx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatal(err)
	}
	<-l.syncSem
	noErr(t, l.Sync(bg))
}

func TestFailedSyncIsSticky(t *testing.T) {
	fs := newSimFS()
	l := mustOpen(t, fs, 4096, 1<<20)
	old := mustAppend(t, l, []byte("old"))
	noErr(t, l.Sync(bg))
	lost := mustAppend(t, l, []byte("never stored"))
	fs.onSync = func(string) error { return syscall.EIO }
	if err := l.Sync(bg); !errors.Is(err, ErrSyncFailed) || !errors.Is(err, syscall.EIO) {
		t.Fatalf("first: %v", err)
	}
	fs.onSync = nil // the kernel would now report success
	if err := l.Sync(bg); !errors.Is(err, ErrSyncFailed) {
		t.Fatalf("second sync: %v", err)
	}
	if _, err := l.Append(bg, Header{}, nil); !errors.Is(err, ErrSyncFailed) {
		t.Fatalf("append: %v", err)
	}
	if b, err := l.Read(lost); err != nil || string(b) != "never stored" {
		t.Fatalf("read: %q, %v", b, err)
	}
	noErr(t, l.Release(old.Seq))
	if err := l.Close(); !errors.Is(err, ErrSyncFailed) {
		t.Fatalf("close: %v", err)
	}
	// The record is still in the page cache but its pages are clean. Once a new
	// Open has returned it, it must really be on disk.
	l = mustOpen(t, fs, 4096, 1<<20)
	if got := payloads(t, l); len(got) != 1 || string(got[0]) != "never stored" {
		t.Fatalf("after reopen: %q", got)
	}
	for seed := range uint64(20) {
		c := fs.clone()
		c.names, c.durable = fs.names, fs.durable
		c.powerLoss(rand.New(rand.NewPCG(seed, 0)))
		l = mustOpen(t, c, 4096, 1<<20)
		found := false
		for _, p := range payloads(t, l) {
			found = found || string(p) == "never stored"
		}
		if !found {
			t.Fatal("record reported by Open was not durable")
		}
	}
}

func TestDirSyncFailureIsSticky(t *testing.T) {
	fs := newSimFS()
	l := mustOpen(t, fs, 4096, 1<<20)
	fs.onSyncDir = func() error { return syscall.EIO }
	if _, err := l.Append(bg, Header{}, nil); !errors.Is(err, ErrSyncFailed) {
		t.Fatal(err)
	}
	fs.onSyncDir = nil
	if err := l.Sync(bg); !errors.Is(err, ErrSyncFailed) {
		t.Fatal(err)
	}
}

func TestDiskFull(t *testing.T) {
	fs := newSimFS()
	l := mustOpen(t, fs, 16<<10, 1<<20)
	var kept []Location
	fs.capacity = 200 << 10
	for {
		loc, err := l.Append(bg, Header{}, fill(2000, byte(len(kept))))
		if err != nil {
			if !errors.Is(err, syscall.ENOSPC) {
				t.Fatal(err)
			}
			break
		}
		kept = append(kept, loc)
	}
	noErr(t, l.Sync(bg)) // still usable
	for i, loc := range kept {
		if b, err := l.Read(loc); err != nil || !bytes.Equal(b, fill(2000, byte(i))) {
			t.Fatalf("record %d: %v", i, err)
		}
	}
	// A full disk must not prevent opening the log, or giving space back.
	noErr(t, l.Close())
	fs.mu.Lock()
	fs.capacity = fs.usedBytes()
	fs.mu.Unlock()
	l = mustOpen(t, fs, 16<<10, 1<<20)
	if n := len(l.Live()); n != len(kept) {
		t.Fatalf("%d records, want %d", n, len(kept))
	}
	half := len(kept) / 2
	for _, loc := range kept[:half] {
		noErr(t, l.Release(loc.Seq))
	}
	mustAppend(t, l, []byte("fits again"))
	noErr(t, l.Close())
	l = mustOpen(t, fs, 16<<10, 1<<20)
	if n := len(l.Live()); n != len(kept)-half+1 {
		t.Fatalf("%d records at the end", n)
	}
}

// Release marks that do not fit on the disk are kept and stored later.
func TestReleaseOnFullDisk(t *testing.T) {
	fs := newSimFS()
	l := mustOpen(t, fs, 64<<10, 1<<20)
	var odd, even []uint64 // not contiguous, so each needs its own mark
	for i := range 400 {
		if loc := mustAppend(t, l, nil); i%2 == 1 {
			odd = append(odd, loc.Seq)
		} else {
			even = append(even, loc.Seq)
		}
	}
	fs.capacity = fs.usedBytes()
	if err := l.Release(odd...); !errors.Is(err, syscall.ENOSPC) {
		t.Fatal(err)
	}
	if n := len(l.Live()); n != 200 {
		t.Fatalf("%d live", n)
	}
	fs.capacity = 0
	noErr(t, l.Release(even[0]))
	fs.processCrash()
	l = mustOpen(t, fs, 64<<10, 1<<20)
	if n := len(l.Live()); n != 199 {
		t.Fatalf("%d live after reopen", n)
	}
}

func TestCompactSkipsDamagedSegment(t *testing.T) {
	fs := newSimFS()
	l := mustOpen(t, fs, 512, 1<<20)
	var locs []Location
	for range 7 { // three per segment
		locs = append(locs, mustAppend(t, l, fill(60, 'x')))
	}
	noErr(t, l.Release(locs[0].Seq, locs[3].Seq))
	fs.names[seg1].cache[locs[1].Offset] ^= 1
	if _, err := l.Compact(bg, 1); !errors.Is(err, ErrCorrupt) {
		t.Fatal(err)
	}
	if fs.names["/wal/"+segName(1)] == nil || fs.names["/wal/"+segName(2)] != nil {
		t.Fatal("segment 1 should stay and segment 2 go")
	}
}

func TestFailedWriteLeavesNoTrace(t *testing.T) {
	for _, truncFails := range []bool{false, true} {
		fs := newSimFS()
		l := mustOpen(t, fs, 4096, 1<<20)
		mustAppend(t, l, []byte("first"))
		used := l.Stats().UsedBytes
		fs.onWrite = func(_ string, n int) (int, error) { return n / 2, syscall.EIO }
		if truncFails {
			fs.onTrunc = func(string) error { return syscall.EIO }
		}
		if _, err := l.Append(bg, Header{}, fill(500, 'x')); !errors.Is(err, syscall.EIO) {
			t.Fatal(err)
		}
		fs.onWrite = nil
		if truncFails { // refuses to write until the leftovers are gone
			if _, err := l.Append(bg, Header{}, nil); !errors.Is(err, syscall.EIO) {
				t.Fatal(err)
			}
			fs.onTrunc = nil
		}
		if u := l.Stats().UsedBytes; u != used {
			t.Fatalf("used %d, want %d", u, used)
		}
		// Short writes without an error are completed.
		fs.onWrite = func(_ string, n int) (int, error) { return (n + 1) / 2, nil }
		mustAppend(t, l, fill(300, 'y'))
		fs.onWrite = nil
		mustAppend(t, l, []byte("last"))
		fs.processCrash()
		l = mustOpen(t, fs, 4096, 1<<20)
		got := payloads(t, l)
		if len(got) != 3 || !bytes.Equal(got[1], fill(300, 'y')) || string(got[2]) != "last" {
			t.Fatalf("replayed %q", got)
		}
		if l.Stats().TornBytes != 0 {
			t.Fatal("leftovers of the failed write are still there")
		}
	}
}

func TestBackpressure(t *testing.T) {
	fs := newSimFS()
	l := mustOpen(t, fs, 1024, 2048)
	var locs []Location
	for range 4 { // 480-byte frames, two per segment
		locs = append(locs, mustAppend(t, l, fill(400, 'a')))
	}
	ctx, cancel := context.WithCancel(bg)
	errc := make(chan error, 1)
	blocked := func(ctx context.Context) {
		_, err := l.Append(ctx, Header{}, fill(400, 'b'))
		errc <- err
	}
	go blocked(ctx)
	eventually(t, "append blocks", func() bool { return l.Stats().Blocked == 1 })
	cancel()
	if err := <-errc; !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	if s := l.Stats(); s.Blocked != 0 || s.UsedBytes > s.MaxBytes {
		t.Fatalf("after cancel: %+v", s)
	}

	go blocked(bg)
	eventually(t, "append blocks", func() bool { return l.Stats().Blocked == 1 })
	noErr(t, l.Release(locs[0].Seq)) // segment 1 still has a live record
	select {
	case err := <-errc:
		t.Fatalf("append returned without space: %v", err)
	case <-time.After(20 * time.Millisecond):
	}
	noErr(t, l.Release(locs[1].Seq))
	noErr(t, <-errc)

	mustAppend(t, l, fill(400, 'c')) // the segment freed above is full again
	go blocked(bg)
	eventually(t, "append blocks", func() bool { return l.Stats().Blocked == 1 })
	noErr(t, l.Close())
	if err := <-errc; !errors.Is(err, ErrClosed) {
		t.Fatal(err)
	}
}

// The space is all in the active segment, which cannot be deleted in place.
func TestBackpressureActiveSegmentDead(t *testing.T) {
	fs := newSimFS()
	l := mustOpen(t, fs, 1024, 2048)
	for range 50 {
		for range 4 {
			ctx, cancel := context.WithTimeout(bg, 5*time.Second)
			loc, err := l.Append(ctx, Header{}, fill(800, 'a'))
			cancel()
			noErr(t, err)
			noErr(t, l.Release(loc.Seq))
		}
	}
	if s := l.Stats(); s.UsedBytes > s.MaxBytes {
		t.Fatalf("%+v", s)
	}
}

func TestCompactUnblocksAppend(t *testing.T) {
	fs := newSimFS()
	l := mustOpen(t, fs, 1024, 4096)
	var pinned []Location
	for i := 0; l.Stats().UsedBytes+280 <= 4096; i++ {
		loc := mustAppend(t, l, fill(200, byte(i)))
		if i%3 == 0 {
			pinned = append(pinned, loc)
		} else {
			noErr(t, l.Release(loc.Seq))
		}
	}
	errc := make(chan error, 1)
	go func() {
		_, err := l.Append(bg, Header{}, fill(200, 'n'))
		errc <- err
	}()
	eventually(t, "append blocks", func() bool { return l.Stats().Blocked == 1 })
	moved, err := l.Compact(bg, 0.5)
	if err != nil || moved == 0 {
		t.Fatalf("moved %d: %v", moved, err)
	}
	noErr(t, <-errc)
	for _, loc := range pinned { // the old Locations still work
		if b, err := l.Read(loc); err != nil || len(b) != 200 {
			t.Fatal(err)
		}
	}
	fs.processCrash()
	l = mustOpen(t, fs, 1024, 4096)
	live := l.Live()
	if len(live) != len(pinned)+1 {
		t.Fatalf("%d live, want %d", len(live), len(pinned)+1)
	}
	for i, loc := range pinned { // relocation did not change the order
		if live[i].Seq != loc.Seq {
			t.Fatalf("position %d: seq %d, want %d", i, live[i].Seq, loc.Seq)
		}
	}
}

func TestConcurrent(t *testing.T) {
	dir := t.TempDir()
	o := Options{SegmentSize: 16 << 10, MaxBytes: 64 << 10}
	l, err := Open(dir, o)
	noErr(t, err)
	stop := make(chan struct{})
	var helpers, workers sync.WaitGroup
	helpers.Go(func() {
		for {
			select {
			case <-stop:
				return
			case <-time.After(time.Millisecond):
			}
			if _, err := l.Compact(bg, 0.7); err != nil {
				t.Errorf("compact: %v", err)
				return
			}
			l.Live()
			if s := l.Stats(); s.UsedBytes > s.MaxBytes+2*o.SegmentSize {
				t.Errorf("cap exceeded: %+v", s)
			}
		}
	})
	const nWorkers, each = 8, 150
	var kept sync.Map
	var bytesIn atomic.Int64
	for w := range nWorkers {
		workers.Go(func() {
			rng := rand.New(rand.NewPCG(uint64(w), 9))
			type rec struct {
				loc  Location
				data []byte
			}
			var mine []rec
			prev := uint64(0)
			for i := range each {
				data := fill(rng.IntN(1500), byte(w*31+i))
				loc, err := l.Append(bg, Header{File: [16]byte{byte(w)}}, data)
				if err != nil {
					t.Errorf("append: %v", err)
					return
				}
				if loc.Seq <= prev {
					t.Errorf("seq %d after %d", loc.Seq, prev)
				}
				prev = loc.Seq
				bytesIn.Add(int64(len(data)))
				mine = append(mine, rec{loc, data})
				if rng.IntN(3) == 0 {
					if err := l.Sync(bg); err != nil {
						t.Errorf("sync: %v", err)
					}
				}
				r := mine[rng.IntN(len(mine))]
				if b, err := l.Read(r.loc); err != nil || !bytes.Equal(b, r.data) {
					t.Errorf("read %d: %v", r.loc.Seq, err)
				}
				for len(mine) > 3 {
					k := rng.IntN(len(mine))
					// Another goroutine may still be reading it.
					done := make(chan struct{})
					go func(r rec) {
						defer close(done)
						b, err := l.Read(r.loc)
						if err == nil && !bytes.Equal(b, r.data) || err != nil && !errors.Is(err, ErrReleased) {
							t.Errorf("racing read %d: %v", r.loc.Seq, err)
						}
					}(mine[k])
					if err := l.Release(mine[k].loc.Seq); err != nil {
						t.Errorf("release: %v", err)
					}
					<-done
					mine = append(mine[:k], mine[k+1:]...)
				}
			}
			for _, r := range mine {
				kept.Store(r.loc.Seq, r.data)
			}
		})
	}
	workers.Wait()
	close(stop)
	helpers.Wait()
	noErr(t, l.Close())
	l, err = Open(dir, o)
	noErr(t, err)
	defer l.Close()
	n := 0
	noErr(t, l.Replay(func(r Record, p []byte) error {
		want, ok := kept.Load(r.Seq)
		if !ok || !bytes.Equal(want.([]byte), p) {
			return fmt.Errorf("record %d: unexpected or different", r.Seq)
		}
		n++
		return nil
	}))
	if n != nWorkers*3 {
		t.Fatalf("%d records left", n)
	}
	t.Logf("%d KiB through a %d KiB log", bytesIn.Load()>>10, o.MaxBytes>>10)
}

// While a release races with relocation, either copy might survive a crash.
func TestReleaseDuringRelocation(t *testing.T) {
	t.Run("one", func(t *testing.T) { testReleaseDuringRelocation(t, false) })
	// The old segment is then dead, but deleting it would forget the release.
	t.Run("all", func(t *testing.T) { testReleaseDuringRelocation(t, true) })
}

func testReleaseDuringRelocation(t *testing.T, all bool) {
	for crashAfter := 0; crashAfter < 40; crashAfter++ {
		fs := newSimFS()
		l := mustOpen(t, fs, 512, 1<<20)
		loc := mustAppend(t, l, fill(100, 'a'))
		other := mustAppend(t, l, fill(100, 'b'))
		last := mustAppend(t, l, fill(300, 'c')) // segment 2
		seqs, want := []uint64{loc.Seq}, []uint64{other.Seq, last.Seq}
		if all {
			seqs, want = []uint64{loc.Seq, other.Seq}, []uint64{last.Seq}
		}
		released := false
		fs.onSync = func(path string) error {
			l.mu.Lock()
			copied := l.appended == 5
			l.mu.Unlock()
			if !released && copied && strings.Contains(path, ".wal") {
				released = true
				fs.mu.Unlock() // the copy exists but is not yet synced
				if err := l.Release(seqs...); err != nil {
					t.Error(err)
				}
				fs.mu.Lock()
				fs.fuse = crashAfter
			}
			return nil
		}
		err := l.Relocate(bg, loc.Seq, other.Seq)
		if err != nil && !fs.isDead() {
			t.Fatal(err)
		}
		if !released {
			t.Fatal("no sync happened")
		}
		fs.onSync = nil
		for i := range 3 {
			fs.processCrash()
			l = mustOpen(t, fs, 512, 1<<20)
			live := l.Live()
			if len(live) != len(want)+i || live[0].Seq != want[0] {
				t.Fatalf("crash after %d, reopen %d: live %+v", crashAfter, i, live)
			}
			// Starts a segment, which discards the marks of the deleted one.
			// That must not revive the copy.
			mustAppend(t, l, nil)
		}
	}
}

func benchAppend(b *testing.B, size, workers int, syncEach bool) {
	l, err := Open(b.TempDir(), Options{MaxBytes: 256 << 20})
	noErr(b, err)
	defer l.Close()
	data := make([]byte, size)
	b.SetBytes(int64(size))
	b.ResetTimer()
	var wg sync.WaitGroup
	var left atomic.Int64
	left.Store(int64(b.N))
	for range workers {
		wg.Go(func() {
			for left.Add(-1) >= 0 {
				loc, err := l.Append(bg, Header{}, data)
				if err == nil && syncEach {
					err = l.Sync(bg)
				}
				if err == nil {
					err = l.Release(loc.Seq)
				}
				if err != nil {
					b.Error(err)
					return
				}
			}
		})
	}
	wg.Wait()
	b.ReportMetric(float64(b.N)/b.Elapsed().Seconds(), "ops/s")
	b.ReportMetric(float64(l.Stats().Syncs)/float64(b.N), "disksyncs/op")
}

func BenchmarkAppend4K(b *testing.B)         { benchAppend(b, 4<<10, 1, false) }
func BenchmarkAppend128K(b *testing.B)       { benchAppend(b, 128<<10, 1, false) }
func BenchmarkAppendSync4Kx1(b *testing.B)   { benchAppend(b, 4<<10, 1, true) }
func BenchmarkAppendSync4Kx16(b *testing.B)  { benchAppend(b, 4<<10, 16, true) }
func BenchmarkAppendSync4Kx128(b *testing.B) { benchAppend(b, 4<<10, 128, true) }

// TestReadRecord: the header comes from the disk, and any damage to it or to the
// payload is found, also if another intact frame is in its place.
func TestReadRecord(t *testing.T) {
	fs := newSimFS()
	l := mustOpen(t, fs, 4096, 1<<20)
	want := map[uint64]Header{}
	add := func(typ uint16, b []byte) Location {
		h := Header{Type: typ, File: [16]byte{byte(typ), 1, 15: 9}, Offset: int64(typ) * 100}
		loc, err := l.Append(soon(t), h, b)
		noErr(t, err)
		want[loc.Seq] = h
		return loc
	}
	add(1, fill(50, 'a'))
	loc := add(2, fill(50, 'b'))
	add(3, fill(50, 'c'))
	add(4, nil)
	same := func(l *Log) {
		t.Helper()
		for _, r := range l.Live() {
			h, b, err := l.ReadRecord(r.Location)
			noErr(t, err)
			p, err := l.Read(r.Location)
			noErr(t, err)
			if h != want[r.Seq] || !bytes.Equal(b, p) {
				t.Errorf("record %d: %+v, %q", r.Seq, h, b)
			}
		}
	}
	same(l)
	noErr(t, l.Sync(bg))

	node := fs.names[seg1]
	from := loc.Offset - frameHeaderSize
	n := frameHeaderSize + loc.Length
	corrupt := func(what string) {
		t.Helper()
		_, _, err := l.ReadRecord(loc)
		var ce *CorruptError
		if !errors.As(err, &ce) || ce.Offset != from {
			t.Errorf("%s: %v", what, err)
		}
	}
	for off := from; off < from+n; off++ {
		node.cache[off] ^= 1 << (off % 8)
		corrupt(fmt.Sprint("a flip at ", off-from))
		node.cache[off] ^= 1 << (off % 8)
	}
	frame := bytes.Clone(node.cache[from:][:n])
	copy(node.cache[from:], node.cache[from-n:][:n]) // of the same size
	corrupt("the frame before")
	copy(node.cache[from:], frame)
	h, _ := decodeFrameHeader(frame)
	h.logID++
	h.encode(node.cache[from:])
	corrupt("the frame of another log")
	copy(node.cache[from:], frame)
	node.cache = node.cache[:from+n-1]
	corrupt("a short segment")
	node.cache = append(node.cache, frame[n-1])

	noErr(t, l.Release(loc.Seq))
	if _, _, err := l.ReadRecord(loc); !errors.Is(err, ErrReleased) {
		t.Error(err)
	}
	noErr(t, l.Close())
}
