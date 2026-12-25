package wal

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"hash/crc32"
	"math/rand/v2"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"
)

// Tests of single failure scenarios. TestModelFaults covers their combinations.

// afterPowerLoss runs check on the state after many different power losses.
func afterPowerLoss(t *testing.T, build func() *simFS, o Options, check func(l *Log)) {
	t.Helper()
	for seed := range uint64(100) {
		fs := build()
		fs.powerLoss(rand.New(rand.NewPCG(seed, 5)))
		o.fs = fs
		l, err := Open("/wal", o)
		if err != nil {
			t.Fatalf("power loss %d: %v", seed, err)
		}
		check(l)
	}
}

func isLive(l *Log, seq uint64) bool {
	return slices.ContainsFunc(l.Live(), func(r Record) bool { return r.Seq == seq })
}

// blockedAppend starts an append and waits until it waits for space.
func blockedAppend(t *testing.T, l *Log, ctx context.Context, n int) chan error {
	t.Helper()
	before := l.Stats().Blocked
	errc := make(chan error, 1)
	go func() {
		_, err := l.Append(ctx, Header{}, make([]byte, n))
		errc <- err
	}()
	eventually(t, "append blocks", func() bool { return l.Stats().Blocked == before+1 })
	return errc
}

func result(t *testing.T, errc chan error) error {
	t.Helper()
	select {
	case err := <-errc:
		return err
	case <-time.After(5 * time.Second):
		t.Fatal("append hangs")
		return nil
	}
}

// halfWrites makes writes store half their data and fail.
func halfWrites(_ string, n int) (int, error) { return n / 2, syscall.EIO }

func TestTruncatedTailIsSyncedBeforeSealing(t *testing.T) {
	t.Run("truncate fails first", func(t *testing.T) {
		afterPowerLoss(t, func() *simFS {
			fs := newSimFS()
			l := mustOpen(t, fs, 512, 1<<20)
			mustAppend(t, l, fill(100, 'a'))
			fs.onWrite = halfWrites
			fs.onTrunc = func(string) error { return syscall.EIO }
			if _, err := l.Append(soon(t), Header{}, fill(150, 'b')); err == nil {
				t.Fatal("append succeeded")
			}
			fs.onWrite, fs.onTrunc = nil, nil
			noErr(t, l.Sync(bg))             // stores the leftovers as well
			mustAppend(t, l, fill(300, 'c')) // truncates, then rotates
			noErr(t, l.Sync(bg))
			return fs
		}, Options{SegmentSize: 512}, func(l *Log) {
			if n := len(l.Live()); n != 2 {
				t.Fatalf("%d records", n)
			}
		})
	})
	t.Run("sync before truncate", func(t *testing.T) {
		afterPowerLoss(t, func() *simFS {
			fs := newSimFS()
			l := mustOpen(t, fs, 512, 1<<20)
			mustAppend(t, l, fill(100, 'a'))
			fs.onWrite = func(p string, n int) (int, error) {
				if n < 200 { // the second half
					fs.mu.Unlock()
					noErr(t, l.Sync(bg))
					fs.mu.Lock()
					return 0, syscall.ENOSPC
				}
				return n / 2, nil
			}
			if _, err := l.Append(soon(t), Header{}, fill(150, 'b')); !errors.Is(err, syscall.ENOSPC) {
				t.Fatal(err)
			}
			fs.onWrite = nil
			mustAppend(t, l, fill(300, 'c'))
			noErr(t, l.Sync(bg))
			return fs
		}, Options{SegmentSize: 512}, func(l *Log) {
			if n := len(l.Live()); n != 2 {
				t.Fatalf("%d records", n)
			}
		})
	})
}

// failRelocation returns a log whose relocation of x (and of y, if it is live)
// into segment 3 failed to sync. z fills segment 2.
func failRelocation(t *testing.T, fs *simFS) (l *Log, x, y, z uint64) {
	l = mustOpen(t, fs, 512, 1<<20)
	x = mustAppend(t, l, fill(100, 'x')).Seq
	y = mustAppend(t, l, fill(100, 'y')).Seq
	z = mustAppend(t, l, fill(300, 'z')).Seq
	noErr(t, l.Sync(bg))
	fs.onSync = func(p string) error {
		l.mu.Lock()
		defer l.mu.Unlock()
		if strings.Contains(p, segName(3)) && l.appended > z {
			return syscall.EIO
		}
		return nil
	}
	if err := l.Relocate(bg, x, y); !errors.Is(err, ErrSyncFailed) {
		t.Fatalf("relocate: %v", err)
	}
	fs.onSync = nil
	return l, x, y, z
}

func TestRelocateFailedSync(t *testing.T) {
	// The originals must survive: the copies never reached the disk.
	var x, y uint64
	afterPowerLoss(t, func() *simFS {
		fs := newSimFS()
		_, x, y, _ = failRelocation(t, fs)
		return fs
	}, Options{SegmentSize: 512}, func(l *Log) {
		if !isLive(l, x) || !isLive(l, y) {
			t.Fatal("synced record lost")
		}
	})

	// A release afterwards must cover the copies.
	for _, reopens := range []int{1, 3} {
		fs := newSimFS()
		l, x, y, z := failRelocation(t, fs)
		noErr(t, l.Release(x, y, z))
		l.Close()
		for range reopens {
			l = mustOpen(t, fs, 512, 1<<20)
			if live := l.Live(); len(live) > 0 && live[0].Seq <= z {
				t.Fatalf("released record %d came back", live[0].Seq)
			}
			mustAppend(t, l, nil)
			fs.processCrash()
		}
	}

	// If it cannot be stored, Release says so and the segment stays.
	fs := newSimFS()
	l, x, y, _ := failRelocation(t, fs)
	fs.onWrite = func(string, int) (int, error) {
		fs.onWrite = nil // only the first write fails
		return 0, syscall.EIO
	}
	if err := l.Release(x, y); !errors.Is(err, syscall.EIO) {
		t.Fatal(err)
	}
	if fs.names[seg1] == nil {
		t.Fatal("segment deleted although its marks are not stored")
	}
	noErr(t, l.Release())
	fs.processCrash()
	l = mustOpen(t, fs, 512, 1<<20)
	if isLive(l, x) || isLive(l, y) {
		t.Fatal("released record came back")
	}
}

func TestRelocateStoresMarks(t *testing.T) {
	fs := newSimFS()
	l := mustOpen(t, fs, 512, 1<<20)
	x := mustAppend(t, l, fill(100, 'x')).Seq
	mustAppend(t, l, fill(100, 'y'))
	mustAppend(t, l, fill(300, 'z'))
	noErr(t, l.Relocate(bg, x))
	r, _, err := decodeRelFile(fs.get("/wal/"+relName(1)), 1)
	if err != nil || !slices.Equal(r.entries, []relEntry{{relMoved, x, 1}}) {
		t.Fatalf("marks of segment 1: %+v, %v", r.entries, err)
	}
}

// releaseDuringSync releases seqs while the relocated copies are being synced.
func releaseDuringSync(t *testing.T, fs *simFS, l *Log, copied uint64, seqs ...uint64) {
	done := false
	fs.onSync = func(p string) error {
		l.mu.Lock()
		now := l.appended == copied
		l.mu.Unlock()
		if !done && now && strings.Contains(p, ".wal") {
			done = true
			fs.mu.Unlock()
			noErr(t, l.Release(seqs...))
			fs.mu.Lock()
		}
		return nil
	}
	t.Cleanup(func() {
		if !done {
			t.Error("release did not happen")
		}
	})
}

// A release that arrives while the record is being moved ends up in the file of
// the copy as a release, not as "moved": it has to hold for both.
func TestReleaseWhileMovingCoversBothCopies(t *testing.T) {
	fs := newSimFS()
	l := mustOpen(t, fs, 512, 1<<20)
	x := mustAppend(t, l, fill(100, 'x')).Seq
	mustAppend(t, l, fill(100, 'y'))
	mustAppend(t, l, fill(300, 'z'))
	releaseDuringSync(t, fs, l, 4, x)
	noErr(t, l.Relocate(bg, x))
	fs.processCrash()
	// Power loss may keep the mark of the copy and lose that of the original.
	fs.set("/wal/"+relName(1), relInitial(l.segs[1].hdr))
	l = mustOpen(t, fs, 512, 1<<20)
	if isLive(l, x) {
		t.Fatal("released record came back")
	}
}

// While a record is being moved, its old segment has to stay, even if all of it
// is released: the marks there are the only trace of the release.
func TestReleaseWhileMovingKeepsOldSegment(t *testing.T) {
	fs := newSimFS()
	l := mustOpen(t, fs, 512, 1<<20)
	x := mustAppend(t, l, fill(100, 'x')).Seq
	mustAppend(t, l, fill(300, 'z'))
	fs.onSync = func(p string) error {
		l.mu.Lock()
		copied := l.appended == 3
		l.mu.Unlock()
		if !copied || !strings.Contains(p, ".wal") {
			return nil
		}
		fs.onSync = nil
		fs.onWrite = func(string, int) (int, error) {
			fs.onWrite = nil
			return 0, syscall.ENOSPC
		}
		fs.mu.Unlock()
		if err := l.Release(x); !errors.Is(err, syscall.ENOSPC) {
			t.Error(err)
		}
		noErr(t, l.Release()) // now it is stored
		fs.mu.Lock()
		fs.fuse = 1
		return nil
	}
	if l.Relocate(bg, x); !fs.isDead() {
		t.Fatal("no crash")
	}
	fs.processCrash()
	if l = mustOpen(t, fs, 512, 1<<20); isLive(l, x) {
		t.Fatal("released record came back")
	}
}

// The .rel file of a deleted segment may be the only thing that keeps a copy
// dead. It must stay until the copy has a mark of its own.
func TestTombstoneOutlivesQueuedMarks(t *testing.T) {
	fs := newSimFS()
	l := mustOpen(t, fs, 512, 1<<20)
	x := mustAppend(t, l, fill(100, 'x')).Seq
	y := mustAppend(t, l, fill(100, 'y')).Seq
	mustAppend(t, l, fill(300, 'z'))
	releaseDuringSync(t, fs, l, 5, x, y)
	fs.onWrite = func(p string, n int) (int, error) {
		if strings.HasSuffix(p, relName(3)+tmpSuffix) && n < relInitialSize {
			return 0, syscall.ENOSPC
		}
		return n, nil
	}
	if err := l.Relocate(bg, x, y); !errors.Is(err, syscall.ENOSPC) {
		t.Fatal(err)
	}
	mustAppend(t, l, fill(360, 'w')) // rotates
	l.Release()                      // would prune, but the marks still do not fit
	fs.processCrash()
	fs.onWrite = nil
	for range 2 {
		l = mustOpen(t, fs, 512, 1<<20)
		if isLive(l, x) || isLive(l, y) {
			t.Fatal("released record came back")
		}
		mustAppend(t, l, nil)
		fs.processCrash()
	}
}

func TestWaitersWokenByErrors(t *testing.T) {
	full := func(t *testing.T) (*simFS, *Log, []uint64) {
		fs := newSimFS()
		l := mustOpen(t, fs, 1024, 2048)
		var seqs []uint64
		for range 4 { // 480-byte frames: exactly full
			seqs = append(seqs, mustAppend(t, l, fill(400, 'a')).Seq)
		}
		return fs, l, seqs
	}
	t.Run("segment cannot be deleted", func(t *testing.T) {
		fs, l, seqs := full(t)
		errc := blockedAppend(t, l, bg, 400)
		fs.onRemove = func(string) error { return syscall.EROFS }
		if err := l.Release(seqs...); !errors.Is(err, syscall.EROFS) {
			t.Fatal(err)
		}
		if err := result(t, errc); !errors.Is(err, syscall.EROFS) {
			t.Fatal(err)
		}
		fs.onRemove = nil
		mustAppend(t, l, fill(400, 'b')) // tries again by itself
	})
	t.Run("rotation fails", func(t *testing.T) {
		fs, l, seqs := full(t)
		noErr(t, l.Release(seqs[2:]...)) // the active segment is dead, the other not
		fs.onWrite = func(p string, n int) (int, error) {
			if strings.Contains(p, tmpSuffix) && n >= relInitialSize {
				return 0, syscall.ENOSPC
			}
			return n, nil
		}
		if _, err := l.Append(soon(t), Header{}, fill(400, 'b')); !errors.Is(err, syscall.ENOSPC) {
			t.Fatal(err)
		}
		fs.onWrite = nil
		mustAppend(t, l, fill(400, 'b'))
	})
	t.Run("rotation fails in Release", func(t *testing.T) {
		fs, l, seqs := full(t)
		errc := blockedAppend(t, l, bg, 800)
		fs.onWrite = func(p string, n int) (int, error) {
			if n >= relInitialSize {
				return 0, syscall.ENOSPC
			}
			return n, nil
		}
		l.Release(seqs[2:]...)
		if err := result(t, errc); !errors.Is(err, syscall.ENOSPC) {
			t.Fatal(err)
		}
	})
	t.Run("sync fails", func(t *testing.T) {
		fs, l, _ := full(t)
		errc := blockedAppend(t, l, bg, 400)
		fs.onSync = func(string) error { return syscall.EIO }
		if err := l.Sync(bg); !errors.Is(err, ErrSyncFailed) {
			t.Fatal(err)
		}
		if err := result(t, errc); !errors.Is(err, ErrSyncFailed) {
			t.Fatal(err)
		}
	})
}

// Space given back by an append that fails or gives up goes to the next one.
func TestWaitersWokenByOtherAppends(t *testing.T) {
	t.Run("failed append", func(t *testing.T) {
		fs := newSimFS()
		l := mustOpen(t, fs, 1024, 2048)
		for range 3 {
			mustAppend(t, l, fill(400, 'a'))
		}
		var errc chan error
		fs.onWrite = func(string, int) (int, error) {
			fs.onWrite = nil
			fs.mu.Unlock()
			errc = blockedAppend(t, l, bg, 400)
			fs.mu.Lock()
			return 0, syscall.EIO
		}
		if _, err := l.Append(soon(t), Header{}, fill(400, 'b')); !errors.Is(err, syscall.EIO) {
			t.Fatal(err)
		}
		noErr(t, result(t, errc))
	})
	t.Run("cancelled append", func(t *testing.T) {
		fs := newSimFS()
		l := mustOpen(t, fs, 1024, 2048)
		for range 3 {
			mustAppend(t, l, fill(400, 'a'))
		}
		ctx, cancel := context.WithCancel(bg)
		big := blockedAppend(t, l, ctx, 800)
		small := blockedAppend(t, l, bg, 100) // would fit, but has to queue
		cancel()
		if err := result(t, big); !errors.Is(err, context.Canceled) {
			t.Fatal(err)
		}
		noErr(t, result(t, small))
	})
}

// The append itself has to make room if everything was released before it came.
func TestAppendReclaimsByItself(t *testing.T) {
	fs := newSimFS()
	l := mustOpen(t, fs, 1024, 2048)
	mustAppend(t, l, fill(800, 'a'))
	noErr(t, l.Release(mustAppend(t, l, fill(800, 'b')).Seq))
	ctx, cancel := context.WithTimeout(bg, 5*time.Second)
	defer cancel()
	_, err := l.Append(ctx, Header{}, fill(800, 'c'))
	noErr(t, err)
}

func TestRecordCap(t *testing.T) {
	fs := newSimFS()
	o := Options{SegmentSize: 4096, MaxRecords: 3, fs: fs}
	l, err := Open("/wal", o)
	noErr(t, err)
	var seqs []uint64
	for range 3 {
		seqs = append(seqs, mustAppend(t, l, nil).Seq)
	}
	errc := blockedAppend(t, l, bg, 0)
	noErr(t, l.Relocate(bg, seqs[0]))
	noErr(t, l.Release(seqs[0], seqs[0]))
	noErr(t, result(t, errc))
	fs.processCrash()
	l, err = Open("/wal", o)
	noErr(t, err)
	errc = blockedAppend(t, l, bg, 0) // recovered records count
	noErr(t, l.Release(seqs[1]))
	noErr(t, result(t, errc))

	// A failed append gives its place back.
	noErr(t, l.Release(seqs[2]))
	fs.onWrite = halfWrites
	for range 5 {
		if _, err := l.Append(soon(t), Header{}, nil); !errors.Is(err, syscall.EIO) {
			t.Fatal(err)
		}
	}
	fs.onWrite = nil
	mustAppend(t, l, nil)
	if s := l.Stats(); s.LiveRecords != 3 || l.recs != 3 {
		t.Fatalf("%+v, counted %d", s, l.recs)
	}
}

func TestSyncCoversOnlyWhatItSynced(t *testing.T) {
	var late uint64
	afterPowerLoss(t, func() *simFS {
		fs := newSimFS()
		l := mustOpen(t, fs, 4096, 1<<20)
		mustAppend(t, l, []byte("early"))
		fs.synced = func(string) {
			fs.synced = nil
			late = mustAppend(t, l, []byte("late")).Seq
		}
		noErr(t, l.Sync(bg))
		noErr(t, l.Sync(bg))
		return fs
	}, Options{SegmentSize: 4096}, func(l *Log) {
		if !isLive(l, late) {
			t.Fatal("record appended during a sync was taken for synced")
		}
	})
}

func TestFailedWriteIsUndoneAtOnce(t *testing.T) {
	fs := newSimFS()
	l := mustOpen(t, fs, 4096, 1<<20)
	mustAppend(t, l, []byte("x"))
	fs.onWrite = halfWrites
	if _, err := l.Append(soon(t), Header{}, fill(500, 'y')); err == nil {
		t.Fatal("append succeeded")
	}
	fs.onWrite = nil
	fs.processCrash()
	if l = mustOpen(t, fs, 4096, 1<<20); l.Stats().TornBytes != 0 {
		t.Fatal("partial record left behind")
	}
}

// Compact seals the active segment while a partial record is still at its end.
func TestRotateRemovesPartialRecord(t *testing.T) {
	for fuse := 1; ; fuse++ {
		fs := newSimFS()
		l := mustOpen(t, fs, 1024, 2048)
		mustAppend(t, l, fill(880, 'a'))
		b := mustAppend(t, l, fill(200, 'b')).Seq
		c := mustAppend(t, l, fill(200, 'c')).Seq
		fs.onWrite = halfWrites
		fs.onTrunc = func(string) error { return syscall.EIO }
		if _, err := l.Append(soon(t), Header{}, fill(200, 'd')); err == nil {
			t.Fatal("append succeeded")
		}
		fs.onWrite, fs.onTrunc = nil, nil
		noErr(t, l.Release(c))
		ctx, cancel := context.WithCancel(bg)
		errc := blockedAppend(t, l, ctx, 800)
		fs.mu.Lock()
		fs.fuse = fuse
		fs.mu.Unlock()
		l.Compact(bg, 1)
		finished := !fs.isDead()
		cancel()
		result(t, errc)
		fs.processCrash()
		l = mustOpen(t, fs, 1024, 2048)
		if !isLive(l, b) {
			t.Fatalf("crash after %d operations: record lost", fuse)
		}
		if finished {
			return
		}
	}
}

func TestForeignFiles(t *testing.T) {
	build := func(fillByte byte) *simFS {
		fs := newSimFS()
		l := mustOpen(t, fs, 512, 1<<20)
		for range 5 { // three per segment
			mustAppend(t, l, fill(60, fillByte))
		}
		noErr(t, l.Sync(bg))
		if fillByte == 'b' {
			noErr(t, l.Release(2))
		}
		fs.processCrash()
		return fs
	}
	a, b := build('a'), build('b')
	mustFail := func(name string, fs *simFS) {
		t.Helper()
		if _, err := Open("/wal", Options{SegmentSize: 512, fs: fs}); !errors.Is(err, ErrCorrupt) {
			t.Errorf("%s: %v", name, err)
		}
	}
	for id := uint64(1); id <= 2; id++ {
		c := a.clone()
		c.set("/wal/"+segName(id), b.get("/wal/"+segName(id)))
		delete(c.names, "/wal/synced")
		mustFail("segment", c)
	}
	c := a.clone()
	c.set(seg1, append(a.get(seg1)[:segHeaderSize], b.get(seg1)[segHeaderSize:]...))
	mustFail("frames", c)

	c = a.clone()
	frame := frameHeaderSize + 60
	x := c.get(seg1)
	c.set(seg1, slices.Delete(x, segHeaderSize+frame, segHeaderSize+2*frame))
	mustFail("one frame cut out", c)
	x = a.get(seg1)
	c.set(seg1, slices.Insert(x, segHeaderSize+frame, x[segHeaderSize:segHeaderSize+frame]...))
	mustFail("one frame doubled", c)

	c = a.clone()
	c.set("/wal/"+relName(1), b.get("/wal/"+relName(1)))
	if n := len(mustOpen(t, c, 512, 1<<20).Live()); n != 5 {
		t.Errorf("another log's marks were used: %d live", n)
	}
}

func TestDamagedMarks(t *testing.T) {
	fs := newSimFS()
	l := mustOpen(t, fs, 4096, 1<<20)
	for range 20 {
		mustAppend(t, l, nil)
	}
	noErr(t, l.Release(8, 9))
	noErr(t, l.Release(12))
	fs.processCrash()
	path := "/wal/" + relName(1)
	data := fs.get(path)
	check := func(what string, b []byte) {
		t.Helper()
		c := fs.clone()
		c.set(path, b)
		l := mustOpen(t, c, 4096, 1<<20)
		for seq := uint64(1); seq <= 20; seq++ {
			if released := seq == 8 || seq == 9 || seq == 12; !released && !isLive(l, seq) {
				t.Fatalf("%s: record %d lost", what, seq)
			}
		}
	}
	for off := range int64(relFirstMark + 3*relSlotSize) {
		for bit := range 8 {
			b := bytes.Clone(data)
			b[off] ^= 1 << bit
			check(fmt.Sprintf("bit %d of byte %d", bit, off), b)
		}
	}
	b := bytes.Clone(data)
	copy(b[relFirstMark:], relEntry{relReleased, 1, 5}.encode(2)) // of segment 2
	check("mark of another segment", b)
}

// The entry of a recreated .rel file must be durable before the file is what
// explains a deletion.
func TestRecreatedMarksAreDurable(t *testing.T) {
	afterPowerLoss(t, func() *simFS {
		fs := newSimFS()
		l := mustOpen(t, fs, 512, 1<<20)
		a := mustAppend(t, l, fill(300, 'a')).Seq
		mustAppend(t, l, fill(300, 'b'))
		noErr(t, l.Close())
		delete(fs.names, "/wal/"+relName(1))
		delete(fs.durable, "/wal/"+relName(1))
		l = mustOpen(t, fs, 512, 1<<20)
		noErr(t, l.Release(a))
		if fs.names[seg1] != nil {
			t.Fatal("not deleted")
		}
		return fs
	}, Options{SegmentSize: 512}, func(*Log) {})
}

func TestNewestSegmentMissing(t *testing.T) {
	fs := newSimFS()
	l := mustOpen(t, fs, 512, 1<<20)
	mustAppend(t, l, fill(300, 'a'))
	only := fs.clone()
	mustAppend(t, l, fill(300, 'b'))
	for i, c := range []*simFS{only, fs.clone()} { // no hint, only the .rel file
		delete(c.names, "/wal/synced")
		delete(c.names, "/wal/"+segName(uint64(i+1)))
		if _, err := Open("/wal", Options{SegmentSize: 512, fs: c}); !errors.Is(err, ErrCorrupt) {
			t.Fatalf("segment %d: %v", i+1, err)
		}
	}
	// With the .rel file gone too, the hint still tells: rotation synced it.
	for seed := range uint64(50) {
		c := newSimFS()
		l := mustOpen(t, c, 512, 1<<20)
		mustAppend(t, l, fill(300, 'a'))
		mustAppend(t, l, fill(300, 'b'))
		c.powerLoss(rand.New(rand.NewPCG(seed, 1)))
		for name := range c.names {
			if name != "/wal/synced" {
				delete(c.names, name)
			}
		}
		if _, err := Open("/wal", Options{SegmentSize: 512, fs: c}); !errors.Is(err, ErrCorrupt) {
			t.Fatalf("power loss %d: %v", seed, err)
		}
	}
}

// One old record must not make the number of files grow with the data written.
func TestPinnedSegmentFileCount(t *testing.T) {
	fs := newSimFS()
	l := mustOpen(t, fs, 512, 4096)
	pinned := mustAppend(t, l, fill(300, 'p'))
	most := 0
	for i := range 200 {
		noErr(t, l.Release(mustAppend(t, l, fill(300, 'x')).Seq))
		most = max(most, len(fs.names))
		if i%50 == 49 {
			fs.processCrash()
			l = mustOpen(t, fs, 512, 4096)
		}
	}
	if most > 12 {
		t.Fatalf("%d files", most)
	}
	b, err := l.Read(pinned)
	if err != nil || len(b) != 300 {
		t.Fatal(err)
	}
	// The gap is explained, but what precedes it is still checked.
	noErr(t, l.Close())
	c := fs.clone()
	c.set(seg1, c.get(seg1)[:segHeaderSize])
	if _, err := Open("/wal", Options{SegmentSize: 512, fs: c}); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("shortened segment before a gap: %v", err)
	}
}

func TestUnsupportedFormat(t *testing.T) {
	fs := newSimFS()
	l := mustOpen(t, fs, 4096, 1<<20)
	mustAppend(t, l, []byte("x"))
	noErr(t, l.Release(mustAppend(t, l, []byte("y")).Seq))
	noErr(t, l.Close())
	reseal := func(b []byte, crcAt, from, to int) {
		le.PutUint32(b[crcAt:], crc32.Checksum(b[from:to], castagnoli))
	}
	rel := "/wal/" + relName(1)
	for name, c := range map[string]struct {
		path string
		edit func(b []byte)
	}{
		"segment version":  {seg1, func(b []byte) { b[12]++; reseal(b, 8, 12, segHeaderSize) }},
		"segment reserved": {seg1, func(b []byte) { b[60]++; reseal(b, 8, 12, segHeaderSize) }},
		"rel version":      {rel, func(b []byte) { b[12]++; reseal(b, 8, 12, segHeaderSize) }},
		"mark kind": {rel, func(b []byte) {
			b[relFirstMark+4] = 9
			reseal(b, relFirstMark, relFirstMark+4, relFirstMark+relSlotSize)
		}},
		"rel with gaps": {rel, func(b []byte) { b[56] = 1; reseal(b, 8, 12, segHeaderSize+idRangeSize) }},
		"hint version":  {"/wal/synced", func(b []byte) { b[12]++; reseal(b, 8, 12, syncedSize) }},
		"frame reserved 1": {seg1, func(b []byte) {
			b[segHeaderSize+42] = 1
			reseal(b, segHeaderSize+4, segHeaderSize+8, segHeaderSize+frameHeaderSize)
		}},
		"frame reserved 2": {seg1, func(b []byte) {
			b[segHeaderSize+47] = 1
			reseal(b, segHeaderSize+4, segHeaderSize+8, segHeaderSize+frameHeaderSize)
		}},
	} {
		f := fs.clone()
		b := f.get(c.path)
		c.edit(b)
		f.set(c.path, b)
		_, err := Open("/wal", Options{SegmentSize: 4096, fs: f})
		if !errors.Is(err, ErrUnsupported) || errors.Is(err, ErrCorrupt) {
			t.Errorf("%s: %v", name, err)
		}
		if _, err := OpenSalvage("/wal", SalvageOptions{fs: readOnlyFS{f, t}}); !errors.Is(err, ErrUnsupported) {
			t.Errorf("%s: salvage: %v", name, err)
		}
		if f.locked {
			t.Errorf("%s: still locked", name)
		}
		if !bytes.Equal(f.get(c.path), b) {
			t.Errorf("%s: file changed", name)
		}
	}
}

func TestID(t *testing.T) {
	fs := newSimFS()
	l := mustOpen(t, fs, 4096, 1<<20)
	mustAppend(t, l, nil)
	id := l.ID()
	noErr(t, l.Close())
	l = mustOpen(t, fs, 4096, 1<<20)
	if id == 0 || l.ID() != id {
		t.Fatalf("ID changed from %d to %d", id, l.ID())
	}
	fs.processCrash()
	for name := range fs.names {
		if name != "/wal/synced" {
			delete(fs.names, name)
		}
	}
	fs.set("/wal/synced", encodeSynced(id, 0))
	if l = mustOpen(t, fs, 4096, 1<<20); l.ID() == id {
		t.Fatal("a new log took over the ID of the old one")
	}
}

// evictingFS drops clean pages of segment 1, starting at from, at the first
// SyncDir. Open calls that between reading the segment and writing its tail back.
type evictingFS struct {
	*simFS
	from int
	done bool
}

func (e *evictingFS) SyncDir(dir string) error {
	if ino := e.names[seg1]; !e.done && len(ino.dirty) == 0 {
		e.done = true
		cache := make([]byte, len(ino.cache))
		copy(cache, ino.disk)
		copy(cache, ino.cache[:e.from])
		ino.cache = cache
	}
	return e.simFS.SyncDir(dir)
}

func TestTailChangesDuringRecovery(t *testing.T) {
	for _, c := range []struct{ size, from int }{
		{500, 0}, {500, 400}, // the whole record, or only payload
		{3 << 20, 0}, {3 << 20, 2 << 20}, // larger than the copy buffer
	} {
		fs := newSimFS()
		l := mustOpen(t, fs, 4<<20, 1<<30)
		mustAppend(t, l, []byte("ok"))
		noErr(t, l.Sync(bg))
		mustAppend(t, l, fill(c.size, 'v'))
		fs.onSync = func(string) error { return syscall.EIO }
		if err := l.Sync(bg); err == nil {
			t.Fatal("sync succeeded")
		}
		fs.onSync = nil
		fs.processCrash()
		undisturbed := &simFS{names: fs.clone().names}
		if l := mustOpen(t, undisturbed, 4<<20, 1<<30); len(l.Live()) != 2 {
			t.Fatal("tail lost without eviction")
		}
		// Open notices, reads again, and finds that the record is gone.
		evicting := &evictingFS{simFS: fs, from: c.from}
		l, err := Open("/wal", Options{SegmentSize: 4 << 20, fs: evicting})
		noErr(t, err)
		if !evicting.done || len(l.Live()) != 1 || l.Stats().TornBytes == 0 {
			t.Fatalf("stale bytes accepted: %d records, %+v", len(l.Live()), l.Stats())
		}
		if _, err := Open("/wal", Options{fs: fs}); !errors.Is(err, ErrLocked) {
			t.Fatalf("not locked after the second attempt: %v", err)
		}
	}
}

func TestFlushAhead(t *testing.T) {
	fs := newSimFS()
	l, err := Open("/wal", Options{SegmentSize: 1 << 20, flushEvery: 10 << 10, fs: fs})
	noErr(t, err)
	for range 30 {
		mustAppend(t, l, fill(1000, 'x'))
	}
	eventually(t, "background sync", func() bool {
		l.mu.Lock()
		defer l.mu.Unlock()
		return l.synced > 0 && !l.flushing
	})
	fs.mu.Lock()
	fs.onSync = func(string) error { return syscall.EIO }
	fs.mu.Unlock()
	for range 11 {
		l.Append(soon(t), Header{}, fill(1000, 'x'))
	}
	eventually(t, "background failure is noticed", func() bool { return errors.Is(l.usable(), ErrSyncFailed) })
	if err := l.Close(); !errors.Is(err, ErrSyncFailed) {
		t.Fatal(err)
	}
}

// The simulated file layer cannot show that the real one does anything.
func TestOSFileLayer(t *testing.T) {
	f, err := osFS{}.OpenFile(filepath.Join(t.TempDir(), "f"), os.O_RDWR|os.O_CREATE)
	noErr(t, err)
	noErr(t, f.Sync())
	f.Close()
	if f.Sync() == nil {
		t.Error("Sync does not reach the kernel")
	}
	if (osFS{}).SyncDir(filepath.Join(t.TempDir(), "missing")) == nil {
		t.Error("SyncDir ignores errors")
	}
	if runtime.GOOS == "linux" && (osFS{}).SyncDir("/proc/self") == nil { // procfs has no fsync
		t.Error("SyncDir does not reach the kernel")
	}
}

// Concurrent use up to a crash at a random point, with faults.
func TestConcurrentCrash(t *testing.T) {
	for i := range *modelRuns / 3 {
		seed := uint64(*modelFirst + i)
		fs := newSimFS()
		rng := rand.New(rand.NewPCG(seed, 2))
		o := Options{SegmentSize: 2048, MaxBytes: 4096 << (seed % 3), fs: fs, flushEvery: 700}
		l, err := Open("/wal", o)
		noErr(t, err)
		fault := "none"
		if seed%2 == 0 {
			fault = fs.inject(seed)
		}
		fs.mu.Lock()
		fs.fuse = 20 + rng.IntN(500)
		fs.mu.Unlock()

		type rec struct {
			data                       []byte
			synced, releasing, release bool
		}
		var mu sync.Mutex
		recs := map[uint64]*rec{}
		tried := map[string]bool{}
		ctx, cancel := context.WithTimeout(bg, 20*time.Second)
		var workers sync.WaitGroup
		for w := range 6 {
			workers.Go(func() {
				rng := rand.New(rand.NewPCG(seed, uint64(w+10)))
				var mine []uint64
				for i := range 300 {
					b := make([]byte, 16+rng.IntN(500))
					copy(b, fmt.Sprintf("%d.%d", w, i))
					mu.Lock()
					tried[string(b)] = true
					mu.Unlock()
					loc, err := l.Append(ctx, Header{}, b)
					if fs.isDead() || errors.Is(err, ErrSyncFailed) {
						return
					}
					if err == nil {
						mine = append(mine, loc.Seq)
						mu.Lock()
						recs[loc.Seq] = &rec{data: b}
						mu.Unlock()
						if rng.IntN(3) == 0 && l.Sync(ctx) == nil {
							mu.Lock()
							recs[loc.Seq].synced = true
							mu.Unlock()
						}
					}
					// Keep nothing when space is tight, or all could end up waiting.
					for len(mine) > 0 && (o.MaxBytes == 4096 || len(mine) > 2) {
						mu.Lock()
						r := recs[mine[0]]
						r.releasing = true
						mu.Unlock()
						if l.Release(mine[0]) == nil && !fs.isDead() {
							mu.Lock()
							r.release = true
							mu.Unlock()
						}
						mine = mine[1:]
					}
				}
			})
		}
		stop := make(chan struct{})
		var compactor sync.WaitGroup
		compactor.Go(func() {
			for {
				select {
				case <-stop:
					return
				default:
					l.Compact(ctx, 1)
					if fs.isDead() {
						cancel() // nothing can make room any more
						return
					}
					runtime.Gosched()
				}
			}
		})
		workers.Wait()
		close(stop)
		compactor.Wait()
		if ctx.Err() == context.DeadlineExceeded {
			t.Fatalf("seed %d (%s): hang: %+v", seed, fault, l.Stats())
		}
		cancel()
		if seed%3 == 0 {
			l.Close()
		}
		fs.heal()
		power := rng.IntN(2) == 0
		if power {
			fs.powerLoss(rng)
		} else {
			fs.processCrash()
		}
		l, err = Open("/wal", o)
		if err != nil {
			t.Fatalf("seed %d (%s): %v", seed, fault, err)
		}
		got := map[uint64]bool{}
		noErr(t, l.Replay(func(r Record, p []byte) error {
			got[r.Seq] = true
			w := recs[r.Seq]
			switch {
			case w == nil && !tried[string(p)] || w != nil && !bytes.Equal(w.data, p):
				t.Fatalf("seed %d (%s): record %d is wrong", seed, fault, r.Seq)
			case w != nil && w.release && !power:
				t.Fatalf("seed %d (%s): released record %d came back", seed, fault, r.Seq)
			}
			return nil
		}))
		for seq, w := range recs {
			if !got[seq] && !w.releasing && (w.synced || !power) {
				t.Fatalf("seed %d (%s): record %d lost (synced: %v)", seed, fault, seq, w.synced)
			}
		}
		l.Close()
	}
}

// gapLog returns a crashed log of one 300-byte record per 512-byte segment in
// which segment 2 is deleted. The gap is explained by its .rel file, or, if
// explained is set, only by the header of segment 4.
func gapLog(t *testing.T, explained bool) *simFS {
	fs := newSimFS()
	l := mustOpen(t, fs, 512, 1<<20)
	for range 3 {
		mustAppend(t, l, fill(300, 'a'))
	}
	noErr(t, l.Release(2))
	if explained {
		mustAppend(t, l, fill(300, 'a'))
		noErr(t, l.Release()) // prunes
	}
	if fs.names["/wal/"+segName(2)] != nil || (fs.names["/wal/"+relName(2)] == nil) != explained {
		t.Fatal("setup")
	}
	fs.processCrash()
	return fs
}

func TestShortenedSegmentBeforeGap(t *testing.T) {
	for _, explained := range []bool{false, true} {
		fs := gapLog(t, explained)
		fs.set(seg1, fs.get(seg1)[:segHeaderSize])
		if _, err := Open("/wal", Options{SegmentSize: 512, fs: fs}); !errors.Is(err, ErrCorrupt) {
			t.Errorf("explained by header %v: %v", explained, err)
		}
	}
}

func TestInvalidGaps(t *testing.T) {
	path := "/wal/" + segName(4)
	for name, c := range map[string]struct {
		low  uint64
		gaps []idRange
		ok   bool
	}{
		"as written":          {1, []idRange{{2, 1, 1}}, true},
		"empty":               {1, []idRange{{2, 0, 1}}, false},
		"empty after valid":   {1, []idRange{{2, 1, 1}, {3, 0, 2}}, false},
		"below low":           {2, []idRange{{1, 2, 0}}, false},
		"beyond the end":      {1, []idRange{{2, 3, 1}}, false},
		"starts at itself":    {1, []idRange{{2, 1, 1}, {4, 1, 3}}, false},
		"overflow":            {1, []idRange{{2, 1<<64 - 1, 1}}, false},
		"starts after itself": {1, []idRange{{2, 1, 1}, {5, 1, 4}}, false},
		"overlapping":         {1, []idRange{{2, 1, 1}, {2, 1, 1}}, false},
		"descending":          {1, []idRange{{3, 1, 2}, {2, 1, 1}}, false},
	} {
		fs := gapLog(t, true)
		b := fs.get(path)
		h, _, _ := decodeSegHeader(b, segMagic)
		frames := b[h.size():]
		h.low, h.absent = c.low, c.gaps
		fs.set(path, append(h.encode(segMagic), frames...))
		done := make(chan error, 1)
		go func() {
			_, err := Open("/wal", Options{SegmentSize: 512, fs: fs})
			done <- err
		}()
		select {
		case err := <-done:
			if c.ok && err != nil || !c.ok && !errors.Is(err, ErrCorrupt) {
				t.Errorf("%s: %v", name, err)
			}
		case <-time.After(5 * time.Second):
			t.Fatalf("%s: Open hangs", name)
		}
	}
}

// A segment that was being deleted no longer matters, whatever is in it.
func TestCondemnedSegmentIsNotRead(t *testing.T) {
	garbage := func(b []byte) []byte { return append(b[:segHeaderSize:segHeaderSize], fill(200, '?')...) }
	seg2 := "/wal/" + segName(2)
	check := func(name string, fs *simFS) {
		t.Helper()
		l, err := Open("/wal", Options{SegmentSize: 512, fs: fs})
		if err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		if isLive(l, 2) || !isLive(l, 1) || !isLive(l, 3) || fs.names[seg2] != nil {
			t.Fatalf("%s: live %+v, segment 2 there: %v", name, l.Live(), fs.names[seg2] != nil)
		}
	}
	whole := newSimFS()
	l := mustOpen(t, whole, 512, 1<<20)
	for range 3 {
		mustAppend(t, l, fill(300, 'a'))
	}
	content := whole.get(seg2)
	whole.onRemove = func(string) error { return syscall.EROFS }
	if err := l.Release(2); !errors.Is(err, syscall.EROFS) {
		t.Fatal(err)
	}
	whole.onRemove = nil
	whole.processCrash()
	whole.set(seg2, garbage(content))
	check("marked dead", whole)

	// The header of a newer segment is enough.
	fs := gapLog(t, true)
	id, _, _, _ := decodeSynced(fs.get("/wal/synced"))
	h := segHeader{logID: id, id: 2, first: 2, prevLast: 1, low: 1}
	fs.set(seg2, garbage(h.encode(segMagic)))
	check("explained as a gap", fs)
}

func TestFailedRelocationKeepsRecordCount(t *testing.T) {
	fs := newSimFS()
	l := mustOpen(t, fs, 512, 1<<20)
	for range 2 {
		mustAppend(t, l, fill(300, 'a'))
	}
	used := l.Stats().UsedBytes
	fs.onWrite = halfWrites
	for range 3 {
		if err := l.Relocate(bg, 1); !errors.Is(err, syscall.EIO) {
			t.Fatal(err)
		}
	}
	fs.onWrite = nil
	if u := l.Stats().UsedBytes; l.recs != 2 || u != used {
		t.Fatalf("%d records counted, %d bytes used, want 2 and %d", l.recs, u, used)
	}
}

// Marks that do not fit on the disk must not keep a dead segment from being
// deleted: that is what frees the disk.
func TestFullDiskDeletesSegmentWithoutMarks(t *testing.T) {
	fs := newSimFS()
	l := mustOpen(t, fs, 64<<10, 1<<20)
	var odd, even []uint64
	for i := range 400 {
		if seq := mustAppend(t, l, nil).Seq; i%2 == 1 {
			odd = append(odd, seq)
		} else {
			even = append(even, seq)
		}
	}
	mustAppend(t, l, fill(40<<10, 'x')) // segment 2
	fs.capacity = fs.usedBytes()
	if err := l.Release(odd...); !errors.Is(err, syscall.ENOSPC) {
		t.Fatal(err)
	}
	noErr(t, l.Release(even...))
	if fs.names[seg1] != nil {
		t.Fatal("dead segment not deleted")
	}
	fs.processCrash()
	if l = mustOpen(t, fs, 64<<10, 1<<20); len(l.Live()) != 1 {
		t.Fatalf("%d live", len(l.Live()))
	}
}

// Compact must reach a state in which it has nothing more to do.
func TestCompactSettles(t *testing.T) {
	fs := newSimFS()
	l := mustOpen(t, fs, 1024, 1<<20)
	for i := range 21 { // ten gaps
		seq := mustAppend(t, l, fill(800, 'a')).Seq
		if i%2 == 1 {
			noErr(t, l.Release(seq))
		}
	}
	mustAppend(t, l, nil) // a segment with gaps in its header and only live data
	mustAppend(t, l, fill(800, 'a'))
	if moved, err := l.Compact(bg, 1); err != nil || moved != 0 {
		t.Fatalf("moved %d bytes of segments without dead data, %v", moved, err)
	}
}

func TestCompactIgnoresRecordWaiters(t *testing.T) {
	fs := newSimFS()
	l, err := Open("/wal", Options{SegmentSize: 4096, MaxRecords: 2, fs: fs})
	noErr(t, err)
	mustAppend(t, l, nil)
	noErr(t, l.Release(mustAppend(t, l, nil).Seq))
	mustAppend(t, l, nil)
	errc := blockedAppend(t, l, bg, 0)
	if moved, err := l.Compact(bg, 1); err != nil || moved != 0 || l.Stats().Segments != 1 {
		t.Fatalf("moved %d, %+v, %v", moved, l.Stats(), err)
	}
	noErr(t, l.Release(1))
	noErr(t, result(t, errc))
}

// The remains of a failed append must not come back as part of the next one,
// which has the same Seq.
func TestFailedAppendStaysGoneAfterPowerLoss(t *testing.T) {
	fs := newSimFS()
	l := mustOpen(t, fs, 4096, 1<<20)
	mustAppend(t, l, []byte("first"))
	noErr(t, l.Sync(bg))
	ino := fs.names[seg1]

	// All but the last zeros are written, and reach the disk by themselves.
	fs.onWrite = func(path string, n int) (int, error) {
		if strings.HasPrefix(path, seg1) { // it may still have its .tmp name
			return n - 50, syscall.EIO
		}
		return n, nil
	}
	fs.onTrunc = func(string) error {
		ino.disk = append([]byte(nil), ino.cache...)
		return nil
	}
	if _, err := l.Append(bg, Header{Type: 7}, make([]byte, 100)); !errors.Is(err, syscall.EIO) {
		t.Fatal(err)
	}
	fs.heal()
	mustAppend(t, l, fill(300, 'b'))

	// Power loss. Of the second append only the new file size was stored.
	disk := make([]byte, len(ino.cache))
	copy(disk, ino.disk)
	fs.processCrash()
	fs.set(seg1, disk)
	l = mustOpen(t, fs, 4096, 1<<20)
	if live := l.Live(); len(live) != 1 || live[0].Seq != 1 {
		t.Fatalf("failed append came back: %+v", live)
	}
}

// If the remains cannot be removed durably, Append says that the log failed.
func TestFailedAppendReportsFailedLog(t *testing.T) {
	fs := newSimFS()
	l := mustOpen(t, fs, 4096, 1<<20)
	mustAppend(t, l, nil)
	fs.onWrite = halfWrites
	fs.onSync = func(string) error { return syscall.EIO }
	if _, err := l.Append(bg, Header{}, fill(100, 'a')); !errors.Is(err, ErrSyncFailed) {
		t.Fatal(err)
	}
}
