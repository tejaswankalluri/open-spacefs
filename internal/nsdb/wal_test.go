package nsdb

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/tejaswankalluri/open-spacefs/internal/metalog"
)

// setWAL makes checkpoints more frequent, in frames.
func setWAL(d *DB, every, limit int64) {
	c := <-d.writer
	d.every, d.maxFrames = every, limit
	d.writer <- c
}

func walSize(t testing.TB, d *DB) int64 {
	t.Helper()
	return must[os.FileInfo](t)(os.Stat(d.path() + "-wal")).Size()
}

// TestWALBound: the WAL must not grow because there is always some reader.
func TestWALBound(t *testing.T) {
	d, m := newMadeDB(t, t.TempDir())
	const limit = 300
	setWAL(d, 50, limit)
	var stop atomic.Bool
	var wg sync.WaitGroup
	defer func() { stop.Store(true); wg.Wait() }()
	wg.Go(func() { // each reader ends only after the next one has begun
		last := make(chan struct{})
		for !stop.Load() {
			began, end := make(chan struct{}), make(chan struct{})
			wg.Go(func() {
				if err := d.View(ctx, func(v metalog.View) error {
					_, err := v.Position()
					close(began)
					<-end
					return err
				}); err != nil {
					t.Error(err)
				}
			})
			<-began
			close(last)
			last = end
			time.Sleep(25 * time.Millisecond) // several segments
		}
		close(last)
	})
	most := int64(0)
	for range 150 {
		check(t, d.Apply(ctx, m.segmentOf(50, 100)))
		most = max(most, d.Stats().WALBytes/walFrameSize)
	}
	size := walSize(t, d)
	t.Logf("at most %d frames", most)
	if most > 3*limit || size > 3*limit*walFrameSize {
		t.Errorf("the WAL grew to %d frames, %d bytes", most, size)
	}
	if most < limit {
		t.Errorf("only %d frames: nothing was tested", most)
	}
}

// TestLongView: a View that never ends must not stop everything else.
func TestLongView(t *testing.T) {
	d, m := newMadeDB(t, t.TempDir())
	setWAL(d, 200, 400)
	in, out, done := make(chan struct{}), make(chan struct{}), make(chan error)
	go func() {
		done <- d.View(ctx, func(v metalog.View) error {
			_, err := v.Position()
			close(in)
			<-out
			return err
		})
	}()
	<-in
	start, slowest := time.Now(), time.Duration(0)
	slow, all := 0, 0
	for d.Stats().WALBytes < 1000*walFrameSize {
		s := m.segmentOf(50, 100)
		began := time.Now()
		check(t, d.Apply(ctx, s))
		took := time.Since(began)
		slowest = max(slowest, took)
		if all++; took >= restartWait/2*time.Millisecond {
			slow++
		}
	}
	if slowest < restartWait/2*time.Millisecond || slowest > 8*time.Second && !raceOn {
		t.Errorf("the slowest segment took %v", slowest)
	}
	if slow > all/2 {
		t.Errorf("%d of %d segments waited", slow, all)
	}
	if s := d.Stats(); s.LongestRead < time.Since(start) {
		t.Errorf("the View is not reported: %+v", s)
	}
	close(out)
	check(t, <-done)
	for range 30 {
		check(t, d.Apply(ctx, m.segmentOf(50, 100)))
	}
	if s := d.Stats(); s.WALBytes > 800*walFrameSize || s.LongestRead != 0 {
		t.Errorf("after the View: %+v", s)
	}
}

// TestLostWAL damages, cuts or removes the WAL, also in the middle of a
// checkpoint. Open must notice if the database needs what is lost. It tries a sample
// of all moments, or with -full most.
//
// Not every history has a moment where a database goes back to an earlier segment
// and is still whole. So it takes more of them until that was seen as well.
func TestLostWAL(t *testing.T) {
	t.Parallel()
	const most = 10
	seed := newSeed()
	given, whole, kept := 0, 0, map[int]bool{}
	for n := 1; ; n++ {
		t.Logf("history %d has seed %d", n, seed)
		g, w := loseWAL(t, seed, kept)
		given, whole = given+g, whole+w
		if given > 0 && whole > 0 && len(kept) >= 2 {
			break
		}
		if n == most {
			t.Fatalf("%d histories: %d given up, %d without damage, went back by %v", n, given, whole, kept)
		}
		seed++
	}
	t.Logf("%d given up; went back by %v", given, kept)
}

// loseWAL is TestLostWAL for one history. It adds to kept by how many segments the
// databases went back that were not given up. The seed decides all but the ids of
// the inodes, packs and streams.
func loseWAL(t *testing.T, seed uint64, kept map[int]bool) (given, whole int) {
	r := rand.New(rand.NewPCG(seed, 9))
	steps := size(30, 20)
	if *full {
		steps = 60
	}
	h := newSavedOf(t, seed, steps)
	dir := t.TempDir()
	d := openDB(t, dir)
	setWAL(d, 25, 200)
	check(t, d.Init(ctx, h.logID))
	read := func(name string) []byte {
		b, err := os.ReadFile(filepath.Join(d.live(), name))
		if err != nil && !errors.Is(err, os.ErrNotExist) {
			t.Fatal(err)
		}
		return b
	}
	before := read(dbFile)
	for i, s := range h.segs {
		check(t, d.Apply(ctx, s))
		main, wal, mark := read(dbFile), read(dbFile+"-wal"), read(markFile)
		copied := !slices.Equal(before, main)
		if skip := r.IntN(3); !copied && i%10 != 0 || skip == 0 || skip == 1 && !*full && whole > 1 {
			before = main
			continue
		}
		for _, damage := range []string{"none", "missing", "empty", "cut", "flip", "flip in the header", "zeros"} {
			db, w := slices.Clone(main), slices.Clone(wal)
			if copied && r.IntN(2) == 0 { // only some of the pages have arrived
				for at := 0; at < len(before); at += pageSize {
					if r.IntN(2) == 0 {
						copy(db[at:at+pageSize], before[at:])
					}
				}
			}
			switch damage {
			case "empty":
				w = nil
			case "cut":
				w = w[:r.IntN(len(w))]
			case "flip":
				w[r.IntN(len(w))] ^= 1 << r.IntN(8)
			case "flip in the header":
				w[r.IntN(walHeaderSize)] ^= 1 << r.IntN(8)
			case "zeros":
				at := r.IntN(len(w)/512) * 512
				clear(w[at:min(len(w), at+4096)])
			}
			hurt := putDB(t, db)
			check(t, os.WriteFile(filepath.Join(hurt, "live", markFile), mark, 0o600))
			if damage != "missing" {
				check(t, os.WriteFile(filepath.Join(hurt, "live", dbFile+"-wal"), w, 0o600))
			}
			x := openDB(t, hurt)
			if a := x.MovedAside(); a != nil {
				if damage == "none" {
					t.Fatalf("segment %d: given up without damage: %v", s.Seq, a.Reason)
				}
				given++
			} else {
				at := h.at(t, x) // stops the test if it is not the state after some segment
				check(t, x.Check(ctx))
				if damage == "none" {
					if whole++; at != int(s.Seq) {
						t.Fatalf("at %d instead of %d", at, s.Seq)
					}
				} else {
					kept[at-int(s.Seq)] = true
				}
			}
			check(t, x.Close())
		}
		before = main
	}
	h.finish(t, d)
	return given, whole
}

// TestMark follows the mark through the life of a database.
func TestMark(t *testing.T) {
	dir := t.TempDir()
	d, m := newMadeDB(t, dir)
	mark := func() walMark { t.Helper(); return must[walMark](t)(readMark(d.live())) }
	if x := mark(); x != (walMark{}) {
		t.Errorf("a new database has %+v", x)
	}
	setWAL(d, 1, 1000)
	check(t, d.Apply(ctx, m.segmentOf(10, 1)))
	one := mark()
	check(t, d.Apply(ctx, m.segmentOf(10, 1)))
	if two := mark(); one.frames == 0 || two == one {
		t.Errorf("marks %+v and %+v", one, two)
	}
	if two, all := mark(), d.walFrames.Load(); two.frames != uint64(all) {
		t.Errorf("%d of %d frames are marked", two.frames, all)
	}

	// The checksum of a frame does not cover its salts.
	hurt := t.TempDir()
	for _, name := range []string{dbFile + "-wal", markFile} {
		check(t, os.WriteFile(filepath.Join(hurt, name), must[[]byte](t)(os.ReadFile(filepath.Join(d.live(), name))), 0o600))
	}
	if _, _, err := checkWAL(hurt); err != nil {
		t.Error(err)
	}
	wal := must[[]byte](t)(os.ReadFile(filepath.Join(hurt, dbFile+"-wal")))
	wal[walHeaderSize+walFrameSize+8] ^= 1
	check(t, os.WriteFile(filepath.Join(hurt, dbFile+"-wal"), wal, 0o600))
	_, _, err := checkWAL(hurt)
	wantErr(t, err, ErrDamaged)

	// The writer waits for others as before, once the WAL has started anew.
	setWAL(d, 1, 2)
	check(t, d.Apply(ctx, m.segmentOf(10, 1)))
	check(t, d.update(ctx, func(x *tx) error {
		if got := query(t, x.conn, "PRAGMA busy_timeout")[0][0]; got != int64(busyWait) {
			t.Errorf("busy_timeout is %v", got)
		}
		return nil
	}))

	check(t, d.Close())
	x, closed, err := checkWAL(d.live())
	if due, listed, _ := x.closed(); x.frames != 0 || due || !listed || !closed || err != nil {
		t.Errorf("a closed database has %+v; %v, %v", x, closed, err)
	}
	check(t, os.WriteFile(filepath.Join(d.live(), markFile), []byte("nonsense"), 0o600))
	if openDB(t, dir).MovedAside() == nil {
		t.Error("a bad mark was accepted")
	}
}

// TestDirSync: names must be on disk in the right order.
func TestDirSync(t *testing.T) {
	var log []string
	real := syncDir
	defer func() { syncDir = real }()
	dir := t.TempDir()
	syncDir = func(path string) error {
		rel := must[string](t)(filepath.Rel(dir, path))
		if _, err := os.Stat(filepath.Join(dir, "live")); err == nil {
			rel += " with live"
		}
		log = append(log, rel)
		return real(path)
	}
	d := must[*DB](t)(Open(dir))
	check(t, d.Condemn(errors.New("test")))
	check(t, d.Close())
	check(t, must[*DB](t)(Open(dir)).Close())
	want := []string{"new", ". with live", "live with live", ".", "new", ". with live"}
	if !slices.Equal(log, want) {
		t.Errorf("synced %q, want %q", log, want)
	}

	realFile, synced := syncFile, ""
	defer func() { syncFile = realFile }()
	syncFile = func(f *os.File) error { synced = f.Name(); return realFile(f) }
	check(t, real(dir))
	if synced != dir {
		t.Errorf("syncDir synced %q", synced)
	}
}

// TestSyncOrder: the WAL must be on disk before the mark, and the mark before
// anything is copied, or else a power loss leaves a mixture that nobody notices. The
// mark of a closed database vouches for the list of pages, so that is on disk before.
func TestSyncOrder(t *testing.T) {
	d, m := newMadeDB(t, t.TempDir())
	setWAL(d, 1000, 10000)
	check(t, d.Apply(ctx, m.segmentOf(10, 1)))
	var log []string
	old := must[[]byte](t)(os.ReadFile(d.path()))
	real := syncFile
	defer func() { syncFile = real }()
	syncFile = func(f *os.File) error {
		what := filepath.Base(f.Name())
		if what == markFile {
			what = fmt.Sprintf("mark %v", must[walMark](t)(readMark(d.live())).frames > 0)
		}
		if !bytes.Equal(old, must[[]byte](t)(os.ReadFile(d.path()))) {
			what += " after copying"
		}
		log = append(log, what)
		return real(f)
	}
	setWAL(d, 1, 10000)
	check(t, d.Apply(ctx, m.segmentOf(10, 1)))
	if want := []string{"ns.db-wal", "mark true"}; !slices.Equal(log, want) {
		t.Errorf("a checkpoint synced %q, want %q", log, want)
	}
	setWAL(d, 1000, 10000)
	check(t, d.Apply(ctx, m.segmentOf(10, 1)))
	old, log = must[[]byte](t)(os.ReadFile(d.path())), nil
	check(t, d.Close())
	if want := []string{"ns.db-wal", "mark true", "ns.db-pages after copying", "mark false after copying"}; !slices.Equal(log, want) {
		t.Errorf("Close synced %q, want %q", log, want)
	}
}

// TestNoWriter: if a segment fails and no new connection can be opened, the WAL that
// the mark demands must stay.
func TestNoWriter(t *testing.T) {
	d, m := newMadeDB(t, t.TempDir())
	setWAL(d, 5, 100000)
	for range 10 {
		check(t, d.Apply(ctx, m.segmentOf(20, 1)))
	}
	at := must[metalog.Position](t)(d.Position(ctx))
	d.mu.Lock() // all readers are gone
	idle := d.idle
	d.idle = nil
	d.mu.Unlock()
	for _, c := range idle {
		check(t, c.close())
	}
	c := <-d.writer
	check(t, c.run("PRAGMA max_page_count = 1"))
	d.writer <- c
	s := m.segmentOf(2000, 1000)
	if err := d.Apply(ctx, s); err == nil || errors.Is(err, ErrDamaged) {
		t.Fatalf("got error %v", err)
	}
	if c := <-d.writer; c != nil {
		t.Fatal("the connection is still used")
	}
	d.writer <- nil
	away := d.live() + "-away"
	check(t, os.Rename(d.live(), away))
	if err := d.Apply(ctx, s); err == nil || errors.Is(err, ErrDamaged) {
		t.Fatalf("without a database: got error %v", err)
	}
	if must[walMark](t)(readMark(away)).frames == 0 {
		t.Error("there is no mark")
	}
	dir := t.TempDir()
	check(t, os.CopyFS(filepath.Join(dir, "live"), os.DirFS(away)))
	x := openDB(t, dir)
	if a := x.MovedAside(); a != nil {
		t.Errorf("given up: %v", a.Reason)
	} else if got := must[metalog.Position](t)(x.Position(ctx)); got != at {
		t.Errorf("at %+v, want %+v", got, at)
	}
	check(t, os.Rename(away, d.live()))
	check(t, d.Apply(ctx, s))
	check(t, d.Close())
}

// TestFewFiles: whatever Open cannot open for want of descriptors, it must leave the
// WAL that the mark demands.
func TestFewFiles(t *testing.T) {
	src := copyMarked(t)
	var limit syscall.Rlimit
	check(t, syscall.Getrlimit(syscall.RLIMIT_NOFILE, &limit))
	defer func() { check(t, syscall.Setrlimit(syscall.RLIMIT_NOFILE, &limit)) }()
	failed, opened := 0, false
	for more := 0; !opened && more < 60; more++ {
		dir := t.TempDir()
		check(t, os.CopyFS(dir, os.DirFS(src)))
		f := must[*os.File](t)(os.Open(dir))
		few := limit
		few.Cur = uint64(f.Fd()) + uint64(more)
		f.Close()
		check(t, syscall.Setrlimit(syscall.RLIMIT_NOFILE, &few))
		d, err := Open(dir)
		check(t, syscall.Setrlimit(syscall.RLIMIT_NOFILE, &limit))
		if opened = err == nil; !opened {
			failed++
			d = openDB(t, dir)
		}
		if d.MovedAside() != nil {
			t.Fatalf("with %d descriptors: %v, and then %v", more, err, d.MovedAside().Reason)
		}
		check(t, d.Close())
	}
	if !opened || failed < 4 {
		t.Errorf("%d times it failed, and in the end opened is %v", failed, opened)
	}
}

// TestWatch lets Check run by itself.
func TestWatch(t *testing.T) {
	delay, every, retry := checkDelay, checkEvery, checkRetry
	defer func() { checkDelay, checkEvery, checkRetry = delay, every, retry }()
	checkDelay, checkEvery, checkRetry = 20*time.Millisecond, time.Hour, 20*time.Millisecond
	dir := t.TempDir()
	d, m := newMadeDB(t, dir)
	check(t, d.Apply(ctx, m.segment([][]metalog.Record{{mkdir(2, 1, "d")}})))
	raw(t, d, `INSERT INTO aliases VALUES (9, 2, 5)`)
	condemned := func(d *DB) bool { return errors.Is(second(d.Position(ctx)), ErrDamaged) }
	wait := func(d *DB) bool {
		for range 200 {
			if condemned(d) {
				return true
			}
			time.Sleep(10 * time.Millisecond)
		}
		return false
	}
	time.Sleep(100 * time.Millisecond)
	if condemned(d) {
		t.Fatal("a database that was just made was checked")
	}
	// As a killed process leaves it.
	copied := t.TempDir()
	check(t, os.CopyFS(filepath.Join(copied, "live"), os.DirFS(d.live())))
	if !wait(openDB(t, copied)) {
		t.Error("not checked after an unclean stop")
	}
	check(t, d.Close())
	d = openDB(t, dir)
	time.Sleep(100 * time.Millisecond)
	if condemned(d) {
		t.Fatal("checked after a clean stop")
	}
	check(t, d.setChecked(ctx, time.Now().Add(-2*time.Hour)))
	check(t, d.Close())
	if !wait(openDB(t, dir)) {
		t.Error("not checked after a long time")
	}

	// And it remembers when that was.
	d = openDB(t, copyLive(t))
	recent := false
	for range 200 {
		check(t, d.read(ctx, func(v *view) error {
			last, err := v.metaNumber(metaChecked)
			recent = last != 0
			return err
		}))
		if recent {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if !recent {
		t.Error("the check was not recorded")
	}

	// It gives way if it holds up the WAL, and then tries again.
	d, m = newMadeDB(t, t.TempDir())
	gone, cancel := context.WithCancel(ctx)
	d.mu.Lock()
	d.cancelCheck = cancel
	d.mu.Unlock()
	setWAL(d, 1000, 10)
	for range 5 {
		check(t, d.Apply(ctx, m.segmentOf(100, 1)))
	}
	if gone.Err() == nil {
		t.Error("the check was not stopped")
	}
}

// TestLastCheck: whoever else needs a checked database can see when that was, and two
// that want one at once do not both do it.
func TestLastCheck(t *testing.T) {
	delay := checkDelay
	defer func() { checkDelay = delay }()
	checkDelay = time.Hour
	dir := copyLive(t)
	d := openDB(t, dir)
	is := func(d *DB, set bool) time.Time {
		t.Helper()
		at := must[time.Time](t)(d.LastCheck(ctx))
		if at.IsZero() == set || time.Since(at) < 0 {
			t.Errorf("the last check was at %v", at)
		}
		return at
	}
	is(d, false)
	for range 2 { // closed, but not checked
		check(t, d.Close())
		d = openDB(t, dir)
		is(d, false)
	}
	check(t, d.Close())
	c := must[*conn](t)(d.openLive()) // an Open that fails after this closes both again
	check(t, errors.Join(d.anchor.close(), d.closeWriter(c)))
	d = openDB(t, dir)
	is(d, false)
	d.writer <- func() *conn { // killed again, before anything was written
		c := <-d.writer
		dir = t.TempDir()
		check(t, os.CopyFS(filepath.Join(dir, "live"), os.DirFS(d.live())))
		return c
	}()
	check(t, d.Close())
	d = openDB(t, dir)
	is(d, false)
	check(t, d.Check(ctx))
	at := is(d, true)
	check(t, d.Close())
	d = openDB(t, dir)
	if again := is(d, true); !again.Equal(at) {
		t.Errorf("%v became %v", at, again)
	}

	d.checking <- struct{}{} // one runs
	short, cancel := context.WithTimeout(ctx, 10*time.Millisecond)
	defer cancel()
	wantErr(t, d.Check(short), context.DeadlineExceeded)
	done := make(chan error)
	go func() { done <- d.Check(ctx) }()
	for d.awaited.Load() == 0 {
		time.Sleep(time.Millisecond)
	}
	p := pacer{d, time.Now().Add(-time.Hour)}
	if p.rest(); time.Since(p.since) < time.Minute {
		t.Error("it does not hurry")
	}
	raw(t, d, `INSERT INTO aliases VALUES (9, 2, 5)`) // to see whether another one runs
	time.Sleep(10 * time.Millisecond)
	d.checked.Add(1)
	<-d.checking
	check(t, <-done)
	if d.awaited.Load() != 0 {
		t.Error("still awaited")
	}
	wantErr(t, d.Check(ctx), ErrDamaged)
	wantErr(t, second(d.LastCheck(ctx)), ErrDamaged)
}

// TestCheckTime: LastCheck gives the time of what the Check has seen, and Fill does not
// believe a Check that began before it.
func TestCheckTime(t *testing.T) {
	full, m := newMadeDB(t, t.TempDir())
	check(t, full.Apply(ctx, m.segment([][]metalog.Record{{mkdir(10, 1, "cold"), mkfile(20, 10, "a")}})))
	d := newPartly(t, openDB(t, t.TempDir()), dump(t, full), noFolder)
	check(t, d.loadDir(ctx, 1))
	var files []metalog.Record
	for i := range 100 {
		files = append(files, mkfile(uint64(100+i), 1, fmt.Sprint(i)))
	}
	check(t, d.Apply(ctx, m.segment([][]metalog.Record{files})))
	began, rested := time.Now(), false
	check(t, d.check(ctx, anew, func() {
		if !rested {
			time.Sleep(1100 * time.Millisecond)
		}
		rested = true
	}))
	if at := must[time.Time](t)(d.LastCheck(ctx)); at.After(began) || !rested {
		t.Errorf("a Check that began at %v is of %v", began, at)
	}

	d.checking <- struct{}{} // one runs
	done := make(chan error)
	go func() {
		done <- second(d.Fill(ctx, 1, Part{Inodes: []*metalog.Inode{{Ino: 30, Parent: 1, Name: "x", Type: metalog.TypeFile, Ver: 1}}}))
	}()
	for d.awaited.Load() == 0 {
		time.Sleep(time.Millisecond)
	}
	raw(t, d.DB, `INSERT INTO aliases VALUES (9, 2, 5)`)
	d.checked.Add(1)
	<-d.checking
	wantErr(t, <-done, ErrDamaged)
}

// TestCloseWithoutMark: if the mark cannot be written, the WAL stays, or else the next
// Open would take it for lost, or forget that a Check is due.
func TestCloseWithoutMark(t *testing.T) {
	delay := checkDelay
	defer func() { checkDelay = delay }()
	checkDelay = time.Hour
	for _, killed := range []bool{true, false} {
		for _, every := range []int64{1 << 40, 1} {
			dir := t.TempDir()
			if killed {
				dir = copyOf(t, every)
			}
			d := openDB(t, dir)
			setWAL(d, every, 1<<40)
			if !killed {
				check(t, d.Init(ctx, metalog.NewID()))
				m := newMaker(must[metalog.Position](t)(d.Position(ctx)))
				check(t, d.Apply(ctx, m.segmentOf(10, 5)))
			}
			want := digest(t, d)
			check(t, d.markFile.Close()) // so that no write works
			if d.Close() == nil {
				t.Error("Close says nothing")
			}
			if walSize(t, d) == 0 {
				t.Error("the WAL is gone")
			}
			d = openDB(t, dir)
			if d.MovedAside() != nil {
				t.Fatalf("killed %v, every %d: %v", killed, every, d.MovedAside().Reason)
			}
			if !must[time.Time](t)(d.LastCheck(ctx)).IsZero() || digest(t, d) != want {
				t.Errorf("killed %v, every %d: no Check is due, or another state", killed, every)
			}
			check(t, d.Check(ctx))
			check(t, d.Close())
			d = openDB(t, dir)
			if must[time.Time](t)(d.LastCheck(ctx)).IsZero() {
				t.Errorf("killed %v, every %d: a Check is still due", killed, every)
			}
			check(t, d.Close())
		}
	}
}

// TestSecondMark: Close copies the WAL, and then cannot write that it is not needed any
// more. The first mark says that it is, so it has to stay.
func TestSecondMark(t *testing.T) {
	delay, real := checkDelay, syncFile
	defer func() { checkDelay, syncFile = delay, real }()
	checkDelay = time.Hour
	d, m := newMadeDB(t, t.TempDir())
	check(t, d.Apply(ctx, m.segmentOf(50, 50)))
	want, marks := digest(t, d), 0
	syncFile = func(f *os.File) error {
		err := real(f)
		if f == d.markFile {
			marks++
			f.Close() // so that the next write fails
		}
		return err
	}
	err := d.Close()
	syncFile = real
	if marks != 1 || err == nil {
		t.Fatalf("%d marks were written, and Close says %v", marks, err)
	}
	d = openDB(t, d.dir)
	if d.MovedAside() != nil {
		t.Fatal(d.MovedAside().Reason)
	}
	if !must[time.Time](t)(d.LastCheck(ctx)).IsZero() || digest(t, d) != want {
		t.Error("no Check is due, or another state")
	}
}

// copyLive returns the directory of a new healthy database as a killed process
// leaves it.
func copyLive(t *testing.T) string { return copyOf(t, 1000) }

// copyMarked is copyLive with a mark, so that the WAL is needed.
func copyMarked(t *testing.T) string { return copyOf(t, 1) }

func copyOf(t *testing.T, every int64) string {
	d, m := newMadeDB(t, t.TempDir())
	setWAL(d, every, 1<<40)
	check(t, d.Apply(ctx, m.segmentOf(10, 5)))
	dir := t.TempDir()
	check(t, os.CopyFS(filepath.Join(dir, "live"), os.DirFS(d.live())))
	return dir
}
