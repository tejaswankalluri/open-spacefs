package nsdb

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"maps"
	"math/rand/v2"
	"os"
	"path/filepath"
	"slices"
	"testing"
	"time"
	"unsafe"

	"modernc.org/libc"
	sqlite3 "modernc.org/sqlite/lib"

	"github.com/tejaswankalluri/open-spacefs/internal/metalog"
	"github.com/tejaswankalluri/open-spacefs/internal/pack"
)

// treePages returns the b-tree pages of a table or index, or of all with "".
func treePages(t *testing.T, d *DB, tree string) (pages []int) {
	t.Helper()
	for _, r := range query(t, must[*conn](t)(d.reader(ctx)), `SELECT pageno, name FROM dbstat WHERE pagetype != 'overflow' AND pageno > 1`) {
		if tree == "" || tree == r[1] {
			pages = append(pages, int(r[0].(int64)))
		}
	}
	return pages
}

// sealPages gives all pages valid checksums again, so that a test gets at what is
// behind them: bits can flip in memory, too, before a page is written.
func sealPages(b []byte) {
	for at := 0; at+pageSize <= len(b); at += pageSize {
		sealPage(b[at:at+pageSize], int64(at))
	}
}

// longFile returns a file whose content takes many overflow pages.
func longFile(p pack.ID, ino uint64) metalog.Record {
	var chunks []metalog.Chunk
	for i := range 1000 {
		chunks = append(chunks, metalog.PackedChunk(testRef(p, fmt.Sprint("long ", i), int64(10*i))))
	}
	return mkfile(ino, 1, "long", chunks...)
}

// TestPageSums damages every page of a database. Whoever reads the page must notice,
// also if it is a valid one from another place. This fails if an update of the driver
// goes past sumVFS.
func TestPageSums(t *testing.T) {
	t.Parallel()
	d, m := newMadeDB(t, t.TempDir())
	p := pack.NewID()
	check(t, d.Apply(ctx, m.segment([][]metalog.Record{{addPack(p, pack.KindData), longFile(p, 9)}})))
	check(t, d.Apply(ctx, m.segmentOf(200, 100)))
	kinds := map[string][]int{}
	for _, r := range query(t, must[*conn](t)(d.reader(ctx)), `SELECT pageno, pagetype FROM dbstat`) {
		kinds[r[1].(string)] = append(kinds[r[1].(string)], int(r[0].(int64)))
	}
	check(t, d.Close())
	good := must[[]byte](t)(os.ReadFile(d.path()))
	n := len(good) / pageSize
	if good[20] != reserved {
		t.Fatalf("SQLite leaves %d bytes for the checksums", good[20])
	}
	for kind, pages := range kinds {
		if len(pages) < 2 {
			t.Errorf("%d pages of the kind %s", len(pages), kind)
		}
		for i, page := range pages {
			bad := slices.Clone(good)
			b := bad[(page-1)*pageSize:][:pageSize]
			what := []string{"bit", "bit of the checksum", "another page", "zeros"}[i%4]
			switch what {
			case "bit":
				b[rand.IntN(pageSize-reserved)] ^= 1 << rand.IntN(8)
			case "bit of the checksum":
				b[pageSize-1-rand.IntN(reserved)] ^= 1 << rand.IntN(8)
			case "another page":
				copy(b, good[(page+rand.IntN(n-1))%n*pageSize:][:pageSize])
			case "zeros":
				clear(b)
			}
			path := filepath.Join(t.TempDir(), dbFile)
			check(t, os.WriteFile(path, bad, 0o600))
			// Only what SQLite says counts here, and not the checksums of rows.
			c, err := openConn(path)
			if err == nil {
				_, err = c.texts(ctx, `SELECT total(length(data)) FROM sqlite_dbpage`)
				c.close()
			}
			if !errors.Is(err, ErrDamaged) {
				t.Errorf("page %d (%s), %s: %v", page, kind, what, err)
			}
		}
	}
	// SQLite believes the size of the pages in the header until it reads one, and that
	// a page past the end of the file is empty.
	small := slices.Clone(good)
	small[16] = 2
	for what, bad := range map[string][]byte{"pages of 512 bytes": small, "short": good[:len(good)-pageSize]} {
		path := filepath.Join(t.TempDir(), dbFile)
		check(t, os.WriteFile(path, bad, 0o600))
		c := must[*conn](t)(openConn(path))
		_, err := c.texts(ctx, `SELECT total(length(data)) FROM sqlite_dbpage`)
		if check(t, c.close()); !errors.Is(err, ErrDamaged) {
			t.Errorf("%s: %v", what, err)
		}
	}

	// With a WAL, SQLite does not compare the size of the file with the header.
	d, m = newMadeDB(t, t.TempDir())
	check(t, d.Apply(ctx, m.segmentOf(50, 50)))
	setWAL(d, 1, 1)
	check(t, d.Apply(ctx, m.segmentOf(1, 1)))
	setWAL(d, 1<<40, 1<<40)
	check(t, d.setChecked(ctx, time.Now().Add(-time.Hour)))
	size := must[os.FileInfo](t)(os.Stat(d.path())).Size()
	check(t, os.Truncate(d.path(), size-pageSize))
	c := must[*conn](t)(openConn(d.path()))
	_, err := c.texts(ctx, `SELECT total(length(data)) FROM sqlite_dbpage`)
	wantErr(t, err, ErrDamaged)
	check(t, c.close())
}

// afterRead is called by slowRead with each whole page 1 that SQLite read.
var (
	afterRead func()
	fastRead  uintptr
)

func slowRead(tls *libc.TLS, file, buf uintptr, n int32, off int64) int32 {
	rc := goFunc[ioFunc](fastRead)(tls, file, buf, n, off)
	if off == 0 && n == pageSize {
		afterRead()
	}
	return rc
}

// TestEmptyWAL: after a clean Open the WAL is empty until the first commit. A new
// connection must take part in it all the same. Or else a checkpoint can replace the
// first page while that is read, and a healthy database looks damaged.
func TestEmptyWAL(t *testing.T) {
	d, m := newMadeDB(t, t.TempDir())
	check(t, d.Apply(ctx, m.segmentOf(50, 50)))
	check(t, d.Close())
	d = openDB(t, d.dir)
	if walSize(t, d) != 0 {
		t.Fatal("the WAL is not empty")
	}
	setWAL(d, 1, 1)
	d.stop() // it reads as well
	<-d.watched

	// Hold up the reads of this database between SQLite's own functions and ours.
	system := libc.Xcalloc(nil, 1, libc.Tsize_t(unsafe.Sizeof(sqlite3.Tsqlite3_io_methods{})))
	sums.mu.Lock()
	for key, p := range sums.tables {
		if key.list == sums.numbers[d.path()] {
			m := at[ioMethods](p)
			*at[sqlite3.Tsqlite3_io_methods](system) = *at[sqlite3.Tsqlite3_io_methods](m.system)
			fastRead, m.system = at[sqlite3.Tsqlite3_io_methods](system).FxRead, system
		}
	}
	sums.mu.Unlock()
	at[sqlite3.Tsqlite3_io_methods](system).FxRead = cFunc(slowRead)
	held := 0
	afterRead = func() {
		if held++; held == 1 {
			before := must[[]byte](t)(os.ReadFile(d.path()))[:pageSize]
			check(t, d.Apply(ctx, m.segmentOf(50, 50)))
			if !bytes.Equal(before, must[[]byte](t)(os.ReadFile(d.path()))[:pageSize]) {
				t.Error("a checkpoint replaced a page that is being read")
			}
		}
	}
	c := must[*conn](t)(openConn(d.path(), readerPragmas...))
	_, err := (&view{conn: c}).Position()
	check(t, err)
	check(t, c.close())
	if held == 0 {
		t.Error("nobody read the first page")
	}
	check(t, d.Check(ctx))
	check(t, d.Close())
}

// TestFailedWrite: if a page could not be written, nobody knows what the file has there.
// The list must not go on to expect what was there before.
func TestFailedWrite(t *testing.T) {
	tls := libc.NewTLS()
	defer tls.Close()
	l := &pageList{}
	followPages(t.Name(), l)
	defer followPages(t.Name(), nil)

	size := libc.Tsize_t(unsafe.Sizeof(ioMethods{}))
	system, methods := libc.Xcalloc(tls, 1, size), libc.Xcalloc(tls, 1, size)
	file, buf := libc.Xcalloc(tls, 1, 64), libc.Xcalloc(tls, 1, pageSize)
	for _, p := range []uintptr{system, methods, file, buf} {
		defer libc.Xfree(tls, p)
	}
	disk := at[sqlite3.Tsqlite3_io_methods](system)
	works := func(*libc.TLS, uintptr, uintptr, int32, int64) int32 { return sqlite3.SQLITE_OK }
	fails := func(*libc.TLS, uintptr, uintptr, int32, int64) int32 { return sqlite3.SQLITE_IOERR_WRITE }
	at[ioMethods](methods).system, at[ioMethods](methods).list = system, listNumber(t.Name())
	at[sqliteFile](file).FpMethods = methods

	const page = 3
	disk.FxWrite = cFunc(works)
	if rc := pageWrite(tls, file, buf, pageSize, page*pageSize); rc != sqlite3.SQLITE_OK || l.fits(page, 1) {
		t.Fatalf("a page that was written: %d, and any other fits", rc)
	}
	disk.FxWrite = cFunc(fails)
	if rc := pageWrite(tls, file, buf, pageSize, page*pageSize); rc != sqlite3.SQLITE_IOERR_WRITE || !l.fits(page, 1) {
		t.Errorf("after a write that failed: %d, or what is there does not fit", rc)
	}
}

// TestOldPages puts back pages as they were before the last segments, as a disk does
// that lost a write. The list of pages tells after Close, and while the database is in
// use. If the list is lost, a Check is due, and nothing is damaged.
func TestOldPages(t *testing.T) {
	delay := checkDelay
	defer func() { checkDelay = delay }()
	checkDelay = time.Hour
	d, m := newMadeDB(t, t.TempDir())
	check(t, d.Apply(ctx, m.segmentOf(200, 100)))
	check(t, d.Close())
	old := must[[]byte](t)(os.ReadFile(d.path()))
	d = openDB(t, d.dir)
	check(t, d.Apply(ctx, m.segmentOf(50, 20)))
	want := digest(t, d)
	check(t, d.Close())
	files := map[string][]byte{}
	for _, name := range []string{dbFile, markFile, pagesFile} {
		files[name] = must[[]byte](t)(os.ReadFile(filepath.Join(d.live(), name)))
	}
	open := func(change func(files map[string][]byte)) *DB {
		dir, files := t.TempDir(), maps.Clone(files)
		change(files)
		check(t, os.Mkdir(filepath.Join(dir, "live"), 0o700))
		for name, b := range files {
			check(t, os.WriteFile(filepath.Join(dir, "live", name), b, 0o600))
		}
		return openDB(t, dir)
	}
	putOld := func(b []byte, page int) { copy(b[page*pageSize:(page+1)*pageSize], old[page*pageSize:]) }
	tried := 0
	for page := range len(old) / pageSize {
		at := page * pageSize
		if bytes.Equal(old[at:at+pageSize], files[dbFile][at:at+pageSize]) {
			continue
		}
		tried++
		d := open(func(files map[string][]byte) {
			files[dbFile] = slices.Clone(files[dbFile])
			putOld(files[dbFile], page)
		})
		if d.MovedAside() == nil {
			wantErr(t, d.Check(ctx), ErrDamaged)
		}
		check(t, d.Close())
	}
	if tried < 10 {
		t.Errorf("only %d pages", tried)
	}

	for what, change := range map[string]func(files map[string][]byte){
		"no list":        func(files map[string][]byte) { delete(files, pagesFile) },
		"an older list":  func(files map[string][]byte) { files[pagesFile] = make([]byte, len(files[pagesFile])) },
		"half of a list": func(files map[string][]byte) { files[pagesFile] = files[pagesFile][:len(files[pagesFile])/2] },
	} {
		d := open(change)
		if d.MovedAside() != nil || !must[time.Time](t)(d.LastCheck(ctx)).IsZero() || digest(t, d) != want {
			t.Errorf("%s: moved aside %v, or no Check is due, or another state", what, d.MovedAside())
		}
		check(t, d.Check(ctx))
		check(t, d.Close())
		d = openDB(t, d.dir)
		if must[time.Time](t)(d.LastCheck(ctx)).IsZero() {
			t.Errorf("%s: a Check is still due", what)
		}
		check(t, d.Check(ctx))
	}

	// Close cannot store the list.
	d = open(func(files map[string][]byte) { delete(files, pagesFile) })
	check(t, d.Check(ctx))
	check(t, os.Mkdir(filepath.Join(d.live(), pagesFile), 0o700))
	check(t, d.Close())
	d = openDB(t, d.dir)
	if d.MovedAside() != nil || !must[time.Time](t)(d.LastCheck(ctx)).IsZero() || digest(t, d) != want {
		t.Errorf("without a place for the list: moved aside %v, or no Check is due, or another state", d.MovedAside())
	}

	// While it is in use, and after a kill, when there is no list at first.
	for _, killed := range []bool{false, true} {
		d := open(func(files map[string][]byte) {})
		if killed {
			setWAL(d, 1<<40, 1<<40)
			// So that there is a WAL. The time has to be another one than when the database
			// was made, or else nothing is written.
			check(t, d.setChecked(ctx, time.Now().Add(-time.Hour)))
			if walSize(t, d) == 0 {
				t.Fatal("there is no WAL")
			}
			dir := t.TempDir()
			check(t, os.CopyFS(filepath.Join(dir, "live"), os.DirFS(d.live())))
			d = openDB(t, dir)
			known := 0
			for _, sum := range d.pages.sums {
				if sum != 0 {
					known++
				}
			}
			if !must[time.Time](t)(d.LastCheck(ctx)).IsZero() || known > len(old)/pageSize/2 {
				t.Errorf("%d pages are known, or no Check is due", known)
			}
			check(t, d.Check(ctx))
		}
		page := treePages(t, d, "aliases")[0] - 1
		f := must[*os.File](t)(os.OpenFile(d.path(), os.O_RDWR, 0))
		t.Cleanup(func() { f.Close() }) // earlier would drop the locks of SQLite
		b := make([]byte, pageSize)
		must[int](t)(f.ReadAt(b, int64(page)*pageSize))
		b[pageSize-reserved-1] ^= 1 // valid, but another one
		sealPage(b, int64(page)*pageSize)
		must[int](t)(f.WriteAt(b, int64(page)*pageSize))
		c := must[*conn](t)(openConn(d.path()))
		_, err := c.row(sAlias, 2, int64(1))
		wantErr(t, err, ErrDamaged)
		check(t, c.close())
	}
}

// TestSumOfSums: rows end in a checksum. That of the page must change with them.
func TestSumOfSums(t *testing.T) {
	b := make([]byte, pageSize)
	one := pageSum(b, 0)
	for i := range 100 {
		copy(b[500:], seal([]byte{byte(i + 1), 2, 3}, newSum(tagMeta).num(1).of([]byte{byte(i + 1), 2, 3})))
		if two := pageSum(b, 0); two == one {
			t.Fatal("another row, and the same checksum")
		} else {
			one = two
		}
	}
}

// TestOverflowReads: SQLite would read a part of a page of a long value, without the
// checksum, and so without noticing anything.
func TestOverflowReads(t *testing.T) {
	d, m := newMadeDB(t, t.TempDir())
	p := pack.NewID()
	check(t, d.Apply(ctx, m.segment([][]metalog.Record{{addPack(p, pack.KindData), longFile(p, 9)}})))
	var pages []int
	for _, r := range query(t, must[*conn](t)(d.reader(ctx)), `SELECT pageno FROM dbstat WHERE pagetype = 'overflow'`) {
		pages = append(pages, int(r[0].(int64)))
	}
	check(t, d.Close())
	good := must[[]byte](t)(os.ReadFile(d.path()))
	for i, page := range append(pages, 0) { // the last time without damage
		bad, want := slices.Clone(good), error(nil)
		if i < len(pages) {
			bad[(page-1)*pageSize+100+rand.IntN(1000)] ^= 1
			want = ErrDamaged
		}
		c := must[*conn](t)(openConn(filepath.Join(putDB(t, bad), "live", dbFile)))
		if _, err := c.row(sContent, 1, int64(9)); !errors.Is(err, want) {
			t.Errorf("page %d: %v", page, err)
		}
		c.close()
	}
	if len(pages) < 5 {
		t.Errorf("only %d pages", len(pages))
	}
}

// TestWALReads damages the WAL while it is in use. A frame that has been replaced by a
// later one does not matter. Any other must be noticed by readers and by a checkpoint,
// which would give the page a valid checksum.
func TestWALReads(t *testing.T) {
	t.Parallel()
	for i := range size(60, 8) {
		d, m := newMadeDB(t, t.TempDir())
		setWAL(d, 1<<40, 1<<40)
		check(t, d.Apply(ctx, m.segmentOf(50, 50)))
		check(t, d.Apply(ctx, m.segmentOf(50, 50)))
		want := digest(t, d)
		path := d.path() + "-wal"
		wal := must[[]byte](t)(os.ReadFile(path))
		pageOf := func(frame int) uint32 { return binary.BigEndian.Uint32(wal[walHeaderSize+frame*walFrameSize:]) }
		frames := int(must[os.FileInfo](t)(os.Stat(path)).Size()-walHeaderSize) / walFrameSize
		frame := rand.IntN(frames)
		if i == 0 {
			frame = 0
		}
		last := true
		for f := frame + 1; f < frames; f++ {
			last = last && pageOf(f) != pageOf(frame)
		}
		at := walHeaderSize + frame*walFrameSize + 24 + rand.IntN(pageSize)
		f := must[*os.File](t)(os.OpenFile(path, os.O_RDWR, 0))
		must[int](t)(f.WriteAt([]byte{wal[at] ^ 1<<rand.IntN(8)}, int64(at)))
		check(t, f.Close())
		if i%2 == 0 {
			c := must[*conn](t)(openConn(d.path()))
			_, _, _, err := c.wal(sWalCopyAll)
			check(t, c.close())
			if last != errors.Is(err, ErrDamaged) {
				t.Errorf("frame %d, the last of its page %v: the checkpoint says %v", frame, last, err)
			}
			if last {
				continue
			}
		}
		// A new connection, as others may have the page in memory.
		c := must[*conn](t)(openConn(d.path()))
		err := (&view{conn: c}).integrity("1")
		check(t, c.close())
		if last != errors.Is(err, ErrDamaged) {
			t.Errorf("frame %d, the last of its page %v: a reader says %v", frame, last, err)
		} else if err == nil && digest(t, d) != want {
			t.Error("another state")
		}
	}
}

// TestStaleFrames lets the WAL start anew, and puts back runs of frames as they were
// before, as a disk does that lost those writes. Such frames are valid, and from the
// second one on they also follow the one before.
func TestStaleFrames(t *testing.T) {
	t.Parallel()
	d, m := newMadeDB(t, t.TempDir())
	setWAL(d, 1<<40, 1<<40)
	check(t, d.Apply(ctx, m.segmentOf(200, 100)))
	path := d.path() + "-wal"
	old := must[[]byte](t)(os.ReadFile(path))
	setWAL(d, 1, 1)
	check(t, d.Apply(ctx, m.segmentOf(1, 1)))
	setWAL(d, 1<<40, 1<<40)
	check(t, d.Apply(ctx, m.segmentOf(100, 50)))
	wal := must[[]byte](t)(os.ReadFile(path))
	frames := int(d.walFrames.Load())
	if bytes.Equal(old[16:24], wal[16:24]) || frames < 20 || (len(old)-walHeaderSize)/walFrameSize < frames {
		t.Fatalf("the WAL did not start anew, or has %d frames", frames)
	}
	at := func(frame int) int { return walHeaderSize + frame*walFrameSize }
	last := map[uint32]int{} // the frame that has the page
	for f := range frames {
		last[binary.BigEndian.Uint32(wal[at(f):])] = f
	}
	f := must[*os.File](t)(os.OpenFile(path, os.O_RDWR, 0))
	defer f.Close()
	// A new connection for each, as another may have the page in memory.
	noticed := func(page uint32) bool {
		c := must[*conn](t)(openConn(d.path()))
		_, err := c.texts(ctx, fmt.Sprintf("SELECT length(data) FROM sqlite_dbpage WHERE pgno = %d", page))
		if check(t, c.close()); err != nil && !errors.Is(err, ErrDamaged) {
			t.Fatal(err)
		}
		return err != nil
	}
	tried := 0
	for _, run := range []int{0, 1, 2, 4, 16} {
		for range size(40, 6) {
			start := rand.IntN(frames - run)
			// The frame after the run does not follow the one before any more.
			hurt := func(frame int) bool { return run > 0 && frame >= start && frame <= start+run }
			must[int](t)(f.WriteAt(old[at(start):at(start+run)], int64(at(start))))
			for page, frame := range last {
				if !hurt(frame) && rand.IntN(10) > 0 {
					continue
				}
				tried++
				// Every connection reads the first page.
				if got, want := noticed(page), hurt(frame) || hurt(last[1]); got != want {
					t.Errorf("frames %d to %d are stale: page %d in frame %d, noticed %v", start, start+run-1, page, frame, got)
				}
			}
			must[int](t)(f.WriteAt(wal[at(start):at(start+run)], int64(at(start))))
		}
	}
	if tried < 50 {
		t.Errorf("only %d pages were read", tried)
	}
}

// TestShortWAL: if the end of the WAL is gone while it is in use, that is damage, and
// not an error that may go away.
func TestShortWAL(t *testing.T) {
	d, m := newMadeDB(t, t.TempDir())
	setWAL(d, 1<<40, 1<<40)
	check(t, d.Apply(ctx, m.segmentOf(50, 50)))
	check(t, os.Truncate(d.path()+"-wal", walSize(t, d)-walFrameSize-100))
	c := must[*conn](t)(openConn(d.path()))
	_, err := c.texts(ctx, `SELECT total(length(data)) FROM sqlite_dbpage`)
	wantErr(t, err, ErrDamaged)
	check(t, c.close())
}

// TestTornPages: a power loss during a checkpoint leaves half a page, but the WAL still
// has it.
func TestTornPages(t *testing.T) {
	d, m := newMadeDB(t, t.TempDir())
	check(t, d.Apply(ctx, m.segmentOf(200, 100)))
	check(t, d.Close())
	d = openDB(t, d.dir)
	setWAL(d, 1<<40, 1<<40)
	check(t, d.Apply(ctx, m.segmentOf(200, 100)))
	want := digest(t, d)
	wal := must[[]byte](t)(os.ReadFile(d.path() + "-wal"))
	frames := (len(wal) - walHeaderSize) / walFrameSize
	check(t, d.mark(int64(frames)))
	dir := t.TempDir()
	check(t, os.CopyFS(filepath.Join(dir, "live"), os.DirFS(d.live())))
	f := must[*os.File](t)(os.OpenFile(filepath.Join(dir, "live", dbFile), os.O_RDWR, 0))
	for i := range frames {
		b := wal[walHeaderSize+i*walFrameSize:][:walFrameSize]
		if i%3 != 0 {
			must[int](t)(f.WriteAt(b[24:][:512*(1+i%7)], int64(binary.BigEndian.Uint32(b)-1)*pageSize))
		}
	}
	check(t, f.Close())
	d = openDB(t, dir)
	setWAL(d, 1, 1)
	if d.MovedAside() != nil || digest(t, d) != want {
		t.Fatal(d.MovedAside())
	}
	check(t, d.Apply(ctx, m.segmentOf(5, 5)))
	check(t, d.Check(ctx))
	check(t, d.Close())
	check(t, openDB(t, dir).Check(ctx))
}

// TestReadOnlyWAL: as TestTornPages with the first page, but then this process may not
// write to the WAL. Open and Close can fail, but the page must not count as damaged, and
// all must be there once the WAL can be written again.
func TestReadOnlyWAL(t *testing.T) {
	d, m := newMadeDB(t, t.TempDir())
	setWAL(d, 1<<40, 1<<40)
	check(t, d.Apply(ctx, m.segmentOf(50, 10)))
	want := digest(t, d)
	check(t, d.mark((walSize(t, d)-walHeaderSize)/walFrameSize))
	dir := t.TempDir()
	check(t, os.CopyFS(filepath.Join(dir, "live"), os.DirFS(d.live())))
	check(t, d.Close())
	path := filepath.Join(dir, "live", dbFile)
	f := must[*os.File](t)(os.OpenFile(path, os.O_RDWR, 0))
	must[int](t)(f.WriteAt(must[[]byte](t)(os.ReadFile(d.path()))[:512], 0))
	check(t, f.Close())
	for _, mode := range []os.FileMode{0o400, 0o600} {
		check(t, os.Chmod(path+"-wal", mode))
		d, err := Open(dir)
		if err != nil && mode == 0o400 {
			t.Log(err)
			continue
		}
		check(t, err)
		if d.MovedAside() != nil {
			t.Fatalf("%o: %v", mode, d.MovedAside().Reason)
		}
		if digest(t, d) != want {
			t.Errorf("%o: another state", mode)
		}
		if err := d.Close(); mode == 0o600 {
			check(t, err)
		} else {
			t.Log("Close:", err)
		}
	}
}

// TestLargeTransaction changes more pages than fit into the cache, several times. They
// must stay in memory until the end, see writerPragmas.
func TestLargeTransaction(t *testing.T) {
	d, _ := newMadeDB(t, t.TempDir())
	before := walSize(t, d)
	err := d.update(ctx, func(x *tx) error {
		if err := x.conn.run("PRAGMA cache_size = 50"); err != nil {
			return err
		}
		for range 5 {
			if err := x.conn.run(`WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i+1 FROM n WHERE i < 5000)
				INSERT INTO remaps SELECT randomblob(16), randomblob(32), i FROM n`); err != nil {
				return err
			}
		}
		if walSize(t, d) != before {
			return errors.New("SQLite writes before the end")
		}
		return context.Canceled
	})
	wantErr(t, err, context.Canceled)
	check(t, d.Check(ctx))
}

// TestHiddenCells: a flipped bit that hides rows must not make a taken name look
// free, nor anything else look absent, in any tree where a View searches.
func TestHiddenCells(t *testing.T) {
	t.Parallel()
	const n = 400
	d, m := newMadeDB(t, t.TempDir())
	old, live := pack.NewID(), pack.NewID()
	recs := []metalog.Record{addPack(old, pack.KindData), addPack(live, pack.KindData), setState(old, metalog.PackRetiring)}
	packs, streams := []pack.ID{}, []metalog.ID{}
	chunk := func(i int) pack.Ref { return testRef(live, fmt.Sprint(i), 0) }
	for i := range n {
		packs, streams = append(packs, pack.NewID()), append(streams, metalog.NewID())
		recs = append(recs, addPack(packs[i], pack.KindData), &metalog.RemapRecord{From: old, To: chunk(i)},
			&metalog.AliasRecord{Ino: uint64(100_000 + 7*i), To: 1},
			&metalog.CreateRecord{Inode: metalog.Inode{Ino: uint64(100 + 7*i), Parent: 1, Name: fmt.Sprintf("file-%04d", i), Type: metalog.TypeFile, Ver: 1, Origin: uint64(9000 + i)}})
	}
	check(t, d.Apply(ctx, m.segment([][]metalog.Record{recs})))
	s := m.wrap(nil)
	for _, id := range streams {
		s.Txns = append(s.Txns, metalog.Txn{ID: metalog.TxnID{Stream: id, N: 3}})
	}
	check(t, d.Apply(ctx, s))
	is := func(n uint64, err error) (bool, error) { return n != 0, err }
	trees := map[string]func(v metalog.View, i int) (bool, error){
		"entries":     func(v metalog.View, i int) (bool, error) { return is(v.Child(1, fmt.Sprintf("file-%04d", i))) },
		"entries_ino": func(v metalog.View, i int) (bool, error) { n, err := v.Inode(uint64(100 + 7*i)); return n != nil, err },
		"copies":      func(v metalog.View, i int) (bool, error) { return is(v.CopyOf(uint64(9000+i), 1)) },
		"aliases":     func(v metalog.View, i int) (bool, error) { return is(v.Alias(uint64(100_000 + 7*i))) },
		"remaps": func(v metalog.View, i int) (bool, error) {
			to, err := v.Remap(old, chunk(i).Hash)
			return to != nil, err
		},
		"sqlite_autoindex_packs_1":   func(v metalog.View, i int) (bool, error) { p, err := v.Pack(packs[i]); return p != nil, err },
		"sqlite_autoindex_streams_1": func(v metalog.View, i int) (bool, error) { return v.HasTxn(streams[i], 3) },
		"txns": func(v metalog.View, i int) (bool, error) {
			return is(v.TxnSeq(metalog.TxnID{Stream: streams[i], N: 3}))
		},
	}
	pages := map[string][]int{}
	for tree := range trees {
		pages[tree] = treePages(t, d, tree)
	}
	check(t, d.Close())
	good := must[[]byte](t)(os.ReadFile(d.path()))
	for tree, ask := range trees {
		if len(pages[tree]) < 3 || good[(slices.Min(pages[tree])-1)*pageSize] != 2 {
			t.Fatalf("%s has only %d pages, or some are not of an index", tree, len(pages[tree]))
		}
		noticed := 0
		// The first is the root, whose cells lead to whole pages.
		countFlips(good, slices.Sorted(slices.Values(pages[tree]))[:3], func(page int, bad []byte) {
			x := openDB(t, putDB(t, bad))
			defer x.Close()
			if x.MovedAside() != nil {
				return
			}
			for i := range n {
				var found bool
				err := x.View(ctx, func(v metalog.View) (err error) { found, err = ask(v, i); return err })
				if errors.Is(err, ErrDamaged) {
					noticed++
					return
				}
				if err != nil || !found {
					t.Errorf("%s, page %d: %d is said not to exist, %v", tree, page, i, err)
				}
			}
			t.Errorf("%s, page %d: nothing was noticed", tree, page)
		})
		if noticed == 0 {
			t.Errorf("%s: nothing was tested", tree)
		}
	}
}
