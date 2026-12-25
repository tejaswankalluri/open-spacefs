package nsdb

import (
	"bytes"
	"cmp"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/tejaswankalluri/open-spacefs/internal/metalog"
)

var (
	// ErrDamaged means the database contradicts itself or its checksums. All
	// later calls return it. Close the DB and open it again: that moves the
	// database aside and starts from empty.
	ErrDamaged = errors.New("nsdb: database is damaged")
	// ErrBadSegment means that a segment does not fit, and that the database is not
	// the reason: it was rebuilt because an earlier one refused the same segment.
	// So the log itself is at fault. The segment must not be skipped. The error is a
	// metalog.ErrDiverged, too, and never an ErrDamaged.
	ErrBadSegment = errors.New("nsdb: segment does not fit a rebuilt database either")
	// ErrLocked means another process, or another DB, has the directory open.
	ErrLocked = errors.New("nsdb: directory is in use")
	// ErrClosed means the DB was closed.
	ErrClosed = errors.New("nsdb: closed")
	// ErrNotExist means there is no such entry.
	ErrNotExist = fmt.Errorf("nsdb: %w", fs.ErrNotExist)
	// ErrNotDir means the inode is not a directory.
	ErrNotDir = errors.New("nsdb: not a directory")
)

const (
	dbFile        = "ns.db"
	condemnedFile = "CONDEMNED"
	asidePrefix   = "aside-"
	asideTime     = "20060102T150405"

	// maxAside is how many databases that were given up are kept.
	maxAside = 2

	// maxIdle connections are kept for later reads.
	maxIdle = 8
)

var (
	readerPragmas = []string{"busy_timeout = 10000", "trusted_schema = OFF", "cell_size_check = ON", "query_only = ON", "cache_size = -4096"}
	// Checkpoints are up to DB.checkpoint. The WAL file shrinks again after a
	// large segment.
	// With cache_spill, a large transaction would write pages to the WAL before it
	// ends, and could write one twice. SQLite then corrects the checksums of the
	// frames at the end only, but reads such a page again before.
	writerPragmas = []string{
		"busy_timeout = 10000", "trusted_schema = OFF", "cell_size_check = ON", "cache_size = -65536", "cache_spill = OFF",
		"synchronous = NORMAL", "checkpoint_fullfsync = ON", "wal_autocheckpoint = 0", "journal_size_limit = 67108864",
	}
)

// DB is an open namespace database. It is safe for concurrent use and
// implements metalog.State.
type DB struct {
	dir   string
	lock  io.Closer
	aside *Aside
	// suspect is the segment that a condemned database failed on, for the new one.
	suspect metalog.Position

	// anchor is a connection that is never used until Close. SQLite copies the WAL
	// when the last connection closes, without a mark, and removes it. This one keeps
	// any other from being the last, whatever fails.
	anchor *conn

	writer chan *conn    // holds the one writing connection; nil if it has to be reopened
	points chan struct{} // slots for single reads

	// For checkpoint. Only the holder of the writer uses the first three.
	every, maxFrames int64
	tried            int64 // size of the WAL at the last try
	walFrames        atomic.Int64

	// For Check.
	checking chan struct{} // full while one runs
	checked  atomic.Int64  // how many found nothing wrong
	awaited  atomic.Int32  // how many callers want one
	// Open all the time, so that neither can fail for want of a file handle.
	markFile, walFile *os.File
	pages             *pageList

	due atomic.Bool // a Check is, as the database was not closed; see closedMark

	stop    context.CancelFunc // ends watch
	watched chan struct{}      // watch has ended

	mu          sync.Mutex
	quiet       sync.Cond // active became 0
	active      int
	closed      bool // no new calls
	gone        bool // nothing is open any more
	broken      error
	idle        []*conn             // for reading
	reads       map[*conn]time.Time // snapshots in use, since when
	cancelCheck context.CancelFunc
}

var _ metalog.State = (*DB)(nil)

// Aside describes a database that was given up.
type Aside struct {
	Path   string // the directory it is in now
	Reason error
}

// Open opens the database in dir, which it creates if needed. A database that is
// damaged, incomplete, or not of this version is moved aside, and the result is
// an empty one; see MovedAside. Other errors, such as a full disk or missing
// permissions, change nothing.
//
// An empty state has the zero Position: metalog.Open initialises it.
func Open(dir string) (*DB, error) {
	dir, err := filepath.Abs(dir)
	if err != nil {
		return nil, fmt.Errorf("nsdb: %w", err)
	}
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return nil, fmt.Errorf("nsdb: %w", err)
	}
	d := &DB{
		dir: dir, writer: make(chan *conn, 1), points: make(chan struct{}, maxPoint), every: checkpointEvery, maxFrames: maxFrames,
		watched: make(chan struct{}), checking: make(chan struct{}, 1), reads: map[*conn]time.Time{},
	}
	d.quiet.L = &d.mu
	if d.lock, err = lockFile(filepath.Join(dir, "lock")); err != nil {
		return nil, err
	}
	c, err := d.openLive()
	if errors.Is(err, ErrDamaged) {
		if err = d.moveAside(err); err == nil {
			c, err = d.openLive()
		}
	}
	if err != nil {
		followPages(d.path(), nil)
		d.lock.Close()
		return nil, err
	}
	d.writer <- c
	ctx, stop := context.WithCancel(context.Background())
	d.stop = stop
	go d.watch(ctx, checkDelay, checkEvery, checkRetry)
	return d, nil
}

func (d *DB) live() string { return filepath.Join(d.dir, "live") }

func (d *DB) path() string { return filepath.Join(d.live(), dbFile) }

// openLive opens the database for writing, after creating it if there is none.
func (d *DB) openLive() (c *conn, err error) {
	if _, err := os.Lstat(d.live()); errors.Is(err, fs.ErrNotExist) {
		if err := d.create(); err != nil {
			return nil, err
		}
	} else if err != nil {
		return nil, fmt.Errorf("nsdb: %w", err)
	}
	reason, err := os.ReadFile(filepath.Join(d.live(), condemnedFile))
	if err == nil {
		d.suspect, reason = cutSuspect(reason)
		return nil, damaged("%s", reason)
	}
	if !errors.Is(err, fs.ErrNotExist) {
		return nil, fmt.Errorf("nsdb: %w", err)
	}
	// Look before SQLite does, as opening a foreign database can change it.
	if err := checkHeader(d.path()); err != nil {
		return nil, err
	}
	m, closed, err := checkWAL(d.live())
	if err != nil {
		return nil, err
	}
	d.pages = &pageList{}
	due, listed, list := m.closed()
	if closed && listed {
		if l, ok := loadPages(d.live(), list); ok {
			d.pages = l
		} else {
			due = true
		}
	}
	d.due.Store(due || !closed) // before anything can write another mark
	followPages(d.path(), d.pages)
	if d.markFile, err = os.OpenFile(filepath.Join(d.live(), markFile), os.O_WRONLY, 0); err != nil {
		return nil, fmt.Errorf("nsdb: %w", err)
	}
	d.walFile = nil
	if c, err = openConn(d.path(), writerPragmas...); err != nil {
		d.markFile.Close()
		return nil, err
	}
	err = c.checkSchema()
	if errors.Is(err, ErrDamaged) {
		c.close()
		d.markFile.Close()
		return nil, err
	}
	if err == nil {
		d.walFile, err = os.Open(d.path() + "-wal")
	}
	if err == nil {
		d.anchor, err = d.openWriter()
	}
	if err != nil {
		return nil, errors.Join(err, d.closeWriter(c))
	}
	return c, nil
}

// openWriter opens a connection for writing that takes part in the WAL from now on.
func (d *DB) openWriter() (*conn, error) {
	c, err := openConn(d.path(), writerPragmas...)
	if err != nil {
		return nil, err
	}
	if _, err := (&view{conn: c}).Position(); err != nil {
		c.close()
		return nil, err
	}
	return c, nil
}

// create makes an empty database. It gets its place only once it is complete.
func (d *DB) create() error {
	tmp := filepath.Join(d.dir, "new")
	if err := os.RemoveAll(tmp); err != nil {
		return fmt.Errorf("nsdb: %w", err)
	}
	if err := os.Mkdir(tmp, 0o700); err != nil {
		return fmt.Errorf("nsdb: %w", err)
	}
	f, err := os.OpenFile(filepath.Join(tmp, dbFile), os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600)
	if err != nil {
		return fmt.Errorf("nsdb: %w", err)
	}
	_, err = f.Write(firstPage())
	if err := errors.Join(err, f.Close()); err != nil {
		return fmt.Errorf("nsdb: %w", err)
	}
	c, err := openConn(filepath.Join(tmp, dbFile), "synchronous = FULL", "fullfsync = ON")
	if err != nil {
		return err
	}
	err = c.run(fmt.Sprintf("BEGIN; PRAGMA application_id = %d; PRAGMA user_version = %d; %s; COMMIT",
		applicationID, schemaVersion, strings.Join(schema, "; ")))
	if err == nil {
		err = c.run("PRAGMA journal_mode = WAL")
	}
	if err == nil {
		t := newTx(c)
		err = errors.Join(t.SetPosition(metalog.Position{}), t.setNumber(metaBase, 0), t.setNumber(metaPartial, 0),
			t.setNumber(metaChecked, uint64(time.Now().Unix())))
		if err == nil && d.suspect != (metalog.Position{}) {
			err = t.setPosition(metaSuspect, d.suspect)
		}
	}
	if cerr := c.close(); err == nil {
		err = wrap(cerr)
	}
	if err == nil {
		err = createMark(tmp)
	}
	if err != nil {
		return err
	}
	if err := syncDir(tmp); err != nil {
		return err
	}
	if err := os.Rename(tmp, d.live()); err != nil {
		return fmt.Errorf("nsdb: %w", err)
	}
	return syncDir(d.dir)
}

// syncDir is a variable so that a test can see when it is called.
var syncDir = func(path string) error {
	f, err := os.Open(path)
	if err != nil {
		return fmt.Errorf("nsdb: %w", err)
	}
	defer f.Close()
	if err := syncFile(f); err != nil {
		return fmt.Errorf("nsdb: %w", err)
	}
	return nil
}

// syncFile is a variable for the same reason.
var syncFile = (*os.File).Sync

// asideName is aside-TIME-NUMBER. The number tells apart those of one second, or
// of a time when the clock was wrong.
type asideName struct {
	name, time string
	n          int
}

func parseAside(name string) asideName {
	a := asideName{name: name}
	at, n, _ := strings.Cut(strings.TrimPrefix(name, asidePrefix), "-")
	if _, err := time.Parse(asideTime, at); err != nil {
		return a // not one of ours, so it counts as the oldest
	}
	a.time = at
	a.n, _ = strconv.Atoi(n)
	return a
}

// moveAside gives the live database another name, and removes all but the newest of
// those that were given up before. Or else a disk that goes bad would fill up with
// them. The new name is above all others, also if the clock went back.
func (d *DB) moveAside(reason error) error {
	es, err := os.ReadDir(d.dir)
	if err != nil {
		return fmt.Errorf("nsdb: %w", err)
	}
	var old []asideName
	for _, e := range es {
		if strings.HasPrefix(e.Name(), asidePrefix) {
			old = append(old, parseAside(e.Name()))
		}
	}
	slices.SortStableFunc(old, func(a, b asideName) int { return cmp.Or(cmp.Compare(a.time, b.time), cmp.Compare(a.n, b.n)) })
	next := asideName{time: time.Now().UTC().Format(asideTime), n: 1}
	if n := len(old); n > 0 && old[n-1].time >= next.time {
		next.time, next.n = old[n-1].time, old[n-1].n+1
	}
	var to string
	for ; ; next.n++ {
		to = filepath.Join(d.dir, fmt.Sprintf("%s%s-%03d", asidePrefix, next.time, next.n))
		if _, err := os.Lstat(to); errors.Is(err, fs.ErrNotExist) {
			break
		} else if err != nil {
			return fmt.Errorf("nsdb: %w", err)
		}
	}
	if err := os.Rename(d.live(), to); err != nil {
		return fmt.Errorf("nsdb: move damaged database aside: %w", err)
	}
	d.aside = &Aside{Path: to, Reason: reason}
	if err := syncDir(d.dir); err != nil {
		return err
	}
	for len(old) > maxAside-1 {
		if err := os.RemoveAll(filepath.Join(d.dir, old[0].name)); err != nil {
			return fmt.Errorf("nsdb: %w", err)
		}
		old = old[1:]
	}
	return nil
}

// checkHeader checks the first bytes of the file, which SQLite documents. The
// file is complete before it gets its name, so they are always there.
func checkHeader(path string) error {
	f, err := os.Open(path)
	if errors.Is(err, fs.ErrNotExist) {
		return damaged("%s is missing", dbFile)
	}
	if err != nil {
		return fmt.Errorf("nsdb: %w", err)
	}
	defer f.Close()
	b := make([]byte, headerSize)
	if _, err := io.ReadFull(f, b); err == io.EOF || err == io.ErrUnexpectedEOF {
		return damaged("%s is cut off", dbFile)
	} else if err != nil {
		return fmt.Errorf("nsdb: %w", err)
	}
	if !bytes.HasPrefix(b, []byte("SQLite format 3\x00")) || b[18] != 2 || b[19] != 2 {
		return damaged("%s is not an SQLite database in WAL mode", dbFile)
	}
	// This is what SQLite calls an error and not a damaged file, so Open would fail
	// for ever.
	if f := binary.BigEndian.Uint32(b[44:]); f < 1 || f > 4 {
		return damaged("%s has schema format %d", dbFile, f)
	}
	if app, v := binary.BigEndian.Uint32(b[68:]), binary.BigEndian.Uint32(b[60:]); app != applicationID || v != schemaVersion {
		return damaged("%s has application id %#x and version %d, want %#x and %d", dbFile, app, v, applicationID, schemaVersion)
	}
	return nil
}

func (c *conn) checkSchema() error {
	got, err := c.texts(context.Background(), `SELECT sql FROM sqlite_schema WHERE sql IS NOT NULL AND name NOT LIKE 'sqlite_%' ORDER BY rowid`)
	if err != nil {
		return err
	}
	if !slices.Equal(got, schema) {
		return damaged("the tables are not those of version %d", schemaVersion)
	}
	_, err = (&view{conn: c}).Position()
	return err
}

// MovedAside returns the database that Open gave up, or nil. It is kept so that
// someone can look into it, until two newer ones exist.
func (d *DB) MovedAside() *Aside { return d.aside }

// Close waits for running calls and closes the database.
func (d *DB) Close() error {
	d.mu.Lock()
	if d.closed {
		d.mu.Unlock()
		return nil
	}
	d.closed = true
	d.mu.Unlock()
	d.stop()
	<-d.watched
	d.mu.Lock()
	for d.active > 0 {
		d.quiet.Wait()
	}
	idle := d.idle
	d.idle = nil
	d.mu.Unlock()
	for _, c := range idle {
		_ = c.close()
	}
	var err error
	if c := <-d.writer; c != nil {
		_ = c.close()
	}
	err = d.note(d.closeWriter(d.anchor))
	d.mu.Lock()
	d.gone = true
	d.mu.Unlock()
	return errors.Join(err, d.lock.Close())
}

// enter starts a call and leave ends it.
func (d *DB) enter(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.closed {
		return ErrClosed
	}
	if d.broken != nil {
		return d.broken
	}
	d.active++
	return nil
}

func (d *DB) leave() {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.active--; d.active == 0 {
		d.quiet.Broadcast()
	}
}

// Condemn makes the next Open move the database aside, and all calls until then
// return ErrDamaged. The package does this itself for damage it finds. It is
// also the way to drop a state that metalog refuses, as with ErrForked.
func (d *DB) Condemn(reason error) error { return d.condemn(reason, metalog.Position{}) }

func (d *DB) condemn(reason error, suspect metalog.Position) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.gone {
		return ErrClosed
	}
	if d.broken != nil {
		return nil
	}
	if !errors.Is(reason, ErrDamaged) {
		reason = fmt.Errorf("%w: %w", ErrDamaged, reason)
	}
	d.broken = reason
	path := filepath.Join(d.live(), condemnedFile)
	if err := os.WriteFile(path, append(suspectLine(suspect), reason.Error()...), 0o600); err != nil {
		return fmt.Errorf("nsdb: %w", err)
	}
	return syncDir(d.live())
}

// The reason in condemnedFile may follow a line that names the segment.
const suspectFormat = "segment %d %s\n"

func suspectLine(p metalog.Position) []byte {
	if p.Seq == 0 {
		return nil
	}
	return fmt.Appendf(nil, suspectFormat, p.Seq, p.Nonce)
}

func cutSuspect(b []byte) (p metalog.Position, reason []byte) {
	line, rest, _ := bytes.Cut(b, []byte("\n"))
	var nonce string
	if n, _ := fmt.Sscanf(string(line)+"\n", suspectFormat, &p.Seq, &nonce); n != 2 || p.Nonce.UnmarshalText([]byte(nonce)) != nil {
		return metalog.Position{}, b
	}
	return p, rest
}

// segmentError is damage that showed when a segment was applied.
type segmentError struct {
	at  metalog.Position
	err error
}

func (e *segmentError) Error() string { return fmt.Sprintf("segment %d: %v", e.at.Seq, e.err) }
func (e *segmentError) Unwrap() error { return e.err }

// note condemns the database if err says that it is damaged.
func (d *DB) note(err error) error {
	if errors.Is(err, ErrDamaged) {
		var s segmentError
		if e := (*segmentError)(nil); errors.As(err, &e) {
			s = *e
		}
		if cerr := d.condemn(err, s.at); cerr != nil {
			return errors.Join(err, cerr)
		}
	}
	return err
}

// reader takes a connection for reading. There is no limit, because a View may
// wait for another one.
func (d *DB) reader(ctx context.Context) (*conn, error) {
	d.mu.Lock()
	if n := len(d.idle); n > 0 {
		c := d.idle[n-1]
		d.idle = d.idle[:n-1]
		d.mu.Unlock()
		c.ctx = ctx
		return c, nil
	}
	d.mu.Unlock()
	c, err := openConn(d.path(), readerPragmas...)
	if err != nil {
		return nil, err
	}
	c.ctx = ctx
	return c, nil
}

func (d *DB) putReader(c *conn) {
	c.ctx = context.Background() // do not keep the caller's alive
	d.mu.Lock()
	keep := len(d.idle) < maxIdle && !d.closed
	if keep {
		d.idle = append(d.idle, c)
	}
	d.mu.Unlock()
	if !keep {
		_ = c.close()
	}
}

// read calls fn with a snapshot.
func (d *DB) read(ctx context.Context, fn func(*view) error) (err error) {
	if err := d.enter(ctx); err != nil {
		return err
	}
	defer d.leave()
	defer func() { err = d.note(err) }()
	c, err := d.reader(ctx)
	if err != nil {
		return err
	}
	if err := c.exec(sBegin); err != nil {
		_ = c.close()
		return err
	}
	d.mu.Lock()
	d.reads[c] = time.Now()
	d.mu.Unlock()
	defer func() { // also if fn panics
		d.mu.Lock()
		delete(d.reads, c)
		d.mu.Unlock()
		if c.finish(sCommit) != nil {
			_ = c.close()
			return
		}
		d.putReader(c)
	}()
	return fn(&view{conn: c})
}

// point calls fn, which may run only one statement: there is no snapshot.
func (d *DB) point(ctx context.Context, fn func(*view) error) (err error) {
	if err := d.enter(ctx); err != nil {
		return err
	}
	defer d.leave()
	defer func() { err = d.note(err) }()
	select {
	case d.points <- struct{}{}:
	case <-ctx.Done():
		return ctx.Err()
	}
	defer func() { <-d.points }()
	c, err := d.reader(ctx)
	if err != nil {
		return err
	}
	defer d.putReader(c)
	return fn(&view{conn: c, quick: true})
}

// update runs fn in one write transaction. If it returns an error, nothing of fn
// is stored, unless the commit itself failed: then fn may be stored as a whole.
func (d *DB) update(ctx context.Context, fn func(*tx) error) (err error) {
	if err := d.enter(ctx); err != nil {
		return err
	}
	defer d.leave()
	defer func() { err = d.note(err) }()
	var c *conn
	select {
	case c = <-d.writer:
	case <-ctx.Done():
		return ctx.Err()
	}
	done := false
	defer func() {
		// A connection whose transaction did not end cleanly is not used again.
		if c != nil && !done && c.finish(sRollback) != nil {
			_ = c.close()
			c = nil
		}
		if c != nil {
			c.ctx = context.Background()
		}
		d.writer <- c
	}()
	if c == nil {
		if c, err = d.openWriter(); err != nil {
			done = true
			return err
		}
	}
	c.ctx = ctx
	if err := c.exec(sBeginWrite); err != nil {
		return err
	}
	t := newTx(c)
	if err := fn(t); err != nil {
		return err
	}
	if err := c.exec(sCommit); err != nil {
		return err
	}
	done = true
	c.ctx = context.Background()
	_ = d.note(d.checkpoint(c)) // the transaction is stored whatever happens here
	return nil
}

// View implements metalog.State. A View that stays open for long keeps the WAL
// from being reused, so it grows, and from time to time a segment waits half a
// second for the View to end. See Stats.
func (d *DB) View(ctx context.Context, fn func(metalog.View) error) error {
	return d.read(ctx, func(v *view) error { return fn(v) })
}

// Init implements metalog.State.
func (d *DB) Init(ctx context.Context, logID metalog.ID) error {
	return d.update(ctx, func(t *tx) error {
		if err := metalog.InitState(t, logID); err != nil {
			return err
		}
		return t.flush()
	})
}

// Apply implements metalog.State.
//
// A segment that does not fit means that this database went wrong, or the log.
// The first is far more likely, so the database is condemned and the error is
// ErrDamaged: close it, open it again and rebuild it. The new one knows which
// segment it was. If that does not fit again, the error is ErrBadSegment and the
// database stays.
func (d *DB) Apply(ctx context.Context, s *metalog.Segment) error {
	at := metalog.Position{Seq: s.Seq, Nonce: s.Nonce}
	return d.update(ctx, func(t *tx) error {
		suspect, err := t.metaPosition(metaSuspect)
		if err != nil {
			return err
		}
		err = t.apply(s)
		// Also a constraint of the tables that no check of metalog looks at.
		if errors.Is(err, metalog.ErrDiverged) || isConstraint(err) {
			// The other error is only text, so that nobody takes one for the other.
			if suspect == at {
				return fmt.Errorf("%w: %w: %v", ErrBadSegment, metalog.ErrDiverged, err)
			}
			return &segmentError{at, damaged("%v", err)}
		}
		if err == nil && suspect.Seq != 0 && s.Seq >= suspect.Seq {
			err = t.setMeta(metaSuspect, nil)
		}
		return err
	})
}

func (t *tx) apply(s *metalog.Segment) error {
	if err := metalog.ApplySegment(t, s); err != nil {
		return err
	}
	return t.flush()
}
