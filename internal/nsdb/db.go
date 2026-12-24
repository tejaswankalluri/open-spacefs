package nsdb

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/tejaswankalluri/open-spacefs/internal/metalog"
)

var (
	// ErrDamaged means the database contradicts itself or its checksums. All
	// later calls return it. Close the DB and open it again: that moves the
	// database aside and starts from empty.
	ErrDamaged = errors.New("nsdb: database is damaged")
	// ErrLocked means another process, or another DB, has the directory open.
	ErrLocked = errors.New("nsdb: directory is in use")
	// ErrClosed means the DB was closed.
	ErrClosed = errors.New("nsdb: closed")
	// ErrNotExist means there is no such entry.
	ErrNotExist = fmt.Errorf("nsdb: %w", fs.ErrNotExist)
	// ErrNotDir means the inode is not a directory.
	ErrNotDir = errors.New("nsdb: not a directory")
	// ErrNotLoaded means the answer is in a folder whose entries are not in the
	// database. It arrives as a *NotLoadedError.
	ErrNotLoaded = errors.New("nsdb: folder is not loaded")
)

// NotLoadedError says which folder has to be loaded first.
type NotLoadedError struct {
	Dir uint64 // 0 if the inode asked for may be in any folder
}

func (e *NotLoadedError) Error() string { return fmt.Sprintf("%v: %d", ErrNotLoaded, e.Dir) }

func (e *NotLoadedError) Unwrap() error { return ErrNotLoaded }

const (
	dbFile        = "ns.db"
	condemnedFile = "CONDEMNED"

	// maxIdle connections are kept for later reads.
	maxIdle = 8
)

var (
	readerPragmas = []string{"busy_timeout = 10000", "trusted_schema = OFF", "cell_size_check = ON", "query_only = ON", "cache_size = -4096"}
	// The checkpoint runs inside the commit that finds 16 MiB in the WAL. It
	// does not block readers. The WAL file shrinks again after a large segment.
	writerPragmas = []string{
		"busy_timeout = 10000", "trusted_schema = OFF", "cell_size_check = ON", "cache_size = -65536",
		"synchronous = NORMAL", "checkpoint_fullfsync = ON", "wal_autocheckpoint = 4096", "journal_size_limit = 67108864",
	}
)

// DB is an open namespace database. It is safe for concurrent use and
// implements metalog.State.
type DB struct {
	dir   string
	lock  *os.File
	aside *Aside

	writer chan *conn    // holds the one writing connection; nil if it has to be reopened
	points chan struct{} // slots for single reads

	mu     sync.Mutex
	quiet  sync.Cond // active became 0
	active int
	closed bool
	broken error
	idle   []*conn // for reading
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
	d := &DB{dir: dir, writer: make(chan *conn, 1), points: make(chan struct{}, maxPoint)}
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
		d.lock.Close()
		return nil, err
	}
	d.writer <- c
	return d, nil
}

func (d *DB) live() string { return filepath.Join(d.dir, "live") }

func (d *DB) path() string { return filepath.Join(d.live(), dbFile) }

// openLive opens the database for writing, after creating it if there is none.
func (d *DB) openLive() (*conn, error) {
	if _, err := os.Lstat(d.live()); errors.Is(err, fs.ErrNotExist) {
		if err := d.create(); err != nil {
			return nil, err
		}
	} else if err != nil {
		return nil, fmt.Errorf("nsdb: %w", err)
	}
	reason, err := os.ReadFile(filepath.Join(d.live(), condemnedFile))
	if err == nil {
		return nil, damaged("%s", reason)
	}
	if !errors.Is(err, fs.ErrNotExist) {
		return nil, fmt.Errorf("nsdb: %w", err)
	}
	// Look before SQLite does, as opening a foreign database can change it.
	if err := checkHeader(d.path()); err != nil {
		return nil, err
	}
	c, err := openConn(d.path(), writerPragmas...)
	if err != nil {
		return nil, err
	}
	if err := c.checkSchema(); err != nil {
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
	f.Close()
	c, err := openConn(filepath.Join(tmp, dbFile), "synchronous = FULL", "fullfsync = ON")
	if err != nil {
		return err
	}
	err = c.run(fmt.Sprintf("BEGIN; PRAGMA application_id = %d; PRAGMA user_version = %d; %s; COMMIT",
		applicationID, schemaVersion, strings.Join(schema, "; ")))
	if err == nil {
		err = c.run("PRAGMA journal_mode = WAL")
	}
	if cerr := c.close(); err == nil {
		err = wrap(cerr)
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

func syncDir(path string) error {
	f, err := os.Open(path)
	if err != nil {
		return fmt.Errorf("nsdb: %w", err)
	}
	defer f.Close()
	if err := f.Sync(); err != nil {
		return fmt.Errorf("nsdb: %w", err)
	}
	return nil
}

func (d *DB) moveAside(reason error) error {
	base := filepath.Join(d.dir, "aside-"+time.Now().UTC().Format("20060102T150405"))
	to := base
	for i := 2; ; i++ {
		if _, err := os.Lstat(to); errors.Is(err, fs.ErrNotExist) {
			break
		}
		to = fmt.Sprintf("%s-%d", base, i)
	}
	if err := os.Rename(d.live(), to); err != nil {
		return fmt.Errorf("nsdb: move damaged database aside: %w", err)
	}
	d.aside = &Aside{Path: to, Reason: reason}
	return syncDir(d.dir)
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
	b := make([]byte, 100)
	if _, err := io.ReadFull(f, b); err == io.EOF || err == io.ErrUnexpectedEOF {
		return damaged("%s is cut off", dbFile)
	} else if err != nil {
		return fmt.Errorf("nsdb: %w", err)
	}
	if !bytes.HasPrefix(b, []byte("SQLite format 3\x00")) || b[18] != 2 || b[19] != 2 {
		return damaged("%s is not an SQLite database in WAL mode", dbFile)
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
// someone can look into it; deleting it is up to the caller.
func (d *DB) MovedAside() *Aside { return d.aside }

// Close waits for running calls and closes the database.
func (d *DB) Close() error {
	d.mu.Lock()
	if d.closed {
		d.mu.Unlock()
		return nil
	}
	d.closed = true
	for d.active > 0 {
		d.quiet.Wait()
	}
	idle := d.idle
	d.idle = nil
	d.mu.Unlock()
	for _, c := range idle {
		_ = c.close()
	}
	// The last connection writes the WAL into the database and removes it.
	var err error
	if c := <-d.writer; c != nil {
		err = wrap(c.close())
	}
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
func (d *DB) Condemn(reason error) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.closed {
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
	if err := os.WriteFile(path, []byte(reason.Error()), 0o600); err != nil {
		return fmt.Errorf("nsdb: %w", err)
	}
	return syncDir(d.live())
}

// note condemns the database if err says that it is damaged.
func (d *DB) note(err error) error {
	if errors.Is(err, ErrDamaged) {
		if cerr := d.Condemn(err); cerr != nil {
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
	defer func() { // also if fn panics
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
	return fn(&view{conn: c})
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
		if c, err = openConn(d.path(), writerPragmas...); err != nil {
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
	return nil
}

// View implements metalog.State. A View that stays open for long keeps the WAL
// from being reused, so it grows.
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
func (d *DB) Apply(ctx context.Context, s *metalog.Segment) error {
	return d.update(ctx, func(t *tx) error {
		if err := metalog.ApplySegment(t, s); err != nil {
			return err
		}
		return t.flush()
	})
}
