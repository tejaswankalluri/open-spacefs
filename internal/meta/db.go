// Package meta owns local metadata persistence: the file tree index,
// cache bookkeeping tables, and a small kv store. SQLite runs in WAL mode
// via the pure-Go driver (ADR-007).
package meta

import (
	"database/sql"
	"errors"
	"fmt"
	"strings"
	"time"

	_ "modernc.org/sqlite"
)

// ErrNotFound is returned when a requested row does not exist.
var ErrNotFound = fmt.Errorf("meta: not found")

// FileRow mirrors one row of the files table.
type FileRow struct {
	FileUUID string
	Space    string
	Path     string
	Size     int64
	Mtime    int64
	MVersion int64 // remote manifest version last seen locally
	// FileHash carries the manifest's whole-file identity ("blake3-<hex>";
	// empty for v1 manifests). Populated by the commit path (T5-06).
	FileHash string
}

// DB wraps the SQLite handle.
type DB struct {
	sql *sql.DB
	// stmtIsCached is the hot served-path query (one per RPC hit/probe).
	// Prepared once: pure-Go SQLite re-parses SQL text on every raw Exec,
	// which profiling showed costing more than the query itself.
	stmtIsCached *sql.Stmt
}

// migrations must stay append-only; never edit an applied entry (ADR discipline).
var migrations = []string{
	// 1: file tree index
	`CREATE TABLE files (
		file_uuid TEXT PRIMARY KEY,
		space     TEXT NOT NULL,
		path      TEXT NOT NULL,
		size      INTEGER NOT NULL,
		mtime     INTEGER NOT NULL,
		mversion  INTEGER NOT NULL DEFAULT 1,
		UNIQUE(space, path)
	);
	CREATE INDEX idx_files_space ON files(space);`,
	// 2: generic key-value store (cache totals, schema notes)
	`CREATE TABLE kv (
		key   TEXT PRIMARY KEY,
		value BLOB NOT NULL
	);`,
	// 3: file identity is per-space (the same manifest uuid may exist in
	// multiple spaces); path remains the POSIX-level unique name.
	`CREATE TABLE files_new (
		space     TEXT NOT NULL,
		file_uuid TEXT NOT NULL,
		path      TEXT NOT NULL,
		size      INTEGER NOT NULL,
		mtime     INTEGER NOT NULL,
		mversion  INTEGER NOT NULL DEFAULT 1,
		PRIMARY KEY(space, file_uuid),
		UNIQUE(space, path)
	);
	INSERT INTO files_new(space, file_uuid, path, size, mtime, mversion)
	    SELECT space, file_uuid, path, size, mtime, mversion FROM files;
	DROP TABLE files;
	ALTER TABLE files_new RENAME TO files;
	CREATE INDEX idx_files_space ON files(space);`,
	// 4: sparse block cache bookkeeping (one row per cached block;
	// len enables exact budget accounting since final blocks are short)
	`CREATE TABLE blocks_cached (
		space       TEXT NOT NULL,
		file_uuid   TEXT NOT NULL,
		idx         INTEGER NOT NULL,
		len         INTEGER NOT NULL,
		last_access INTEGER NOT NULL DEFAULT (unixepoch()),
		mversion    INTEGER NOT NULL,
		PRIMARY KEY(file_uuid, idx)
	);
	CREATE INDEX idx_blocks_lru ON blocks_cached(last_access);`,
	// 5: remember each row's block size so eviction can compute byte offsets
	`ALTER TABLE blocks_cached ADD COLUMN block_size INTEGER NOT NULL DEFAULT 0;`,
	// 6: intent journal for write-path recovery (architecture §4.3). Entries
	// are advisory notes about uploaded blocks / committed manifests; space is
	// part of the key because file identity is per-space since migration v3.
	`CREATE TABLE journal (
		id         INTEGER PRIMARY KEY AUTOINCREMENT,
		space      TEXT NOT NULL,
		file_uuid  TEXT NOT NULL,
		op         TEXT NOT NULL,
		payload    BLOB NOT NULL,
		created_at INTEGER NOT NULL DEFAULT (unixepoch())
	);
	CREATE INDEX idx_journal_file ON journal(space, file_uuid);`,
	// 7: variable-chunk geometry (M5, ADR-019). blocks_cached.off is the
	// chunk's byte offset in the file: the sparse backing store lays chunks
	// at off (not idx × size), so reads, fills, and hole-punches work for
	// both fixed (off = idx × block_size) and content-defined chunks.
	// Pre-v7 rows are all fixed-geometry, so their offsets backfill exactly;
	// legacy block_size=0 rows keep off=0 and stay punch-exempt (evict.go).
	// files.file_hash stages the manifest whole-file identity for T5-06.
	`ALTER TABLE blocks_cached ADD COLUMN off INTEGER NOT NULL DEFAULT 0;
	UPDATE blocks_cached SET off = idx * block_size;
	ALTER TABLE files ADD COLUMN file_hash TEXT NOT NULL DEFAULT '';`,
}

// Open creates/opens the database at path and applies pending migrations.
// Pragmas ride the DSN so every pooled connection gets them.
func Open(path string) (*DB, error) {
	dsn := fmt.Sprintf("file:%s?_pragma=busy_timeout(5000)&_pragma=journal_mode(WAL)"+
		"&_pragma=synchronous(NORMAL)&_pragma=foreign_keys(ON)", path)
	db, err := sql.Open("sqlite", dsn)
	if err != nil {
		return nil, fmt.Errorf("meta: open %s: %w", path, err)
	}
	// One connection total: SQLite serializes writers anyway, and a multi-conn
	// pool makes every burst of concurrent readers re-acquire POSIX locks
	// (fcntl) and pragmas per fresh connection — profiling showed that churn
	// dominating served-path latency. Our queries are µs-scale, so serializing
	// them costs nothing and removes the storm.
	db.SetMaxOpenConns(1)
	db.SetMaxIdleConns(1)
	d := &DB{sql: db}
	if err := d.migrate(); err != nil {
		db.Close()
		return nil, err
	}
	if d.stmtIsCached, err = db.Prepare(
		`SELECT mversion FROM blocks_cached WHERE file_uuid=? AND idx=?`); err != nil {
		db.Close()
		return nil, fmt.Errorf("meta: prepare is-cached: %w", err)
	}
	return d, nil
}

// execRetry runs an Exec, retrying transient SQLITE_BUSY a few times even
// beyond busy_timeout (WAL allows one writer at a time; contention spikes
// happen when many goroutines flush concurrently).
func (d *DB) execRetry(query string, args ...any) (sql.Result, error) {
	var lastErr error
	for attempt := 0; attempt < 5; attempt++ {
		res, err := d.sql.Exec(query, args...)
		if err == nil {
			return res, nil
		}
		lastErr = err
		if !strings.Contains(err.Error(), "SQLITE_BUSY") &&
			!strings.Contains(err.Error(), "database is locked") {
			return res, err
		}
		time.Sleep(time.Duration(25*(attempt+1)) * time.Millisecond)
	}
	return nil, lastErr
}

func (d *DB) migrate() error {
	if _, err := d.sql.Exec(`CREATE TABLE IF NOT EXISTS schema_migrations (
		version INTEGER PRIMARY KEY,
		applied_at INTEGER NOT NULL DEFAULT (unixepoch())
	)`); err != nil {
		return fmt.Errorf("meta: migrations table: %w", err)
	}
	for i, stmt := range migrations {
		version := i + 1
		var done int
		if err := d.sql.QueryRow(
			`SELECT COUNT(*) FROM schema_migrations WHERE version=?`, version).Scan(&done); err != nil {
			return fmt.Errorf("meta: check migration %d: %w", version, err)
		}
		if done == 1 {
			continue
		}
		tx, err := d.sql.Begin()
		if err != nil {
			return fmt.Errorf("meta: begin migration %d: %w", version, err)
		}
		if _, err := tx.Exec(stmt); err != nil {
			tx.Rollback()
			return fmt.Errorf("meta: apply migration %d: %w", version, err)
		}
		if _, err := tx.Exec(`INSERT INTO schema_migrations(version) VALUES (?)`, version); err != nil {
			tx.Rollback()
			return fmt.Errorf("meta: record migration %d: %w", version, err)
		}
		if err := tx.Commit(); err != nil {
			return fmt.Errorf("meta: commit migration %d: %w", version, err)
		}
	}
	return nil
}

func (d *DB) Close() error {
	if d.stmtIsCached != nil {
		_ = d.stmtIsCached.Close()
	}
	return d.sql.Close()
}

// UpsertFile inserts or replaces the row identified by (space, path).
// A uuid reappearing at a new path within the space moves the row.
func (d *DB) UpsertFile(f FileRow) error {
	res, err := d.execRetry(`INSERT INTO files(file_uuid, space, path, size, mtime, mversion, file_hash)
		VALUES (?,?,?,?,?,?,?)
		ON CONFLICT(space, path) DO UPDATE SET
			file_uuid=excluded.file_uuid,
			size=excluded.size,
			mtime=excluded.mtime,
			mversion=excluded.mversion,
			file_hash=excluded.file_hash
		ON CONFLICT(space, file_uuid) DO UPDATE SET
			path=excluded.path,
			size=excluded.size,
			mtime=excluded.mtime,
			mversion=excluded.mversion,
			file_hash=excluded.file_hash`,
		f.FileUUID, f.Space, f.Path, f.Size, f.Mtime, f.MVersion, f.FileHash)
	if err != nil {
		return fmt.Errorf("meta: upsert %s/%s: %w", f.Space, f.Path, err)
	}
	if _, err := res.RowsAffected(); err != nil {
		return fmt.Errorf("meta: upsert affected: %w", err)
	}
	return nil
}

const fileCols = `file_uuid, space, path, size, mtime, mversion, file_hash`

func scanFile(row interface{ Scan(...any) error }) (FileRow, error) {
	var f FileRow
	err := row.Scan(&f.FileUUID, &f.Space, &f.Path, &f.Size, &f.Mtime, &f.MVersion, &f.FileHash)
	if err == sql.ErrNoRows {
		return FileRow{}, ErrNotFound
	}
	if err != nil {
		return FileRow{}, fmt.Errorf("meta: scan file: %w", err)
	}
	return f, nil
}

// GetFileByPath fetches one file row by space and path.
func (d *DB) GetFileByPath(space, path string) (FileRow, error) {
	return scanFile(d.sql.QueryRow(
		`SELECT `+fileCols+` FROM files WHERE space=? AND path=?`, space, path))
}

// GetFile fetches one file row by its UUID within a space.
func (d *DB) GetFile(space, fileUUID string) (FileRow, error) {
	return scanFile(d.sql.QueryRow(
		`SELECT `+fileCols+` FROM files WHERE space=? AND file_uuid=?`, space, fileUUID))
}

// DeleteFile removes the row at (space, path). Missing rows are not an error.
func (d *DB) DeleteFile(space, path string) error {
	if _, err := d.execRetry(`DELETE FROM files WHERE space=? AND path=?`, space, path); err != nil {
		return fmt.Errorf("meta: delete %s/%s: %w", space, path, err)
	}
	return nil
}

// ListFiles returns every file row of a space, ordered by path.
func (d *DB) ListFiles(space string) ([]FileRow, error) {
	rows, err := d.sql.Query(
		`SELECT `+fileCols+` FROM files WHERE space=? ORDER BY path`, space)
	if err != nil {
		return nil, fmt.Errorf("meta: list %s: %w", space, err)
	}
	defer rows.Close()
	var out []FileRow
	for rows.Next() {
		f, err := scanFile(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, f)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("meta: list iterate: %w", err)
	}
	return out, nil
}

// KvGet returns the value stored under key.
func (d *DB) KvGet(key string) ([]byte, error) {
	var v []byte
	err := d.sql.QueryRow(`SELECT value FROM kv WHERE key=?`, key).Scan(&v)
	if err == sql.ErrNoRows {
		return nil, ErrNotFound
	}
	if err != nil {
		return nil, fmt.Errorf("meta: kv get %s: %w", key, err)
	}
	return v, nil
}

// KvPut stores value under key, replacing any previous value.
func (d *DB) KvPut(key string, value []byte) error {
	if _, err := d.execRetry(`INSERT INTO kv(key, value) VALUES (?,?)
		ON CONFLICT(key) DO UPDATE SET value=excluded.value`, key, value); err != nil {
		return fmt.Errorf("meta: kv put %s: %w", key, err)
	}
	return nil
}

// --- cache bookkeeping ---

// CachedBlock describes one locally-present block. Off is the chunk's byte
// offset in the file (sparse-file position); for fixed-geometry rows it
// equals Idx × BlockSize.
type CachedBlock struct {
	Space      string
	FileUUID   string
	Idx        int64
	Off        int64
	Len        int64
	LastAccess int64
	MVersion   int64
	BlockSize  int64
}

// IsBlockCached reports whether the block is present in the local cache and
// matches the expected manifest version. A stale-version file's rows are
// invalidated lazily here.
func (d *DB) IsBlockCached(space, uuid string, idx, expectVersion int64) (bool, error) {
	var mv int64
	err := d.stmtIsCached.QueryRow(uuid, idx).Scan(&mv)
	if err == sql.ErrNoRows {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("meta: cache lookup: %w", err)
	}
	if mv != expectVersion {
		if _, err := d.InvalidateFileBlocks(space, uuid); err != nil {
			return false, err
		}
		return false, nil
	}
	return true, nil
}

// MarkBlockCached records presence, offset, length, version, and touches
// LRU. off is the chunk's byte offset (sparse-file position); blockSize is
// retained for legacy-row detection and continuity (manifest block size for
// fixed rows, chunking target for CDC rows).
func (d *DB) MarkBlockCached(space, uuid string, idx, off, blockSize, length, version int64) error {
	_, err := d.execRetry(`INSERT INTO blocks_cached
		(space, file_uuid, idx, off, len, block_size, last_access, mversion)
		VALUES (?,?,?,?,?,?,unixepoch(),?)
		ON CONFLICT(file_uuid, idx) DO UPDATE SET
			off=excluded.off,
			len=excluded.len,
			block_size=excluded.block_size,
			last_access=unixepoch(),
			mversion=excluded.mversion`,
		space, uuid, idx, off, length, blockSize, version)
	if err != nil {
		return fmt.Errorf("meta: mark cached %s#%d: %w", uuid, idx, err)
	}
	return nil
}

// TouchAllStale refreshes last_access for every cached row older than 30s in
// one batched statement. Called at most once per gate interval from Cache (a
// per-RPC touch would serialize a write transaction behind every served READ,
// which profiling showed costing more than the read itself). 30s LRU
// granularity is ample for eviction ordering.
func (d *DB) TouchAllStale() error {
	_, err := d.execRetry(
		`UPDATE blocks_cached SET last_access=unixepoch() WHERE last_access <= unixepoch() - 30`)
	if err != nil {
		return fmt.Errorf("meta: touch stale: %w", err)
	}
	return nil
}

// CachedIdxRange returns which of idx∈[lo,hi) are present for uuid at
// expectVersion, in one query. Prefetch probing uses this instead of N
// single-row lookups.
func (d *DB) CachedIdxRange(uuid string, expectVersion, lo, hi int64) (map[int64]bool, error) {
	rows, err := d.sql.Query(
		`SELECT idx FROM blocks_cached WHERE file_uuid=? AND mversion=? AND idx>=? AND idx<?`,
		uuid, expectVersion, lo, hi)
	if err != nil {
		return nil, fmt.Errorf("meta: cached-idx-range: %w", err)
	}
	defer rows.Close()
	out := make(map[int64]bool, hi-lo)
	for rows.Next() {
		var idx int64
		if err := rows.Scan(&idx); err != nil {
			return nil, fmt.Errorf("meta: cached-idx-range scan: %w", err)
		}
		out[idx] = true
	}
	return out, rows.Err()
}

// InvalidateFileBlocks drops all cached-block rows for a file (used when its
// manifest version changed). Returns number of rows removed.
func (d *DB) InvalidateFileBlocks(space, uuid string) (int64, error) {
	res, err := d.execRetry(`DELETE FROM blocks_cached WHERE space=? AND file_uuid=?`, space, uuid)
	if err != nil {
		return 0, fmt.Errorf("meta: invalidate %s: %w", uuid, err)
	}
	n, _ := res.RowsAffected()
	return n, nil
}

// EvictableBlocks returns up to limit blocks oldest-accessed first,
// excluding any whose file is pinned.
func (d *DB) EvictableBlocks(limit int, pinned map[string]bool) ([]CachedBlock, error) {
	rows, err := d.sql.Query(
		`SELECT space, file_uuid, idx, off, len, last_access, mversion, block_size
		 FROM blocks_cached ORDER BY last_access ASC LIMIT ?`, limit*4)
	if err != nil {
		return nil, fmt.Errorf("meta: evictable query: %w", err)
	}
	defer rows.Close()
	var out []CachedBlock
	for rows.Next() && len(out) < limit {
		var cb CachedBlock
		if err := rows.Scan(&cb.Space, &cb.FileUUID, &cb.Idx, &cb.Off, &cb.Len, &cb.LastAccess, &cb.MVersion, &cb.BlockSize); err != nil {
			return nil, fmt.Errorf("meta: evictable scan: %w", err)
		}
		if pinned[cb.FileUUID] {
			continue
		}
		out = append(out, cb)
	}
	return out, rows.Err()
}

// DropBlock removes one bookkeeping row after its bytes were punched out.
func (d *DB) DropBlock(space, uuid string, idx int64) error {
	_, err := d.execRetry(`DELETE FROM blocks_cached WHERE space=? AND file_uuid=? AND idx=?`,
		space, uuid, idx)
	if err != nil {
		return fmt.Errorf("meta: drop block %s#%d: %w", uuid, idx, err)
	}
	return nil
}

// CacheBytesUsed reports total cached bytes tracked in kv.
func (d *DB) CacheBytesUsed() (int64, error) {
	v, err := d.KvGet("cache_bytes_used")
	if errors.Is(err, ErrNotFound) {
		return 0, nil
	}
	if err != nil {
		return 0, err
	}
	var n int64
	if _, err := fmt.Sscanf(string(v), "%d", &n); err != nil {
		return 0, fmt.Errorf("meta: cache_bytes_used parse: %w", err)
	}
	return n, nil
}

// SetCacheBytesUsed stores total cached bytes in kv.
func (d *DB) SetCacheBytesUsed(n int64) error {
	return d.KvPut("cache_bytes_used", []byte(fmt.Sprintf("%d", n)))
}

// SQL exposes the raw handle for cache-tooling queries (tests, GC tools).
func (d *DB) SQL() *sql.DB { return d.sql }
