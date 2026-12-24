package nsdb

// schemaVersion covers the tables and the encoding of their values. There are no
// migrations: a database of another version is moved aside and rebuilt.
const (
	schemaVersion = 1
	applicationID = 0x6f73666e // "osfn"
)

// schema is compared with what the database holds, so whitespace counts.
// Numbers of packs and streams are never used twice, so that a row which outlives
// its pack cannot come to mean another one.
var schema = []string{
	`CREATE TABLE meta (k INTEGER PRIMARY KEY, v BLOB NOT NULL)`,
	`CREATE TABLE entries (parent INTEGER NOT NULL, name BLOB NOT NULL, ino INTEGER NOT NULL, v BLOB NOT NULL, PRIMARY KEY (parent, name)) WITHOUT ROWID`,
	`CREATE UNIQUE INDEX entries_ino ON entries (ino)`,
	`CREATE TABLE contents (ino INTEGER PRIMARY KEY, v BLOB NOT NULL)`,
	`CREATE TABLE copies (origin INTEGER NOT NULL, ver INTEGER NOT NULL, ino INTEGER NOT NULL, sum INTEGER NOT NULL, PRIMARY KEY (origin, ver)) WITHOUT ROWID`,
	`CREATE TABLE aliases (ino INTEGER PRIMARY KEY, dir INTEGER NOT NULL, sum INTEGER NOT NULL)`,
	`CREATE TABLE dirs (ino INTEGER PRIMARY KEY, state INTEGER NOT NULL, changed INTEGER NOT NULL, sum INTEGER NOT NULL)`,
	`CREATE INDEX dirs_unloaded ON dirs (state) WHERE state = 0`,
	`CREATE TABLE packs (n INTEGER PRIMARY KEY AUTOINCREMENT, id BLOB NOT NULL UNIQUE, v BLOB NOT NULL)`,
	`CREATE TABLE remaps (pack BLOB NOT NULL, hash BLOB NOT NULL, v BLOB NOT NULL, PRIMARY KEY (pack, hash)) WITHOUT ROWID`,
	`CREATE TABLE streams (n INTEGER PRIMARY KEY AUTOINCREMENT, id BLOB NOT NULL UNIQUE, floor INTEGER NOT NULL, sum INTEGER NOT NULL)`,
	`CREATE TABLE txns (stream INTEGER NOT NULL, n INTEGER NOT NULL, seq INTEGER NOT NULL, sum INTEGER NOT NULL, PRIMARY KEY (stream, n)) WITHOUT ROWID`,
	`CREATE TABLE chunks (h INTEGER PRIMARY KEY, v BLOB NOT NULL)`,
}

const (
	metaPosition = 1
	metaReindex  = 2
)

// States in dirs.
const (
	dirUnloaded = 0
	dirLoaded   = 1
	dirRemoved  = 2
)

type stmtID int

// Statements, prepared once per connection when first used.
const (
	sBegin stmtID = iota
	sBeginWrite
	sCommit
	sRollback
	sMetaGet
	sMetaPut
	sMetaDel
	sEntry
	sEntryByIno
	sEntryAdd
	sEntrySet
	sEntryDel
	sList
	sCount
	sWalk
	sContent
	sContentPut
	sContentDel
	sCopy
	sCopyPut
	sCopyDel
	sAlias
	sAliasPut
	sDir
	sDirPut
	sUnloaded
	sPack
	sPackByN
	sPackAdd
	sPackSet
	sRemap
	sRemapPut
	sStream
	sStreamAdd
	sStreamSet
	sTxn
	sTxnLast
	sTxnPut
	sTxnTrim
	sTxnTrimHigh
	sChunk
	sChunkPut
	sChunkDel
	sChunkScan
	sAllRemaps
	sAllAliases
	sAllTxns
	sTotals
	numStmts
)

// The parameters are plain question marks, as the driver is slow on numbered
// ones.
var statements = [numStmts]string{
	sBegin:      `BEGIN`,
	sBeginWrite: `BEGIN IMMEDIATE`,
	sCommit:     `COMMIT`,
	sRollback:   `ROLLBACK`,

	sMetaGet: `SELECT v FROM meta WHERE k = ?`,
	sMetaPut: `INSERT INTO meta (k, v) VALUES (?, ?) ON CONFLICT (k) DO UPDATE SET v = excluded.v`,
	sMetaDel: `DELETE FROM meta WHERE k = ?`,

	sEntry:      `SELECT ino, v FROM entries WHERE parent = ? AND name = ?`,
	sEntryByIno: `SELECT parent, name, v FROM entries WHERE ino = ?`,
	sEntryAdd:   `INSERT INTO entries (parent, name, ino, v) VALUES (?, ?, ?, ?)`,
	sEntrySet:   `UPDATE entries SET v = ? WHERE parent = ? AND name = ?`,
	sEntryDel:   `DELETE FROM entries WHERE parent = ? AND name = ?`,
	sList:       `SELECT name, ino, v FROM entries WHERE parent = ? AND name > ? ORDER BY name LIMIT ?`,
	sCount:      `SELECT count(*) FROM entries WHERE parent = ?`,
	sWalk:       `SELECT parent, name, ino, v FROM entries WHERE (parent, name) > (?, ?) ORDER BY parent, name`,

	sContent:    `SELECT v FROM contents WHERE ino = ?`,
	sContentPut: `INSERT INTO contents (ino, v) VALUES (?, ?) ON CONFLICT (ino) DO UPDATE SET v = excluded.v`,
	sContentDel: `DELETE FROM contents WHERE ino = ?`,

	sCopy:     `SELECT ino, sum FROM copies WHERE origin = ? AND ver = ?`,
	sCopyPut:  `INSERT INTO copies (origin, ver, ino, sum) VALUES (?, ?, ?, ?)`,
	sCopyDel:  `DELETE FROM copies WHERE origin = ? AND ver = ?`,
	sAlias:    `SELECT dir, sum FROM aliases WHERE ino = ?`,
	sAliasPut: `INSERT OR REPLACE INTO aliases (ino, dir, sum) VALUES (?, ?, ?)`,

	sDir:      `SELECT state, changed, sum FROM dirs WHERE ino = ?`,
	sDirPut:   `INSERT INTO dirs (ino, state, changed, sum) VALUES (?, ?, ?, ?) ON CONFLICT (ino) DO UPDATE SET state = excluded.state, changed = excluded.changed, sum = excluded.sum`,
	sUnloaded: `SELECT 1 FROM dirs WHERE state = 0 LIMIT 1`,

	sPack:     `SELECT n, v FROM packs WHERE id = ?`,
	sPackByN:  `SELECT id, v FROM packs WHERE n = ?`,
	sPackAdd:  `INSERT INTO packs (id, v) VALUES (?, ?) RETURNING n`,
	sPackSet:  `UPDATE packs SET v = ? WHERE n = ?`,
	sRemap:    `SELECT v FROM remaps WHERE pack = ? AND hash = ?`,
	sRemapPut: `INSERT OR REPLACE INTO remaps (pack, hash, v) VALUES (?, ?, ?)`,

	sStream:    `SELECT n, floor, sum FROM streams WHERE id = ?`,
	sStreamAdd: `INSERT INTO streams (id, floor, sum) VALUES (?, ?, ?) RETURNING n`,
	sStreamSet: `UPDATE streams SET floor = ?, sum = ? WHERE n = ?`,
	sTxn:       `SELECT seq, sum FROM txns WHERE stream = ? AND n = ?`,
	sTxnLast:   `SELECT n FROM txns WHERE stream = ? ORDER BY n DESC LIMIT 1`,
	sTxnPut:    `INSERT OR REPLACE INTO txns (stream, n, seq, sum) VALUES (?, ?, ?, ?)`,
	// Numbers from 1<<63 are stored as negative ones, which sort first.
	sTxnTrim:     `DELETE FROM txns WHERE stream = ? AND n >= 0 AND n < ?`,
	sTxnTrimHigh: `DELETE FROM txns WHERE stream = ? AND (n >= 0 OR n < ?)`,

	sChunk: `SELECT v FROM chunks WHERE h = ?`,
	// Storing what is there already must not dirty the page.
	sChunkPut:  `INSERT INTO chunks (h, v) VALUES (?, ?) ON CONFLICT (h) DO UPDATE SET v = excluded.v WHERE v <> excluded.v`,
	sChunkDel:  `DELETE FROM chunks WHERE h = ?`,
	sChunkScan: `SELECT h, v FROM chunks WHERE h > ? ORDER BY h LIMIT ?`,

	// For Check.
	sAllRemaps:  `SELECT pack, hash FROM remaps`,
	sAllAliases: `SELECT ino FROM aliases`,
	sAllTxns:    `SELECT s.id, t.n FROM txns t LEFT JOIN streams s ON s.n = t.stream`,
	sTotals:     `SELECT (SELECT count(*) FROM contents), (SELECT count(*) FROM copies)`,
}
