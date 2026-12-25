package nsdb

// schemaVersion covers the tables and the encoding of their values. There are no
// migrations: a database of another version is moved aside and rebuilt.
const (
	schemaVersion = 4
	applicationID = 0x6f73666e // "osfn"
)

// schema is compared with what the database holds, so whitespace counts.
// Numbers of packs and streams are never used twice, so that a row which outlives
// its pack cannot come to mean another one.
//
// Where a missing row means something, the search must run in a tree WITHOUT ROWID
// or in an index: only there do inner pages hold rows, which neighbours relies on.
var schema = []string{
	`CREATE TABLE meta (k INTEGER PRIMARY KEY, v BLOB NOT NULL)`,
	`CREATE TABLE entries (parent INTEGER NOT NULL, name BLOB NOT NULL, ino INTEGER NOT NULL, v BLOB NOT NULL, PRIMARY KEY (parent, name)) WITHOUT ROWID`,
	`CREATE UNIQUE INDEX entries_ino ON entries (ino)`,
	`CREATE TABLE contents (ino INTEGER PRIMARY KEY, v BLOB NOT NULL)`,
	`CREATE TABLE copies (origin INTEGER NOT NULL, ver INTEGER NOT NULL, ino INTEGER NOT NULL, sum INTEGER NOT NULL, PRIMARY KEY (origin, ver)) WITHOUT ROWID`,
	`CREATE UNIQUE INDEX copies_ino ON copies (ino)`,
	`CREATE TABLE aliases (ino INTEGER PRIMARY KEY, dir INTEGER NOT NULL, sum INTEGER NOT NULL) WITHOUT ROWID`,
	`CREATE TABLE dirs (ino INTEGER PRIMARY KEY, state INTEGER NOT NULL, changed INTEGER NOT NULL, sum INTEGER NOT NULL) WITHOUT ROWID`,
	`CREATE INDEX dirs_unloaded ON dirs (state) WHERE state = 0`,
	`CREATE TABLE patches (ino INTEGER PRIMARY KEY, v BLOB NOT NULL)`,
	`CREATE TABLE packs (n INTEGER PRIMARY KEY AUTOINCREMENT, id BLOB NOT NULL UNIQUE, v BLOB NOT NULL)`,
	`CREATE TABLE remaps (pack BLOB NOT NULL, hash BLOB NOT NULL, v BLOB NOT NULL, PRIMARY KEY (pack, hash)) WITHOUT ROWID`,
	`CREATE TABLE streams (n INTEGER PRIMARY KEY AUTOINCREMENT, id BLOB NOT NULL UNIQUE, floor INTEGER NOT NULL, sum INTEGER NOT NULL)`,
	`CREATE TABLE txns (stream INTEGER NOT NULL, last INTEGER NOT NULL, first INTEGER NOT NULL, seq INTEGER NOT NULL, sum INTEGER NOT NULL, PRIMARY KEY (stream, last)) WITHOUT ROWID`,
	`CREATE TABLE chunks (h INTEGER PRIMARY KEY, v BLOB NOT NULL)`,
}

// Those that alwaysThere names are written when the database is made, so that their
// absence is damage and nothing else.
const (
	metaPosition = 1
	metaReindex  = 2
	metaBase     = 3 // the oldest checkpoint that patches fit
	metaSuspect  = 4 // the segment that broke the database before this one
	metaChecked  = 5 // when Check last found nothing
	metaPartial  = 6 // 1 if something is not loaded
)

func alwaysThere(k uint64) bool { return k == metaPosition || k == metaBase || k == metaPartial }

// States in dirs. While something is not loaded, dirRemoved also marks files, as
// a removed inode must not be loaded again.
const (
	dirUnloaded = 0
	dirLoaded   = 1
	dirRemoved  = 2
	dirNone     = 3 // there is no row; never stored
)

type stmtID int

// Statements, prepared once per connection when first used.
const (
	sBegin stmtID = iota
	sBeginWrite
	sCommit
	sRollback
	sWalState
	sWalCopy
	sWalCopyAll
	sWalRestart
	sPage
	sPages
	sRoot
	sMetaGet
	sMetaPut
	sMetaDel
	sEntry
	sEntryByIno
	sEntryAdd
	sEntrySet
	sEntryDel
	sEntryBefore
	sEntryAfter
	sInoBefore
	sInoAfter
	sList
	sEntryUpTo
	sListUnknown
	sCount
	sWalk
	sContent
	sContentPut
	sContentDel
	sCopy
	sCopyByIno
	sCopyPut
	sCopyDel
	sCopyBefore
	sCopyAfter
	sCopyInoBefore
	sCopyInoAfter
	sAlias
	sAliasPut
	sAliasDel
	sAliasBefore
	sAliasAfter
	sDir
	sDirPut
	sDirBefore
	sDirAfter
	sUnloaded
	sUsed
	sDirsForget
	sPatch
	sPatchPut
	sPatchDel
	sPack
	sPackByN
	sPackAdd
	sPackSet
	sPackDel
	sPackBefore
	sPackAfter
	sRemap
	sRemapPut
	sRemapsDel
	sRemapBefore
	sRemapAfter
	sStream
	sStreamAdd
	sStreamSet
	sStreamDel
	sStreamBefore
	sStreamAfter
	sTxnFrom
	sTxnBefore
	sTxnAfter
	sTxnLast
	sTxnPut
	sTxnTrim
	sTxnsDel
	sChunk
	sChunkPut
	sChunkDel
	sChunkScan
	sAllCopies
	sAllDirs
	sAllPatches
	sAllPacks
	sAllRemaps
	sAllAliases
	sAllStreams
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

	// Each returns: busy, frames in the WAL, frames copied to the database.
	sWalState:   `PRAGMA wal_checkpoint(NOOP)`,
	sWalCopy:    `PRAGMA wal_checkpoint(PASSIVE)`,
	sWalCopyAll: `PRAGMA wal_checkpoint(FULL)`,
	sWalRestart: `PRAGMA wal_checkpoint(RESTART)`,

	sPage:  `SELECT data FROM sqlite_dbpage WHERE pgno = ?`,
	sPages: `SELECT p.pgno, p.data FROM json_each(?) j CROSS JOIN sqlite_dbpage p WHERE p.pgno = j.value`,
	sRoot:  `SELECT rootpage FROM sqlite_schema WHERE name = ?`,

	sMetaGet: `SELECT v FROM meta WHERE k = ?`,
	sMetaPut: `INSERT INTO meta (k, v) VALUES (?, ?) ON CONFLICT (k) DO UPDATE SET v = excluded.v`,
	sMetaDel: `DELETE FROM meta WHERE k = ?`,

	sEntry:      `SELECT ino, v FROM entries WHERE parent = ? AND name = ?`,
	sEntryByIno: `SELECT parent, name, v FROM entries WHERE ino = ?`,
	sEntryAdd:   `INSERT INTO entries (parent, name, ino, v) VALUES (?, ?, ?, ?)`,
	sEntrySet:   `UPDATE entries SET v = ? WHERE parent = ? AND name = ?`,
	sEntryDel:   `DELETE FROM entries WHERE parent = ? AND name = ?`,
	// The first column of these and of the like is where the row is in the file, see
	// neighbours.
	sEntryBefore: `SELECT sqlite_offset(parent), parent, name, ino, v FROM entries WHERE (parent, name) < (?, ?) ORDER BY parent DESC, name DESC LIMIT 1`,
	sEntryAfter:  `SELECT sqlite_offset(parent), parent, name, ino, v FROM entries WHERE (parent, name) > (?, ?) ORDER BY parent, name LIMIT 1`,
	// These two read only the index, which has all three columns.
	sInoBefore:   `SELECT sqlite_offset(ino), ino, parent, name FROM entries WHERE ino < ? ORDER BY ino DESC LIMIT 1`,
	sInoAfter:    `SELECT sqlite_offset(ino), ino, parent, name FROM entries WHERE ino >= ? ORDER BY ino LIMIT 1`,
	sEntryUpTo:   `SELECT sqlite_offset(parent), parent, name, ino, v FROM entries WHERE (parent, name) <= (?, ?) ORDER BY parent DESC, name DESC LIMIT 1`,
	sList:        `SELECT name, ino, v FROM entries WHERE parent = ? AND name > ? ORDER BY name LIMIT ?`,
	sListUnknown: `SELECT ino FROM entries WHERE parent = ? AND substr(v, 1, 1) = x'00'`,
	sCount:       `SELECT count(*) FROM entries WHERE parent = ?`,
	sWalk:        `SELECT parent, name, ino, v FROM entries WHERE (parent, name) > (?, ?) ORDER BY parent, name`,

	sContent:    `SELECT v FROM contents WHERE ino = ?`,
	sContentPut: `INSERT INTO contents (ino, v) VALUES (?, ?) ON CONFLICT (ino) DO UPDATE SET v = excluded.v`,
	sContentDel: `DELETE FROM contents WHERE ino = ?`,

	sCopy:       `SELECT ino, sum FROM copies WHERE origin = ? AND ver = ?`,
	sCopyByIno:  `SELECT origin, ver FROM copies WHERE ino = ?`,
	sCopyPut:    `INSERT INTO copies (origin, ver, ino, sum) VALUES (?, ?, ?, ?)`,
	sCopyDel:    `DELETE FROM copies WHERE origin = ? AND ver = ?`,
	sCopyBefore: `SELECT sqlite_offset(ver), origin, ver FROM copies WHERE (origin, ver) < (?, ?) ORDER BY origin DESC, ver DESC LIMIT 1`,
	sCopyAfter:  `SELECT sqlite_offset(ver), origin, ver FROM copies WHERE (origin, ver) > (?, ?) ORDER BY origin, ver LIMIT 1`,
	// Only the index, as sInoBefore.
	sCopyInoBefore: `SELECT sqlite_offset(ino), ino, origin, ver FROM copies WHERE ino < ? ORDER BY ino DESC LIMIT 1`,
	sCopyInoAfter:  `SELECT sqlite_offset(ino), ino, origin, ver FROM copies WHERE ino >= ? ORDER BY ino LIMIT 1`,

	sAlias:       `SELECT dir, sum FROM aliases WHERE ino = ?`,
	sAliasPut:    `INSERT OR REPLACE INTO aliases (ino, dir, sum) VALUES (?, ?, ?)`,
	sAliasDel:    `DELETE FROM aliases WHERE ino = ?`,
	sAliasBefore: `SELECT sqlite_offset(ino), ino FROM aliases WHERE ino < ? ORDER BY ino DESC LIMIT 1`,
	sAliasAfter:  `SELECT sqlite_offset(ino), ino FROM aliases WHERE ino > ? ORDER BY ino LIMIT 1`,

	sDir:       `SELECT state, changed, sum FROM dirs WHERE ino = ?`,
	sDirPut:    `INSERT INTO dirs (ino, state, changed, sum) VALUES (?, ?, ?, ?) ON CONFLICT (ino) DO UPDATE SET state = excluded.state, changed = excluded.changed, sum = excluded.sum`,
	sUnloaded:  `SELECT 1 FROM dirs WHERE state = 0 UNION ALL SELECT 1 FROM patches LIMIT 1`,
	sDirBefore: `SELECT sqlite_offset(ino), ino FROM dirs WHERE ino < ? ORDER BY ino DESC LIMIT 1`,
	// Also the row itself, as this is asked for rows that are there, too.
	sDirAfter:   `SELECT sqlite_offset(ino), ino FROM dirs WHERE ino >= ? ORDER BY ino LIMIT 1`,
	sUsed:       `SELECT 1 FROM dirs WHERE ino = ? AND state <> 2 UNION ALL SELECT 1 FROM copies WHERE ino = ? UNION ALL SELECT 1 FROM entries WHERE parent = ? LIMIT 1`,
	sDirsForget: `DELETE FROM dirs WHERE state = 2 AND changed <= ?`,
	sPatch:      `SELECT v FROM patches WHERE ino = ?`,
	sPatchPut:   `INSERT INTO patches (ino, v) VALUES (?, ?) ON CONFLICT (ino) DO UPDATE SET v = excluded.v`,
	sPatchDel:   `DELETE FROM patches WHERE ino = ?`,

	sPack:        `SELECT n, v FROM packs WHERE id = ?`,
	sPackByN:     `SELECT id, v FROM packs WHERE n = ?`,
	sPackAdd:     `INSERT INTO packs (id, v) VALUES (?, ?) RETURNING n`,
	sPackSet:     `UPDATE packs SET v = ? WHERE n = ?`,
	sPackDel:     `DELETE FROM packs WHERE n = ?`,
	sPackBefore:  `SELECT sqlite_offset(id), id FROM packs WHERE id < ? ORDER BY id DESC LIMIT 1`,
	sPackAfter:   `SELECT sqlite_offset(id), id FROM packs WHERE id > ? ORDER BY id LIMIT 1`,
	sRemap:       `SELECT v FROM remaps WHERE pack = ? AND hash = ?`,
	sRemapPut:    `INSERT OR REPLACE INTO remaps (pack, hash, v) VALUES (?, ?, ?)`,
	sRemapsDel:   `DELETE FROM remaps WHERE pack = ?`,
	sRemapBefore: `SELECT sqlite_offset(hash), pack, hash FROM remaps WHERE (pack, hash) < (?, ?) ORDER BY pack DESC, hash DESC LIMIT 1`,
	sRemapAfter:  `SELECT sqlite_offset(hash), pack, hash FROM remaps WHERE (pack, hash) > (?, ?) ORDER BY pack, hash LIMIT 1`,

	sStream:       `SELECT n, floor, sum FROM streams WHERE id = ?`,
	sStreamAdd:    `INSERT INTO streams (id, floor, sum) VALUES (?, ?, ?) RETURNING n`,
	sStreamSet:    `UPDATE streams SET floor = ?, sum = ? WHERE n = ?`,
	sStreamDel:    `DELETE FROM streams WHERE n = ?`,
	sStreamBefore: `SELECT sqlite_offset(id), id FROM streams WHERE id < ? ORDER BY id DESC LIMIT 1`,
	sStreamAfter:  `SELECT sqlite_offset(id), id FROM streams WHERE id > ? ORDER BY id LIMIT 1`,

	// first and last are stored as order returns them.
	sTxnFrom: `SELECT last, first, seq, sum FROM txns WHERE stream = ? AND last >= ? ORDER BY last LIMIT 1`,
	// These two look past the ends of the stream, see neighbours.
	sTxnBefore: `SELECT sqlite_offset(t.last), s.id, t.last, t.first, t.seq, t.sum FROM txns t LEFT JOIN streams s ON s.n = t.stream WHERE (t.stream, t.last) < (?, ?) ORDER BY t.stream DESC, t.last DESC LIMIT 1`,
	sTxnAfter:  `SELECT sqlite_offset(t.last), s.id, t.last, t.first, t.seq, t.sum FROM txns t LEFT JOIN streams s ON s.n = t.stream WHERE (t.stream, t.last) > (?, ?) ORDER BY t.stream, t.last LIMIT 1`,
	sTxnLast:   `SELECT last, first, seq, sum FROM txns WHERE stream = ? ORDER BY last DESC LIMIT 1`,
	sTxnPut:    `INSERT INTO txns (stream, last, first, seq, sum) VALUES (?, ?, ?, ?, ?)`,
	sTxnTrim:   `DELETE FROM txns WHERE stream = ? AND last < ?`,
	sTxnsDel:   `DELETE FROM txns WHERE stream = ?`,

	sChunk: `SELECT v FROM chunks WHERE h = ?`,
	// Storing what is there already must not dirty the page.
	sChunkPut:  `INSERT INTO chunks (h, v) VALUES (?, ?) ON CONFLICT (h) DO UPDATE SET v = excluded.v WHERE v <> excluded.v`,
	sChunkDel:  `DELETE FROM chunks WHERE h = ?`,
	sChunkScan: `SELECT h, v FROM chunks WHERE h > ? ORDER BY h LIMIT ?`,

	// For Check and Rebase.
	sAllCopies:  `SELECT origin, ver FROM copies`,
	sAllDirs:    `SELECT ino, state, changed, sum FROM dirs NOT INDEXED ORDER BY ino`,
	sAllPatches: `SELECT ino FROM patches`,
	sAllPacks:   `SELECT id FROM packs`,
	sAllRemaps:  `SELECT pack, hash FROM remaps`,
	sAllAliases: `SELECT ino FROM aliases`,
	sAllStreams: `SELECT id FROM streams`,
	sAllTxns:    `SELECT s.id, t.last, t.first, t.seq, t.sum FROM txns t LEFT JOIN streams s ON s.n = t.stream ORDER BY t.stream, t.last`,
	sTotals:     `SELECT (SELECT count(*) FROM contents), (SELECT count(*) FROM patches)`,
}
