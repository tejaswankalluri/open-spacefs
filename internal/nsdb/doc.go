// Package nsdb keeps the namespace of one space in a local SQLite database. It
// is the durable metalog.State behind a mount, and it has two more jobs: it
// answers what a file system asks (Lookup, Stat, ReadDir, Resolve, Inode), and
// it knows for a chunk hash where the chunk is already stored (FindChunks).
//
// Everything in the database can be rebuilt from the log and its checkpoints.
// Nothing may be added to it for which that is not true: a database that looks
// wrong is moved aside and started from empty, without asking anyone.
//
// # Files
//
//	dir/lock             flock, held while a DB is open
//	dir/live/ns.db       the database, with -wal and -shm beside it
//	dir/live/ns.db-mark  how much of the WAL the database cannot do without
//	dir/live/ns.db-pages the checksums of all pages, written by Close
//	dir/live/generation  a name for this database, see Generation
//	dir/live/CONDEMNED   the reason, if damage was found while it was in use
//	dir/new/             a database that is being created
//	dir/aside-*/         former live directories, the newest two
//
// All files under live/ have to stay together: a database without its WAL can
// be silently inconsistent. As they have a directory of their own, one rename
// moves all of them, and a crash cannot separate them. For the same reason a
// new database is finished before it gets its name, so that anything incomplete
// under live/ is damage.
//
// # Durability
//
// journal_mode is WAL, so that readers go on while a segment is applied, and
// synchronous is NORMAL: SQLite syncs the WAL before it copies pages into the
// database, and the database before it starts the WAL anew, but does not sync at
// each commit. A power loss can take away the last segments. It cannot damage
// the database, nor split a segment, because the frames of a transaction count
// only once its commit frame has arrived with the right checksum. The Position
// is written in the same transaction as the changes, so it goes back with them,
// and the log is read again from there. synchronous=OFF would allow a damaged
// database, FULL would add an fsync to each segment for nothing. On macOS the
// syncs of a checkpoint use F_FULLFSYNC, as plain fsync does not order writes
// there.
//
// A crash of the process alone loses nothing: the WAL is in the page cache.
//
// While a checkpoint copies pages, the database is a mixture of old and new ones,
// and only the WAL makes it whole. SQLite does not notice if that is gone by then
// or ends early. So ns.db-mark records, before each checkpoint, up to which frame
// pages may be copied, and Open compares the WAL with it. A program that closes
// ns.db after a crash, such as the sqlite3 shell, removes the WAL without knowing
// of the mark; that costs a rebuild. SQLite itself does the same whenever the last
// connection closes. So one is opened that nobody uses until Close, and if Close cannot
// write the mark, it keeps the WAL. The mark also says whether a Check is still due.
//
// Checkpoints run after a commit, on the writing connection: every 16 MiB of WAL
// as far as readers allow, and above 64 MiB with a short wait for readers, so that
// the WAL can start anew. Only a View that does not end can make it grow further;
// see Stats.
//
// # Damage
//
// SQLite notices a broken page structure, but not a flipped bit in a value, nor one in
// a key, which hides the row. That is worse than an error, as the writer would then
// publish a create for a name that is taken, which every other machine refuses. And
// once SQLite changes a page of which it does not see all rows, those are lost without
// a trace.
//
// So each page ends in a checksum over its content and its number, which is verified
// whenever SQLite reads the page, and the frames of the WAL are verified in the same
// way. See sumVFS. What SQLite does not find does not exist, then. Any damage makes all
// later calls return ErrDamaged and condemns the database: the next Open moves it aside
// and starts from empty.
//
// Every row also has a CRC-32C over its key and value, checked at each read. It is
// there for what happens to a page in memory, before it is written.
//
// What a checksum cannot see is a lost write: the disk said that a page was written,
// and later returns the old one, which is valid and in its place. Such a page can hide
// a file or bring one back, and this machine may then publish what the others refuse.
// So a DB remembers the checksum of each page that it wrote or read, and Close stores
// the list for the next one. After a kill there is none: an old page that is read then
// is believed, and Check, which is due, has to do. It notices such a page where
// something is stored twice: the names and inodes of entries, their contents, copies
// and folders. Neither Check nor the comparison when a checkpoint is made notices an
// older page of aliases, dirs of removed inodes, packs, remaps, streams, txns or meta,
// and Check does not notice one of entries in which only attributes are older. Check
// runs by itself after an unclean stop, and once a day.
//
// Nor can it see all damage to ns.db-shm, in which SQLite looks up where the WAL has a
// page. A flipped bit there can make it use an older version of a page, which is valid
// too. The file is only in use while the database is open, and is made anew after a
// kill.
//
// The checksums are in bytes that SQLite leaves free for such a use, so its shell can
// read the database. If that writes to it, the pages it wrote count as damaged.
//
// This uses modernc.org/libc as modernc.org/sqlite does, which needs the version that it
// was built with. So update both together only, and run TestPageSums, TestOverflowReads,
// TestLargeTransaction and TestWALReads then.
//
// A segment that does not fit means that the database or the log is wrong. The
// first is far more likely, so Apply condemns the database and returns ErrDamaged.
// The next database is told which segment it was. If that one is refused again, the
// error is ErrBadSegment, and rebuilding does not help. The segment must not be
// skipped in either case.
//
// # Partly loaded states
//
// Replace starts from a checkpoint without its inodes, Fill loads some of them, and
// Rebase moves on to a later checkpoint. What is not loaded is reported as a
// *metalog.NotLoadedError and never as absent. Segments are applied all the same:
// what they change in an inode that is not loaded is kept in patches, and Fill puts
// it on top of what the checkpoint says. Nothing is ever unloaded, so all that was
// loaded since the last Apply is still there. Copies, aliases, packs, remaps and
// streams are always complete.
//
// meta says, with a checksum, whether something is not loaded. The index that finds
// it is only asked when a segment ends. Before the database is called complete, the
// table is asked as well. Until then dirs is all that knows of a removed inode that the
// checkpoint still has. If that were forgotten, Fill would bring it back, and this
// machine would publish changes of it that no other one accepts.
//
// A partly loaded database cannot notice every segment that does not fit, but it
// never refuses one that does.
//
// # Tables
//
//	meta      k, v            Position, whether all is loaded, and others
//	entries   parent, name -> ino, v
//	contents  ino -> v        contents over maxInline bytes
//	copies    origin, ver -> ino
//	aliases   ino -> dir
//	dirs      ino -> state, changed
//	patches   ino -> v        changes to inodes that are not loaded
//	packs     n, id -> v
//	remaps    pack, hash -> v
//	streams   n, id -> floor
//	txns      stream n, last -> first, seq    runs of transactions of one segment
//	chunks    first 63 bits of the hash -> v    the dedup index
//
// entries is sorted by (parent, name), like the pages of a checkpoint. A listing
// with attributes reads one range, files created together share pages, and a
// folder can be loaded or evicted as one range. An index finds the row by inode.
//
// The encoded content is in the row of the entry only if it is at most maxInline
// bytes, which holds for files of up to about three chunks. That saves the many
// small files a second random write. A longer one is in contents and is written
// only when the version changes, so a rename never touches a long chunk list.
//
// Values are packed into one column because the driver spends about as much time
// on each column as SQLite spends on finding the row.
//
// The transactions of a stream that landed in one segment mostly have consecutive
// numbers. They share a row, which makes a tenth to a fifth of the work of a small
// file go away.
//
// dirs tells a folder whose entries are not in the database from an empty one.
// changed is the last segment that changed an entry of the folder. The row of a
// removed directory stays, as a checkpoint has to drop its page. While something is
// not loaded, removed files have a row, too, so that Fill does not bring them back.
//
// # The dedup index
//
// A missing entry costs a duplicate upload. A wrong one would lose data, so the
// index is never trusted alone. FindChunks returns a location only if, in one
// snapshot of the database,
//
//   - the row passes its checksum, which covers the full hash and pack id;
//   - the full hash is equal, not just the 63 bits of the key;
//   - packs says that the pack is a live data pack.
//
// packs changes in the same transaction as the Position, so no order of events
// makes a stale entry usable: a pack that starts to retire hides all its
// chunks at that moment, without a write to any of them. A chunk of a live pack
// is where it always was, as packs are immutable and their ids are not reused.
// Neither are the numbers that entries have for them, so a pack may be forgotten
// while entries still refer to it.
//
// The snapshot may be behind the log. That is covered by the log itself, which
// checks the packs of each commit against the exact state it lands on and
// refuses it (metalog.ErrPackNotLive). So a result of FindChunks may be used
// only in content that is committed through metalog.Log.
//
// Entries come from the contents and remaps in applied segments. Entries of dead
// packs stay until Reindex, or until the chunk is stored again. Chunks in the
// pages of very long files are not in the log; see AddChunks.
package nsdb
