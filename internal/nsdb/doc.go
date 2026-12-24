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
//	dir/live/CONDEMNED   the reason, if damage was found while it was in use
//	dir/new/             a database that is being created
//	dir/aside-*/         former live directories, never deleted by this package
//
// SQLite needs its three files to stay together: a database without its WAL can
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
// # Damage
//
// SQLite notices a broken page structure, but not a flipped bit in a value. So
// every row ends in a CRC-32C over its key and value, checked at each read. A
// damaged key can still hide a row from a lookup; Check finds that, too. Any
// damage makes all later calls return ErrDamaged and condemns the database: the
// next Open moves it aside and starts from empty.
//
// # Tables
//
//	meta      k, v            1 = Position, 2 = progress of Reindex
//	entries   parent, name -> ino, v
//	contents  ino -> v        contents over maxInline bytes
//	copies    origin, ver -> ino
//	aliases   ino -> dir
//	dirs      ino -> state, changed
//	packs     n, id -> v
//	remaps    pack, hash -> v
//	streams   n, id -> floor
//	txns      stream n, n -> seq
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
// dirs has what loading folders on demand needs (T6-11). state tells a folder
// whose entries are not in the database from an empty one; what is not known is
// reported as a *NotLoadedError and never as absent. changed is the last segment
// that changed an entry of the folder, so a folder can be evicted if a checkpoint
// covers that segment. The row of a removed directory stays, as a checkpoint has
// to drop its page.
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
