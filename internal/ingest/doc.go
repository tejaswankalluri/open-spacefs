// Package ingest is the upload path of storage v3 (ADR-020). It saves changes in
// the local write log (internal/wal), cuts file data into chunks, packs and
// uploads these, and commits many changes together to the shared metadata log
// (internal/metalog).
//
// # What is durable when
//
//   - When Create, WriteAt, Truncate, SetAttr, Rename, Remove, Mkdir or Symlink
//     returns nil, the change survives a crash of the process (kill -9). So after
//     Close of a file all of it does.
//   - When Sync returns nil, everything saved before the call survives a power
//     loss. It covers all files and names, not only the one it is called for.
//     After a power loss without Sync, what is lost is always the newest: if a
//     change is there, so is every one before it.
//   - After Flush returns nil, everything saved before the call is in the shared
//     log. Otherwise the upload runs in the background.
//
// A WriteAt of more than 1 MiB is several records, of which a crash may leave the
// first ones. An error means that the change was not taken, except that a WAL
// whose disk failed (wal.ErrSyncFailed) may still have it after a restart.
//
// # From a change to its release
//
// Every change is a record in the WAL and a step in memory. Writes to a file that
// follow each other are one step. A step goes through these states:
//
//	pending   saved. Its content is read back from the WAL, chunked and packed;
//	          the packs are uploaded.
//	grouped   its transaction is stored in the WAL (an intent record), synced, and
//	          submitted to the metadata log
//	settled   there is an outcome. It landed, or it was refused and reported
//	parked    its content cannot be uploaded. It stays in the WAL, see Parked
//
// Refused content goes back to pending. The commit goroutine takes one group of
// steps at a time through this:
//
//  1. all packs of the group are stored
//  2. append the intents, sync the WAL
//  3. submit, wait for all outcomes. After any other error wait for all tickets,
//     then submit what is left again in the old order, with Resubmit
//  4. report conflicts and refusals (OnEvent)
//  5. append a done record, sync the WAL
//  6. release the records, tell the metadata log (Settled)
//
// Why a crash is safe at each point:
//
//	before 2 is synced  Nothing was sent. The change is still pending. Uploaded
//	                    packs are garbage that nothing refers to.
//	from there to 5     The next process finds the intent and submits it again
//	                    under the same TxnID, with Resubmit, before anything else.
//	                    If it had landed, the log says so, and what it became is
//	                    looked up in the State. Events may come twice.
//	after 5 is synced   The done record says that the change is finished, even if
//	                    a power loss brings back released records.
//
// A done record has the list of all older records that are still needed, so the
// last one alone decides. It also has the new base of each file with more pending
// changes: which inode, version and content they build on.
//
// # Order
//
// One lock is held while a record is appended and applied to memory, so the order
// of the records is the order of the changes, and a restart that applies them
// again gets the same state. For the log, a step depends on the one before it of
// the same file, on the last change of each name it touches, and on the creation
// of its folder; the removal of a folder depends on all that happened inside. A
// step joins a group only if everything it depends on is in the log or comes
// before it in the group.
//
// Content with packs can be refused (metalog.ErrPackNotLive) and is then sent
// again. A change on top of it would find a base that never existed, and become a
// conflict copy. So it waits for the outcome, and there is at most one content per
// file on its way. The exception are attribute changes and renames right after the
// content: they go into the same transaction. An editor that writes a new file and
// renames it over the old one thus needs one commit, and nobody sees half of it.
//
// What was never sent and is deleted again is dropped, without any request.
//
// # Inode numbers
//
// An inode number belongs to one TxnID for good. If two published it, every
// machine that knows the first would stop at the second. Three things prevent
// that:
//
//   - Only createIno hands out the number for a Create. A number that was in a
//     stored intent is spent. If that ends without landing, the next attempt has
//     a fresh one from metalog.NewIno.
//   - The done record that finishes the first attempt has the new number too, so
//     there is no moment at which a restart could use the old one again.
//   - The WAL refuses an intent that creates an inode which another one it holds
//     creates (Ingest.creates), and Open refuses a WAL with two of them.
//
// The caller keeps the number it got first. The pending changes of the file, and
// those inside a folder, are resolved through Ingest.moved when they are sent.
// The numbers in events and in Stat are the caller's.
//
// # Conflicts
//
// The content of an open file is that of its opening. If someone else changes the
// file meanwhile, what is written here becomes a conflict copy (see metalog), the
// event says where, and the open file goes on with the copy. Later changes follow.
// So does the inode number: File.Ino is then that of the copy, and the old number
// is the file of the other machine.
//
// After a restart that finds a transaction landed, its effect is looked up. If
// others have changed or deleted the result since, it cannot be told apart from
// one that went where it should, and there is no event; a rename by someone else
// looks like a conflict and is reported as one.
//
// # Content
//
// Files of at most 256 KiB are one chunk. If all small files of a commit have at
// most 64 KiB and together at most Config.InlineBytes, they travel in the segment
// and the commit is the only request. Otherwise they share packs.
//
// Larger files are cut by content (internal/chunker). A chunk depends only on where
// it begins, its bytes, and one byte more. So old chunks are taken over, without
// reading them, up to the one a change touches, and again from where the new
// boundaries meet the old. If they do not meet within 16 MiB, a chunk is ended
// early at an old boundary. A part that was never written is zeros: chunks of
// zeros are neither read nor hashed one by one, and all of them are the same chunk.
//
// A chunk is looked up among those on their way, then in the Index. If its pack is
// retired before the commit lands, the commit is refused and the content made
// again. The data is in the WAL until then.
//
// # Limits
//
// Memory: Uploads+1 pack builders of 19 MiB, two for chunk lists, Builders files
// in work of up to 13 MiB, and 32 MiB of small files. Besides that about 100 bytes
// for each record of the WAL. Disk: the cap of the WAL. An eighth of it is kept
// for the upload itself, and no transaction is stored unless its outcome will have
// room too, or a full WAL could never be emptied. If the rest is full, everything
// is uploaded, also open files, and a change waits for up to Config.FullWait. Then
// it fails with ErrFull, which wraps the reason why the upload does not go on.
//
// If the metadata log or the State report something that trying again cannot
// solve, such as metalog.ErrNeedCheckpoint, the upload stops and says so in Stats
// and Flush. Everything stays pending, and saving goes on until the WAL is full.
// See Resume. A failed disk sync stops everything until the WAL is opened again.
//
// # Records
//
// The WAL identifies a record by its log ID and Seq; nothing here is kept outside
// of the WAL, so Seq alone is enough. Every payload begins with a version byte, 1.
// Integers are uvarints, times and only times are 8 bytes, little-endian, in
// nanoseconds. A str is its length and bytes. A flag is one byte, 0 or 1. seqs are
// a count and ascending numbers, each as the difference to the one before.
//
//	 1 stream    16 bytes: a TxnID.Stream, stored before its first use
//	 2 base      info: what the pending changes of an inode build on
//	 3 data      the bytes. Header.Offset is where they go in the file;
//	             Header.File is u64 id | u64 mtime, little-endian
//	 4 truncate  nothing. Header.Offset is the new size, Header.File as in data
//	 5 create    id | u8 type | parent | str name | str name of the parent | mode |
//	             time | str link target
//	 6 setattr   id | flag [mode] | flag [time]
//	 7 rename    id | old parent | str old name | parent | str name |
//	             str name of the parent | id of the inode that had the name, or 0
//	 8 remove    id | parent | str name
//	 9 intent    16 bytes stream | N | seqs of the records it covers |
//	             count of operations, each after its u8 kind:
//	               1 create    inode | u8 type | parent | str name | str name of the
//	                           parent | mode | time | version | str target | content
//	               2 write     inode | base | version | time | parent | str name |
//	                           str name of the parent | mode | content
//	               3 setattr   inode | seen | flag in log | flag [mode] | flag [time]
//	               4 rename    inode | seen | flag in log | parent | str name |
//	                           str name of the parent | replaced inode | its version
//	               5 remove    inode | seen
//	               6 add pack  16 bytes pack | size | u8 kind
//	10 done      seqs of the older records that are still needed |
//	             count of new inode numbers, each: old | new |
//	             count of info
//
//	info     id | u8 type | parent | str name | str name of the parent | mode | time |
//	         size | inode | version | flag in log | flag [content]
//	content  length and bytes of metalog.AppendContent
//
// An id names an inode within the WAL, for good. It is the first inode number of
// one that was created here, and otherwise random, because the number changes when
// content goes to a conflict copy.
package ingest
