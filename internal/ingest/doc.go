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
// Files that are only read must not go through this path: Open keeps an inode in
// memory, and the content that a File shows is that of its opening. Use the read
// path for them, and Open once the first write arrives.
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
//	parked    it cannot be uploaded, or not even read. It stays in the WAL, see
//	          Parked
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
// last one alone decides. The new base of each file with more pending changes
// (which inode, version and content they build on) goes before it, in records of
// type next. All together may be larger than one record. They count once a later
// done record lists them. Those after the last done record are garbage of a crash.
//
// # What cannot be read
//
// Damage, a record of a newer build, or one that does not fit the others must not
// keep the user from everything else that is pending. Open fails only if the WAL
// is closed, or above its own limits (ErrSmallWAL). It isolates such a record: it
// is reported, stays in the WAL, and is a parked step of its file. Later changes
// of that file, and those inside if it is a new folder, wait for it. A build that
// can read it goes on from there.
//
//   - Header.File has the id of the inode in every record about one, so it is known
//     whom an unreadable record concerns.
//   - An intent that cannot be read, or does not match the changes it covers, is not
//     submitted. The changes are sent again as new ones, with new inode numbers. At
//     worst there is a second copy. Its stream is not settled.
//   - If a done record cannot be read, nobody knows which older records are finished.
//     All of them are isolated.
//   - The version of a data record is checked when the data is used, as Open does not
//     read it.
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
// What was never sent and is deleted again is dropped, without any request. A new
// file that was not sent yet is created under its last name right away, and an
// unsent file it replaces is dropped. That is safe because a Create always lands,
// at worst under a conflict name.
//
// A rename that replaces a file, and a removal, can be refused. So the pending
// changes of the file that goes are only held: they stay in the WAL and are not
// sent. Once the rename or removal has landed they are dropped, and if it was
// refused they go on.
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
//   - No intent is stored that creates an inode which another one in the WAL
//     creates (Ingest.creates). Should Open find two all the same, it does not
//     submit the second.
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
// If the content of a file cannot be made, for example because a committed chunk
// cannot be read, others go on. It is tried again after 1 s to 1 min, and the user
// is told once (Delayed). Damaged data in the WAL parks the change.
//
// # Requests
//
// Object storage charges for each request, and all machines of an owner share one
// allowance. So there is a credit of 20 (Config.Credit), and one more every 10 s. A
// commit takes one, and so does a pack that is not full. As long as there is
// credit, a change goes out after Linger, at most one commit per Interval. Without
// it the next one waits, and takes along all that was saved meanwhile: a file saved
// every second for ten minutes takes 80 commits. Full packs do not wait, and
// neither does anything while Flush is called or the WAL is over three quarters
// full. Every intent and done record has the state of the credit, so a process that
// crashes again and again does not get a new one each time. Only packs that were
// uploaded without a later intent are forgotten.
//
// # Limits
//
// Memory: Uploads+1 pack builders of 19 MiB, two for chunk lists, Builders files
// in work of up to 13 MiB, and 32 MiB of small files. Besides that 700 to
// 950 bytes for each pending change, so up to 1,900 for a small new file (its
// creation and its content). Config.MaxPending bounds that to 190 MB. Each further
// write to a file takes about 90 bytes until it is uploaded, at most 90 MB for a WAL
// with its default of 1 Mi records.
//
// Disk: the cap of the WAL, or Config.MaxBytes if that is less. An eighth of the
// cap is kept for the upload itself, and no transaction is stored unless its
// outcome will have room too, or a full WAL could never be emptied. The upload may
// exceed MaxBytes, so that it can be made smaller than what is pending: that is
// uploaded at once, and new changes wait. If the rest is full, everything is
// uploaded, also open files, and a change waits for up to Config.FullWait. Then it
// fails with ErrFull, which wraps the reason why the upload does not go on.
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
// Header.File is u64 id | u64 other, little-endian. id is the inode the record is
// about, 0 for types 1, 9 and 10. other is the time of the write in types 3 and 4,
// the id of the replaced inode in type 7, and otherwise 0. No later format may
// change that, or an old build could not isolate its records. Header.Offset is 0
// where nothing else is said.
//
//	 1 stream    16 bytes: a TxnID.Stream, stored before its first use
//	 2 base      info: what the pending changes of an inode build on
//	 3 data      the bytes. Header.Offset is where they go in the file
//	 4 truncate  nothing. Header.Offset is the new size
//	 5 create    id | u8 type | parent | str name | str name of the parent | mode |
//	             time | str link target
//	 6 setattr   id | flag [mode] | flag [time]
//	 7 rename    id | old parent | str old name | parent | str name |
//	             str name of the parent | id of the inode that had the name, or 0
//	 8 remove    id | parent | str name
//	 9 intent    16 bytes stream | N | time credit | seqs of the records it
//	             covers |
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
//	10 done      time credit | seqs of the older records that are still needed |
//	             count of new inode numbers, each: old | new
//	11 next      info, that takes the place of the base from the next done record on
//
//	credit   when it will be full again, 0 if it always was
//
//	info     id | u8 type | parent | str name | str name of the parent | mode | time |
//	         size | inode | version | flag in log | flag [content]
//	content  length and bytes of metalog.AppendContent
//
// An id names an inode within the WAL, for good. It is the first inode number of
// one that was created here, and otherwise random, because the number changes when
// content goes to a conflict copy.
package ingest
