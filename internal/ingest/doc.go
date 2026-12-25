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
//	parked    it cannot be uploaded. It stays in the WAL, see Parked
//
// Refused content goes back to pending. The commit goroutine takes one group of
// steps at a time through this:
//
//  1. all packs of the group are stored
//  2. append the intents, sync the WAL
//  3. submit, wait for all outcomes. After any other error wait for all tickets,
//     then submit what is left again in the old order, with Resubmit
//  4. take over the outcomes of the group, telling each (OnLanded), all under one
//     hold of the lock; then report conflicts and refusals (OnEvent)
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
// Damage, a record of a newer build, one that refers to another WAL, or one that
// does not fit the others must not keep the user from everything else that is
// pending. Open fails only if the WAL is closed, or above its own limits
// (ErrSmallWAL). For the rest there are three rules. They rather send something
// twice, or leave something undone, than lose or mix anything.
//
//  1. An inode is replayed as a whole or not at all. If one record about it
//     cannot be used, all of its records are set aside, and those of each inode
//     that it replaces or is replaced by, and of all that was put into it if it is
//     a new folder that the State does not have. This process does nothing with
//     them: it shows the inode as the log has it, does not add to those records,
//     and does not finish them. It tells the user (Parked), and Flush fails. Every
//     process decides this anew.
//     So a build that can read all of them goes on with them, as if another
//     machine had been offline meanwhile: content is based on the version it was
//     made for, and becomes a conflict copy if there is a newer one.
//  2. A change that was set aside once is late, for good. It can come after
//     others that the user made without it. So a late rename, removal or change of
//     attributes of an inode in the log is not carried out, only reported
//     (Refused), and a late rename does not replace a file that is in the log.
//     Late content is sent. If the user has changed the file since and that is
//     still pending too, they see the file without the late content, so that goes
//     beside it, as a conflict copy. The same is true of a late new file, folder or
//     link, if a newer change that is pending is about its name, such as the move of
//     the file that had it before: it gets a conflict name. Thus nothing late can
//     remove anything, change a file while the user looks at it, or show up under a
//     name that is free for the user.
//  3. If something is set aside, or a commit (type 9) cannot be used, no commit that
//     is open is submitted again. All changes up to there are sent as new ones, new
//     files with new inode numbers. What had landed is there twice, and the user is
//     told only where the second one went. If a change of attributes comes a second
//     time, the first file can have an older mode or time after it.
//
// Rules 2 and 3 are stored in a done record (late, sent) before anything is
// changed or sent. If a done record itself cannot be read, nobody knows which older
// records are finished. All inodes with a record before it are set aside, and
// nothing before it is ever finished by this process, whatever other done records
// say. It counts no more once a later done record does not list it, as that was
// written by a process that could read it.
//
// The bytes of a data record are not read by Open. If they are damaged, the change
// is parked when it is used, and later ones of the file wait for it.
//
// wal.Salvage makes a new WAL of a damaged one. There the records have other
// numbers. So done records and commits have the ID of their WAL inside, and count
// as unreadable in any other. Adopt translates them, and marks each inode of which
// something may be missing with a record of type 12, which no build can read.
//
// # Order
//
// One lock is held while a record is appended and applied to memory, so the order
// of the records is the order of the changes, and a restart that applies them
// again gets the same state. This must hold: a commit names records, and one that does
// not fit what they became counts as unreadable. So replay decides with what the
// process knew that wrote a record, and where it cannot know that, by the commit
// (replayer.apply). The tests compare both states all the time (checkReplay, which
// also lists what may differ).
//
// For the log, a step depends on the one before it of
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
// Changes must never wait for each other in a circle. If they ever do, Stats.LastErr
// and one line in the log say so (Ingest.checkCircle).
//
// A rename that replaces a file, and a removal, can be refused. So the pending
// changes of the file that goes are only held: they stay in the WAL and are not
// sent. Once the rename or removal has landed they are dropped, and if it was
// refused they go on.
//
// # Inode numbers
//
// An inode number belongs to one TxnID for good. If two published it, every
// machine that knows the first would stop at the second. The metadata log refuses
// the second. If the State holds only a part of the namespace it has to look up
// each number that it has not handed out itself since it was opened (Log.NewIno).
//
//   - Only createIno hands out the number for a Create. A number that was in a
//     stored intent is spent. If that ends without landing, the next attempt has
//     a fresh one. So does a new file whose intent cannot be read.
//   - The done record that finishes the first attempt has the new number too, so
//     there is no moment at which a restart could use the old one again.
//   - No intent is stored that creates an inode which another one in the WAL
//     creates (Ingest.creates). Should Open find two all the same, it submits
//     none of them, see "What cannot be read".
//   - What was never sent keeps its number over a restart, and what has an intent is
//     sent again under its number and TxnID, and lands once, whoever sends it.
//
// The folder with the WAL can have been copied, or restored from a backup, so somebody
// else may have used the number of an unsent file. If Open sees that, or the log
// refuses it, the file is created under another number, with an event, and all that
// was to follow follows it. Then there is a second copy, as nobody can say that it is
// the same file. If the copy was made while this process runs, it also ends the stream
// of this one, which goes on in a new one.
//
// So nothing that names a new inode by its number may take effect unless its creation is
// known to have landed as ours (Ingest.makers). Otherwise a file could end up in the
// folder of somebody else, or a rename or removal could hit theirs. A change either goes
// into the same transaction as the creation, and is refused with it, or waits for the
// outcome. New folders go into one transaction with the new folders that they are in, and
// a new file with its content, last name and attributes; what is put into a new folder
// takes a second commit. Packs are uploaded meanwhile.
//
// There is one exception. A rename does not wait for the creation of a file that it
// replaces, as each of many saves by an editor replaces the one before it. The log only
// replaces a file that has the version that ours has (metalog.Rename.ReplaceSeen).
// Versions are random, so a file of somebody else has another one even if the bytes are
// the same: theirs stays. The replaced file is not sent again then, as nobody wants it
// (Ingest.holdReplaced). If it was a save itself and is to replace an older file, it does,
// and the newer save gets a conflict name, with an event (T6-D31). Folders and symlinks have no
// version, so for those the rename waits. A symlink of somebody else that has the number
// of a new file would be replaced, but numbers are only used twice by copies of one write
// log, and there it is a file too.
//
// If the part of the checkpoint that would say whether a number is free is damaged
// (Config.Damaged), what was not sent gets another number as well.
//
// The caller is told of each change (Config.OnNumber) when it is stored, and before
// anything is submitted under the new number. Until then the old number leads to the
// inode (Ingest.moved), and an entry of somebody else that has this number in the State
// is not shown yet (Ingest.child): it would lead to ours. Stat.New tells the caller not
// to list a folder from the State for the same reason. From then on the number can be
// that of somebody else's file. Records
// keep the old number of a folder until a done record has the new one, so that all
// from before it have one number, and all after it the other.
//
// # Conflicts
//
// The content of an open file is that of its opening. If someone else changes the
// file meanwhile, what is written here becomes a conflict copy (see metalog), the
// event says where, and the open file goes on with the copy. Later changes follow.
// So does the inode number: File.Ino is then that of the copy, and the old number
// is the file of the other machine.
//
// The State shows the copy a moment before its outcome is taken over here, or for as long
// as the network is away if the log needs two segments for the commit and only one got
// through. In that time there is no node with the number of the copy, and the open file is
// under the old one. If another program changed the copy then, it would get a second node
// for the same file, and the first program could go on in that one later. So who wants to
// change the copy gets a LandingError, waits for the outcome without any lock, and asks
// again (Ingest.copyLanding). Only a page of a mapped file does not wait, see WithoutWait.
// A write whose outcome is still open is recognized by its
// version, which is random, together with the file it was meant for. If it landed where it
// should, that is the same number, and nobody waits. A copy that a third machine has
// changed already has another version and is not recognized. After a restart it only
// matters if the file is open again, so without a network a copy can be changed then. The
// drive, which opens an Ingest again under programs that go on, says what is still open
// (Config.InUse).
//
// A program may have read a version before it opens the file for writing, and
// another one may have arrived since. OpenBase takes the version that it has
// read, so that this is a conflict too.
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
// The packs of a file are announced together with its content, once the last one is
// stored. The collector gives up what nobody has announced for 14 days, and what is
// announced and has no use much sooner. So right before the commit the packs are looked
// up in the State (Ingest.checkPacks). If one is not live, or the log refuses it, only what
// was in that one is uploaded again: the content is made again, and the chunks of the
// others are found there (Ingest.rebuild). A file whose upload takes longer than the
// collector waits cannot land. After some attempts there is an event (ErrPacksLost). The
// process forgets its packs when it ends, so an unfinished file is then uploaded from the
// beginning.
//
// If the content of a file cannot be made, for example because a committed chunk
// cannot be read, others go on. It is tried again after 1 s to 1 min, and the user
// is told once (Delayed). Damaged data in the WAL parks the change. So does a record
// that is intact but not data of this file, which would be a mistake here: each is
// read with the header that is on the disk, before its bytes go into a pack.
//
// If a later save has all of the file, a parked change does not matter any more. It is
// sent with the content of that save (Ingest.replaceWrites), and keeps its place and its
// records. So a commit covers what it always did, and the parked data is only released
// once the newer is in the log. If not, the later changes wait for the parked one, and the
// user is told of that too (Waiting).
//
// The parked change can need a part of the old content that nobody has any more: the file
// was replaced by another machine, and the collector has deleted the old version since.
// The State says so, once the store does not have the pack (build.gone).
//
// # Giving up
//
// What is parked or set aside stays until the user decides. Kept lists it, one entry per
// file. Save writes what is there of a file to somewhere else, and says what is missing.
// Discard ends the changes, and only those whose IDs it gets: an ID is made of the records,
// so a change that has grown since the user saw the list has another one. It works as if
// the log had refused the changes, and writes no new kind of record, only that the old ones
// are done. Until that is stored nothing is sent, or the next process would have the given
// up ones before something that is in the log already.
//
// # Requests
//
// Object storage charges for each request, and all machines of an owner share one
// allowance. So there is a credit of 20 (Config.Credit), and one more every 10 s. A
// commit takes one, and so does a pack that is not full. As long as there is
// credit, a change goes out after Linger, at most one commit per Interval. Without
// it the next one waits, and takes along all that was saved meanwhile: a file saved
// every second for ten minutes takes 80 commits. Full packs do not wait, and
// neither does what a Flush waits for, or anything if the WAL is over three
// quarters full. But changes that cannot go, such as parked ones, never let others
// pass: not if a Flush waits for them, and not if they are what fills the WAL.
//
// The metadata log may write a commit as several segments: two if a busy machine
// takes longer than a fiftieth of the time of a PUT to hand over the transactions,
// and more only if that takes longer than a whole PUT. Each takes one credit too,
// once it is known. Attempts that failed are not counted; those have their own
// growing pauses.
//
// Every intent and done record has the state of the credit, so a process that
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
// Many editors save by replacing the file with a new one. The rename replaces what
// the file has at that moment. If a content that nobody here has seen arrived after
// the editor had read the file, from another machine or as a late change of this
// one, it is replaced too, and no event says so. A file system cannot know which
// content a program has read before it makes another file. The same happens if a save
// spans the Open after which a late change can be read again, also one of a repair
// while the drive runs: what the program writes last replaces the late change.
//
// If a new file has got another name, and a second new file the first name, and somebody
// else has the number of the first one, the second one can be in the log before it. Then
// a restart does not show the second one until the first one has landed as well. That
// takes a copy of the write log, as the case of two saves under "Inode numbers"; both end
// with T6-D31.
//
// If the user replaces the copy of a late new file, and the process ends before that
// was sent, the late content comes back as one more copy, with an event.
//
// # Records
//
// The WAL identifies a record by its log ID and Seq; nothing here is kept outside
// of the WAL, so Seq alone is enough. Every payload begins with a version byte, 1.
// Integers are uvarints. Only a u64 and a time are 8 bytes, little-endian; times are
// in nanoseconds. A str is its length and bytes. A flag is one byte, 0 or 1. seqs are
// a count and ascending numbers, each as the difference to the one before.
//
// Header.File is u64 id | u64 other, little-endian. id is the inode the record is
// about, 0 for types 1, 9 and 10. other is the time of the write in types 3 and 4,
// the id of the replaced inode in type 7, and otherwise 0. No later format may
// change that, or an old build could not set its records aside: a new type about an
// inode has the id, and an inode that must not be used without it as other. An
// older build that finds a new type without an id reports it, keeps it, and goes
// on. Header.Offset is 0 where nothing else is said.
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
//	 9 intent    u64 ID of the WAL | 16 bytes stream | N | time credit | seqs of the
//	             records it covers |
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
//	10 done      u64 ID of the WAL | time credit | sent | seqs of the older records
//	             that are still needed | seqs of those of them that are late |
//	             count of new inode numbers, each: old | new | before
//	11 next      info, that takes the place of the base from the next done record on
//	12 lost      nothing. A change of this inode is missing. Every build has to
//	             treat this as a record that it cannot read
//
//	credit   when it will be full again, 0 if it always was
//	sent     no commit up to this Seq is submitted again, and any change up to it
//	         may have landed
//	late     see "What cannot be read"
//	before   in records before this Seq old means new. In later ones it means what
//	         others have under old. 0 stands for the done record itself, as it does
//	         not know its Seq
//
//	info     id | u8 type | parent | str name | str name of the parent | mode | time |
//	         size | inode | version | flag in log | flag [content]
//	content  length and bytes of metalog.AppendContent
//
// An id names an inode within the WAL, for good. It is the first inode number of
// one that was created here, and otherwise random, because the number changes when
// content goes to a conflict copy.
package ingest
