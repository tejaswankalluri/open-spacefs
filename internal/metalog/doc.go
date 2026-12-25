// Package metalog is the ordered log of namespace changes of one space
// (ADR-020). Several machines write it through object storage alone: segment n
// is the object spaces/{space}/v3/log/{n as 16 hex digits}, created with
// If-None-Match, so exactly one writer gets each number. A reader that applies
// segments 1, 2, 3, ... reaches the same state as everyone else.
//
// Callers submit a Request: a transaction of Ops that say what a user did,
// based on what this machine had seen. The Log judges it against the state just
// before the segment it goes into and stores the result as Records, which say
// what changes. Readers apply records without any judgement. If another writer
// takes the number first, the Log applies that segment, judges again, and tries
// the next number. The order of the log is the only order: clocks decide
// nothing but the text of conflict names and how long to trust ROOT.
//
// # Conflicts
//
// Every file version has a random number. A change names the version its author
// had seen, so the Log can tell a change made on top of the current content
// from one that would hide someone else's. "First" and "second" are the order
// in the log; the second author had not seen the first change.
//
//	first             second                result
//	edit              edit                  second content becomes "name (conflict host date).ext" beside the file
//	edit              delete                refused (ErrChanged): the edit stays
//	delete            edit                  file comes back with the edit, under its name if that is free, else a conflict name
//	delete            delete                gone; both succeed
//	edit or attrs     rename or move        both apply, a rename moves the inode
//	rename or move    edit, attrs, delete   both apply, at the new place
//	delete            rename, attrs         refused (ErrNotFound)
//	attrs             attrs, edit           both apply; for the same attribute the second wins
//	rename            rename, same inode    the second name wins
//	rename or create  rename to that name   second gets a conflict name
//	edit              rename over the file  second gets a conflict name, the edit stays
//	rename over it    edit of the old file  the edit gets a conflict name
//	create            create, symlink       second gets a conflict name
//	mkdir             mkdir                 one folder; what the second author put in its own goes there
//	create            mkdir (or reverse)    second gets a conflict name, with its contents
//	create inside     rmdir                 refused (ErrNotEmpty)
//	rmdir             create or move inside a new folder "name (conflict host date)" in the top folder takes the place of the old one
//	rmdir             rmdir                 gone; both succeed
//	move a into b     move b into a         refused (ErrCycle)
//	create inside     replace the folder    second gets a conflict name
//	retiring pack     content that uses it  moved refs are replaced, else refused (ErrPackNotLive): upload again
//
// So an edit never disappears: content is removed only by someone who had seen
// it, and a refusal is always reported to the caller, who still has the data.
//
// Changes may be queued on top of each other before the first is committed. If
// an edit is diverted to a conflict copy, what its author does to the file next
// (naming the version they wrote) follows to the copy; what they put into a
// folder that was merged or replaced goes to the folder that took its place.
// Inode.Origin and AliasRecord exist for this and work after a restart too. An
// editor that saves by renaming a new file over the old one works the same way:
// if the file it replaces is itself a conflict copy, the new one takes the place
// of the copy, and there is one copy however often it saves.
//
// A rename or attribute change names the version its author had seen, too, but
// applies to the file with whatever content it has now, if that version came
// from the log (SeenInLog); Effect.Unseen then tells the author. If the version
// is an edit of the author's own without an outcome yet, it may have gone to a
// conflict copy that others changed or deleted since. If it is nowhere to be
// found, the operation is refused (ErrChanged) and not applied to the file of
// someone else. The author reads the state and decides again.
//
// Two results may surprise. When two machines make a folder of the same name it
// is one folder from then on. If each then renames "its" folder, everything ends
// up under the name that comes last in the log. The machine whose folder came
// second learns of the merge by Effect.Diverted. And two edits with the same
// bytes are still two versions, so the second becomes a conflict copy. Dropping
// it would leave later changes of its author, which name that version, without a
// file they apply to.
//
// # Commit identity
//
// A TxnID identifies a transaction for good, so that submitting it twice has
// the effect of submitting it once. The caller must
//
//  1. make a new random Stream each time the process starts, and store it
//     durably in its write-ahead log before using it;
//  2. store the whole Request, with Stream and a growing N, in the write-ahead
//     log before it submits it;
//  3. after a restart, submit every request that has no stored outcome again,
//     in the old order, with its old ID and Resubmit set, and wait for the
//     outcomes before it submits anything in the new stream, because the Log
//     keeps the order only within a stream;
//  4. store the outcome (landed or refused) durably, and only then call
//     Settled for the stream up to the oldest N that is still open, or with the
//     highest number once an old stream has nothing open.
//
// The state remembers the IDs that landed, with their segment, until Settled
// marks them; the marks travel in the log as Floors, so all states agree. This
// memory is part of the namespace state, and so of a checkpoint. A resubmitted
// transaction that had landed returns Result.Duplicate. One that is below the
// mark returns ErrTxnSettled, which does not say whether it landed.
//
// A stream must not be used by two processes. The write log of a process can be
// copied all the same, with the whole disk or by a backup. Then both resubmit the
// same requests, and the slower one may get ErrTxnSettled and finds the result in the
// state. A new process starts a new stream and settles those that it finds. If the
// original still runs, that ends the stream which it is using: whoever gets
// ErrTxnSettled in its own current stream has to look up the result and go on in a
// new stream. The copy does not know that one.
//
// The inode numbers of a transaction's Creates belong to its TxnID for good. They
// must never be submitted under a second TxnID, also not after ErrTxnSettled or
// after the first was given up: that one may have landed. To create the file
// again, take a new number from Log.NewIno. If a segment created an inode that
// exists, every complete state would refuse it and stop there for good. So the Log
// refuses such a Create (ErrInodeExists), and to be sure of that it judges every
// number: if the state does not know whether it is in use, it has to find out. That
// also covers a state folder that was copied or restored from a backup, whose
// waiting creations may long be in the log under other TxnIDs.
//
// The number of an inode that was removed is free again for all states alike, so
// using it does no such harm.
//
// A transaction can build on earlier ones of its stream, such as an edit on an
// edit. If one of them ends without an outcome, everything after it in the
// stream fails as well, and new ones are held back (ErrOutOfOrder) until it was
// submitted again. A refusal is an outcome and holds up nothing: whoever queues
// an edit on top of another must expect that the first is refused
// (ErrPackNotLive) and the second then finds a base that never existed, and
// becomes a conflict copy. A refusal that was part of a batch whose answer was
// lost is not final either: that transaction is judged again when it is
// submitted again, possibly after later ones have landed.
//
// # How a commit survives a lost answer
//
// A PUT may fail although it was stored, or be stored after it failed. The Log
// repeats the same bytes under the same key until the answer is clear, and
// writes nothing else until then, not even after it told its callers
// ErrOutcomeUnknown. On "precondition failed" it reads the object and compares
// writer id and nonce: it may be its own. If the process dies, the PUT can land
// as long as the number is free. The next process then finds the segment there
// and learns from the TxnIDs in it what it need not repeat. For the same reason
// a refusal of a Resubmit request takes a number, if need be with an empty
// segment: only then can the old PUT not succeed any more.
//
// Before each attempt ROOT is read again if it is RootMaxAge old. If the drive is
// being removed, is gone or was made again, or ROOT cannot be read, nothing is
// sent: a segment from before would be a stray one there, and nobody could read a
// new drive beyond it. That does not settle an earlier attempt. The segment stays
// pending, its transactions stay ErrOutcomeUnknown, and nothing else is written.
// This needs RootMaxAge to be much shorter than the time between marking a drive
// as removed and deleting its first segment. It does not help if all clocks of the
// machine stood still, or if it sleeps between the check and the PUT. The commit
// is then not reported as done, but the segment can be left behind.
//
// # Log truncation
//
// Once a checkpoint covers them, old segments are deleted. A writer that slept
// could then create a segment that existed before, and nobody would ever read
// it. The rule against that has two sides.
//
// Whoever truncates (T6-11, T6-13) must
//
//  1. raise ROOT.LogFloor first, with the time that StoredRoot.ServerTime gives
//     in LogFloorAt, and keep the segments below it until StoredRoot.MayTruncate
//     allows to delete them. That is at least TruncateGrace (48 h) later,
//  2. leave the floor alone in that time and first delete what is below it.
//     Raising it starts the wait again, so whoever raises it with every
//     checkpoint never deletes anything. UpdateRoot refuses this,
//  3. never raise it above Checkpoint.Seq, so that the log is never empty, and
//  4. delete by listing from the start of the log up to the floor, as there may
//     be a stray segment of a sleeper.
//
// A Log never uses a segment, its own just written one included, unless it has
// read ROOT less than RootMaxAge (10 min) before that moment and the segment is at
// or above the floor. Otherwise it reads ROOT again first. As the segment was
// then written or read before any deletion could begin, it is the first one of
// its number. Time is measured by every clock that may notice sleep, and a wall
// clock that went back counts as old. If the segment is below the floor, the
// result is ErrNeedCheckpoint; for a PUT that succeeded, also
// ErrOutcomeUnknown, because the segment may have been real and covered by the
// checkpoint. Loading the checkpoint and submitting the same TxnID settles it.
//
// The clocks of a machine can all stand still, as in a virtual machine that was
// paused for days. Its next PUT may then take the number of a deleted segment, and
// succeed. So the Log also compares the server's time in the answer it is about to
// rely on, be it a PUT, a segment or that there is none, with the server's time in
// the answer for ROOT. If RootMaxAge or more lies between them, or the time went
// back, it reads ROOT again as above. It does so once for each answer. A server
// whose time makes no sense thus costs requests, but neither stops the Log nor
// makes it trust more. Whether the local clock shows the right time does not
// matter here, only that it moves.
//
// If the server does not send its time, only the local clocks are left. Then a
// machine on which they all stood still can report a commit that nobody else will
// ever read, until it meets the real history (ErrForked, ErrGap or
// ErrNeedCheckpoint) or its ROOT is RootMaxAge old by its own clocks.
//
// Deleting is stricter, since it cannot be undone. MayTruncate needs the server's
// time, and needs the local clock to agree with it to within MaxClockError. With
// either one missing or wrong the result is ErrClock, and nothing is deleted. The
// same goes for raising the floor, and should for ending a lease (T6-13).
//
// MayTruncate cannot protect against everything:
//
//   - The local clock and the server's time are wrong by the same amount, for
//     example if a proxy on the machine answers.
//   - The space is deleted and created again while old segments are being deleted.
//     Then they are those of the new log. So read ROOT before each batch and stop
//     if LogID is another one.
//   - A proxy answers with an old copy of ROOT. A Log then trusts an old floor as
//     if it had just read it. Nothing between a Log and the store may cache.
//
// # Lost segments
//
// The store may also lose a segment that nobody truncated. Its number is free then,
// but whoever has read further never comes back to it, so nothing may be written
// there. Each segment names the nonce of the one before it, which shows such a gap:
//
//   - While a commit stores segment n, the Log asks for n+1 at the same time. If
//     that exists and does not continue our segment, there is a gap. It was there
//     before the PUT, so the answer need not wait for the PUT. Without an answer
//     the commit is not done, and if another was faster, its segment is not
//     applied.
//   - Catching up applies a segment only when it knows that the next one continues
//     it or does not exist. So it does not follow a segment written into a gap.
//     Only if the next one is too damaged to say, the segment is applied, and the
//     Log stops at the damaged one.
//   - A segment that is missing before one that exists is looked into at once.
//
// The result is ErrGap, together with ErrOutcomeUnknown if a segment was sent. All
// commits are refused from then on, see ErrGap.
//
// If k segments in a row were lost and there are later ones, a commit sees only the
// last of the k, so up to k-1 commits can be reported as done before it. A listing
// sees any such gap. CatchUp lists the first time, then once an hour, and when more
// than a few segments are new. So call it before the first commit and regularly
// after that. Then such commits can only happen in the hour after the loss.
//
// If the newest segments were lost, there is no later one to show it. Neither a
// commit nor a listing notices, however often: the log just looks shorter, and
// commits go on from its new end and are reported as done. Only a machine that had
// read further can tell, and only once the new segments reach beyond what it knows:
// then it gets ErrForked. If it commits before that, its segment leaves a gap for
// the others. A machine that reported commits as done in a gap also gets ErrForked
// if it meets the real history after a repair. In both cases the state holds
// changes that are not in the log, and must be built again from the log or a
// checkpoint.
//
// Usually a missing segment is taken for the end of the log. That is safe against
// truncation with a ROOT that is new enough, since the floor rises long before a
// segment is deleted.
//
// # Packs that were never logged
//
// A pack may be uploaded days before the segment that announces it, if the
// machine sleeps in between. Garbage collection must therefore not just delete
// a pack it finds in no segment. It first commits one transaction that adds the
// pack and moves it through all states to PackBarred. From then on AddPack is
// refused (ErrPackExists) and the owner uploads again; if the owner was first,
// the transaction of the collector is refused. Barred packs are never forgotten,
// because the owner can come at any time.
//
// # Forgetting
//
// Some of the state only serves the past. Garbage collection (T6-13) removes it
// with records of their own, so that it does not grow forever.
//
// Relocate writes the present places of its chunks into a file, after they were
// moved or, for inline and legacy chunks, put in a pack. The version stays, so
// this conflicts with nobody. ForgetPack then removes a deleted pack and its
// remaps. The records cannot be checked for whether a file still refers to the
// pack: the collector must have relocated every file that did, before it moved
// the pack to PackDeleted. Queued changes that still name the pack are refused
// (ErrPackNotLive) as while it was retiring. For a file with its chunk list in
// pages, Relocate compares only the total size, because the Log does not read
// pages. There the collector must check itself that the new pages list the same
// chunks in the same order.
//
// DropAlias removes the alias of a directory. What comes for it later is not
// lost, but goes to a new folder in the top directory, as for any deleted one.
// So drop aliases only after months.
//
// DropStream removes the floor of a stream. It is refused while the state
// remembers a transaction of the stream. So a machine that slept can still
// submit what it has open, which never landed. Only a copy of a disk could submit
// something from below the floor, and that would land twice. So drop streams only
// months after they ended.
//
// # Partly loaded states
//
// A mount of a million files should not have to load them all, so a State may
// hold only some folders, starting from a checkpoint. It answers with a
// *NotLoadedError where it does not know. These parts must always be complete:
// the position, the packs, remaps, floors, transactions and aliases, and the
// index behind CopyOf, which needs origin, version and inode of each conflict
// copy.
//
// A reader applies every segment without loading anything. The writer has
// checked the records, so ApplySegment leaves out the checks that would need
// something that is not loaded, and still makes all others. The price is that a
// segment of a faulty writer, which a full state refuses, may get past a partial
// one. What happens to an unknown inode goes to Tx.Patch. The record has the
// place of the inode, so that the state can
//
//   - keep the entries of the folders it has loaded right. An unknown file may
//     move into one: then the name is known and the inode is not, and whoever
//     lists the folder has to load it;
//   - keep the index of conflict copies right when a copy is written or removed;
//   - collect one Patch for each inode, or that it is gone.
//
// A writer decides on nothing it has not loaded. If the resolver meets a
// NotLoadedError, the Log builds no segment, has State.(Loader) load what the
// waiting transactions lack, and starts again. All that was loaded has to stay
// until the next Apply. The one exception is a number that this open Log has handed
// out itself (Log.NewIno). It was free then, because it is random, and if a segment
// had used it since, the State would know. The Log forgets such a number once a
// segment uses it, so this holds although a State may unload the inode later. If the
// State jumps to a checkpoint while the Log is open, the Log forgets all of them.
//
// To load a folder from a checkpoint of segment C, not newer than the State's
// position, a State (T6-11)
//
//  1. reads the entries of the folder at C, skips the inodes it knows or knows
//     to be gone, and applies its Patch to each of the others. Some of them may
//     be in another folder by now;
//  2. adds the unknown inodes whose Patch.At is in the folder now. The
//     checkpoint has them at Patch.PlaceAt(C), or under their number; and
//  3. forgets the patches it used, and marks the folder as loaded.
//
// A folder that was made after C has only entries that are known or patched. To
// load an inode by its number, the checkpoint needs a way to find it. That is
// common for directories, whose parents are followed. For files it is rare,
// except after a restart, when it is asked for every file whose creation was still
// waiting; most of these do not exist.
//
// When the State goes over to a newer checkpoint C, it can drop what it knows to
// be gone and the patches whose last change is not after C. All others stay,
// because a Patch holds only absolute values, but can lose the Moves up to C.
// They get longer with every rename until then, so a State that never takes a
// newer checkpoint grows. A checkpoint older than the one the patches began with
// cannot be used.
//
// A State may unload a folder again, except between a Load and the next Apply.
// It marks the folder as not loaded, and then drops the inodes in it that have
// not changed since checkpoint C, with their contents and names. An inode that
// was made or changed in any way after C has to stay, because there is no Patch
// for it any more; so do the inodes known to be gone, the patches, and the index
// of conflict copies. To know this, the State needs the segment of the last
// change with each inode. The changed ones can go once a newer checkpoint has
// them.
//
// # Segment frame, the same in every version
//
// All integers are little-endian. A segment is header | body | checksum.
//
//	0   8  magic "OSFSMLOG"
//	8   2  format version
//	10  1  codec of the body, 0 = none
//	11  1  reserved, zero
//	12  4  body length
//	16  8  seq
//	24  8  creation time, Unix milliseconds by the writer's clock
//	32 16  writer id, random for each Log instance
//	48 16  nonce, random for each segment
//	64 16  nonce of segment seq-1; for segment 1 the log id from ROOT
//	80     body
//	end    SHA-256 of everything before it, 32 bytes
//
// The object is at most 64 MiB. This frame is frozen, so any build can check
// any segment for damage and see who wrote it.
//
// Version 0xffff (SegmentVersionStopper) is reserved, and no future format may use
// it. Such a segment ends the log for good: it takes the next free number, no build
// ever reads it, and so nobody can commit behind it. It is written before a drive
// is removed. Its frame follows the rules above like any other, with the real nonce
// of the segment before it. With another one, a Log that is behind reports ErrGap
// instead of ErrUnsupported.
//
// A reader checks in this order: over 64 MiB is ErrUnsupported; a wrong magic,
// a length that does not add up or a wrong checksum is ErrCorrupt; an unknown
// version, codec or reserved bit is ErrUnsupported. In an intact body of version
// 1, an unknown record type, flag, kind or a value over a limit is
// ErrUnsupported: a newer build wrote it, and the reader must stop there and
// never skip it. Anything else that is wrong is ErrCorrupt.
//
// # Segment body, version 1
//
// At most 16 MiB. uvarint is encoding/binary's, in its shortest form. An id is
// a uvarint index into a table, one for streams and one for packs; the first
// use has the next free index and is followed by the 16 bytes. A str is a
// uvarint length and the bytes. A flag is one byte, 0 or 1.
//
//	uvarint  number of floors, each: stream id | uvarint n
//	then transactions up to the end of the body, at most 65536:
//	  stream id | uvarint n | uvarint number of records | records
//
//	records, each after its type byte:
//	  1 create      dir | str name | u64 inode | u8 type | uvarint mode | u64 mtime
//	                type 1 file: u64 version | flag [u64 origin] | content
//	                type 2 directory: nothing
//	                type 3 symlink: str target
//	  2 write       u64 inode | place | u64 base version | u64 version | u64 mtime | content
//	  3 attributes  u64 inode | place | u8 set (1 mode, 2 mtime) | [uvarint mode] | [u64 mtime]
//	  4 rename      u64 inode | place | dir | str name | flag [u64 replaced inode]
//	  5 remove      u64 inode | place
//	  6 alias       u64 inode | u64 directory
//	  7 pack add    pack id | uvarint size | u8 kind
//	  8 pack state  pack id | u8 state (2 retiring, 3 deleted, 4 barred)
//	  9 remap       pack id, from | ref, to
//	 10 relocate    u64 inode | place | u64 version | content
//	 11 forget pack pack id
//	 12 drop alias  u64 inode
//	 13 drop stream stream id
//	 14 reserved (ADR-023) and unused, always ErrUnsupported
//
//	place    dir | str name: where the inode is before the change; nothing for inode 1
//	dir      flag: 0 = the directory written last (at first inode 1), 1 = another, u64
//	content  u8 0 | uvarint count, at most 32768 | chunks
//	         u8 1 | uvarint file size | uvarint pages, at most 4096 |
//	                for each: ref | uvarint bytes of the file it covers |
//	                uvarint packs | 16 bytes each, sorted
//	chunk    u8 1 | ref                           in a pack
//	         u8 2 | uvarint length | bytes        inline, at most 64 KiB
//	         u8 3 | uvarint length | 32 hash      v1/v2 block spaces/{space}/blocks/{hash}
//	ref      pack id | u8 codec | u8 cipher | uvarint offset | uvarint stored length |
//	         uvarint length | 32 hash
//
// Inline chunks add up to at most 1 MiB and 16384 pieces in a segment. Inode
// and version numbers are 63 random bits; mtime is in nanoseconds. A segment has
// exactly one encoding.
//
// The encoding is binary because half of a small file's record are random bytes
// (hash, inode, version), which text doubles. It takes about 106 bytes for a
// small file. Deflate would save 30 % of that: 0.3 MB for 10000 files, little
// next to the second that any PUT takes. It would also need its own bound
// against hostile input, so version 1 has no compression. The codec byte leaves
// room for it.
//
// A file of more than 32768 chunks (about 32 GiB) does not carry its chunk list.
// SplitPages encodes the list in pages, which the caller stores as chunks of a
// meta pack, and the record has the places of the pages. With each it has the
// number of bytes the page covers, so a read in the middle of the file needs only
// one page. No length is 0 and together they are the size of the file, and
// Page.Decode checks that a page holds what the record says. The record also has
// the ids of all packs the chunks are in, so commits and garbage collection need
// not read the pages.
//
// # ROOT
//
// The object spaces/{space}/v3/ROOT is one line of JSON:
//
//	{"magic":"open-spacefs root","format":1,"sha256":"...","body":{...}}
//
// The checksum is of the format number, a newline and the bytes of body. body
// is Root. An unknown field in it is ErrUnsupported, since a build that rewrote
// ROOT without it would lose it. Each update has a new random nonce, so no two
// versions are equal, and ROOT lists the last 16, so a writer whose answer was
// lost finds out that its update landed even if others built on it.
//
// Format 1<<30 (RootFormatRemoved) is reserved, and no future format may use it. It
// marks a drive that is being removed: no build opens it, updates it or creates
// another ROOT in its place. A Log that is open already sees this only when it
// reads ROOT again, up to RootMaxAge later. Until then only the stopper holds it
// up, and nothing does once that is deleted.
//
// # Newer formats
//
// Every format of ROOT keeps the four outer fields, their order and what the
// checksum covers, and has no fifth one. The whole file, body included, is byte for
// byte what json.Marshal writes: no space or newline outside of strings, and in
// strings <, >, & and the characters U+2028 and U+2029 only as \u003c and so on.
// Builds in use take anything else for damage, and the user would read that the
// drive is broken instead of that ospacefs has to be updated. So what is new goes
// into the body, and nothing but json.Marshal may write it.
//
// So every build can tell a newer ROOT from a damaged one, and all that a newer
// build needs to stop the older ones is a higher number. A build that meets one
// returns ErrUnsupported from every call, whatever the body says. It writes no
// segment and no ROOT, deletes nothing, and keeps the transactions that are not in
// the log yet: they can still be committed by a build that knows the format.
//
// Where a Log is open already, this takes until it reads ROOT again. No commit is
// reported as done unless ROOT was read less than RootMaxAge before the segment
// was stored, by the local clocks and by the server's. So if ROOT got a higher
// format at the server's time T,
//
//   - no commit is reported as done that was stored at T+RootMaxAge or later,
//   - and a listing made at T+2*RootMaxAge has every segment that was ever reported
//     as done, unless the store lost it. The second RootMaxAge is for requests that
//     were under way and for servers whose clocks differ a little.
//
// The repair of a log that nobody can read further (T6-D7) rests on this: it
// raises the format, waits, and then has the log to itself. What counts for the
// wait is the oldest build in use. So RootMaxAge may become less in a later build,
// but never more, and the repair must go on waiting for the 10 minutes of this one.
// The builds from before this rule trust a ROOT for an hour: while one of them may
// be in use, the wait is two hours. That is also what MayTruncate and the importer
// wait, whatever RootMaxAge is.
//
// A segment can still be added later, by a machine that was paused between its
// look at ROOT and its PUT. That one is not reported as done. If the server does
// not send its time, see "Log truncation" for what is left: a repair must then not
// begin.
//
// # Costs
//
// A commit without competition is one PUT and, at the same time, one GET, however
// many transactions are in it. A lost race adds one of each and a few GETs. HasNew
// is one HEAD. All calls together read ROOT every 10 minutes, which is up to 4,320
// GETs a month; sending a pending segment again adds nothing to that.
//
// CatchUp asks for the next segment, then for the next 2, then for the next 4, and
// stops at the first that does not exist. Without news that is one GET, and one
// new segment costs 3. Only after 7 is the rest listed, with one LIST per 1000
// segments, and read with one GET for each. A GET is better than a HEAD here: it
// costs the same, and brings the segment if there is one. The first CatchUp, and
// then one each hour, starts with the LIST to notice a gap. While a gap is known,
// or a segment cannot be read, a CatchUp costs at most 3 GETs.
//
// On Cloudflare R2 a LIST or PUT is a class A request, of which 1 million a month
// are free for all machines together, a GET or HEAD is class B with 10 million.
// Polling with CatchUp every 2 seconds is 1.3 million class B and 720 class A
// requests a month, every 5 seconds 520,000 and 720, every 30 seconds 91,000 and
// 720. So whoever polls (T6-16) should do it
//
//   - every 2 seconds while files were used in the last 60 seconds,
//   - every 5 seconds after a few hours of constant use,
//   - every 30 seconds otherwise, and at once when the use begins again or the
//     machine wakes up,
//   - and after an error less and less often, down to once in a few minutes.
//
// Writers that compete leave each other gaps, see turns. These depend on how long
// the last requests took, and none is longer than 10 seconds.
package metalog
