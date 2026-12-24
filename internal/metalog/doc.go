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
//	edit              edit                  second content becomes "name (conflict host date)" beside the file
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
// Inode.Origin and AliasRecord exist for this and work after a restart too.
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
//     in the old order, with its old ID and Resubmit set, before new ones;
//  4. store the outcome (landed or refused) durably, and only then call
//     Settled for the stream up to the oldest N that is still open, or with the
//     highest number once an old stream has nothing open.
//
// The state remembers the IDs that landed, with their segment, until Settled
// marks them; the marks travel in the log as Floors, so all states agree. This
// memory is part of the namespace state, and so of a checkpoint. A resubmitted
// transaction that had landed returns Result.Duplicate.
//
// A stream must not be used by two processes. Copying a disk is safe, because
// both copies resubmit the same requests and then start new streams.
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
// # Log truncation
//
// Once a checkpoint covers them, old segments are deleted. A writer that slept
// could then create a segment that existed before, and nobody would ever read
// it. The rule against that has two sides.
//
// Whoever truncates (T6-11, T6-13) must
//
//  1. raise ROOT.LogFloor first and keep the segments below it for at least
//     TruncateGrace (48 h, by the server's clock) after that,
//  2. never raise it above Checkpoint.Seq, so that the log is never empty, and
//  3. delete by listing from the start of the log up to the floor, as there may
//     be a stray segment of a sleeper.
//
// A Log never uses a segment, its own just written one included, unless it has
// read ROOT less than RootMaxAge (1 h) before that moment and the segment is at
// or above the floor. Otherwise it reads ROOT again first. As the segment was
// then written or read before any deletion could begin, it is the first one of
// its number. Time is measured by every clock that may notice sleep, and a wall
// clock that went back counts as old. If the segment is below the floor, the
// result is ErrNeedCheckpoint; for a PUT that succeeded, also
// ErrOutcomeUnknown, because the segment may have been real and covered by the
// checkpoint. Loading the checkpoint and submitting the same TxnID settles it.
//
// Two checks catch what is left. Each segment names the nonce of the one before
// it, so a state never continues on another history (ErrForked). And a listing
// that does not start with the next segment is an error (ErrNeedCheckpoint or
// ErrGap), never an end of the log.
//
// # Packs that were never logged
//
// A pack may be uploaded days before the segment that announces it, if the
// machine sleeps in between. Garbage collection must therefore not just delete
// a pack it finds in no segment. It first commits one transaction that adds the
// pack and moves it to PackDeleted. From then on AddPack is refused
// (ErrPackExists) and the owner uploads again; if the owner was first, the
// transaction of the collector is refused.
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
//	  2 write       u64 inode | u64 base version | u64 version | u64 mtime | content
//	  3 attributes  u64 inode | u8 set (1 mode, 2 mtime) | [uvarint mode] | [u64 mtime]
//	  4 rename      u64 inode | dir | str name | flag [u64 replaced inode]
//	  5 remove      u64 inode
//	  6 alias       u64 inode | u64 directory
//	  7 pack add    pack id | uvarint size | u8 kind
//	  8 pack state  pack id | u8 state (2 retiring, 3 deleted)
//	  9 remap       pack id, from | ref, to
//
//	dir      flag: 0 = the directory written last (at first inode 1), 1 = another, u64
//	content  u8 0 | uvarint count, at most 32768 | chunks
//	         u8 1 | uvarint file size | uvarint pages, at most 4096 | ref each |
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
// meta pack, and the record has the places of the pages. It also has the ids of
// all packs the chunks are in, so commits and garbage collection need not read
// the pages.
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
// # Costs
//
// A commit without competition is one PUT, however many transactions are in it.
// A lost race adds one PUT and a few GETs. HasNew is one HEAD, CatchUp one LIST
// per 1000 segments and one GET for each. All of them read ROOT once an hour.
package metalog
