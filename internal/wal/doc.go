// Package wal is the shared local write-ahead log (ADR-020 §11). A file write
// or metadata operation is safe once it is in this log, long before its upload
// finishes.
//
// # Durability contract
//
//   - Append returns once the record is in the OS page cache. It then survives
//     a daemon crash or kill -9, but not power loss or a kernel crash.
//   - Sync returns once every record appended before the call is on stable
//     storage. Concurrent callers share one disk sync.
//   - After any failed sync the log is failed for good: Append and Sync return
//     ErrSyncFailed until the log is reopened. Reads and Release keep working so
//     pending data can still be uploaded. Reopening rewrites every byte that was
//     not proven durable, because the kernel may have marked those pages clean
//     without storing them.
//   - Release is remembered across a daemon crash. After power loss a released
//     record may be replayed again; it is recognisable by its Seq. Callers must
//     therefore skip replayed records whose Seq they know to be committed.
//
// # Sequence numbers
//
// Seq gives all records one total order, equal to the order in which appends
// were written. It strictly increases but is not dense, and is never reused,
// not even when unsynced records are lost in a power failure. A record keeps
// its Seq when it is relocated, and replay is ordered by Seq rather than by
// position, so moving an old record never moves it past a newer one.
//
// A Seq has a meaning only within one log. If the directory is lost and created
// anew, Seqs start over at 1 under a new ID. Callers that remember which records
// are committed must therefore remember them as (ID, Seq), or they would skip
// new records.
//
// For the same reason a log directory must never be copied, cloned with its
// machine, or restored from a backup or snapshot, and then be opened: the copy
// has the same ID and hands out the same Seqs for different records. A restored
// directory would also replay records that were released since. The log cannot
// detect this; delete the directory instead, which gives a new ID.
//
// # Reclaiming space
//
// Disk space is freed one whole segment at a time, once every record in it is
// released. A few long-lived records can hold old segments; Compact (or
// Relocate) moves them to the tail. The ordering rule, enforced internally, is:
//
//  1. append the copy, 2. sync it, 3. mark the old copy moved,
//  4. only then may the old segment be deleted.
//
// A crash between any two steps leaves one or two intact copies with the same
// Seq, and Open keeps exactly one. A record released while it is being moved
// stays released.
//
// The log does not compact by itself. A caller that keeps records live for a
// long time must call Compact, or appends may block at the disk cap while most
// of the log is dead space.
//
// On a full disk space can still be reclaimed where files are overwritten in
// place (ext4, xfs). On copy-on-write filesystems (btrfs, APFS) deleting a
// segment first needs a new block for its mark. If there is none, Release and
// waiting appends return ENOSPC until something else frees space; if the
// filesystem reports it only at the sync, the log fails until it is reopened.
// No records are lost either way.
//
// # Files
//
// All integers are little-endian and unsigned unless noted; checksums are
// CRC-32C. Fields marked 0 must be zero.
//
//	lock             empty; flock'ed for as long as the log is open
//	synced           highest LSN known durable; a hint, never required
//	{id:016x}.wal    segment: header, then frames back to back
//	{id:016x}.rel    release marks of that segment: header, then 32-byte slots
//	*.tmp            unfinished; removed by Open
//
// Segment IDs count up from 1. Each frame has a physical number (LSN), starting
// at 1 and consecutive within a segment, besides its Seq; the two differ only
// for relocated copies.
//
// Header of .wal and .rel, 64+24n bytes:
//
//	 0  8  magic: "OSPWAL01" or "OSPREL01"
//	 8  4  checksum of everything after it
//	12  4  version: 1
//	16  8  log ID, not 0
//	24  8  segment ID
//	32  8  LSN of the first frame
//	40  8  last LSN of the previous segment, 0 for the first
//	48  8  oldest segment that still existed at creation (itself, if none)
//	56  4  n, the number of gaps; 0 in a .rel file
//	60  4  0
//	then per gap, ascending: a run of older segments, after the oldest one, that
//	had already been deleted
//	 0  8  first missing segment ID
//	 8  8  number of missing segments, at least 1
//	16  8  last LSN of the segment before the gap, or 0 if unknown
//
// Frame, 80 bytes followed by the payload, without padding:
//
//	 0  4  magic: "WREC"
//	 4  4  checksum of the rest of the frame header
//	 8  8  LSN
//	16  8  Seq
//	24  8  highest LSN known durable when this was written
//	32  4  payload length
//	36  4  checksum of the payload
//	40  2  Header.Type
//	42  6  0
//	48 16  Header.File
//	64  8  Header.Offset, signed
//	72  8  log ID
//
// Slot of a .rel file, 32 bytes. The first one is only for kind 3; unused slots
// are all zero. The file is created with 4096 bytes and grows as needed. It
// outlives its segment until the header of a newer one explains the gap.
//
//	 0  4  checksum of the rest of the slot
//	 4  4  kind: 1 released, 2 moved (a relocated copy replaces this one),
//	       3 the whole segment is dead
//	 8  8  first Seq (0 for kind 3)
//	16  8  number of consecutive Seqs (0 for kind 3)
//	24  8  segment ID
//
// The synced file, 32 bytes:
//
//	 0  8  magic: "OSPSYN01"
//	 8  4  checksum of everything after it
//	12  4  version: 1
//	16  8  log ID
//	24  8  LSN
//
// A segment is fully synced before its successor is created, so only the newest
// one can legitimately end in a torn record. Open truncates that tail unless
// something proves the damaged record had been synced (the synced file, or a
// later frame recording how far the log was synced when it was written); that,
// and damage or a missing file anywhere else, is reported as a *CorruptError
// and nothing is modified. Files that are intact but have an unknown version or
// a reserved field set give ErrUnsupported instead: a newer build wrote them.
//
// Damage to records that had not been synced looks the same as a torn write, so
// there everything from the bad record on is dropped; Stats.TornBytes says how
// much.
//
// # Damage
//
// One damaged record of which the loss would matter keeps the whole log from
// being opened. OpenSalvage reads such a log without changing it, finds every
// intact record, and says what is lost and which records may already have been
// released. Rewrite puts the chosen ones into a new log, and Replace puts that in
// the place of the old one. Salvage describes the steps for a program that does
// this.
//
// A record reported as live is intact and has no sign of a release. That is not
// proof, because release marks can be lost without a trace:
//
//   - A .rel file was cut off at a multiple of 32 bytes, at 4096 or beyond.
//   - Its last marks were overwritten with zeros, back to some multiple of 32.
//   - The file, or its last block, is an older version of itself: a write was
//     lost, or the file was restored from elsewhere. That includes a power loss
//     shortly after a Release, whose marks are not synced.
//
// In all these cases the file looks as if the records had never been released.
// Replaying one of them can put old data over newer data. So before live records
// are used, those known to be committed must be left out, and if the metadata
// cannot tell whether newer data was committed since, the user has to be asked.
// Marks lost in any other way are noticed, and the records concerned unknown.
//
// Marks do not name their log. If a .rel file consists of blocks from two logs,
// the header decides, and records can be taken for released that are not.
//
// Salvage has one more limit. If both files of a segment have lost their header,
// and the end of the segment before is not known either, a block that was written
// to the wrong place in it can hide intact records that follow. They are then
// reported as missing.
package wal
