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
// anew, Seqs start over at 1 under a new ID. Callers that remember which records are committed
// must therefore remember them as (ID, Seq), or they would skip new records.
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
// All integers are little-endian; checksums are CRC-32C.
//
//	lock             flock'ed for as long as the log is open
//	synced           highest LSN known durable; a hint, never required
//	{id:016x}.wal    segment: header, then frames back to back. The header is 64
//	                 bytes, plus 24 for each gap in the segment numbers: it lists
//	                 the older segments that had been deleted.
//	{id:016x}.rel    release marks of that segment: a 64-byte header, then 32
//	                 bytes per mark, at least 4 KiB in all. It outlives its
//	                 segment until the header of a newer one explains the gap.
//
// A frame is an 80-byte header followed by the payload. Each frame has a
// physical number (LSN), consecutive within a segment, besides its Seq; the two
// differ only for relocated copies.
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
package wal
