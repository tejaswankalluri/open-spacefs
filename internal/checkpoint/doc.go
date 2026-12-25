// Package checkpoint stores the whole namespace of a space as pages in the
// bucket, and loads it from there: all of the global parts at mount time, folders
// when they are used (ADR-020 to ADR-023). It is storage v3; nothing uses it yet.
//
// A wrong checkpoint would lose files for everybody once the log before it is
// deleted. So all that is here follows three rules: what is read was checked
// against a hash that leads back to ROOT; what is not certain is an error and
// never an empty folder; and a checkpoint is made from the last one and the log,
// and compared with the local state, before ROOT names it.
//
// # Parts
//
//	Write              makes a checkpoint and publishes it (write.go, fold.go)
//	Reader             reads one (reader.go)
//	State, Open, Mount a local state that loads what it lacks (state.go, mount.go)
//	Recovery, Examine  what to do about an error
//	Policy             when to write one (policy.go)
//	Truncator          deletes what it has replaced from the log (truncate.go)
//
// # Shape
//
// A checkpoint is a tree of immutable pages, three levels deep:
//
//	ROOT -> top page -> map pages -> leaf pages
//
// Pages are chunks in meta packs (package pack). A page names those below it by
// pack, place, length and SHA-256, and ROOT names the top page in the same way. So
// whoever has ROOT can tell every damaged, swapped or foreign page. A page that
// did not change is named again by the next checkpoint, wherever it is.
//
// The leaves hold ten tables, sorted by key as bytes. All that metalog.Tx stores is
// in one of them. BE is big-endian, all else is little-endian. A uvarint is in its
// shortest form.
//
//	    table     key                              value
//	 1  entries   BE u64 parent | name             u64 inode | u8 type | uvarint mode | u64 mtime | rest
//	 2  contents  BE u64 parent | BE u64 inode |   part of a long content
//	              BE u16 part
//	 3  inodes    BE u64 inode                     BE u64 parent | name
//	 4  aliases   BE u64 inode                     u64 inode it stands for
//	 5  copies    BE u64 origin | BE u64 version   u64 inode of the conflict copy
//	 6  packs     pack id                          uvarint size | u8 kind | u8 state
//	 7  remaps    pack id | chunk hash             id of the new pack | ref
//	 8  streams   stream id                        uvarint floor
//	 9  txns      stream id | BE u64 last n        uvarint last - first | uvarint segment
//	10  payload   BE u64 inode                     uvarint bytes that the file carries itself
//
//	rest  type 1 file: u64 version | u8 flags | [u64 origin, flag 1] | uvarint size |
//	          content, or with flag 2: uvarint length | SHA-256 of the content
//	      The flags are bits with the values 1 and 2; both may be set. Others are 0.
//	      type 2 folder: nothing
//	      type 3 symlink: target
//
// A content is the result of metalog.AppendContent. One of up to 512 bytes is in
// the entry, which goes for files of up to about eight chunks. A longer one is in
// table 2, cut in parts of 1 MiB. The top folder is the entry with parent 0 and an
// empty name.
//
// So a folder is a range of table 1, next to each other, and long chunk lists do
// not make it longer. Table 3 answers where an inode is and whether there is one at
// all, with one page. Table 10 follows from the contents; it is there so that a
// writer finds the files whose payload it can fold into packs.
//
// Tables 4 to 9 are always loaded as a whole. Only packs, streams and copies grow
// with a space, by about 60 bytes each, and the log checks every commit against
// them.
//
// # Two runs
//
// Inode numbers and pack ids are random. A thousand changes hit a thousand pages of
// table 3, which would then be written anew as a whole each time: 30 MB for a
// million files. So each table has two runs of leaves. A row in the second one hides
// that with the same key in the first; one without a value says that the key is
// gone. Changes that are close together go into the first run, scattered ones into
// the second, until that is larger than 1 MiB and a sixteenth of the first. Then it
// is merged into the first. Pages that are not stored yet are changed in place, however
// scattered the changes are. Table 2 is also merged once more than 1 MiB and a sixteenth
// of its first run is hidden, by an estimate from the number of rows: a short marker
// there may hide the content of a small file. These numbers, and the leaf size of
// 32 KiB, are the choice of a writer and not part of the format.
//
// # Pages
//
// A page has at most 4 MiB. Header, 16 bytes:
//
//	 0  8  magic "OSFSPAGE"
//	 8  2  version = 1
//	10  1  kind: 1 top, 2 map, 3 leaf
//	11  1  table, 0 in a top page
//	12  1  run, 0 or 1; 0 in a top page
//	13  3  reserved, zero
//
//	leaf  uvarint count | count times: key | uvarint length | value
//	map   uvarint count | count times: pack id
//	      uvarint count | count times: key of the first row | uvarint rows |
//	                      uvarint index of the pack | ref
//	top   id of the log | u64 segment | nonce of the segment | u64 time it was made
//	      (Unix ms, by the clock of the writer, so it may be wrong; Policy uses it) |
//	      id of the writer | u8 number of tables = 10
//	      for each table: u8 table | uvarint rows | digest (32 bytes) | for each run:
//	          uvarint count | count times: key of the first row | uvarint leaves |
//	                          uvarint rows | pack id | ref
//	      uvarint count | count times: pack id | uvarint size | uvarint bytes in use
//	      uvarint count | count times: pack id | uvarint size | uvarint segment | pack id
//
//	key   uvarint bytes shared with the key before it in the list | uvarint more | those
//	ref   u8 codec = 0 | u8 cipher = 0 | uvarint offset | uvarint stored length |
//	      uvarint length | SHA-256
//
// Keys ascend and have at most 512 bytes. The first key of a list shares nothing. All
// keys of a page together, with what they share written out for each, have at most 4
// MiB (4,194,304 bytes); in a top page this goes for all of its lists together. A
// writer stays below, and a reader refuses a page above, which would take up far more
// memory than its size suggests. A map names packs in the order in which its leaves
// use them first. Counts of rows are of what is in the pages; that of a table is what
// is left when the second run has hidden its part. A ref has room for compression and
// encryption of pages: a build that does not know them says ErrUnsupported.
//
// The digest of a table is the sum of the SHA-256 of all rows it has, as 256-bit
// little-endian numbers without the carry out of the top. The hash of a row is that
// of u8 table | u32 length of the key, little-endian | key | value. A writer keeps it
// up to date by changed rows only. Whoever reads a whole table can check that merging
// runs and reusing pages has lost nothing. For table 2 it is zero, because the hash
// of a content is in the entry. metalog.Digest is not in the format, since it may
// change between builds; this digest covers the same.
//
// The first list of packs in a top page has all packs with pages in use, sorted,
// but not the pack of the top page itself. The second one has the packs that
// earlier checkpoints had used, oldest first: the segment of the first checkpoint
// without the pack, and the pack with the top page of that checkpoint.
//
// Later versions: a change that an old build must not miss gets a new page version.
// The rule for a reader is to refuse what it does not know: a version, a reserved
// bit, a flag, another number of tables.
//
// # Hot part
//
// A writer puts the pages in this order into packs: contents, entries, inodes,
// tables 4 to 10, maps, top page. Open reads the last MiB before the top page with
// it. In one round trip that has all maps, for up to one or two million files, and
// often the global tables. If the maps take more, unchanged ones are used again.
// Therefore where a map page ends depends on the hashes of the leaves in it.
//
// # Who writes one, and from what
//
// Write reads the last checkpoint and the segments after it, and nothing local. It
// loads only the pages that the segments change. So any machine can write one,
// whatever it has loaded, also when a single machine uses the drive and never opens
// most of it. The other choice, writing from the local database, would need all
// folders, and would make its errors permanent.
//
// metalog.ApplySegment leaves out checks for what is not loaded. Write does not let
// it: it loads what was missing and applies the segment again. So it takes exactly
// the segments that a full state takes. Whether the number of a new inode is taken is
// looked up in table 3 as well, but once for all inodes that are brought into pages
// together, since each number may cost a page. This matters because a machine that
// has not loaded the first inode of that number takes the second one, and a
// checkpoint with both would hide the first from everybody.
//
// That lookup is always done. It could only be left out if a local database had
// taken all segments since the last checkpoint while it was complete. It is not
// enough that it is complete now: one that took a second inode of a number while it
// was partly loaded skips the first one later, when it loads that folder. nsdb does
// not say since when it has been complete, and the lookup is cheap.
//
// If it has a DB, Write compares each inode and each global row that changed since
// the last checkpoint. The fold and the database got to their state by different
// ways, so a mistake in one of them is found, and ErrMismatch says so. Nothing is
// published then. What the database holds besides that does not get into the
// checkpoint, so its full Check is not needed for it. State.Checkpoint runs that
// before the first checkpoint of a process and then once a day, and State.Examine
// before a database is given up; nsdb does so itself after an unclean stop.
//
// If a segment itself is at fault, Write says ErrBadLog, and names both places if a
// number is used twice. The local database has no part in that, so it is kept. The
// mount goes on without checkpoints until the log is repaired (T6-D7).
//
// Policy says when. Several machines may well start at the same time, so it makes
// all but the one that wrote last wait for a while; but nothing depends on it.
//
// # Crashes and other writers
//
// The order is: read ROOT; read pages and segments; store the packs and read each
// back; open the new checkpoint as a stranger would; replace ROOT by compare-and-swap.
//
//   - Before the last step nobody knows of the new packs. A crash leaves some that
//     no one uses, see below. A late PUT of one writes the same bytes again.
//   - The last step happens or does not. If its outcome is unknown, both are fine.
//   - Of two writers one gets ErrRootChanged. If only the lease or the floor
//     changed, it tries again with that ROOT. If the checkpoint changed it gives up:
//     the packs it wants to use again may be on the list of dropped ones.
//   - Pages that it uses again cannot be deleted under it: they belong to the
//     checkpoint of the ROOT it read, and once that is replaced, its own swap fails.
//   - Segments that it read cannot be others of the same number. That could only be
//     after the floor passed them, for which ROOT has to name a newer checkpoint.
//   - A writer that slept until others had deleted what it was reading gets
//     ErrSuperseded. So does one whose space was deleted and made again.
//
// # Sleep during a mount
//
// A machine can sleep for days between any two requests. So Mount passes nothing on
// as new that is not: the Log reads ROOT itself, after everything that was fetched
// ahead. A segment from before that is still the right one if it is not below the
// floor of that ROOT, because the floor never goes back and nothing above it is ever
// deleted. Pages have a hash and cannot be old. If something was deleted under Open or
// Mount, ROOT has changed, and they start again from there.
//
// # Loading
//
// State puts nsdb and a Reader together. nsdb knows what it has; for all else it
// says ErrNotLoaded, and State gets it: inodes by table 3 and 1, folders by a range
// of tables 1 and 2. A folder counts as loaded only when all its entries were given
// and none of them, nor any that moved there since, is missing.
//
// All reads of one load come from one checkpoint. When State goes over to a newer
// one (Advance), loads that are under way fail in nsdb.Fill and start again.
//
// # Payload in the log
//
// Small files are first stored inside log segments. With WriteOptions.Commit, Write
// puts their payload into a data pack, and commits AddPack and Relocate through the
// log before it goes on, so all machines agree on the places. Payload that could
// not be moved stays in table 1 or 2, and is tried again next time. Nothing depends
// on a segment that way.
//
// # Old packs (for T6-13)
//
// The packs of a checkpoint are not in the pack list of the log. So the collector
// must not take a pack that the log does not know for garbage, unless it has read
// the top page of the current checkpoint. In use are:
//
//   - the pack of the top page, by ROOT, and the first list in the top page;
//   - all that the log lists, which goes for pages of chunk lists too.
//
// A machine may still read the last checkpoint after it was replaced. It has to go
// over to the new one within a day, see State.Advance. The packs it needs stay for at
// least 48 hours, by the server's clock, from the moment ROOT was replaced by the
// first checkpoint without them. That checkpoint is in the pack named in the last
// field of the entry, but the time of that pack is not the moment: it was stored
// before ROOT was, usually seconds, at most 6 hours by the clocks of the writer, and
// any time if that machine slept just before the swap. So the collector counts from
// a time at which ROOT is known to have had that checkpoint or a later one: from
// StoredRoot.Written, or At, of the oldest such ROOT that it has read. It keeps that
// time with the lease, or counts anew after its start. Sleep of the collector does no
// harm, as the server's clock goes on. A reader that slept for longer finds packs
// gone. It gets ErrGone and goes over then; that costs time and no data.
//
// The next writers drop an entry from the list once its pack does not exist, and not
// before, however old it is. They look at the oldest 8, and further if all of these
// are gone. The list is cut at 20,000. What falls out, and packs of writers that
// crashed, are found by a listing: meta packs that nobody names. Such a pack may
// only go if two sweeps at least 48 hours apart, by the server's clock, have both
// found it unnamed. Its own age is not enough: it may be old and have been in use
// until a moment ago, if it fell out of the list, or if a store said by mistake that
// it does not exist. A sweep that did not see all lists does not count.
//
// Write gives up after 6 hours, but a machine may sleep between its last look at the
// clock and the swap. So before such packs are deleted, ROOT has to be changed, by
// renewing the lease for example, and after that the lists read once more. Any swap
// based on an older ROOT fails then.
//
// Write may then try again from the new ROOT. A virtual machine that was paused
// doesn't notice, as all its clocks stood still, so Write also compares the server's
// time in the two ROOTs. If more than 6 hours are between them, or if the server does
// not say its time, it starts again with new packs.
//
// If a pack is gone all the same, reads say ErrGone. State then looks for a newer
// checkpoint and loads from that.
//
// # Old segments
//
// Truncator raises LogFloor to the checkpoint, after it has read all of that, and
// deletes the segments below at least 48 hours later. These count from LogFloorAt,
// which is the server's time in the answer for ROOT just before the update. That
// update may land much later, if the machine sleeps in between. So the floor must
// also be known to have been in ROOT for two hours, by the time ROOT was stored:
// every Log reads ROOT again within one. See StoredRoot.MayTruncate. If the server
// does not send its time, or the local clock is more than 15 minutes off, nothing is
// deleted.
//
// With Truncator.Keep the floor stays lower, so that a segment is that old when it goes.
// Package collector runs it, under its lease.
//
// # A space that is deleted and made again
//
// The new one has another log id, but the same keys for its segments and ROOT. The
// log id is in ROOT, in the top page, and in the first segment in the place of the
// nonce before it. So nobody takes the one for the other: State and Write notice it,
// and Truncator compares it at least once a minute while it deletes. What nothing
// here can stop is a single request that was sent for the old space and arrives in
// the new one: a DELETE of a segment, or a PUT of one in a place that is still free.
// If a DELETE does that while its machine sleeps, or if the space is made again
// within that minute, segments of the new space can be lost. So whoever deletes a space
// should not let its name be used again right away, or rather never.
package checkpoint
