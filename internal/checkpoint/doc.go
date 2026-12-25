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
//	Recovery           what to do about an error
//	Policy             when to write one (policy.go)
//	PlanTruncate       what may be deleted from the log (truncate.go)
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
// is merged into the first. These numbers, and the leaf size of 32 KiB, are the
// choice of a writer and not part of the format.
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
//	top   id of the log | u64 segment | nonce of the segment | u64 time (Unix ms) |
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
// Keys ascend and have at most 512 bytes. The first key of a list shares nothing. A
// map names packs in the order in which its leaves use them first. Counts of rows
// are of what is in the pages; that of a table is what is left when the second run
// has hidden its part. A ref has room for compression and encryption of pages: a
// build that does not know them says ErrUnsupported.
//
// The digest of a table is the sum of the SHA-256 of all rows it has, as 256-bit
// little-endian numbers without the carry out of the top. The hash of a row is that
// of u8 table | u32 length of the key | key | value. A writer keeps it up to date by
// changed rows only. Whoever reads a whole table can check that merging runs and
// reusing pages has lost nothing. For table 2 it is zero, because the hash of a
// content is in the entry. metalog.Digest is not in the format, since it may change
// between builds; this digest covers the same.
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
// it: it loads what was missing and applies the segment again. The one check it
// leaves out is whether the number of a new inode is taken. Two entries with the same
// number would show later, as a wrong count.
//
// If it has a DB it runs nsdb's Check, and then compares each inode and each global
// row that changed since the last checkpoint. The fold and the database got to
// their state by different ways, so a mistake in one of them is found, and
// ErrMismatch says so. Nothing is published then.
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
// over to the new one within a day, see State.Advance. A pack in the second list may
// be deleted when the pack in its last field is older than 48 hours by the server's
// clock (or does not exist any more, as then it is much older): that is when a
// checkpoint first did without it. Entries stay in the list; the list is cut at
// 20,000. What falls out, and packs of writers that crashed, are found by a listing:
// meta packs that nobody names and that are older than 48 hours. Write gives up
// after 6 hours, but a machine may sleep between its last look at the clock and the
// swap. So before such packs are deleted, ROOT has to be changed, by renewing the
// lease for example, and after that the lists read once more. Any swap based on an
// older ROOT fails then.
//
// If a pack is gone all the same, reads say ErrGone. State then looks for a newer
// checkpoint and loads from that.
package checkpoint
