// Package collector finds the packs of a drive that nobody needs any more (T6-13).
//
// So far it only looks: Sweep reads the drive and says what it would do. It sends no
// write of any kind, not even for a lease, as any write would close the way back to
// v1/v2 (see internal/importer).
//
// # What is garbage
//
//	unused    live in the log, but no file uses it
//	dead      retiring in the log, and no file uses it. This is final, see below
//	given up  deleted or barred in the log, but the object is still there
//	dropped   an earlier checkpoint had its pages in it
//	unnamed   neither the log nor the checkpoint knows it: a crash or a slow upload
//
// # Why it is safe
//
// Content may only refer to live packs, and the log checks that against the exact
// state a commit lands on. A pack never becomes live again. So a pack that is
// retiring and in no content can never be used again, whoever does what, and however
// late. All waiting begins after that. It is for those who still read what was there
// before: open files, machines that sleep or are offline.
//
// # What counts as a use
//
// A pack is in use if any content in the checkpoint that ROOT names refers to it, or
// any content in any record after that, whether it was replaced since or not. So no
// old content has to be looked up, a record that does not fit still counts, and what
// a repair of the log would start from is always complete. The price is that a pack
// stays until the checkpoint after its last use.
//
// If a pack in use has remaps, all packs they lead to are in use too.
//
// The chunk lists of long files are read and compared with Content.PagePacks. That
// field was made by the machine that wrote the file, and nobody else has checked it.
//
// # Order of reading
//
// First the checkpoint, then the listing of all packs, then the log to its end. An
// upload stores a pack before it commits it. So a pack that the listing has and the
// log does not was not committed at the time of the listing.
//
// In the end, also after an error, ROOT once more: it has to have the same checkpoint.
// Else the sweep starts again. It may have taken weeks if the machine slept, and a
// writer that was paused may have published packs that were in no list until then.
// This can also happen right after a sweep, so whoever bars a pack has to look again.
//
// # When there is no plan
//
// If anything cannot be read to its end, is damaged, does not fit or is of an unknown
// format, or if the time is not certain, Sweep returns an error, and the memory of
// earlier sweeps stays as it was. That only delays.
//
// A plan may only be carried out if the machine's own Log has confirmed the end of the
// log that Sweep has read. Without it there is something to look at, but Plan.Steps and
// Memory.Save return an error.
//
// # Memory
//
// How long something has been garbage is kept in a local file. A machine that has
// lost it, or finds another log id or an earlier time than before, starts to count
// again. It stays valid while another machine holds the lease.
//
// All waits are constants of this package. None follows from the time that a Log
// trusts ROOT, or from any other package.
package collector
