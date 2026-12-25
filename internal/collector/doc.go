// Package collector finds what nobody needs any more on a drive, and deletes it (T6-13).
//
// Sweep only looks: it reads the drive and says for each pack what could be done. A
// Collector calls it once a day, keeps the waits in a file, and does what the plan says if
// Order.Act is set. Without that it writes nothing to the bucket, but for an alarm.
//
// # The steps
//
//	unused    two sweeps, 20 hours apart, then retiring in the log
//	dead      after the wait it is given up: deleted in the log
//	unnamed   after 14 days it is entered in the log and given up there at once
//	given up  the object is deleted when a checkpoint in ROOT has it as given up
//	dropped   the object is deleted 48 hours after the checkpoint was replaced
//	segments  below the checkpoint are deleted when they are as old as the wait
//
// The wait is 14 days, or 7 if the drive is too full, or 48 hours if a person says so.
// Before each step ROOT is at most a minute old, the lease is that of this machine, and
// there is no alarm. A pack that was given up and is in use again raises an alarm, which
// stops all machines until a person clears it.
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
// # Packs that are half empty
//
// Files that were uploaded together share packs. If most of them are deleted, a pack
// stays for those that are left. A Collector that may act copies these chunks to a new
// pack and changes the places in the files, see compact.go. The old pack is retiring
// then, and goes the way of all others. The remaps that this leaves stay for ever: 170
// bytes for each chunk that has moved in the database of every machine, and 95 in the
// checkpoint, which a new machine reads completely. ForgetPack could end that.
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
// log that Sweep has read. Without it there is something to look at, but Plan.Steps
// returns an error, and a Collector does not keep the memory.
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
