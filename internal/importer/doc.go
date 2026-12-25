// Package importer brings a drive of storage v1 or v2 into storage v3.
//
// It reads the manifests of the old drive and creates the same tree in the log
// of the new one (package metalog). File data is neither copied nor downloaded:
// the new files refer to the old blocks as legacy chunks. Nothing outside
// spaces/{space}/v3/ is ever written or deleted, so the old drive stays usable
// until its owner decides otherwise.
//
// # What is imported
//
// The old format knows files with a path, a size, a modification time in seconds
// and a list of blocks. Folders exist only as parts of paths. Modes are not
// stored; the old client shows 0644 and 0755, and folders as old as the newest
// file below them. This is what the new drive gets. Symlinks, empty folders,
// and times that an old machine kept only locally are not in the bucket, nor is
// anything that an old machine has not uploaded yet.
//
// Both ways of cutting files into blocks, fixed (v1) and by content (v2), store
// the hash and length of each block, which is all that a legacy chunk needs.
//
// # Order
//
// A run lists the manifests, reads them, and then lists the blocks. The old client
// stores blocks before the manifest that needs them, so a block that is missing
// in the later listing is really missing. It then compares the tree with the new
// drive, writes the differences, and lists manifests and blocks once more. If
// anything changed in between, it starts another round, which reads only what
// changed. Only then, and only if there are no problems or exactly those that the
// caller accepted, it records that the import is finished.
//
// # Finished or not
//
// All of that is in the log, in the same order as the tree itself. The
// transaction {Stream, 1} begins the import and creates the guard, a symlink
// GuardName in the top folder. {Stream, 2} removes it and thereby finishes the
// import. StatusOf looks for these two transactions, and Ready must be asked
// before a drive is mounted. They must never be forgotten: do not call Settled
// for Stream, and carry it over into every checkpoint.
//
// # Crashes and several imports
//
// The guard is also a lock. A run that finds one replaces it with its own, in one
// transaction. Every other transaction begins with a change of the guard that its
// run created. If that guard is gone, metalog refuses the transaction as a whole.
// So:
//
//   - A run can stop anywhere. The next one takes over the guard, compares, and
//     writes only what is missing. There is no other record of progress that
//     could be wrong.
//   - A write of a dead or sleeping run that arrives late has no effect after the
//     takeover. Before it, it is work that the next run finds done.
//   - Of two runs at the same time the one that took over last goes on. The other
//     ends with ErrSuperseded. Neither can write after the finish, when the files
//     belong to the users of the drive.
//   - Each run uses new random inode numbers and a new transaction stream. A
//     transaction is never built a second time by another run, so no inode
//     appears under two transactions, and since a run compares with the state
//     under its own guard, no file is created twice.
//   - A crash between the upload of a block list and the transaction that
//     announces it leaves a pack that no log mentions. Garbage collection removes
//     such packs.
//
// # Starting over
//
// An import refuses a drive that something else has written to (ErrForeign). It
// looks for that before each transaction and before the finish, and it never
// removes an inode that no import has made. Ready keeps everybody from
// mounting an unfinished drive, so this needs a broken program. The way out, which
// is also the way to a second import after going back to the old client:
//
//  1. Stop every program that uses the space, old and new, and wait five minutes
//     for requests that may still be under way.
//  2. Verify lists what is only in the new drive. If any of it is of value, copy it
//     elsewhere, from a read-only mount.
//  3. Delete all objects below metalog.Prefix(space), "spaces/{space}/v3/", and
//     nothing else. The old drive is outside of it and stays as it is.
//  4. Import again.
//
// Never do this with a finished drive that was in use: the files changed since the
// import exist only there.
//
// If the old drive has become empty after an import had begun, the import keeps
// what it has and reports Emptied. Accepting that finishes the drive with the files
// imported so far. If the files were deleted on purpose, start over instead: with
// nothing left to import, step 3 leaves an empty space.
//
// # Several files of one path
//
// The old client shows the one whose manifest was written last, and of several
// written at the same time the one with the last key. That one is imported, and
// the others are problems. If the newest one is damaged or lacks blocks, the next
// good one is imported, and the problem of the newest one says that this is an
// older version and which one (Problem.Imported). ProblemsID covers which version
// was chosen, so nothing outdated is accepted unseen.
//
// # Old clients
//
// Changes made by an old client before the last two listings are picked up.
// Changes made after them are in the old drive only. If more than a minute passes
// between the last look and the finish, because the machine slept, the import
// looks again. A sleep during the last write cannot be ruled out but is in the
// report (WarnLate).
//
// The new drive needs the old blocks. An old client deletes blocks that no
// manifest mentions, by its own list of manifests, and it does not look again
// before it deletes. That list is as old as the time it took to list and read all
// manifests, eight at a time, which is many minutes for a large drive, plus 30
// seconds. A block that was unused then and is part of an imported file now is
// lost. The same happens to the blocks of a file that is deleted or overwritten
// with an old client later. Therefore:
//
//   - Before the import, every old client must have unmounted the drive and its
//     process must be stopped, on every machine. No check can prove this, since an
//     old client that only reads or lists leaves no trace in the bucket. The
//     report says when the old drive was written to within the last hour, and
//     lists what changed during the import.
//   - FenceKey is a second line of defence, against old clients that are started
//     later. It does nothing about one that is running already.
//   - The way back, deleting the fence and using the old client again, is open only
//     as long as nobody has used the new drive. Afterwards the old garbage
//     collection would destroy blocks that the new drive still uses.
//   - Nobody deletes anything below files/ or blocks/ by hand. If the manifests go
//     first, the next old client that starts deletes all blocks.
//
// New garbage collection must not delete old blocks while manifests are left, and
// must delete the fence last of all.
//
// Checklist says the same for the owner of the drive.
//
// # Old files beside a new drive
//
// If a space began with storage v3 and an old client mounted it and saved a file,
// Ready returns ErrOldFiles, and an import returns ErrForeign. The new drive has
// everything that was ever in it and none of its data is in blocks/, so it may be
// mounted after a warning. To rescue the files: delete the fence if there is one,
// mount the space with the old client on one machine, copy the files to a local
// folder, delete them from the old drive, stop the old client, write the fence, and
// copy them into the new drive. Creating new spaces with the fence prevents all
// this.
//
// # What is not checked
//
// An import checks that every block is there and has the right size, not what is
// in it. That would mean to download the drive. Verify with a sample does so for
// some files, and is recommended after every import. Afterwards the new drive
// checks the hash of each block it reads.
//
// # Requests
//
// A drive costs one class B request per manifest, and one class A request per
// thousand manifests and per thousand blocks, twice, plus one per 4 MiB of log and
// about ten others.
// 100,000 small files take about 410 class A and 100,000 class B requests, or
// 0.04 % and 1 % of what R2 gives for free each month.
package importer
