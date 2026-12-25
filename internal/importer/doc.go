// Package importer brings a drive of storage v1 or v2 into storage v3.
//
// It reads the manifests of the old drive and creates the same tree in the log
// of the new one (package metalog). File data is neither copied nor downloaded:
// the new files refer to the old blocks as legacy chunks. Nothing outside
// spaces/{space}/v3/ is ever written or deleted, so the old drive stays usable
// until its owner decides otherwise. The one exception is the fence, which GoBack
// deletes last of all.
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
// # Something else writes to the new drive
//
// If the first segment of the log is not that of an import, the drive was in use
// before (ErrInUse). It may hold the only copy of files, so an import does nothing,
// and nobody may delete it. If an import has begun and something else writes before
// it is finished, the import stops with ErrForeign. It looks for that before each
// transaction and before the finish, and it never removes an inode that no import
// has made. Ready keeps everybody from mounting an unfinished drive, so this needs a
// broken program. CopyOut saves what was written, and GoBack removes the drive after
// its caller has confirmed exactly which changes are given up.
//
// # Going back
//
// GoBack is the only way to return to the old client, and to a second import. Just
// deleting the fence would leave a new drive that says it is finished, while the old
// one goes on and deletes blocks. GoBack works in this order:
//
//  1. It reads every segment of the log. Each transaction must be of an import,
//     which its stream shows. ROOT must be as it was made, and there must be no
//     uploaded data that the log does not mention.
//  2. It puts a stopper at the next free place of the log: a segment of a format
//     that no client knows. If something else gets that place first, it starts
//     again. So nothing was written before the stopper that GoBack has not seen, and
//     nothing can be confirmed after it, not even by a client that has the drive
//     open.
//  3. It replaces the ROOT it has seen by a tombstone, also of an unknown format. The
//     decision is final now. Nobody can open the drive or make a new ROOT.
//  4. It deletes everything else below v3/, the segments in their order. A client
//     that had read the old ROOT finds a gap in the log, the stopper, or an empty
//     drive, which Ready refuses, and never a shorter drive.
//  5. It deletes ROOT, and when nothing is left below v3/, the fence.
//
// After a crash the next call continues: before step 3 it starts again, and later it
// only deletes. Between steps 2 and 5 Import returns ErrGoingBack. Two calls at once
// do not disturb each other: the later one writes its own tombstone and waits until
// the last requests of the other one have ended. If step 1 finds an obstacle after a
// stopper was set, ROOT is changed so that no call can bury it, and the stopper is
// removed.
//
// What the bucket cannot show is a computer that has mounted the new drive but not
// written to it, or has changes that it could not send yet. It may even write after
// GoBack is done, since it trusts its ROOT for up to an hour. Such a write is never
// taken for part of a drive: the next import finds it and returns ErrDebris, and
// GoBack refuses to delete it. One that arrives while GoBack deletes is deleted, as
// it can never be read. A late write of an interrupted import is debris, too, which
// GoBack removes. So everything must be stopped first, and the way back is open only
// until the first computer mounts the new drive.
//
// The new drive can have files that the old one has lost: an import keeps what an
// earlier run had brought if manifests are damaged now. GoBack says which these are
// (ErrOnlyCopy) and goes on only after its caller has confirmed exactly that.
//
// If the old drive has become empty after an import had begun, the import keeps
// what it has and reports Emptied. Accepting that finishes the drive with the files
// imported so far. GoBack refuses with ErrOldEmpty, because the new drive has the
// only list of them.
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
// between the last look and the finish, or the machine sleeps during that look, the
// import looks again. A sleep during the last write cannot be ruled out but is in the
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
//   - The way back, GoBack, is open only as long as nobody has used the new drive.
//     Afterwards the old garbage collection would destroy blocks that the new drive
//     still uses.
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
// If a new drive is in use without an import, and there are files of old clients in
// the space, Ready returns ErrOldFiles with their number, and an import returns
// ErrInUse. Either an old client saved files there later, or somebody used an old
// drive with a new version without importing it. The new drive has everything that
// was ever in it and none of its data is in blocks/, so it may be mounted after a
// warning. To rescue the files: remove the fence if there is one, mount the space
// with the old client on one machine, copy the files to a local folder, delete them
// from the old drive, stop the old client, write the fence, and copy them into the
// new drive. GoBack refuses here, so this is the one case in which the fence is
// removed without it, and only for such a drive that no import has made. Creating
// new spaces with the fence prevents all this.
//
// # What is not checked
//
// An import checks that every block is there and has the right size, not what is
// in it, also for files that are kept from an earlier run. To know more it would
// have to download the drive. Verify with a sample does so for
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
