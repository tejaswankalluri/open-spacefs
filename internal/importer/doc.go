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
// An import refuses a drive that something else has written to (ErrForeign),
// because it could not tell such files from outdated ones of its own.
//
// # Old clients
//
// Changes made by an old client before the last two listings are picked up.
// Changes made after them are in the old drive only, and no check can rule them
// out: unmount the drive on every machine before the import and do not mount it
// with an old version again.
//
// The new drive needs the old blocks. These can disappear in three ways:
//
//   - A running old client deletes or overwrites a file, and collects the blocks
//     that no manifest mentions any more.
//   - An old client starts, and its sweep deletes unmentioned blocks. As long as
//     all manifests are there, the imported blocks are all mentioned.
//   - Somebody deletes objects by hand. If the manifests go first, the next old
//     client that starts deletes all blocks.
//
// Against the first two there is FenceKey, an object that makes old clients
// refuse the drive and stop deleting blocks. A client that is running may still
// use a list of manifests that is up to 30 seconds old, so the fence must be at
// least that old before the import begins, or the clients must be stopped. New
// garbage collection must not delete old blocks while manifests are left, and must
// delete the fence last of all.
//
// # Requests
//
// A drive costs one class B request per manifest, and one class A request per
// thousand manifests and per thousand blocks, twice, plus one per 4 MiB of log.
// 100,000 small files take about 410 class A and 100,000 class B requests, or
// 0.04 % and 1 % of what R2 gives for free each month.
package importer
