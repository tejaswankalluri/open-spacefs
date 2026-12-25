// Package fusefs mounts a drive.Drive with FUSE. All rules about files are in
// package drive; this one translates requests, and keeps the caches of the kernel
// right. It runs on Linux and compiles for darwin.
//
// # What the kernel caches
//
// Names, that a name does not exist, attributes, content and the targets of
// symlinks. All of it for as long as it is right: with a file system over a slow
// store that is the difference between a build that works and one that does not.
//
// Not listings. The kernel makes one copy out of what all who read a folder get,
// matched by position, and asks one handle for what comes after a position that
// another one got. Our positions belong to a handle.
//
// # Changes made through the kernel
//
// Nobody tells the kernel about those, as it made them. So an answer must not say
// how things were before one that has already returned, or the kernel would believe
// that for as long as the answer allows: an append goes to the old end, a name leads
// to the file that was replaced. Two things make sure of it:
//
//   - Everything in an answer is read after its request came. A listing takes many
//     requests, and nothing read for one is used for the next.
//   - A change can still overtake an answer on its way. For attributes the kernel sees
//     that by a counter that it notes before it asks, and ignores them. Names cannot
//     change meanwhile: it holds the lock of the folder while it reads the folder or
//     looks a name up for the first time.
//
// Two answers are not covered by the counter. The attributes in the one to a create
// are always taken. That is right for a new file; for one that is there the answer is
// ESTALE, after which the kernel looks the name up instead (FS.sendBack). And before
// Linux 6.15, attributes in a listing are taken if the inode was dropped from memory
// meanwhile, as the counter is gone with it. There listings come without
// (checksLateListings). An inode that is looked up again has the same gap there, for
// which nothing can be done here. TestLateAnswer holds answers back to check all this with the
// kernel it runs on.
//
// # Writes
//
// The kernel sends the pages of a mapped file through any handle that can write, also
// one for appending. A page belongs where it was, an append at the end, wherever that
// is by now. The process number tells them apart (writesHavePid). Where there is none,
// as for a program in a PID namespace that is not below ours, a write counts as a page:
// an append then goes to the end only if the kernel knows the newest size.
//
// # How it is told about changes
//
// The Drive calls FS.Changed for each change that did not go through this kernel.
// That only puts it into a queue. One goroutine, the notifier, takes from the queue
// and tells the kernel.
//
// This cannot deadlock. The kernel may keep a notification waiting until a request
// about the same inode is answered: it needs the lock of a folder, or of a page that
// is being read or written back. But no request ever waits for the notifier: it holds
// no lock while it talks to the kernel, the queue has no limit (it holds each thing
// once), and every request has a goroutine of its own. ServeOps ends the notifier
// before it returns, because the library stops to serve it then.
//
// And it cannot miss a change. An old answer could reach the kernel after the
// notification that it is old:
//
//   - The request may have read the old state just before the change. So each handler
//     takes Drive.Version before it asks. If that is another one when it answers, the
//     answer says that it must not be cached.
//   - The version may change after that, while the answer is on its way. For attributes
//     and content the kernel itself takes care: it ignores attributes that were asked
//     for before an invalidation, and an invalidation waits for the pages that are
//     being read. For names it does not. So the notifier sends everything a second
//     time after resend, when such an answer has long arrived.
//   - Content is filled over several requests. So it is kept only if nobody else has
//     changed the file since, which is checked each time it is opened (Drive.Seq).
//
// A notification that fails is sent again, unless the kernel does not know the thing.
// Should all of this fail, names and attributes expire after TTL. That also makes
// sure that the Drive hears about it when files are used that are cached completely:
// it asks for changes more often then.
//
// # Interrupts
//
// A signal must not break a program that did not expect it: many do not handle EINTR
// from stat. And runtimes send signals to their own threads all the time. So an
// interrupt only counts after a second, which ends what waits for the network, but
// lets everything else finish.
//
// # What is not there
//
//	hard links, device files, sockets, FIFOs  EPERM
//	extended attributes, ACLs                 EOPNOTSUPP
//	chown to anybody but the owner            EPERM
//	fallocate                                 EOPNOTSUPP; posix_fallocate writes zeros
//	RENAME_NOREPLACE, RENAME_EXCHANGE         EINVAL, or EEXIST if the new name is known
//	setting atime, ctime                      ignored; both are mtime
//
// Locks (flock, fcntl) work between programs of this machine, not between machines.
// The number of free bytes is made up.
//
// What a program has written is in the write log, but only after fsync, or some
// megabytes more, is it sure to survive a power loss. sync does that as well, for the
// disk that the log is on. syncfs on the mount does not: the kernel does not pass it on,
// and reports no error. It only begins to send the changed pages of mapped files, and may
// return before they are here. An error of these comes with the next syncfs.
//
// # Who else looks
//
// Programs of the desktop see a new mount and look into it. The trash service of GNOME
// (gvfsd-trash) watches the top folder, and asks for each name that is made there, so
// the kernel can know a file again that no program of the user has touched since.
//
// # Programs that use their own mount
//
// The process that serves a mount should not use files there. A garbage collection
// waits for each thread of which the Go runtime does not know that it is waiting. If
// such a thread waits for the kernel, and the kernel for us, that is for ever:
//
//   - a page fault in a mapped file;
//   - starting a program while a file of the mount is open: the new process closes its
//     copies of the files, and asks us about that, before our thread goes on;
//   - the first open of a file after mounting, which refusePoll takes care of.
//
// Such a process can not be killed any more either. What ends it is writing 1 to abort in
// /sys/fs/fuse/connections/<minor number of the device>.
//
// Other processes are not concerned, whatever they do.
package fusefs
