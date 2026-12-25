// Package drive puts the parts of storage v3 (ADR-020 to ADR-023) together: it
// opens one space and offers file operations on it. It knows nothing of FUSE; a
// front end such as internal/vfs/fusefs translates requests into calls.
//
// # Parts
//
//	wal         changes that are saved here and not uploaded yet
//	Namespace   the local copy of the committed names and attributes, an nsdb.DB
//	            or something that loads what it lacks
//	metalog     the shared log. Its State is the Namespace, seen through a wrapper
//	            that learns of every segment (state.go)
//	ingest      takes changes, uploads them
//	readpath    reads committed content, with the chunk cache
//
// The first four belong together and are called the engine here. If one of them
// breaks, all four are closed and opened again, while the Drive, its open files
// and the front end stay. The read path stays too: content never changes.
//
// # Life cycle
//
// Open starts in this order: chunk cache, read path, write log, namespace, metadata
// log with CatchUp, and then ingest. Nothing special is needed after a crash. The
// write log has what was saved, and ingest goes on with it.
//
// Open does not make a space (metalog.CreateRoot). Whoever does has to write the
// fence against old programs first (fence.Write).
//
// If the store cannot be reached and the namespace has caught up once, the drive
// opens all the same, with what is known here. If not even the checkpoint of the
// namespace could be read, the local database is opened alone (engine.bare), and
// all is opened again when the store answers. The first Open needs the network.
//
// Close refuses new calls, uploads what is pending until its context ends, at most
// for Config.FlushLimit, and closes all parts in the opposite order. If something is
// not uploaded by then it says so, with ErrNotUploaded. That is no loss: it is in the
// write log, and the next Open uploads it. If Close comes during a repair, nobody
// knows what is pending, and it says so too.
//
// # Nothing is sent to a drive that was not looked at
//
// While the store was away, the space can have been deleted and made again, changed
// by a newer build, or imported once more. So an engine starts closed: packs
// wait in gate, and commits in ownLog. connect opens it, once, after all of this:
//
//  1. the log has caught up
//  2. it is the log that the local state is from (the file log-id, and the
//     namespace)
//  3. Config.Admit agrees
//  4. the log has caught up once more, as Admit may write to it
//
// Only then is the mark removed that says that the drive was never shown
// (newMark). So one that was refused does not open without a network next time.
// Whether another one does, as long as Admit could not be asked, is for
// Config.Offline to say.
//
// If the answer is no, the drive is held: it can be read, nothing is sent, the write
// log stays, and it is asked again from time to time. At the start Open fails with a
// StartError instead, which has a text for the user, except that a drive of a newer
// format is shown if its names are known here. That one takes changes, too: they
// are uploaded after the update. ROOT is read before a local database is given up,
// since a log that does not fit may be one of these cases.
//
// A drive that is already mounted learns it when the log reads ROOT again
// (metalog.RootMaxAge). Until then packs may go up, but no commit fits another log.
//
// Config.Dir has a number for its format. A build refuses a folder that it does not
// know, and changes nothing in it.
//
// # Goroutines
//
//	poll    asks for new segments: every 2 s in use, 5 s after hours of that, 30 s
//	        when idle, at once when use begins again or the machine woke up, and
//	        after errors less and less often. It also looks whether the upload has
//	        stopped, and starts repairs.
//	keeper  follows what became of changes: see "What is touched"
//	maintain  makes checkpoints when Config.Policy says so, takes over newer ones of
//	        others, and checks the whole local database once a day
//	repair  only while the engine is being replaced
//
// Ingest, the log, the read path and the cache have their own.
//
// # Locks
//
// In this order; no lock is taken while one further down is held:
//
//	engine    a reference that each call holds while it uses the engine. A repair
//	          waits until all are given back. It is never awaited with another lock
//	names     one Remove or Rename at a time, as both may have to keep the content
//	          of an open file
//	file.mu   one per open file. Shared: read a source, write. Exclusive: change the
//	          source, see "Open files"
//	(ingest and the namespace have locks of their own here)
//	d.mu      the tables of this package. Held for a few map accesses, never during a
//	          call of another package. Ingest calls onLanded with its own lock held,
//	          and that takes this one, so a call of ingest here could hang
//
// The network is awaited with file.mu only where ingest waits for room in the write
// log, which is bounded by FullWait. Reads take what they need under the lock, and
// fetch without it and without the engine.
//
// When a change of ours has become a conflict copy, the copy is in the namespace a moment
// before ingest knows of it. A first change of the copy by another program, or an open for
// writing, waits for ingest then (ingest.LandingError), or there would be two pending
// contents of one file. This is awaited in engine.load, where only the engine is held:
// other calls go on, for the same file as well. It mostly takes milliseconds. It ends after
// landWait with ErrLanding (EBUSY), at an interrupt, a repair and Close. Then nothing was
// done, and the same call works later. The limit is only reached offline, in two cases: the
// network goes away just between two segments of one commit, or there is none after a
// repair, and the first program still has the file open. A machine that is alone never
// waits, as it takes a conflict: what lands without one has the number that the open file
// has.
//
// A page of a mapped file does not wait, as the kernel does not send it again if it is
// refused. Then the copy has two pending contents, and can become two files: one with what
// the first program has written since, and one with the page. The page can have older bytes
// around those that its program has changed. Calls that wait for the same copy go on with
// the page (ingest.WithoutWait).
//
// # Numbers
//
// The log knows an inode by a number that can change for the one who has it open:
// if an edit became a conflict copy, the open file goes on with the copy, and the
// old number is the file of the other machine. A kernel cannot follow that. So
// callers see an ID. It is the number in the log, unless that is taken by something
// that the caller still knows under it; then it is a random one. An ID stays with
// its file as long as the caller holds a reference (Lookup, Create, ... give one,
// Forget takes it back) or a Handle.
//
// Ingest can also give a new file another number before it lands, and a new folder
// can be merged with one of the same name. It says so (onNumber), and the ID moves to
// the new number. For a folder all names in it are reported as changed then.
//
// A file never has two IDs, as what programs have seen of it must be known in one place.
// So before a name is given out that leads to a conflict copy, the open file that has
// become the copy is brought there (come), and the name gets its ID. Seldom somebody is
// faster: the copy, or something new that got another number, was looked up just before.
// Then the ID that was looked up is retired: each call with it or its handles fails with
// ErrStale, and the next Lookup finds the other one. What was written through it stays.
// Only a call that waited for the outcome meanwhile, see "Locks", is still done, with the
// file that is left (heir).
// This needs a second machine, or a state folder that was copied.
//
// A folder can have two IDs for a while. Both work, and nothing about them may be cached
// (Attr.Cache).
//
// # What is touched
//
// Names and attributes come from the namespace, as it answers in microseconds and
// without waiting for anybody. But changes that are not in the log yet are only
// known to ingest. So the Drive remembers what it has changed: places (folder and
// name) and inodes. For these it asks ingest first. An entry is made before the
// change, and goes away when ingest has nothing pending for it any more and the
// namespace agrees. A change that begins while this is being checked keeps it. The
// keeper checks this every 0.25 to 5 s. For a closed file it makes no difference if that
// is late: ingest says that it has nothing, and the namespace is asked.
//
// After a restart it is not known what is pending in the write log. Until ingest
// has nothing pending for the first time, everything counts as touched.
//
// A listing is made of what ingest.Overlay says and of the namespace, in this order:
// a change that lands in between is then in both, and not in neither. The same goes
// for touched inodes. Listings go on after a name, so an entry that is there all the
// time comes once, whatever happens to the others. Overlay is asked once for a listing,
// when it begins (Listing): what it had then can only have come into the namespace since.
// Names that are changed here meanwhile are added.
//
// # Open files
//
// All handles of a file have the same content, because a kernel has one page cache
// for it. It comes from one of three sources:
//
//	committed  a version in the log, through a readpath.File of each handle. If a
//	           newer version arrives, the handles go over to it, as with NFS
//	local      an ingest.File, from the first write on, or if something is pending
//	           from before. It gives data and gaps, and the gaps are read from the
//	           committed content below. Changes of other machines do not show here;
//	           ours become a conflict copy
//	kept       the file was removed or replaced here while it is open. Its content is
//	           kept until the last handle is closed: the version in the log, and what
//	           was local in an unnamed temporary file. Writes go there too. Nothing of
//	           it is uploaded
//
// Once all changes are in the log, the keeper closes the ingest.File and the handles
// are back at "committed", a few seconds later. So a program that keeps a file open
// for days sees what others write, and its next write builds on that instead of making
// a copy each time.
//
// # Writing over what was not seen
//
// A program reads a file, another machine saves a new version, and the program, which
// has not noticed, writes a part of what it read. In the new version that part can
// be somewhere else. So the write is based on the version that was read, and becomes
// a conflict copy (ingest.OpenBase). The program goes on with the copy, and so do
// all who have the file open here.
//
// What was read is known per file, not per handle: a kernel answers most reads from
// one cache for all, so the drive cannot see who has read. It is the version that
// was given out last, or was there when a handle that can read was opened, as the
// kernel may still have that. So if one program here has read the new version,
// another one that has not writes into it, as between two programs on any computer.
//
// What was read can also be ours and not be in the log yet. Then the version it becomes
// counts, and if that is a conflict copy, the file goes on there. Ingest tells which
// version and which number that is, before anybody can hear that the change is not
// pending any more (onLanded). So it is known even if the ingest.File was closed early,
// as by a repair, and if the log was not followed but a checkpoint was loaded.
//
// Where the content of a file is and which version of it has to be found out together,
// as a change can land in between. Only file.look does that, for everybody.
//
// Not based on what was read are writes at the end by handles that append, those by
// handles that cannot read, and a truncate by name. They mean the file as it is. A page
// of a mapped file is always based on it, also if it comes through a handle that cannot
// read (Handle.WriteBack).
//
// To open a file counts as reading it, also if there is no network to read it with.
//
// If such a change went into a version that another program here has not seen, and that
// one writes too, before it is in the log, it gets ErrStale: there is only one pending
// content for each file.
//
// If another machine removes a file that is open here, reading goes on. A write
// fails with ErrStale, because it would be lost without anybody noticing.
//
// A handle for appending writes at the end of the file as it is now, even if the
// kernel had not heard of the last change. The kernel says where it believes the end to
// be, not that it is an append, and a program can switch appending off for an open
// file. So a write only goes to the end if it is for a place where the file may end for
// all the kernel knows: the sizes that it was told since the last write here
// (node.maybeEnd). As long as nobody else changes the file that is one place, the end.
//
// # What the front end has to forget
//
// A kernel caches names, attributes, content and that a name does not exist. The
// Drive says what changed, by Config.OnChange:
//
//   - for each record of a segment that is not the outcome of something touched
//     here: the names, folders and inodes in it;
//   - when ingest reports a conflict or a refusal: the inode and all places where a
//     touched change had put it or taken it from;
//   - when the last pending change of an inode has landed, or its ingest.File is
//     closed: its attributes, if they are not the ones that were given out last;
//   - when an ID moves to another number: the inode, and for a folder all names;
//   - after the engine was replaced: everything known.
//
// It is called after the change is visible to calls of this package, and Version
// grows before that. So whoever reads Version, asks something, and finds Version
// unchanged, has an answer that is either new, or for which OnChange is still to
// come. OnChange must not wait for anything. How fusefs makes sure that nothing old
// stays in the kernel, and that this cannot deadlock, is in its doc.
//
// # Errors
//
// Classify maps every error to what has to be done about it, Errno to what a program
// sees:
//
//	Answer   the caller gets it: no such file, not empty, no space, ...
//	Retry    may work later: network, a canceled request
//	Reopen   the engine has to be opened again: a failed disk sync, a writer id that
//	         somebody else uses, or a part that is closed because of a repair
//	Reload   the namespace is behind the truncated log: load the checkpoint. With a
//	         namespace that cannot, this is Stop
//	Rebuild  the local database is wrong: condemn it, start from empty
//	Stop     the log is at fault, or needs a newer build. Nothing may be skipped
//
// A call that meets one of the middle ones starts the repair, waits for it for up to
// RepairWait, and is made again. This is safe, because each of these errors comes
// before a change is taken. If a rebuild leads to the same error again, it is Stop.
//
// After Stop, changes fail with ErrHalted (EROFS). What was known can be read, and
// what was saved stays in the write log. The poll still looks from time to time, and
// goes on if the cause has gone, as with a segment that is back.
//
// Without a network, everything known is there, saving goes on until the write log
// is full (then ENOSPC, after a wait), and reading what is not cached fails with EIO
// after ReadTimeout at the latest.
//
// An interrupt ends a read, and the wait for room. It never ends a change half way.
//
// A checkpoint that cannot be made is no reason to stop anybody from working. It is
// tried again later, or, if the reason lasts, no more until the next Open
// (Status.NoCheckpoints). Changes are safe in the log without it. Only if ROOT or the
// checkpoint is of a newer format the drive is held, until the next Open.
//
// A change that can never be uploaded is parked, or was set aside by ingest when it
// opened the write log. Status.Parked names it, with its path. Flush and Close
// return an error then. SaveParked writes what is there of the file to a local folder,
// and DiscardParked gives it up.
//
// # Limits
//
//   - Folders have no time of change in the log. The Drive sets it when it sees an
//     entry change, but keeps that in memory: after a restart it is again the time
//     the folder was made.
//   - There is one time per file: ctime and atime are mtime. The owner is whoever
//     mounted it. There are no hard links, extended attributes or special files.
//   - Removing a file that is open copies what is pending of it to a temporary file,
//     which takes as long as the disk does.
//   - What is known about each inode that the kernel knows takes about 150 bytes.
//   - The end of a file that is still being written goes up with each commit, and
//     again when more has been written. A slow copy so uploads up to 16 MiB a second
//     more than the file has, seldom more than one or two. The chunks that remain do
//     not depend on it.
//   - If a part of the write log cannot be read any more, a write to a file that was
//     open and had pending changes there can become a conflict copy, though nobody
//     else has changed it.
//   - A program that writes over what it has read gets ErrStale while an append or
//     truncate here to a newer version of the file is not in the log yet.
//   - A program that opens a file for appending, switches that off (F_SETFL), and
//     writes exactly where the file ended before another machine made it longer,
//     writes at the end instead. One that opens a file without, and switches it on,
//     appends where the kernel believes the end to be.
//   - A program that has mapped a file (mmap) which becomes a conflict copy, and whose ID
//     is retired then, see "Numbers", loses what it writes to the mapping after that.
//     msync says so, but not a program that never calls it and has closed the file.
//   - If a new conflict copy has been changed by a third machine already when it is seen
//     here, ingest does not recognize it as ours, and two programs that write to it can
//     get two copies. The same goes after a restart, if the file is not open. Nothing is
//     lost.
//   - Two machines that use one database file at the same time, as with SQLite, get
//     conflict copies. There are no locks between machines.
//   - A folder without a log-id, of a build before this one, whose database is lost
//     too, takes the log it finds for its own.
package drive
