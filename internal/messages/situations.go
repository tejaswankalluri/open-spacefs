package messages

import (
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/tejaswankalluri/open-spacefs/internal/collector"
	"github.com/tejaswankalluri/open-spacefs/internal/fence"
	"github.com/tejaswankalluri/open-spacefs/internal/maybe"
	"github.com/tejaswankalluri/open-spacefs/internal/metalog"
	"github.com/tejaswankalluri/open-spacefs/internal/spaces"
)

// This file has the texts for what is no error of a package.

// DaemonDied is for a daemon that has ended while it was starting. The last line of
// its log may say why.
func DaemonDied(drive, last string) *Error {
	m := Message{
		Code: "daemon-died",
		Text: fmt.Sprintf("%q could not be mounted: ospacefsd has stopped while it was starting.", drive),
		Next: "Look for the reason in: ospacefs logs " + drive, Detail: last,
	}
	if last != "" {
		m.Text += " Its last message: " + last
	}
	return &Error{m}
}

// StillRunning is for a daemon that was told to stop and did not. If it was never ready,
// nobody can have saved anything with it, so there is a way out.
func StillRunning(drive string, pid int, wasReady bool) *Error {
	m := Message{
		Code: "still-running",
		Text: fmt.Sprintf("The ospacefsd of %q was told to stop, but it is still running (process %d). It was not killed, as it may be saving changes.", drive, pid),
		Next: "Wait a few minutes. Then look at: ospacefs logs " + drive,
	}
	if !wasReady {
		m.Text = fmt.Sprintf("The ospacefsd of %q was told to stop, but it is still running (process %d).", drive, pid)
		m.Next = wayOut(drive, pid)
	}
	return &Error{m}
}

func wayOut(drive string, pid int) string {
	return fmt.Sprintf("Look whether anything new comes into its log: ospacefs logs %s. If there is nothing for some minutes, end it: kill -9 %d", drive, pid)
}

// NotReady is for a drive with a daemon that is running but has not mounted it yet.
func NotReady(drive string, pid int) *Error {
	return &Error{Message{
		Code: "not-ready",
		Text: fmt.Sprintf("An ospacefsd is already running for %q (process %d), but it has not mounted the drive yet.", drive, pid),
		Next: fmt.Sprintf("If it has just been started, wait. Otherwise stop it: ospacefs unmount %s", drive),
	}}
}

// StartTimeout is for a daemon that did not get ready in time. It was told to stop, and
// did.
func StartTimeout(drive string) *Error {
	return &Error{Message{
		Code: "start-timeout",
		Text: fmt.Sprintf("%q could not be mounted: ospacefsd did not get ready in time. It was stopped.", drive),
		Next: "Look for the reason in: ospacefs logs " + drive,
	}}
}

// StartNotStopped is for a mount that failed or was given up, and whose daemon was told
// to stop and did not.
func StartNotStopped(drive string, pid int, reason error) *Error {
	return &Error{Message{
		Code: "start-not-stopped",
		Text: fmt.Sprintf("%q was not mounted. Its ospacefsd was told to stop, but it is still running (process %d).", drive, pid),
		Next: wayOut(drive, pid), Detail: reason.Error(),
	}}
}

// OtherVersion is the answer to a request that this daemon does not understand.
func OtherVersion(drive string) *Error {
	return &Error{Message{
		Code: "other-version",
		Text: fmt.Sprintf("%q was mounted by another version of ospacefs, which does not know this command. It did nothing.", drive),
		Next: fmt.Sprintf("Unmount it: ospacefs unmount %s. Then mount it again and repeat the command.", drive),
	}}
}

// NoDrive is for a mount of a name that is not in the bucket.
func NoDrive(drive, bucket string) *Error {
	return &Error{Message{
		Code: "no-drive",
		Text: fmt.Sprintf("There is no drive with the name %q in the bucket %q.", drive, bucket),
		Next: fmt.Sprintf("To make it, run: ospacefs create %s. To see which names there are: ospacefs spaces list", drive),
	}}
}

// CleanupStopped is for an alarm of the collector.
func CleanupStopped(drive string, since time.Time, id string) Message {
	return Message{
		Code: "cleanup-stopped",
		Text: fmt.Sprintf("Since %s nothing is deleted from the bucket any more, on any computer. Data that nobody needed was suddenly in use again. That is a mistake in ospacefs or in the drive. Nothing was deleted because of it.", since.Local().Format("2 Jan 15:04")),
		Next: fmt.Sprintf("Please report it, with the log: ospacefs logs %s. Only when it is clear what has happened, allow it again: ospacefs cleanup %s --clear-alarm %s", drive, drive, id),
	}
}

// News is for what the collector has to tell once.
func News(drive, kind, text, id string) Message {
	return Message{
		Code: strings.ReplaceAll(kind, " ", "-"), Text: text,
		Next: fmt.Sprintf("When you have read this: ospacefs cleanup %s --seen %s", drive, id),
	}
}

// OtherNews is for an ID that is none.
func OtherNews(drive string) *Error {
	return &Error{Message{
		Code: "other-news",
		Text: "There is no such message. Nothing was done.",
		Next: "Look at: ospacefs status " + drive,
	}}
}

// OtherAlarm is for an alarm that is not there, or not any more.
func OtherAlarm(drive string) *Error {
	return &Error{Message{
		Code: "other-alarm",
		Text: "There is no such alarm. Nothing was done.",
		Next: "Look at: ospacefs status " + drive,
	}}
}

// CleanupUnmounted is for a command that only the daemon can do.
func CleanupUnmounted(drive string) *Error {
	return &Error{Message{
		Code: "cleanup-unmounted",
		Text: fmt.Sprintf("%q is not mounted on this computer. Only while it is mounted here, this computer deletes anything of it from the bucket.", drive),
		Next: fmt.Sprintf("Mount it: ospacefs mount %s. Then run the same command again.", drive),
	}}
}

// NotNow is for a drive that was mounted or unmounted in the middle of a command.
func NotNow(drive string) *Error {
	return &Error{Message{
		Code: "not-now",
		Text: fmt.Sprintf("%q is just being mounted or unmounted. Nothing was changed.", drive),
		Next: "Try again in a moment.",
	}}
}

// CleanupOff is for a command that deletes something while that is switched off.
func CleanupOff(drive string) *Error {
	return &Error{Message{
		Code: "cleanup-off",
		Text: fmt.Sprintf("The cleanup of %q is switched off. Nothing was deleted.", drive),
		Next: fmt.Sprintf("To switch it on: ospacefs cleanup %s --on", drive),
	}}
}

// StillChanging is for a look at a drive that gets new lists of files again and again.
func StillChanging(drive string) *Error {
	return &Error{Message{
		Code: "still-changing",
		Text: fmt.Sprintf("%q is changing too fast to be looked at. Nothing was done.", drive),
		Next: "Try again in a few minutes.",
	}}
}

// DataMissing is Explain for lost data, with the names of the files.
func DataMissing(e *collector.DamageError, a About) Message {
	const most = 10
	m := Explain(e, a)
	for i, path := range e.Files {
		if i == most {
			break
		}
		m.Text += fmt.Sprintf("\n  %q", path)
	}
	if more := len(e.Files) - most + e.More; more > 0 && len(e.Files) >= most {
		m.Text += fmt.Sprintf("\n  and %d more", more)
	}
	return m
}

// NotConfigured is for all that needs the bucket when the settings do not name it, or no key.
// strayEnvFile says that a .env in the current folder has some that are not used.
func NotConfigured(strayEnvFile bool) *Error {
	m := Message{
		Code: "not-configured",
		Text: "ospacefs does not know your bucket and its access key yet.",
		Next: "Enter them with: ospacefs setup",
	}
	if strayEnvFile {
		m.Text += " The file .env in this folder is not read any more."
		m.Next += "\nOr, if that file is yours, name it in a variable: export SPACEFS_ENV_FILE=\"$PWD/.env\""
	}
	return &Error{m}
}

// NoFUSE is for a computer that cannot mount any drive. missing is what was not found.
func NoFUSE(missing string) *Error {
	next := "Install the package fuse3. On Debian and Ubuntu: sudo apt install fuse3"
	if missing == "/dev/fuse" {
		next = "Install the package fuse3, or load the module of the kernel: sudo modprobe fuse. A container needs the option --device /dev/fuse."
	}
	return &Error{Message{
		Code: "no-fuse",
		Text: fmt.Sprintf("This computer cannot mount drives: %s is missing. It is a part of FUSE.", missing),
		Next: next,
	}}
}

// ForKind says why a drive cannot be mounted, or made if create is set. It returns nil
// if there is no reason.
//
// It has none for a mount of a drive that does not exist: see NoDrive.
//
// For create that also holds for a new drive that nobody has used yet: its creation was
// interrupted at the very end, or somebody repeats it.
func ForKind(info spaces.Info, create bool) *Error {
	about := About{Drive: info.Name, NeverUsed: info.UsedHere == maybe.No}
	var m Message
	switch info.Kind {
	case spaces.None, spaces.Begun:
		if create || info.Kind == spaces.None {
			return nil
		}
		m = Message{Code: "not-created", Text: `"{drive}" was begun, but it is not finished.`, Next: "Go on with: ospacefs create {drive}"}
	case spaces.Old:
		if !create {
			return nil
		}
		m = Message{Code: "exists-old", Text: `There is a drive of the old format with the name "{drive}" already.`, Next: "Choose another name for the new drive. To bring files over, mount both drives and copy them."}
	case spaces.OldLocked:
		// While a drive was made here, an old version saved files under the same name.
		m = Message{Code: "locked", Text: `"{drive}" has files of the old format, but old versions are locked out, because a new drive with this name was begun. The new one cannot be made beside these files. Beginning it has deleted nothing.`,
			// The settings can put a prefix before the key.
			Next: "Choose another name for the new drive. To use the old files again: only if no drive of the new format with this name exists, and nobody is making one, remove one object from the bucket by hand, and nothing else. Its name ends with: " + fence.Key(info.Name)}
	case spaces.V3:
		if !create || info.Untouched == maybe.Yes && info.HasOldFiles == maybe.No {
			return nil
		}
		m = Message{Code: "exists", Text: `There is a drive with the name "{drive}" already.`, Next: "Use it with: ospacefs mount {drive}"}
	case spaces.Newer:
		return &Error{Explain(errors.Join(metalog.ErrUnsupported, info.Why), about)}
	case spaces.Gone:
		about.NeverUsed = false // there is something on this computer
		return &Error{Explain(errors.Join(metalog.ErrNoLog, info.Why), about)}
	case spaces.Damaged:
		m = Message{Code: "drive-damaged", Text: `Parts of "{drive}" are missing or damaged in the bucket.`, Next: "Do not delete anything there, and ask for help."}
	default:
		m = Message{Code: "unknown-drive", Text: `ospacefs cannot tell what "{drive}" is, so it does nothing with it.`, Next: "Check the connection and the settings: ospacefs config verify"}
	}
	if info.Why != nil {
		m.Detail = info.Why.Error()
	}
	m.Text, m.Next = fill(m.Text, info.Name), fill(m.Next, info.Name)
	return &Error{m}
}

// DamagedEntry is for a file of the registry of daemons that cannot be read. Then nobody
// knows whether the drive is mounted.
func DamagedEntry(drive, path string, reason error) *Error {
	return &Error{Message{
		Code:   "damaged-entry",
		Text:   fmt.Sprintf("ospacefs cannot tell whether %q is mounted: the file %s cannot be read.", drive, path),
		Next:   "Look whether an ospacefsd is running for it: pgrep -af ospacefsd. If there is one, wait until its files are uploaded and stop it: kill, with its number. When there is none, delete the file.",
		Detail: reason.Error(),
	}}
}

// Busy is for a drive whose registry entry another ospacefs has locked for long.
func Busy(drive string) *Error {
	return &Error{Message{
		Code: "busy",
		Text: fmt.Sprintf("Another ospacefs command is working on %q.", drive),
		Next: "Try again in a moment.",
	}}
}

// NoLocks is for a registry on a file system that cannot lock files.
func NoLocks(path string, reason error) *Error {
	return &Error{Message{
		Code:   "no-locks",
		Text:   fmt.Sprintf("ospacefs cannot lock the file %s. It needs that so that two commands do not disturb each other.", path),
		Next:   "Some network file systems cannot do it. Set XDG_STATE_HOME to a folder on a disk of this computer, and keep it that way.",
		Detail: reason.Error(),
	}}
}

// FolderInUse is for a folder at which a drive cannot be mounted, because something else
// is mounted there or because it has files.
func FolderInUse(dir string, mounted bool) *Error {
	m := Message{Code: "folder-in-use", Text: "There are files in the folder " + dir + ".", Next: "Mount the drive at another folder, with --at FOLDER."}
	if mounted {
		m.Text = "Something else is mounted at " + dir + "."
	}
	return &Error{m}
}

// NoMac is for all that needs a drive of the new format on a Mac.
func NoMac(drive string) *Error {
	return &Error{Message{
		Code: "no-mac",
		Text: "ospacefs cannot use drives of the new storage format on a Mac yet.",
		Next: fmt.Sprintf("Use %q on a computer with Linux.", drive),
	}}
}

// BadName is for the name of a new drive.
func BadName(name string) *Error {
	return &Error{Message{
		Code: "bad-name",
		Text: fmt.Sprintf("%q cannot be the name of a drive.", name),
		Next: "Use up to 63 characters: a to z, 0 to 9, and - between them.",
	}}
}

// NotYet is for a command of which this build has only a part.
func NotYet(command string) *Error {
	return &Error{Message{Code: "not-yet", Text: "This version of ospacefs cannot do this yet: " + command + "."}}
}

// OnlyNew is for a command that a drive of the old format does not have.
func OnlyNew(command, drive string) *Error {
	return &Error{Message{
		Code: "old-format",
		Text: fmt.Sprintf("%q is a drive of the old format, and %s works only with the new one.", drive, command),
	}}
}

// MountedOld is for a new drive whose name is in use here.
func MountedOld(drive string) *Error {
	return &Error{Message{
		Code: "mounted-old",
		Text: fmt.Sprintf("%q is mounted on this computer in the old format.", drive),
		Next: "Choose another name. Or wait until its files are uploaded, then unmount it: ospacefs unmount " + drive,
	}}
}

// NoAnswer is for a daemon that broke off a call. Nobody knows what it has done.
func NoAnswer(drive string, reason error) *Error {
	return &Error{Message{
		Code:   "no-answer",
		Text:   fmt.Sprintf("The ospacefsd of %q does not answer. It may be saving changes, so it was left alone.", drive),
		Next:   "Wait a few minutes, then run the same command again. If that does not help, look at: ospacefs logs " + drive,
		Detail: reason.Error(),
	}}
}

// Finishing is for a drive that is unmounted, while its daemon still uploads what is left.
func Finishing(drive string) *Error {
	return &Error{Message{
		Code: "finishing",
		Text: fmt.Sprintf("%q is unmounted, but its ospacefsd still uploads what is left.", drive),
		Next: "Try again when that has ended. To wait for it: ospacefs unmount " + drive,
	}}
}

// Waiting says what is not uploaded. It returns "" if there is nothing.
func Waiting(pending maybe.Int) string {
	switch n, known := pending.Known(); {
	case !known:
		return "There may be changes on this computer that are not uploaded yet."
	case n == 0:
		return ""
	case n == 1:
		return "1 change is saved on this computer and not uploaded yet."
	default:
		return fmt.Sprintf("%d changes are saved on this computer and not uploaded yet.", n)
	}
}

// NotUploaded is for a sync that did not end in time.
func NotUploaded(drive string, pending maybe.Int, online bool) *Error {
	m := Message{Code: "not-uploaded", Text: Waiting(pending), Next: "Leave the drive mounted, and run the same command again: ospacefs sync " + drive}
	if !online {
		m.Text = "The bucket cannot be reached. " + m.Text
	}
	return &Error{m}
}

// Unsent is for a drive that cannot be forgotten.
func Unsent(drive string, pending maybe.Int) *Error {
	if pending.None() { // the count is old, or there is something else
		pending = maybe.Int{}
	}
	return &Error{Message{
		Code: "unsent",
		Text: Waiting(pending) + " So nothing was removed.",
		Next: fmt.Sprintf("To upload them, mount the drive: ospacefs mount %s. Then run: ospacefs sync %s. If they can never be uploaded, put them aside: ospacefs forget %s --keep-copy", drive, drive, drive),
	}}
}

// Created is what to say after a drive was made.
func Created(drive string) string {
	return fill(`"{drive}" is ready. It uses the new storage format.

`+limits, drive)
}

// ExistsEmpty is for a drive that somebody has made before, and that was never used.
func ExistsEmpty(drive string) string {
	return fill(`There is a drive with the name "{drive}" already, so none was made. Nothing was saved in it yet.
It uses the new storage format.

`+limits, drive)
}

// Limits is what everybody has to know who uses the new format. It is a part of Created.
func Limits(drive string) string {
	text, _, _ := strings.Cut(limits, "\n\nMount it with")
	return fill(text, drive)
}

const limits = `This format is new. Keep a copy of your files elsewhere. What does not work yet:
- Macs cannot open the drive. It needs Linux.
- Files that you delete still take up space in the bucket.
- Never copy the folder ~/.local/state/open-spacefs to another computer. Each computer
  makes its own when it mounts the drive.

` + databases + `

Mount it with: ospacefs mount {drive}`

// Databases is what everybody has to know who uses a drive on two computers.
func Databases(drive string) string { return fill(databases, drive) }

const databases = `Programs with a database (mail programs, photo catalogues, accounting, password files,
browser profiles, virtual machines): never open them on two computers at once. Close the
program, run "ospacefs sync {drive}", wait for "Everything is uploaded", and only then open
it on the other computer. Two open copies can damage the data of the program.`

// Stuck is for a daemon that was killed and cannot end, as the kernel waits for its answer.
func Stuck(drive string, pid int, abort string) *Error {
	next := "Restart this computer. Everything that was saved is kept."
	if abort != "" {
		next = fmt.Sprintf("Run this, as root if need be: echo 1 > %s. If that does not help, restart this computer. Everything that was saved is kept.", abort)
	}
	return &Error{Message{
		Code: "stuck",
		Text: fmt.Sprintf("The ospacefsd of %q was killed, but it cannot end (process %d): the system waits for an answer from it. Programs that use the drive may hang too.", drive, pid),
		Next: next,
	}}
}
