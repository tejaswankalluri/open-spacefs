package messages

import (
	"errors"
	"fmt"

	"github.com/tejaswankalluri/open-spacefs/internal/importer"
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

// ForKind says why a drive cannot be mounted, or made if create is set. It returns nil
// if there is no reason.
//
// For create that also holds for a new drive that nobody has used yet: its creation was
// interrupted at the very end, or somebody repeats it.
func ForKind(info spaces.Info, create bool) *Error {
	about := About{Drive: info.Name, NeverUsed: info.UsedHere == maybe.No}
	readable := "Do not delete anything. Copy the files that can be read: ospacefs copy-out {drive} FOLDER"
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
		m = Message{Code: "exists-old", Text: `There is a drive of the old format with the name "{drive}" already.`, Next: "Choose another name, or read how to move it: ospacefs move guide {drive}"}
	case spaces.OldLocked:
		m = Message{Code: "locked", Text: `"{drive}" has files of the old version and is locked for the move to the new format.`, Next: "Go on with the move: {import}. To unlock it instead: {go-back}"}
		if info.CleanUp == maybe.Yes {
			m = Message{Code: "locked", Text: `Going back to the old version of "{drive}" is not finished.`, Next: "Finish it with: {go-back}"}
		}
	case spaces.V3:
		switch {
		case !create:
			return nil
		case info.Untouched != maybe.Yes || info.HasOldFiles == maybe.Unknown:
			m = Message{Code: "exists", Text: `There is a drive with the name "{drive}" already.`, Next: "Use it with: ospacefs mount {drive}"}
		case info.HasOldFiles == maybe.No:
			return nil
		default: // a move that has just begun looks like this
			m = Message{Code: "not-moved", Text: `"{drive}" has files of the old version, and a move of them may have begun.`, Next: "Go on with the move: {import}"}
		}
	case spaces.GoingBack:
		return &Error{Explain(importer.ErrGoingBack, about)}
	case spaces.Newer:
		return &Error{Explain(errors.Join(metalog.ErrUnsupported, info.Why), about)}
	case spaces.Gone:
		about.NeverUsed = false // there is something on this computer
		return &Error{Explain(errors.Join(metalog.ErrNoLog, info.Why), about)}
	case spaces.Damaged:
		m = Message{Code: "drive-damaged", Text: `Parts of "{drive}" are missing or damaged in the bucket.`, Next: readable}
		if info.HasOldFiles == maybe.Yes && about.NeverUsed {
			m.Text = `The bucket has files of the old version of "{drive}", and parts of a new one that does not work.`
			m.Next = "See whether the parts can be removed: {go-back}"
		}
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
