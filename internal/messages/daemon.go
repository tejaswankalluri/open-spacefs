package messages

import (
	"fmt"
	"strings"
)

// This file has what the daemon of a drive says.

// FilesOpen is for an unmount while programs use the drive.
func FilesOpen(drive string, programs []string) *Error {
	m := Message{
		Code: "files-open",
		Text: fmt.Sprintf("%q is still in use, so it stays mounted.", drive),
		Next: "Close the files and folders that are open there, also in terminals. Then run: ospacefs unmount " + drive,
	}
	if len(programs) > 0 {
		m.Text = fmt.Sprintf("%q is still in use, so it stays mounted. These programs use it: %s.", drive, strings.Join(programs, ", "))
	}
	return &Error{m}
}

// NeedsNetwork is for a drive that this computer has not used yet, or not to its end.
func NeedsNetwork(drive string) *Error {
	return &Error{Message{
		Code: "offline",
		Text: fmt.Sprintf("The bucket cannot be reached. The first use of %q on this computer needs the internet.", drive),
		Next: "Check the internet connection. Then run the same command again.",
	}}
}

// UsedElsewhere is for a drive that this computer knows from another bucket. It may have
// been renamed, or be a copy.
func UsedElsewhere(drive, bucket, folder string) *Error {
	return &Error{Message{
		Code: "used-elsewhere",
		Text: fmt.Sprintf("This computer has used %q before, but in the bucket %q. This is the same space or a copy of it, so it was not mounted.", drive, bucket),
		Next: fmt.Sprintf("Check the settings: ospacefs config verify. If the bucket was renamed or copied and everything was uploaded before, forget the earlier one: ospacefs forget %s --folder %s", drive, folder),
	}}
}

// FenceMissing is for a drive whose protection against old versions was gone.
func FenceMissing(drive string) Message {
	return Message{
		Code: "fence-missing",
		Text: fmt.Sprintf("Somebody has deleted the file that keeps old versions of ospacefs out of %q. It was made again.", drive),
		Next: "Do not delete files in the bucket by hand.",
	}
}

// OldFilesBeside is for a drive under whose name an old version has saved files.
func OldFilesBeside(drive string) Message {
	return Message{
		Code: "old-files-beside",
		Text: fmt.Sprintf("An old version of ospacefs has saved files under the name %q. This space does not show them.", drive),
		Next: "Quit the old version on all computers. The files are still in the bucket. Do not delete them there before you have a copy.",
	}
}

// LittleSpace is for a computer whose disk is nearly full.
func LittleSpace(free int64) Message {
	return Message{
		Code: "little-space",
		Text: fmt.Sprintf("Only %.1f GB are free on the disk of this computer. Files that you save are kept there until they are uploaded.", float64(free)/1e9),
		Next: "Make some room on it before you copy large files into the space.",
	}
}

// CannotUpload is for a change that is kept here and cannot be uploaded.
func CannotUpload(path string, reason error) Message {
	m := Message{
		Code: "cannot-upload", Text: "A change cannot be uploaded. It is kept on this computer.",
		Next: "Keep a copy of the file somewhere else. Mounting the space again tries it once more.",
	}
	if path != "" {
		m.Text = fmt.Sprintf("A change of %q cannot be uploaded. It is kept on this computer.", path)
	}
	if reason != nil {
		m.Detail = reason.Error()
	}
	return m
}

// WentElsewhere is for a change that did not go as the user meant it, because another
// computer was faster. For a conflict copy, name is the name of the copy.
func WentElsewhere(name string, conflict bool, reason error) Message {
	m := Message{Code: "change-refused", Text: "Another computer has changed it too. The change that was made here was not used."}
	if conflict {
		m = Message{Code: "conflict-copy", Text: fmt.Sprintf("Another computer has changed it too. What was saved here is in %q.", name)}
	}
	if reason != nil {
		m.Detail = reason.Error()
	}
	return m
}

// Unusable is for a drive whose daemon cannot open its files on this computer.
func Unusable(drive string, reason error) Message {
	return Message{
		Code:   "unusable",
		Text:   fmt.Sprintf("%q cannot be used at the moment: ospacefs cannot open its files on this computer.", drive),
		Next:   "Check the disk and how much is free on it, then look at: ospacefs logs " + drive,
		Detail: reason.Error(),
	}
}

// NotSaved is for a file that a program has changed through a memory map. The kernel saves
// that later by itself, so the program does not learn that it has failed.
func NotSaved(unmounted bool, reason error) Message {
	m := Message{
		Code:   "not-saved",
		Text:   "Not all that a program has changed in it could be saved.",
		Next:   "Save it again in that program.",
		Detail: reason.Error(),
	}
	if unmounted {
		m.Text = "A program was still changing it when the space was unmounted. The last changes were not saved."
	}
	return m
}

// SomeNotSaved is for a sync that has found such files.
func SomeNotSaved(drive string, paths []string) *Error {
	names := strings.Join(paths[:min(len(paths), 5)], ", ")
	if n := len(paths) - 5; n > 0 {
		names += fmt.Sprintf(" and %d more", n)
	}
	return &Error{Message{
		Code: "some-not-saved",
		Text: "Not all that programs have changed could be saved: " + names,
		Next: "Save these files again in their programs, then run the same command again. The reason is in: ospacefs logs " + drive,
	}}
}
