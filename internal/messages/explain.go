package messages

import (
	"context"
	"errors"
	"fmt"
	"net/url"
	"strings"
	"syscall"

	"github.com/minio/minio-go/v7"

	"github.com/tejaswankalluri/open-spacefs/internal/checkpoint"
	"github.com/tejaswankalluri/open-spacefs/internal/chunkcache"
	"github.com/tejaswankalluri/open-spacefs/internal/importer"
	"github.com/tejaswankalluri/open-spacefs/internal/metalog"
	"github.com/tejaswankalluri/open-spacefs/internal/nsdb"
	"github.com/tejaswankalluri/open-spacefs/internal/pack"
	"github.com/tejaswankalluri/open-spacefs/internal/readpath"
	"github.com/tejaswankalluri/open-spacefs/internal/store"
	"github.com/tejaswankalluri/open-spacefs/internal/wal"
)

// entry is what to say about some errors. In the texts {drive} is the name of the
// drive, and other names in braces are those of Commands.
//
// The rules for texts: say whether something was changed before "again". Never advise
// to delete the state folder. Never advise {go-back} if this computer has used the
// drive: changes of other computers would be lost.
type entry struct {
	code string
	errs []error
	is   func(error) bool // instead of errs
	// used limits the entry to drives that this computer has used, or has not.
	used *bool

	text, next string
	pending    bool // also say how many changes wait on this computer
}

var yes, no = new(true), new(false)

// table is in order: the first entry that fits counts, since an error can wrap
// several others. What the user has to finish comes first. Then come failures of the
// connection, before all that speaks of damage: such an error proves nothing about
// the drive.
var table = []entry{
	{
		code: "going-back", errs: []error{importer.ErrGoingBack},
		text: `Going back to the old version of "{drive}" was interrupted. The drive cannot be used until that is finished.`,
		next: "Finish it with: {go-back}",
	}, {
		code: "went-back", errs: []error{importer.ErrReopened},
		text: `"{drive}" went back to the old version. Its files are there. Parts of the new version have not been cleaned up yet.`,
		next: "Before you move it again, run: {go-back}",
	}, {
		code: "move-finished", errs: []error{importer.ErrFinished}, used: yes,
		text: `"{drive}" has already been moved, and this computer uses it. Nothing was changed.`,
		next: "Use it with: ospacefs mount {drive}",
	}, {
		code: "move-finished", errs: []error{importer.ErrFinished},
		text: `"{drive}" has already been moved. Nothing was changed.`,
		next: "Check the result: {verify}",
	}, {
		code: "move-unfinished", errs: []error{importer.ErrUnfinished},
		text: `The move of "{drive}" is not finished. The old files are unchanged.`,
		next: "Go on with: {import}",
	}, {
		code: "not-moved", errs: []error{importer.ErrNotImported},
		text: `"{drive}" has files of the old version that were not moved. They are unchanged.`,
		next: "Read how to move them: ospacefs move guide {drive}",
	}, {
		code: "move-problems", errs: []error{importer.ErrProblems},
		text: `Some files of "{drive}" cannot be moved. The move is not finished. The old files are unchanged.`,
		next: "Read the report. It names these files and says how to go on without them.",
	}, {
		code: "old-files", errs: []error{importer.ErrOldFiles},
		text: `An old version of ospacefs has saved files that "{drive}" does not show. They are not lost.`,
		next: "Stop the old version on every computer. Then copy the files to a folder: ospacefs copy-out {drive} FOLDER --old",
	}, {
		code: "not-locked", errs: []error{importer.ErrNotLocked}, used: yes,
		text: `Nothing locks old versions of ospacefs out of "{drive}" any more. If one is still running, it can delete data that the drive needs.`,
		next: "Stop the old version on every computer. Then run: {lock}",
	}, {
		code: "not-locked", errs: []error{importer.ErrNotLocked},
		text: importer.NoFenceAdvice,
	}, {
		code: "move-debris", errs: []error{importer.ErrDebris},
		text: `There are parts of an earlier move of "{drive}" in the bucket. Nothing was changed.`,
		next: "See whether they can be removed: {go-back}",
	}, {
		code: "move-broken", errs: []error{importer.ErrStray}, used: no,
		text: `The new version of "{drive}" is broken. Do not use it.`,
		next: "See whether you can go back and move again: {go-back}",
	}, {
		code: "only-copy", errs: []error{importer.ErrOnlyCopy},
		text: `Some files are only in the new version of "{drive}", or are different there. Nothing was deleted.`,
		next: "Copy them to a folder first: {copy-out}",
	}, {
		code: "foreign", errs: []error{importer.ErrForeign},
		text: `Something was written to the new version of "{drive}" before the move was finished. It is only there. Nothing was deleted.`,
		next: "Copy it to a folder first: {copy-out}",
	}, {
		// A move into a drive in use can fail because its log is no longer whole.
		code: "in-use", errs: []error{importer.ErrInUse, importer.ErrOldEmpty, metalog.ErrNeedCheckpoint},
		text: `The new version of "{drive}" is in use, or has the only list of the files. It stays, and nothing was deleted.`,
		next: "Use it with: ospacefs mount {drive}",
	}, {
		code: "no-old-drive", errs: []error{importer.ErrNothing},
		text: `There are no files of the old version with the name "{drive}". Nothing was changed.`,
		next: "See which names there are: ospacefs spaces list",
	}, {
		code: "move-elsewhere", errs: []error{importer.ErrSuperseded},
		text: `Another computer, or another window, is working on the move of "{drive}" too. This one has stopped. Nothing is lost.`,
		next: "Wait until the other one has ended. Then run the same command again.",
	}, {
		code: "old-drive-changing", errs: []error{importer.ErrChanging},
		text: `The old files of "{drive}" kept changing, so the move is not finished. Nothing is lost.`,
		next: "Stop ospacefs on every computer. Then go on with: {import}",
	}, {
		code: "move-mismatch", errs: []error{importer.ErrMismatch},
		text: `The new version of "{drive}" is not the same as the old one, so the move is not finished. The old files are unchanged.`,
		next: "Do not mount it. Keep the report, and go back: {go-back}",
	}, {
		code: "bad-storage", errs: []error{store.ErrConditionalWritesUnsupported},
		text: "This storage service cannot be used for the new format, because it ignores a safety check. No drive was created or moved.",
		next: "Use another storage service for drives of the new format.",
	},

	// The connection, and this computer.
	{
		code: "disk-full", is: func(err error) bool { return errors.Is(err, syscall.ENOSPC) || errors.Is(err, syscall.EDQUOT) },
		text: "The disk of this computer is full.", pending: true,
		next: "Free some space. Then run the same command again.",
	}, {
		code: "access-refused", is: s3Code("AccessDenied", "InvalidAccessKeyId", "SignatureDoesNotMatch", "Unauthorized", "InvalidToken", "ExpiredToken"),
		text: "The bucket refuses the access key.", pending: true,
		next: "Check it with: ospacefs config verify",
	}, {
		code: "clock-wrong", is: s3Code("RequestTimeTooSkewed"),
		text: "The clock of this computer is wrong by more than 15 minutes, so the bucket refuses all requests.", pending: true,
		next: "Set the clock. Then run the same command again.",
	}, {
		code: "no-bucket", is: s3Code("NoSuchBucket"),
		text: "The bucket does not exist, or it has another name now.", pending: true,
		next: "Check the settings with: ospacefs config verify",
	}, {
		code: "stopped", errs: []error{context.Canceled},
		text: "Stopped before the end.", pending: true,
		next: "To go on, run the same command again.",
	}, {
		code: "interrupted", errs: []error{store.ErrAmbiguousWrite},
		text: "The connection to the bucket broke, and the command is not finished. It may have done a part of its work.", pending: true,
		next: "Check the internet connection. Then run the same command again. It goes on from there.",
	}, {
		code: "offline", is: isOffline, used: no,
		text: `The bucket cannot be reached. The first use of "{drive}" on this computer needs the internet.`,
		next: "Check the internet connection. Then run the same command again.",
	}, {
		code: "offline", is: isOffline,
		text: `The bucket cannot be reached. "{drive}" shows what this computer knows. Changes are saved here and uploaded later.`, pending: true,
		next: "Check the internet connection.",
	},

	// The drive in the bucket.
	{
		code: "newer", errs: []error{metalog.ErrUnsupported, checkpoint.ErrUnsupported, pack.ErrUnsupported},
		text: `"{drive}" was changed by a newer version of ospacefs.`, pending: true,
		next: "Update ospacefs on this computer.",
	}, {
		code: "drive-gone", errs: []error{metalog.ErrNoLog}, used: yes,
		text: `"{drive}" is not in the bucket any more. What this computer has of it is kept.`, pending: true,
		next: "If that is right, put it aside: ospacefs forget {drive} --keep-copy",
	}, {
		code: "no-drive", errs: []error{metalog.ErrNoLog},
		text: `There is no drive of the new format with the name "{drive}".`,
		next: "See which names there are: ospacefs spaces list",
	}, {
		code: "history-damaged", errs: historyDamaged, used: yes,
		text: `The history of "{drive}" is damaged in the bucket. You can read what this computer knows, but nothing is uploaded any more.`, pending: true,
		next: "Do not delete anything. Copy the files that can be read: ospacefs copy-out {drive} FOLDER",
	}, {
		code: "history-damaged", errs: historyDamaged,
		text: `The history of "{drive}" is damaged in the bucket, so it cannot be opened here. Nothing was changed.`,
		next: "Do not delete anything. Copy the files that can be read: ospacefs copy-out {drive} FOLDER",
	}, {
		code: "data-damaged", errs: []error{readpath.ErrMissing, readpath.ErrInvalid, pack.ErrCorrupt, chunkcache.ErrIntegrity},
		text: `Part of a file of "{drive}" is missing or damaged in the bucket. That part cannot be read.`,
		next: "Do not delete anything. See which files can be read: ospacefs copy-out {drive} FOLDER",
	}, {
		code: "clock-unsure", errs: []error{metalog.ErrClock},
		text: "The clock of this computer and that of the storage service do not agree. Nothing was deleted.",
		next: "Set the clock of this computer. Then run the same command again.",
	}, {
		code: "same-writer", errs: []error{metalog.ErrWriterReused},
		text: `Another computer uploads to "{drive}" under the name of this one. That happens if a virtual machine was copied or set back.`, pending: true,
		next: "Unmount the drive, then mount it again: ospacefs unmount {drive}",
	}, {
		code: "no-checkpoints", errs: []error{checkpoint.ErrMismatch},
		text: "Your files are safe. Mounting gets slower with time.",
		next: "Unmount the drive, then mount it once: ospacefs unmount {drive}",
	},

	// The state of this computer.
	{
		code: "busy", errs: []error{wal.ErrLocked, nsdb.ErrLocked, chunkcache.ErrLocked},
		text: `"{drive}" is in use by another ospacefs on this computer. Nothing was changed.`,
		next: "If it is mounted, unmount it first: ospacefs unmount {drive}",
	}, {
		code: "local-newer", errs: []error{wal.ErrUnsupported},
		text: `What this computer has saved of "{drive}" was written by a newer version of ospacefs. It is kept.`, pending: true,
		next: "Update ospacefs on this computer.",
	}, {
		code: "local-changes-damaged", errs: []error{wal.ErrCorrupt},
		text: `The list of changes that were not uploaded is damaged on this computer. Files that are already uploaded are not affected.`,
		next: "See what can be saved: ospacefs rescue {drive}",
	}, {
		code: "disk-failed", errs: []error{wal.ErrSyncFailed},
		text: "The disk of this computer reported an error while a change was saved. The last changes may not be saved.",
		next: "Check the disk. Then unmount the drive and mount it again: ospacefs unmount {drive}",
	}, {
		code: "rescue-too-large", errs: []error{wal.ErrSalvageLimit},
		text: "The damaged list of changes is too long to be examined. Nothing was changed, and it is kept.",
		next: "Keep this computer as it is, and ask for help.",
	}, {
		code: "rescue-impossible", errs: []error{wal.ErrNoExchange},
		text: "The file system of this computer lacks something that the repair needs. Nothing was changed, and the changes are kept.",
		next: "Keep this computer as it is, and ask for help.",
	}, {
		code: "index-damaged", errs: []error{nsdb.ErrDamaged},
		text: `The local list of files of "{drive}" is damaged. It is made again from the bucket when you mount the drive. Your files are not affected.`, pending: true,
		next: "Mount the drive again: ospacefs mount {drive}",
	}, {
		code: "change-refused",
		errs: []error{
			metalog.ErrInvalid, metalog.ErrTooLarge, metalog.ErrInodeExists, metalog.ErrNotFound, metalog.ErrNotDir,
			metalog.ErrNotEmpty, metalog.ErrChanged, metalog.ErrCycle, metalog.ErrPackExists, metalog.ErrPackNotLive,
			metalog.ErrPackState, metalog.ErrStreamInUse, wal.ErrTooLarge,
		},
		text: `A change does not fit "{drive}" and cannot be uploaded.`, pending: true,
		next: "See: ospacefs changes list {drive}",
	},
}

var historyDamaged = []error{
	metalog.ErrGap, metalog.ErrForked, metalog.ErrDiverged, metalog.ErrCorrupt,
	checkpoint.ErrCorrupt, checkpoint.ErrGone, checkpoint.ErrBadLog, nsdb.ErrBadSegment,
	importer.ErrStray,
}

// Explain says what err means. An error without a text of its own gets a general one.
func Explain(err error, a About) Message {
	if err == nil {
		return Message{}
	}
	var done *Error
	if errors.As(err, &done) {
		return done.Message
	}
	e := entry{
		code: "internal", pending: true,
		text: "ospacefs has stopped because of an error that it cannot explain. Nothing that is saved on this computer was deleted.",
		next: "Look for the reason in: ospacefs logs {drive}",
	}
	for _, x := range table {
		if x.fits(err, a.Used) {
			e = x
			break
		}
	}
	text := e.text
	if e.pending {
		switch {
		case a.Pending == 1:
			text += " 1 change is saved here and not uploaded yet."
		case a.Pending > 1:
			text += fmt.Sprintf(" %d changes are saved here and not uploaded yet.", a.Pending)
		case a.Pending < 0:
			text += " Changes that were not uploaded yet are kept on this computer."
		}
	}
	fill := func(s string) string {
		return strings.TrimSpace(strings.ReplaceAll(Commands(s, a.Drive), "{drive}", a.Drive))
	}
	return Message{Code: e.code, Text: fill(text), Next: fill(e.next), Detail: err.Error()}
}

func (e *entry) fits(err error, used bool) bool {
	if e.used != nil && *e.used != used {
		return false
	}
	if e.is != nil {
		return e.is(err)
	}
	for _, x := range e.errs {
		if errors.Is(err, x) {
			return true
		}
	}
	return false
}

func s3Code(codes ...string) func(error) bool {
	return func(err error) bool {
		var resp minio.ErrorResponse
		if !errors.As(err, &resp) {
			return false
		}
		for _, c := range codes {
			if resp.Code == c {
				return true
			}
		}
		return false
	}
}

// isOffline also takes a certificate that does not fit for one, as the page of a
// hotel that wants a login has.
func isOffline(err error) bool {
	var request *url.Error
	return store.IsTransient(err) || errors.As(err, &request) && !errors.Is(err, context.Canceled)
}
