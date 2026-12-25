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
	"github.com/tejaswankalluri/open-spacefs/internal/collector"
	"github.com/tejaswankalluri/open-spacefs/internal/drive"
	"github.com/tejaswankalluri/open-spacefs/internal/ingest"
	"github.com/tejaswankalluri/open-spacefs/internal/localstate"
	"github.com/tejaswankalluri/open-spacefs/internal/metalog"
	"github.com/tejaswankalluri/open-spacefs/internal/nsdb"
	"github.com/tejaswankalluri/open-spacefs/internal/pack"
	"github.com/tejaswankalluri/open-spacefs/internal/readpath"
	"github.com/tejaswankalluri/open-spacefs/internal/store"
	"github.com/tejaswankalluri/open-spacefs/internal/wal"
)

// entry is what to say about some errors. In the texts {drive} is the name of the
// drive.
//
// The rules for texts: say whether something may have been changed before "again".
// Never say that files are safe, or that nothing was changed or deleted, unless the
// code that returns the error knows it for sure. Never advise to delete the state
// folder. Never advise to stop an old version before it has uploaded its files.
type entry struct {
	code string
	errs []error
	is   func(error) bool // instead of errs
	// used limits the entry to drives that this computer may have used, or has not.
	used *bool

	text, next string
	pending    bool // also say how many changes wait on this computer
}

var yes, no = new(true), new(false)

// table is in order: the first entry that fits counts, since an error can wrap
// several others. Failures of the connection come before all that speaks of damage:
// such an error proves nothing about the drive.
var table = []entry{
	{
		code: "no-checkpoints", errs: []error{ErrNoCheckpoints},
		text: `This computer cannot write the summary of "{drive}" that makes mounting fast. So mounting gets slower with time. Uploads do not depend on it.`, pending: true,
		next: "Unmount the space, then mount it once: ospacefs unmount {drive}. If this comes back, look at: ospacefs logs {drive}",
	}, {
		code: "bad-storage", errs: []error{store.ErrConditionalWritesUnsupported},
		text: "This storage service cannot be used for the new format, because it ignores a safety check.",
		next: "Use another storage service for spaces of the new format.",
	},

	// The connection, and this computer.
	{
		// Before "disk-full", which can be the cause: this one needs a new mount.
		code: "disk-failed", errs: []error{wal.ErrSyncFailed},
		text: "The disk of this computer reported an error during saving. The last changes may not be saved.",
		next: "Keep your programs open and save your latest work to another disk. Then check the disk and how much is free on it, unmount the space and mount it again: ospacefs unmount {drive}",
	}, {
		code: "disk-full", is: func(err error) bool { return errors.Is(err, syscall.ENOSPC) || errors.Is(err, syscall.EDQUOT) },
		text: "The disk of this computer is full. The last change was not saved.", pending: true,
		next: "Make some room on it. Then save the file again, or run the same command again.",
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
		text: "Stopped before the end. A part may have been done already.", pending: true,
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
		text: `The bucket cannot be reached. Until it can, nothing is uploaded, and "{drive}" shows only what this computer knows.`, pending: true,
		next: "Check the internet connection.",
	},

	// The drive in the bucket.
	{
		code: "newer", errs: []error{metalog.ErrUnsupported, checkpoint.ErrUnsupported, pack.ErrUnsupported},
		text: `"{drive}" was changed by a newer version of ospacefs.`, pending: true,
		next: "Update ospacefs on this computer.",
	}, {
		code: "drive-gone", errs: []error{metalog.ErrNoLog}, used: yes,
		text: `"{drive}" is not in the bucket, but this computer has used it. The settings may name another bucket or folder.`, pending: true,
		next: "Check the settings first: ospacefs config verify. Only if the space was really deleted, put aside what this computer has of it: ospacefs forget {drive} --keep-copy",
	}, {
		code: "other-drive", errs: []error{drive.ErrOtherDrive},
		text: `The bucket has another space with the name "{drive}" now. The one that this computer has used was deleted and made again.`, pending: true,
		next: "To use the new one, put aside what this computer has of the earlier one: ospacefs forget {drive} --keep-copy",
	}, {
		code: "no-drive", errs: []error{metalog.ErrNoLog},
		text: `There is no space of the new format with the name "{drive}".`,
		next: "See which names there are: ospacefs spaces list",
	}, {
		code: "history-damaged", errs: historyDamaged, used: yes,
		text: `The history of "{drive}" is damaged in the bucket. You can read what this computer knows, but nothing is uploaded any more.`, pending: true,
		next: "Do not delete anything. Copy the files that you can still open to another disk.",
	}, {
		code: "history-damaged", errs: historyDamaged,
		text: `The history of "{drive}" is damaged in the bucket, so it cannot be opened here.`,
		next: "Do not delete anything. Copy the files that you can still open to another disk.",
	}, {
		code: "no-such-change", errs: []error{ingest.ErrNoSuchChange},
		text: `No change of "{drive}" that cannot be uploaded has this ID. The file may have been changed or uploaded since.`,
		next: "Look at the list again: ospacefs changes list {drive}",
	}, {
		code: "change-tied", errs: []error{ingest.ErrTied},
		text: `Another change of "{drive}" belongs to this one, and would be given up with it.`,
		next: "Name both of them. If a folder has other new files in it, delete those first. See the list: ospacefs changes list {drive}",
	}, {
		code: "not-stored", errs: []error{ingest.ErrNotStored},
		text: "The change is given up, but this computer could not store that yet. It tries again. After a restart the change may be in the list once more.",
		next: "Look at the list after a while: ospacefs changes list {drive}",
	}, {
		code: "change-in-use", errs: []error{ingest.ErrInUse},
		text: "The file of this change is in use, so the change cannot be given up now.",
		next: "Close the programs that have the file open, and try again.",
	}, {
		// It wraps the reason of the earlier one.
		code: "change-waits", errs: []error{ingest.ErrWaits},
		text: `A change in "{drive}" waits on this computer for an earlier one that cannot be uploaded.`, pending: true,
		next: "Save the whole file once more, or keep a copy of it somewhere else. See which one: ospacefs changes list {drive}",
	}, {
		code: "version-deleted", errs: []error{readpath.ErrDeleted},
		text: `This is an old version of a file of "{drive}". Its data was deleted from the bucket some time after the file was changed or deleted.`,
		next: "Open the file again to get the present version, if there is one.",
	}, {
		code: "data-damaged", errs: []error{readpath.ErrMissing, readpath.ErrInvalid, pack.ErrCorrupt, chunkcache.ErrIntegrity},
		text: `Part of a file of "{drive}" is missing or damaged in the bucket. That part cannot be read.`,
		next: "Do not delete anything. Copy the files that you can still open to another disk.",
	}, {
		// The caller shows the names of the files.
		code: "data-missing", is: func(err error) bool { return errors.As(err, new(*collector.DamageError)) },
		text: `Data that files of "{drive}" need is missing in the bucket. These files cannot be read completely.`,
		next: "Do not delete anything. Copy the files that you can still open to another disk.",
	}, {
		code: "history-changed", errs: []error{collector.ErrAhead, collector.ErrHistory},
		text: `The history of "{drive}" in the bucket is not the one that this computer has read before. Its end may be lost.`, pending: true,
		next: "Do not delete anything, and keep this computer as it is. Look for the details in: ospacefs logs {drive}",
	}, {
		code: "cleanup-stopped", is: func(err error) bool { return errors.As(err, new(*collector.AlarmError)) },
		text: `The cleanup of "{drive}" is stopped on all computers, because something was wrong.`,
		next: "See what it was: ospacefs status {drive}",
	}, {
		code: "cleanup-elsewhere", is: func(err error) bool { return errors.As(err, new(*collector.LeaseError)) },
		text: `Another computer cleans up "{drive}", so this one does not.`,
		next: "To do it on this computer from now on: ospacefs cleanup {drive} --take",
	}, {
		code: "cleanup-not-now", errs: []error{drive.ErrNoCollector},
		text: `"{drive}" is not ready to be cleaned up yet.`,
		next: "Try again in a few minutes. If it stays like this, look at: ospacefs status {drive}",
	}, {
		code: "wrong-list", errs: []error{collector.ErrWrongList},
		text: `The data of a long file of "{drive}" does not agree with its list, so nobody can tell what in the bucket is still needed.`,
		next: "Do not delete anything. Look for the details in: ospacefs logs {drive}",
	}, {
		code: "clock-unsure", errs: []error{metalog.ErrClock},
		text: "The clock of this computer and that of the storage service do not agree. Old data is deleted only when they do.",
		next: "Set the clock of this computer. Then run the same command again.",
	}, {
		code: "same-writer", errs: []error{metalog.ErrWriterReused},
		text: `Another computer uploads to "{drive}" under the name of this one. That happens if a virtual machine was copied or set back.`, pending: true,
		next: "Unmount the space, then mount it again: ospacefs unmount {drive}",
	}, {
		// The drive loads a checkpoint by itself. This is for when that does not help.
		code: "behind", errs: []error{metalog.ErrNeedCheckpoint},
		text: `What this computer knows of "{drive}" is too old to go on from, and the newer list of files in the bucket could not be used.`, pending: true,
		next: "Look for the reason in: ospacefs logs {drive}",
	},

	// The state of this computer.
	{
		code: "busy", errs: []error{wal.ErrLocked, nsdb.ErrLocked, chunkcache.ErrLocked},
		text: `"{drive}" is in use by another ospacefs on this computer.`,
		next: "If it is mounted, unmount it first: ospacefs unmount {drive}. If not, another command was only looking at it: try again in a moment.",
	}, {
		code: "local-newer", errs: []error{wal.ErrUnsupported, localstate.ErrNewer, drive.ErrOtherVersion},
		text: `What this computer has saved of "{drive}" was written by a newer version of ospacefs.`, pending: true,
		next: "Update ospacefs on this computer.",
	}, {
		code: "local-changes-damaged", errs: []error{wal.ErrCorrupt},
		text: `The list of changes that were not uploaded is damaged on this computer. Files that are already uploaded are not affected.`,
		next: "Keep this computer as it is, and ask for help. Do not delete the folder that the log names: ospacefs logs {drive}",
	}, {
		code: "rescue-too-large", errs: []error{wal.ErrSalvageLimit},
		text: "The damaged list of changes is too long to be examined. Nothing was changed, and it is kept.",
		next: "Keep this computer as it is, and ask for help.",
	}, {
		code: "rescue-impossible", errs: []error{wal.ErrNoExchange},
		text: "The file system of this computer lacks something that the repair needs. Nothing was changed, and the changes are kept.",
		next: "Keep this computer as it is, and ask for help.",
	}, {
		code: "index-damaged", errs: []error{nsdb.ErrDamaged, checkpoint.ErrMismatch},
		text: `The list of files that this computer keeps of "{drive}" seems to be damaged. It is made again from the bucket when you mount the space.`, pending: true,
		next: "Mount the space again: ospacefs mount {drive}",
	}, {
		code: "change-refused",
		errs: []error{
			metalog.ErrInvalid, metalog.ErrTooLarge, metalog.ErrInodeExists, metalog.ErrNotFound, metalog.ErrNotDir,
			metalog.ErrNotEmpty, metalog.ErrChanged, metalog.ErrCycle, metalog.ErrPackExists, metalog.ErrPackNotLive,
			metalog.ErrPackState, metalog.ErrStreamInUse, wal.ErrTooLarge,
		},
		text: `A change does not fit "{drive}" and cannot be uploaded.`, pending: true,
		next: "See which one: ospacefs status {drive}",
	}, {
		code: "too-many-changes", errs: []error{ingest.ErrFull, ingest.ErrSmallWAL},
		text: `Too many changes of "{drive}" wait on this computer, so it takes no new ones. The last change was not saved.`, pending: true,
		next: "Check the internet connection, and keep the space mounted until files are uploaded. Then save the file again. If nothing is uploaded, look for the reason in: ospacefs logs {drive}",
	}, {
		code: "upload-too-slow", errs: []error{ingest.ErrPacksLost},
		text: `The upload of a large file to "{drive}" takes so long that its first parts are deleted from the bucket before the last one is there. They are uploaded again.`, pending: true,
		next: "Keep the space mounted, with a faster internet connection if you can. See which file: ospacefs logs {drive}",
	}, {
		// It wraps the reason, which nearly always has an entry above.
		code: "upload-stopped", errs: []error{ingest.ErrStopped},
		text: `The upload of "{drive}" has stopped because of an error.`, pending: true,
		next: "Look for the reason in: ospacefs logs {drive}",
	},
}

var historyDamaged = []error{
	metalog.ErrGap, metalog.ErrForked, metalog.ErrDiverged, metalog.ErrCorrupt,
	checkpoint.ErrCorrupt, checkpoint.ErrGone, checkpoint.ErrBadLog, nsdb.ErrBadSegment,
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
		text: "ospacefs has met an error that it cannot explain.",
		next: "Look for the reason in: ospacefs logs {drive}",
	}
	for _, x := range table {
		if x.fits(err, !a.NeverUsed) {
			e = x
			break
		}
	}
	text := e.text
	if e.pending {
		switch n, known := a.Pending.Known(); {
		case n == 1:
			text += " 1 change is saved here and not uploaded yet."
		case n > 1:
			text += fmt.Sprintf(" %d changes are saved here and not uploaded yet.", n)
		case !known && !a.NeverUsed:
			text += " There may be changes on this computer that are not uploaded yet."
		}
	}
	return Message{Code: e.code, Text: fill(text, a.Drive), Next: fill(e.next, a.Drive), Detail: err.Error()}
}

func fill(text, drive string) string {
	return strings.TrimSpace(strings.ReplaceAll(text, "{drive}", drive))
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
