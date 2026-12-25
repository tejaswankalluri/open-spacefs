package drive

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"syscall"

	"github.com/tejaswankalluri/open-spacefs/internal/checkpoint"
	"github.com/tejaswankalluri/open-spacefs/internal/ingest"
	"github.com/tejaswankalluri/open-spacefs/internal/metalog"
	"github.com/tejaswankalluri/open-spacefs/internal/nsdb"
	"github.com/tejaswankalluri/open-spacefs/internal/wal"
)

var (
	// ErrStale means that the caller asks about something that is gone, and that it
	// should look the name up again.
	ErrStale = errors.New("drive: file no longer exists")
	// ErrClosed means the Drive or the Handle was closed.
	ErrClosed = errors.New("drive: closed")
	// ErrHalted wraps the error because of which nothing can be changed any more.
	// Status has it too.
	ErrHalted = errors.New("drive: read only, as the log cannot be followed")
	// ErrNotUploaded means that Close did not wait for all uploads. The changes are
	// in the write log, and go on with the next Open.
	ErrNotUploaded = errors.New("drive: some changes are not uploaded yet")
	// ErrRepairing means that the local state is being opened again and this takes
	// longer than a call may wait.
	ErrRepairing = errors.New("drive: local state is being repaired")
	// ErrLanding means that a file has just become a conflict copy, and it takes long to
	// hear from the store that the change is complete. Nothing was done, and the same
	// call works later.
	ErrLanding = errors.New("drive: file has just become a conflict copy, try again later")
	// ErrNotWritable means that the Handle was opened for reading.
	ErrNotWritable = errors.New("drive: handle is not open for writing")
)

// errAttach means that the store answers after a start without it.
var errAttach = errors.New("drive: the store answers again")

// Action is what has to be done about an error.
type Action uint8

const (
	// Answer: it is the answer to the call.
	Answer Action = iota
	// Retry: the same may work later.
	Retry
	// Reopen: the parts of the engine have to be opened again.
	Reopen
	// Reload: the namespace has to load a checkpoint.
	Reload
	// Rebuild: the namespace is wrong and has to start from empty.
	Rebuild
	// Stop: nothing may be changed until somebody looks at it.
	Stop
)

func (a Action) String() string {
	names := [...]string{"answer", "retry", "reopen", "reload", "rebuild", "stop"}
	if int(a) < len(names) {
		return names[a]
	}
	return "?"
}

// actions maps errors to what to do about them and what a program sees. The first
// match counts, so an error that wraps several is judged by the worst.
var actions = []struct {
	err   error
	act   Action
	errno syscall.Errno
}{
	{ErrNotAdmitted, Stop, syscall.EROFS}, // first, as it wraps others
	{ErrHalted, Answer, syscall.EROFS},
	{ErrRepairing, Retry, syscall.EIO},
	{ErrLanding, Retry, syscall.EBUSY},
	{ingest.ErrNumbers, Answer, syscall.ESTALE},

	{nsdb.ErrBadSegment, Stop, syscall.EIO}, // before ErrDiverged, which it wraps
	{errAttach, Reopen, syscall.EIO},
	{nsdb.ErrDamaged, Rebuild, syscall.EIO},
	{checkpoint.ErrMismatch, Rebuild, syscall.EIO},
	{ErrOtherDrive, Stop, syscall.EIO},
	{metalog.ErrForked, Rebuild, syscall.EIO},
	{metalog.ErrDiverged, Rebuild, syscall.EIO},
	{metalog.ErrNeedCheckpoint, Reload, syscall.EIO},
	{metalog.ErrGap, Stop, syscall.EIO},
	{metalog.ErrCorrupt, Stop, syscall.EIO},
	{metalog.ErrUnsupported, Stop, syscall.EIO},
	{metalog.ErrNoLog, Stop, syscall.EIO},
	{checkpoint.ErrCorrupt, Stop, syscall.EIO},
	{checkpoint.ErrUnsupported, Stop, syscall.EIO},
	{checkpoint.ErrGone, Stop, syscall.EIO},
	{metalog.ErrWriterReused, Reopen, syscall.EIO},
	{wal.ErrSyncFailed, Reopen, syscall.EIO},
	{wal.ErrClosed, Reopen, syscall.EIO},
	{nsdb.ErrClosed, Reopen, syscall.EIO},
	{ingest.ErrClosed, Reopen, syscall.EIO},
	{metalog.ErrClosed, Reopen, syscall.EIO},

	{context.Canceled, Retry, syscall.EINTR},
	{context.DeadlineExceeded, Retry, syscall.EIO},

	{ingest.ErrFull, Answer, syscall.ENOSPC},
	{ingest.ErrNotDir, Answer, syscall.ENOTDIR},
	{nsdb.ErrNotDir, Answer, syscall.ENOTDIR},
	{ingest.ErrIsDir, Answer, syscall.EISDIR},
	{ingest.ErrNotEmpty, Answer, syscall.ENOTEMPTY},
	{ingest.ErrRemoved, Answer, syscall.ESTALE},
	{ErrStale, Answer, syscall.ESTALE},
	{ErrNotWritable, Answer, syscall.EBADF},
	{ErrClosed, Answer, syscall.EBADF},
	{ingest.ErrNotExist, Answer, syscall.ENOENT},
	{nsdb.ErrNotExist, Answer, syscall.ENOENT},
	{ingest.ErrExist, Answer, syscall.EEXIST},
	{ingest.ErrInvalid, Answer, syscall.EINVAL},
	{fs.ErrInvalid, Answer, syscall.EINVAL},
}

// Classify says what to do about an error of one of the parts.
func Classify(err error) Action {
	if err == nil {
		return Answer
	}
	for _, a := range actions {
		if errors.Is(err, a.err) {
			return a.act
		}
	}
	return Retry
}

// Errno is what a program is told about err. It is 0 only for nil.
func Errno(err error) syscall.Errno {
	if err == nil {
		return 0
	}
	for _, a := range actions {
		if errors.Is(err, a.err) {
			return a.errno
		}
	}
	// Of the errors of the local disk only a full one says something useful.
	for _, e := range []syscall.Errno{syscall.ENOSPC, syscall.EDQUOT, syscall.ENAMETOOLONG} {
		if errors.Is(err, e) {
			return e
		}
	}
	return syscall.EIO
}

func isGone(err error) bool {
	return errors.Is(err, ingest.ErrNotExist) || errors.Is(err, nsdb.ErrNotExist)
}

func halted(err error) error { return fmt.Errorf("%w: %w", ErrHalted, err) }
