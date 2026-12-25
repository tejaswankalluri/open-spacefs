// Package control has what ospacefs and its daemon say to each other about a drive of
// the new format. All of it is JSON, one value per line.
//
// When a daemon starts, it writes StartEvents into the pipe that StartFD names, until
// one of them has Ready or Error. Later it answers on a socket: a Request, then
// Replies until one has End. A pipe or a connection that ends earlier has failed, and
// nobody knows then what the daemon has done.
//
// The two programs may be of different builds. Fields are only ever added. Whoever
// reads events and replies ignores what it does not know. A Request is different: a
// daemon that ignored a field would do more than it was asked for. See ReadRequest.
// The zero value of a field never says that all is well.
//
// The daemon of an old drive writes nothing into the pipe, and ospacefs asks its
// address for /readyz instead. So a daemon that does write must send its first event
// before it listens there, and must not be ready there before it has sent Ready.
//
// While there is something to do, however long it takes, the daemon says something at
// least every Heartbeat. An event or reply without any field will do. After Silence
// ospacefs takes it for stuck.
package control

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"path/filepath"
	"slices"
	"time"

	"github.com/tejaswankalluri/open-spacefs/internal/maybe"
	"github.com/tejaswankalluri/open-spacefs/internal/messages"
)

// StartFD is the environment variable with the number of the file descriptor for
// StartEvents. The daemon must set close-on-exec on it, or programs that it starts
// keep the pipe open.
const StartFD = "OSPACEFS_START_FD"

const (
	Heartbeat = 10 * time.Second
	Silence   = 60 * time.Second
)

// StartEvent is what a daemon says while it starts.
type StartEvent struct {
	Progress *Progress         `json:"progress,omitempty"`
	Warning  *messages.Message `json:"warning,omitempty"`
	Error    *messages.Message `json:"error,omitempty"` // it ends
	Ready    *Ready            `json:"ready,omitempty"`
}

// Phases of a Progress. Others may come later.
const (
	PhaseOpen    = "open"     // read what this computer has
	PhaseCatchUp = "catch-up" // read what is new in the bucket
	PhaseMount   = "mount"
	PhaseUpload  = "upload" // in changes
	PhaseStop    = "stop"   // ospacefs itself says this while it waits for the end of a daemon
)

// Progress says what is being done. Total is 0 if nobody knows how much there is.
type Progress struct {
	Phase string `json:"phase"`
	Done  int64  `json:"done,omitempty"`
	Total int64  `json:"total,omitempty"`
}

// Ready says that the drive is mounted. Without a socket it counts as a failure.
type Ready struct {
	MountPoint string `json:"mountpoint"`
	Socket     string `json:"socket"`
	AdminAddr  string `json:"admin_addr"`
}

// Calls on the socket.
const (
	CallStatus  = "status"  // the Result is a Status
	CallChanges = "changes" // the Result is a []Change: all that cannot be uploaded
	CallCleanup = "cleanup" // look for data that nobody needs; deletes nothing

	// CallCheckpoint writes a list of all files into the bucket if there were changes
	// since the last one: until then, what was deleted counts as used. The Result is a
	// Checkpoint.
	CallCheckpoint = "checkpoint"

	// These are about freeing space in the bucket. The Result is the Status after it.
	CallCleanupOn   = "cleanup-on" // from now on, once a day; also after the next mount
	CallCleanupOff  = "cleanup-off"
	CallCleanupNow  = "cleanup-now"  // do it once now, without the longest part of the wait
	CallCleanupTake = "cleanup-take" // do it on this computer from now on, not on another one

	// These two take a Wait. The Result is the Status after it. All is uploaded only
	// if its Pending is known to be 0.
	CallSync = "sync" // upload what was changed so far
	CallStop = "stop" // unmount, upload, end; goes on if the connection breaks

	// CallSave writes a copy of one Change, which it needs the ID of, into Folder. The
	// Result is a Saved.
	CallSave = "save"
	// CallDiscard gives up the changes with these IDs for good, all or none. There is no
	// way to say "all of them". The Result is empty.
	CallDiscard = "discard"

	// These need an ID, which says what the user has seen and agreed to.
	CallClearAlarm  = "clear-alarm"  // let the collector go on after an alarm
	CallCleanupSeen = "cleanup-seen" // stop showing what NeedsYou had about the cleanup
)

// DefaultWait is what a Request without Wait means.
const DefaultWait = 5 * time.Minute

// Request begins a connection. The daemon reads it with ReadRequest.
type Request struct {
	Call string `json:"call"`
	// Wait is the longest time that the upload may take. Whatever is left then stays
	// on this computer.
	Wait time.Duration `json:"wait,omitempty"`
	ID   string        `json:"id,omitempty"`
	// IDs is for CallDiscard.
	IDs []string `json:"ids,omitempty"`
	// Folder is for CallSave: a full path. It has to exist, and must not be in the drive
	// itself.
	Folder string `json:"folder,omitempty"`
}

// ErrRequest means that this build does not understand a Request, or that it is not
// complete. Nothing may be done for it. Answer with messages.OtherVersion.
var ErrRequest = errors.New("control: unknown request")

// calls says which fields each one takes.
var calls = map[string]struct{ wait, id, ids, folder bool }{
	CallStatus: {}, CallChanges: {}, CallCleanup: {}, CallCheckpoint: {},
	CallCleanupOn: {}, CallCleanupOff: {}, CallCleanupNow: {}, CallCleanupTake: {},
	CallSync: {wait: true}, CallStop: {wait: true},
	CallSave: {id: true, folder: true}, CallDiscard: {ids: true},
	CallClearAlarm: {id: true}, CallCleanupSeen: {id: true},
}

// ReadRequest reads a Request and refuses all that this build does not know. A newer
// command may have said something in a new field that limits what is to be done.
func ReadRequest(r io.Reader) (Request, error) {
	var req Request
	in := json.NewDecoder(io.LimitReader(r, 64<<10))
	in.DisallowUnknownFields()
	if err := in.Decode(&req); err != nil {
		return Request{}, fmt.Errorf("%w: %w", ErrRequest, err)
	}
	takes, ok := calls[req.Call]
	switch {
	case !ok:
		return Request{}, fmt.Errorf("%w: %q", ErrRequest, req.Call)
	case req.Wait < 0 || req.Wait != 0 && !takes.wait:
		return Request{}, fmt.Errorf("%w: %s with wait %v", ErrRequest, req.Call, req.Wait)
	case (req.ID != "") != takes.id:
		return Request{}, fmt.Errorf("%w: %s with ID %q", ErrRequest, req.Call, req.ID)
	case (len(req.IDs) > 0) != takes.ids || slices.Contains(req.IDs, ""):
		return Request{}, fmt.Errorf("%w: %s with IDs %q", ErrRequest, req.Call, req.IDs)
	case (req.Folder != "") != takes.folder || takes.folder && !filepath.IsAbs(req.Folder):
		return Request{}, fmt.Errorf("%w: %s with folder %q", ErrRequest, req.Call, req.Folder)
	}
	if takes.wait && req.Wait == 0 {
		req.Wait = DefaultWait
	}
	return req, nil
}

// Reply is an answer to a Request. End without Error says only that the call has
// ended. What came of it is in the Result, which each call has.
type Reply struct {
	Progress *Progress         `json:"progress,omitempty"`
	Error    *messages.Message `json:"error,omitempty"`
	Result   json.RawMessage   `json:"result,omitempty"`
	End      bool              `json:"end,omitempty"`
}

// Status says how a drive is. The daemon also writes it to a file when it ends, for
// the time when the drive is not mounted.
type Status struct {
	Space      string    `json:"space"`
	MountPoint string    `json:"mountpoint"`
	At         time.Time `json:"at"`

	Online bool `json:"online"` // the bucket has answered lately
	// Pending is the number of changes that are not uploaded. Oldest is when the first
	// of them was made.
	Pending maybe.Int `json:"pending"`
	Oldest  time.Time `json:"oldest,omitzero"`
	// NeedsYou is what will not get better without the user. That there is nothing in
	// it means something only if the daemon has Looked: at the bucket, for all that
	// can go wrong with the drive.
	NeedsYou []messages.Message `json:"needs_you,omitempty"`
	Looked   time.Time          `json:"looked,omitzero"`
	Events   []Event            `json:"events,omitempty"`
	// Changes are those that cannot be uploaded, for the time after the drive is unmounted.
	// It is null if nobody could tell, and before that: then CallChanges has them.
	Changes []Change `json:"changes"`

	Stored  *Stored  `json:"stored,omitempty"`
	Cleanup *Cleanup `json:"cleanup,omitempty"`
	// Details has technical values for people who look for a fault.
	Details map[string]any `json:"details,omitempty"`
}

// Cleanup is how it stands with freeing space in the bucket. All times are by the clock of
// the storage service.
type Cleanup struct {
	On      bool `json:"on"`
	Running bool `json:"running"`
	// Known is false if nobody can say the rest right now.
	Known bool      `json:"known"`
	Last  time.Time `json:"last,omitzero"` // when it looked last, and to the end
	// Waiting are the bytes that nobody needs and that are still in the bucket. From about
	// Next on, NextBytes of them go. AtOnce would not have to wait if the user says so.
	Waiting   int64     `json:"waiting_bytes"`
	Next      time.Time `json:"next,omitzero"`
	NextBytes int64     `json:"next_bytes,omitempty"`
	AtOnce    int64     `json:"at_once_bytes"`
	Freed     int64     `json:"freed_bytes"`               // by this computer so far
	FreedNow  int64     `json:"freed_now_bytes,omitempty"` // only after CallCleanupNow
	// Elsewhere is set if another computer does it, at least until then.
	Elsewhere time.Time `json:"elsewhere_until,omitzero"`
	// Alarm is the ID of the alarm because of which nothing is deleted, for CallClearAlarm.
	Alarm string `json:"alarm,omitempty"`
	Error string `json:"error,omitempty"` // why it did not get to the end the last time
}

// Checkpoint is what came of CallCheckpoint.
type Checkpoint struct {
	// Wait is set if there are changes since the last one, but that is so new that there
	// may be another one only after this time.
	Wait time.Duration `json:"wait,omitempty"`
}

// Stored is how much is in the bucket, as of a sweep.
type Stored struct {
	Bytes maybe.Int `json:"bytes"`
	At    time.Time `json:"at"`
}

// Event is something that happened to a file and that its user should know.
type Event struct {
	At      time.Time        `json:"at"`
	Path    string           `json:"path"`
	Message messages.Message `json:"message"`
}

// Change is all that was done to one file or folder and cannot be uploaded.
type Change struct {
	ID   string    `json:"id"`          // another one after any further change
	Path string    `json:"path"`        // empty if it is not known
	Type string    `json:"type"`        // "file", "folder" or "link"
	Op   string    `json:"op"`          // as in ingest.Event
	At   time.Time `json:"at,omitzero"` // of the last change
	Size maybe.Int `json:"size"`        // of the file, if HasContent
	// HasContent says that CallSave can do something with it.
	HasContent bool `json:"has_content"`
	// New says that the bucket does not have it, so it is gone after CallDiscard.
	New bool `json:"new"`
	// With are the IDs that CallDiscard needs together with this one.
	With []string `json:"with,omitempty"`
	// Copy is the last complete file that CallSave has written of it since the mount. The
	// user may have deleted it.
	Copy   string           `json:"copy,omitempty"`
	Reason messages.Message `json:"reason"`
}

// Saved is the copy of a Change.
type Saved struct {
	File string `json:"file"`
	Size int64  `json:"size"`
	// Complete is false if something is missing. List is a text file that says what, and
	// the file has zeros in these places.
	Complete bool   `json:"complete"`
	List     string `json:"list,omitempty"`
	// Missing is how many bytes are missing. It is not known if there may be more than
	// what was found.
	Missing maybe.Int `json:"missing"`
}
