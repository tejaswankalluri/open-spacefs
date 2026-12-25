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
	PhaseVerify  = "verify"   // compare a moved drive with its old files, in files
	PhaseMount   = "mount"
	PhaseUpload  = "upload" // in changes
	PhaseStop    = "stop"   // ospacefs itself says this while it waits for the end of a daemon
)

// Arguments of the daemon that the user has to decide about. ospacefs passes them on.
const (
	ArgNoWayBack = "-no-way-back" // use a moved drive, after which nobody can go back
	ArgAccept    = "-accept"      // with the ID of the problems that the user accepts
	ArgUseFolder = "-use-folder"  // with the ID of the folder of the drive's earlier address
	ArgNewFolder = "-new-folder"  // the drive is a copy; leave the folder of the other one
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
	CallChanges = "changes" // the Result is a []Change
	CallCleanup = "cleanup" // look for data that nobody needs; deletes nothing

	// These two take a Wait. The Result is the Status after it. All is uploaded only
	// if its Pending is known to be 0.
	CallSync = "sync" // upload what was changed so far
	CallStop = "stop" // unmount, upload, end; goes on if the connection breaks

	// These two need an ID, which says what the user has seen and agreed to.
	CallDiscard    = "discard"     // give up one Change
	CallClearAlarm = "clear-alarm" // let the collector go on after an alarm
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
}

// ErrRequest means that this build does not understand a Request, or that it is not
// complete. Nothing may be done for it. Answer with messages.OtherVersion.
var ErrRequest = errors.New("control: unknown request")

// calls says which fields each one takes.
var calls = map[string]struct{ wait, id bool }{
	CallStatus: {}, CallChanges: {}, CallCleanup: {},
	CallSync: {wait: true}, CallStop: {wait: true},
	CallDiscard: {id: true}, CallClearAlarm: {id: true},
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

	Stored *Stored `json:"stored,omitempty"`
	// Details has technical values for people who look for a fault.
	Details map[string]any `json:"details,omitempty"`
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

// Change is one that cannot be uploaded.
type Change struct {
	ID     string           `json:"id"`
	Path   string           `json:"path"`
	At     time.Time        `json:"at"`
	Size   maybe.Int        `json:"size"`
	Reason messages.Message `json:"reason"`
}
