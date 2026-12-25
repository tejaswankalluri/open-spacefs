// Package control has what ospacefs and its daemon say to each other about a drive of
// the new format. All of it is JSON, one value per line.
//
// When a daemon starts, it writes StartEvents into the pipe that StartFD names, until
// one of them has Ready or Error. Later it answers on a socket: a Request, then
// Replies until one has End. The two programs may be of different builds, so fields
// are only ever added, and unknown ones are ignored.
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
	"time"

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

// Progress says what is being done. Total is 0 if nobody knows how much there is.
type Progress struct {
	Phase string `json:"phase"`
	Done  int64  `json:"done,omitempty"`
	Total int64  `json:"total,omitempty"`
}

// Ready says that the drive is mounted.
type Ready struct {
	MountPoint string `json:"mountpoint"`
	Socket     string `json:"socket"`
	AdminAddr  string `json:"admin_addr"`
}

// Calls on the socket.
const (
	CallStatus  = "status"  // the Result is a Status
	CallSync    = "sync"    // wait until all changes so far are uploaded
	CallStop    = "stop"    // unmount, upload, end
	CallChanges = "changes" // the Result is a []Change
	CallCleanup = "cleanup" // look for data that nobody needs
)

// Request begins a connection.
type Request struct {
	Call string `json:"call"`
	// Wait is the longest time that sync and stop may take to upload.
	Wait time.Duration `json:"wait,omitempty"`
}

// Reply is an answer to a Request.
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

	Offline bool `json:"offline,omitempty"`
	// Pending is the number of changes that are not uploaded, or -1 if nobody can
	// tell. Oldest is when the first of them was made.
	Pending int       `json:"pending"`
	Oldest  time.Time `json:"oldest,omitzero"`
	// NeedsYou is what will not get better without the user.
	NeedsYou []messages.Message `json:"needs_you,omitempty"`
	Events   []Event            `json:"events,omitempty"`

	Stored *Stored `json:"stored,omitempty"`
	// Details has technical values for people who look for a fault.
	Details map[string]any `json:"details,omitempty"`
}

// Stored is how much is in the bucket, as of a sweep.
type Stored struct {
	Bytes int64     `json:"bytes"`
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
	Size   int64            `json:"size"`
	Reason messages.Message `json:"reason"`
}
