// Package messages says in plain words what an error means for the user and their
// files, and what to do next.
package messages

import (
	"errors"
	"strings"

	"github.com/tejaswankalluri/open-spacefs/internal/maybe"
)

// ErrNoCheckpoints goes around the reason why this computer makes no more checkpoints
// of a drive. The reason alone would be explained as something worse:
// fmt.Errorf("%w: %w", ErrNoCheckpoints, reason).
var ErrNoCheckpoints = errors.New("messages: no more checkpoints until the next mount")

// Message is an error for people.
type Message struct {
	Code string `json:"code"` // does not change, for programs
	Text string `json:"text"` // what happened, and what it means for the files
	Next string `json:"next,omitempty"`
	// Detail is the technical text, for the log and for whoever helps.
	Detail string `json:"detail,omitempty"`
}

func (m Message) String() string { return strings.TrimSpace(m.Text + "\n" + m.Next) }

// Error is an error that has been explained already, perhaps by another process.
type Error struct{ Message }

func (e *Error) Error() string { return e.String() }

// About is what the caller knows of the situation. Give what there is.
type About struct {
	Drive string
	// NeverUsed says that this computer has never mounted the drive in the new format.
	// Only then a text may advise to go back to the old one.
	NeverUsed bool
	// Pending is the number of changes that are only on this computer.
	Pending maybe.Int
}

// Commands replaces the names in braces that package importer uses by commands for
// this drive.
func Commands(text, drive string) string {
	return strings.NewReplacer(
		"{test-run}", "ospacefs move check "+drive,
		"{lock}", "ospacefs move lock "+drive,
		"{import}", "ospacefs move start "+drive,
		"{verify}", "ospacefs move verify "+drive,
		"{go-back}", "ospacefs move back "+drive,
		"{copy-out}", "ospacefs move copy-out "+drive+" FOLDER",
	).Replace(text)
}
