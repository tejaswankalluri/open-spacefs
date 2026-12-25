// Package messages says in plain words what an error means for the user and their
// files, and what to do next.
package messages

import (
	"strings"
)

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
	// Used says that this computer has mounted the drive before.
	Used bool
	// Pending is the number of changes that are only on this computer, or -1 if
	// nobody can tell.
	Pending int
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
