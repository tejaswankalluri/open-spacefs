// Package spaces finds out which storage format a drive has.
package spaces

import (
	"fmt"

	"github.com/tejaswankalluri/open-spacefs/internal/metalog"
)

// Kind says what is in the bucket under the name of a drive.
type Kind int

const (
	Unknown   Kind = iota // nobody could look; never act on it
	None                  // nothing
	Old                   // an old drive that can be used, perhaps an empty one
	OldLocked             // an old drive that is locked for the move
	Begun                 // Create was interrupted
	V3                    // a drive of the new format
	GoingBack             // the way back to the old format was interrupted
	Newer                 // a format that this build does not know
	Damaged               // parts of a drive; change nothing
)

var kinds = [...]string{"unknown", "none", "old", "old-locked", "begun", "v3", "going-back", "newer", "damaged"}

func (k Kind) String() string {
	if k < 0 || int(k) >= len(kinds) {
		return fmt.Sprintf("Kind(%d)", int(k))
	}
	return kinds[k]
}

// Info is what the bucket says about a drive.
type Info struct {
	Name string
	Kind Kind
	// Why explains Damaged and Newer, for the log.
	Why error
	// HasOldFiles says that there are manifests of the old format. Beside V3 it is
	// not looked for.
	HasOldFiles bool
	// CleanUp says that the drive went back to the old format, and that this has to
	// be ended before another move.
	CleanUp bool

	// Only for V3:
	LogID metalog.ID
	// Untouched says that ROOT is as it was made: no computer has mounted the drive.
	Untouched bool
}
