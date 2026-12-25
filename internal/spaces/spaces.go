// Package spaces finds out which storage format a drive has.
package spaces

import (
	"fmt"

	"github.com/tejaswankalluri/open-spacefs/internal/localstate"
	"github.com/tejaswankalluri/open-spacefs/internal/maybe"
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
	Gone                  // this computer has used a drive that the bucket does not have
)

var kinds = [...]string{"unknown", "none", "old", "old-locked", "begun", "v3", "going-back", "newer", "damaged", "gone"}

func (k Kind) String() string {
	if k < 0 || int(k) >= len(kinds) {
		return fmt.Sprintf("Kind(%d)", int(k))
	}
	return kinds[k]
}

// Info is what there is of a drive. Whoever mounts, makes, moves or deletes one gets it
// from Detect, never from the bucket alone: see Gone.
type Info struct {
	Name string
	Kind Kind
	// Why explains Damaged and Newer, for the log.
	Why error
	// HasOldFiles says whether there are manifests of the old format. Beside V3 it is
	// Unknown until somebody has looked.
	HasOldFiles maybe.Bool
	// CleanUp says whether the drive went back to the old format, and this has to be
	// ended before another move.
	CleanUp maybe.Bool
	// UsedHere says whether this computer has used the drive in the new format. Unless
	// it is No, never advise to go back to the old one.
	UsedHere maybe.Bool

	// Only for V3:
	LogID metalog.ID
	// Untouched says whether ROOT is as it was made: no computer has mounted the drive.
	Untouched maybe.Bool
}

// combine adds to what the bucket says what this computer knows, in the folder of the
// drive. Detect ends with it.
//
// A drive of the new format that was used does not become an old one, or none, by any
// command. So then the settings point to another place, or somebody has deleted it. To
// mount the old way or to make a new drive would hide that, and the changes here.
func combine(info Info, dir string) Info {
	info.UsedHere = localstate.Used(dir)
	switch info.Kind {
	case None, Old, OldLocked, Begun:
	default:
		return info
	}
	// A first mount that failed leaves a folder. That alone must not keep the user from
	// going back to the old format.
	if info.UsedHere == maybe.No && localstate.Changes(dir) == maybe.No {
		return info
	}
	info.Why = fmt.Errorf("the bucket has: %v. Of the new format there is %s", info.Kind, dir)
	info.Kind = Gone
	return info
}
