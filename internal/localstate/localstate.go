// Package localstate is about the folder in which a computer keeps what it knows
// about a drive of the new format, and changes that are not uploaded yet.
//
// Nobody may delete such a folder just because a file in it is missing or says so:
// only the write log itself knows whether there are changes.
package localstate

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/tejaswankalluri/open-spacefs/internal/metalog"
)

// Files and folders in the folder of a drive.
const (
	DriveFile    = "drive.json"       // Drive
	LockFile     = "lock"             // locked by whoever works on the folder
	UnsentFile   = "unsent"           // there may be changes that are not uploaded
	AdmittedFile = "admitted"         // Admitted
	StatusFile   = "last-status.json" // control.Status when the drive was unmounted
	EventsFile   = "events.json"      // the last []control.Event

	CollectorFile = "collector.json" // memory of the collector
	CleanupFile   = "cleanup.json"   // Cleanup
	SavedDir      = "saved"          // what a repair has put aside
	WALDir        = "wal"            // the write log, which belongs to package drive
	NewWALPrefix  = "wal.new-"       // a write log that a repair is making
	OldWALPrefix  = "wal.damaged-"   // a damaged one that a repair has replaced
)

// Format is the version of this layout. A folder with a higher one belongs to a
// newer build.
const Format = 1

// Address says where a drive is. The Prefix is that of the settings, as it is: the store
// does not clean it, so "home" and "home/" are two places.
type Address struct {
	Endpoint string `json:"endpoint"`
	Bucket   string `json:"bucket"`
	Prefix   string `json:"prefix,omitempty"`
	Space    string `json:"space"`
}

// ID is short, and different for drives of the same name in different buckets. It
// must never change: it is in the names of folders with changes.
func (a Address) ID() string {
	sum := sha256.Sum256([]byte(strings.Join([]string{
		strings.ToLower(strings.TrimRight(a.Endpoint, "/")), a.Bucket, a.Prefix, a.Space,
	}, "\n")))
	return hex.EncodeToString(sum[:4])
}

// Name is the name of the folder of the drive.
func (a Address) Name() string { return a.Space + "-" + a.ID() }

// Drives returns the folder that has the folders of all drives. The argument is the
// folder for the state of ospacefs.
func Drives(state string) string { return filepath.Join(state, "drives") }

// Forgotten returns the folder to which folders of drives are moved that the user
// wants to forget, but that may have changes.
func Forgotten(state string) string { return filepath.Join(state, "forgotten") }

// Dir returns the folder of the drive.
func Dir(state string, a Address) string { return filepath.Join(Drives(state), a.Name()) }

// Socket returns where the daemon of the drive listens. It is not in the folder of
// the drive, as the path of a socket must be shorter than about 100 bytes.
//
// Two state folders are two computers for a drive: each can have a daemon. So the name
// depends on the state folder too.
func Socket(state string, a Address) string {
	sum := sha256.Sum256([]byte(state))
	name := a.ID() + "-" + hex.EncodeToString(sum[:4]) + ".sock"
	run := os.Getenv("XDG_RUNTIME_DIR") // only this user can open it
	if run == "" {
		return filepath.Join(state, "run", name)
	}
	return filepath.Join(run, "open-spacefs", name)
}

// Drive is the content of DriveFile.
type Drive struct {
	Format int `json:"format"`
	Address
	LogID LogID `json:"log_id"` // zero until the drive was read once
}

// Admitted is the content of AdmittedFile: the drive was checked and may be used, also
// without a network. It counts only for one drive, see For.
type Admitted struct {
	LogID LogID     `json:"log_id"`
	At    time.Time `json:"at"`
}

// Cleanup is the content of CleanupFile: what the user wants. Without the file, or if it
// cannot be read, nothing is deleted.
type Cleanup struct {
	On bool `json:"on"`
}

// For reports whether it is about the drive with this log. A zero ID is none: that of a
// drive that was never read, or of a damaged file.
func (a Admitted) For(log metalog.ID) bool {
	return !log.IsZero() && metalog.ID(a.LogID) == log
}

// LogID is a metalog.ID that is readable in a file.
type LogID metalog.ID

func (id LogID) MarshalText() ([]byte, error) {
	return []byte(hex.EncodeToString(id[:])), nil
}

func (id *LogID) UnmarshalText(text []byte) error {
	if hex.DecodedLen(len(text)) != len(id) {
		return hex.ErrLength
	}
	_, err := hex.Decode(id[:], text)
	return err
}

// ErrNewer means that the folder was written by a newer build. Leave it alone.
var ErrNewer = errors.New("localstate: the folder of the drive is from a newer version")

// errContent is for files that are JSON but not what they should be.
var errContent = errors.New("localstate: damaged file")

// ReadDrive reads DriveFile.
func ReadDrive(dir string) (Drive, error) {
	var d Drive
	if err := Read(dir, DriveFile, &d); err != nil {
		return Drive{}, err
	}
	if d.Format > Format {
		return Drive{}, fmt.Errorf("%w: format %d", ErrNewer, d.Format)
	}
	if d.Format < 1 || d.Space == "" || d.Bucket == "" {
		return Drive{}, fmt.Errorf("%w: %s", errContent, filepath.Join(dir, DriveFile))
	}
	return d, nil
}

// ReadAdmitted reads AdmittedFile. The error is fs.ErrNotExist if the drive was never
// admitted.
func ReadAdmitted(dir string) (Admitted, error) {
	var a Admitted
	if err := Read(dir, AdmittedFile, &a); err != nil {
		return Admitted{}, err
	}
	if metalog.ID(a.LogID).IsZero() {
		return Admitted{}, fmt.Errorf("%w: %s", errContent, filepath.Join(dir, AdmittedFile))
	}
	return a, nil
}

// Read reads one of the other small files. For DriveFile and AdmittedFile there are
// ReadDrive and ReadAdmitted, which also look at what is in them.
func Read(dir, name string, into any) error {
	data, err := os.ReadFile(filepath.Join(dir, name))
	if err != nil {
		return err
	}
	if err := json.Unmarshal(data, into); err != nil {
		return fmt.Errorf("%w: %s: %w", errContent, filepath.Join(dir, name), err)
	}
	return nil
}
