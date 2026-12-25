package localstate

import (
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"strings"

	"github.com/tejaswankalluri/open-spacefs/internal/ingest"
	"github.com/tejaswankalluri/open-spacefs/internal/maybe"
	"github.com/tejaswankalluri/open-spacefs/internal/wal"
)

// These look at the folder of a drive without changing it. Whatever cannot be read
// counts as Unknown.

// Used says whether this computer has used the drive.
func Used(dir string) maybe.Bool {
	_, err := ReadAdmitted(dir)
	switch {
	case err == nil:
		return maybe.Yes
	case errors.Is(err, fs.ErrNotExist):
		return maybe.No
	}
	return maybe.Unknown
}

// Changes says whether there may be changes that exist only in this folder. While the
// drive is mounted the answer is Unknown.
//
// It reads all of the write log, so it can take a while, and has it locked for so long. A
// daemon that starts meanwhile fails with wal.ErrLocked. So this is for whoever starts the
// daemon afterwards, or does not want one to start; not for a mere look, such as status.
//
// Any record of a change that is not released counts, also if the change may be in the
// bucket already.
func Changes(dir string) maybe.Bool {
	entries, err := os.ReadDir(dir)
	if errors.Is(err, fs.ErrNotExist) {
		return maybe.No
	}
	if err != nil {
		return maybe.Unknown
	}
	log := false
	for _, e := range entries {
		switch name := e.Name(); {
		case name == WALDir:
			log = true
		case strings.HasPrefix(name, OldWALPrefix), strings.HasPrefix(name, NewWALPrefix):
			return maybe.Yes
		case name == SavedDir:
			if saved, err := os.ReadDir(filepath.Join(dir, name)); err != nil {
				return maybe.Unknown
			} else if len(saved) > 0 {
				return maybe.Yes
			}
		}
	}
	if !log {
		return maybe.No
	}
	s, err := wal.OpenSalvage(filepath.Join(dir, WALDir), wal.SalvageOptions{})
	if err != nil {
		return maybe.Unknown
	}
	defer s.Close()
	changes := 0
	if s.Report().Live > 0 {
		err := s.Records(func(r wal.SalvagedRecord) error {
			if r.State == wal.StateLive && !ingest.IsBookkeeping(r.Type) {
				changes++
			}
			return nil
		})
		if err != nil {
			return maybe.Unknown
		}
	}
	r := s.Report() // Records can find more damage
	switch {
	case changes > 0:
		return maybe.Yes
	case r.Unknown+len(r.Damage)+len(r.Damaged)+len(r.Missing) > 0:
		return maybe.Unknown
	}
	return maybe.No
}
