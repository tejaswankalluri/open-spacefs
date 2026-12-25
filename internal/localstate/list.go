package localstate

import (
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"strings"

	"github.com/tejaswankalluri/open-spacefs/internal/maybe"
)

// Folder is what can be seen of the folder of a drive at a glance.
type Folder struct {
	Dir string
	// Drive has only the Space, by the name of the folder, if DriveFile cannot be
	// read. Err says why.
	Drive
	Err error
	// Unsent is Yes if there may be changes that are not uploaded. No is what the
	// last daemon has said when it ended. Before anything is deleted, ask Changes.
	Unsent maybe.Bool
}

// ID is that of the address, also if DriveFile cannot be read.
func (f Folder) ID() string {
	name := filepath.Base(f.Dir)
	return name[strings.LastIndexByte(name, '-')+1:]
}

// List returns the folders of all drives.
func List(state string) ([]Folder, error) {
	entries, err := os.ReadDir(Drives(state))
	if errors.Is(err, fs.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	var out []Folder
	for _, e := range entries {
		i := strings.LastIndexByte(e.Name(), '-')
		if !e.IsDir() || i < 1 {
			continue
		}
		f := Folder{Dir: filepath.Join(Drives(state), e.Name())}
		if f.Drive, f.Err = ReadDrive(f.Dir); f.Err != nil {
			f.Space = e.Name()[:i]
		}
		switch _, err := os.Lstat(filepath.Join(f.Dir, UnsentFile)); {
		case err == nil:
			f.Unsent = maybe.Yes
		case errors.Is(err, fs.ErrNotExist):
			f.Unsent = maybe.No
		}
		out = append(out, f)
	}
	return out, nil
}
