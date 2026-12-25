package nsdb

import (
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"path/filepath"
)

const generationFile = "generation"

// Generation names the database. It stays the same until the database is moved aside and
// started from empty. Replace keeps it, although that fills the database anew, and so does a
// copy of the folder. If it cannot be read, the database gets a new one: whoever asks must
// not take a new database for the one it knew.
func (d *DB) Generation() (string, error) {
	path := filepath.Join(d.live(), generationFile)
	var id [16]byte
	if b, err := os.ReadFile(path); err == nil && len(b) == hex.EncodedLen(len(id)) {
		if _, err := hex.Decode(id[:], b); err == nil {
			return string(b), nil
		}
	}
	_, _ = rand.Read(id[:]) // never fails
	s := hex.EncodeToString(id[:])
	f, err := os.OpenFile(path+".new", os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o600)
	if err == nil {
		_, err = f.WriteString(s)
		err = errors.Join(err, syncFile(f), f.Close())
	}
	if err == nil {
		err = os.Rename(path+".new", path)
	}
	if err != nil {
		return "", fmt.Errorf("nsdb: %w", err)
	}
	return s, syncDir(d.live())
}
