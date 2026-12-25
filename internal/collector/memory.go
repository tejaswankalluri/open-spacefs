package collector

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"time"

	"github.com/tejaswankalluri/open-spacefs/internal/metalog"
	"github.com/tejaswankalluri/open-spacefs/internal/pack"
)

const memoryFormat = 1

// Memory is what a machine knows from its earlier sweeps of one drive.
type Memory struct {
	Format int        `json:"format"`
	Space  string     `json:"space"`
	LogID  metalog.ID `json:"log_id"`
	// Time and End are of the last complete sweep: the server's time in Unix
	// milliseconds, and the end of the log. Checkpoint is the one it began with, and
	// CheckpointSince when a sweep first did so.
	Time            int64      `json:"time"`
	End             uint64     `json:"end"`
	EndNonce        metalog.ID `json:"end_nonce"`
	Checkpoint      uint64     `json:"checkpoint"`
	CheckpointSince int64      `json:"checkpoint_since"`
	// Packs are those that every sweep since then has found to be garbage of the
	// same kind.
	Packs map[pack.ID]Entry `json:"packs"`
	// Lists are the pages with the chunk lists of long files.
	Lists map[pack.Hash]List `json:"lists,omitempty"`
	// Alarm are packs that were dead and then in use. That cannot be, so either this
	// package or the log is wrong, and nothing may be deleted until somebody has
	// looked at it.
	Alarm []pack.ID `json:"alarm,omitempty"`

	show bool // from a sweep without Config.Local
}

// Entry says since when a pack is garbage, by the server's clock.
type Entry struct {
	Reason Reason `json:"reason"`
	Since  int64  `json:"since"` // Unix milliseconds
}

// List is what a page with a chunk list says. It is known by the hash of the page.
type List struct {
	Len   int64             `json:"len"`              // bytes of the file it covers
	Packs map[pack.ID]int64 `json:"packs,omitempty"`  // and how many bytes of each it uses
	Block int64             `json:"blocks,omitempty"` // bytes in blocks of v1/v2
}

// Load reads the memory file. If there is none, or it cannot be used, the result is
// nil: then all waiting begins again. The error is only for the log.
func Load(path, space string) (*Memory, error) {
	b, err := os.ReadFile(path)
	if errors.Is(err, fs.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("collector: read memory: %w", err)
	}
	sum, body, _ := bytes.Cut(b, []byte("\n"))
	if want := sha256.Sum256(body); string(sum) != hex.EncodeToString(want[:]) {
		return nil, fmt.Errorf("collector: %s is damaged", path)
	}
	m := &Memory{}
	if err := json.Unmarshal(body, m); err != nil {
		return nil, fmt.Errorf("collector: read memory: %w", err)
	}
	if m.Format != memoryFormat || m.Space != space {
		return nil, fmt.Errorf("collector: %s has format %d and is of space %q", path, m.Format, m.Space)
	}
	return m, nil
}

// Save replaces the memory file. The memory of a sweep that was only for show must not
// take the place of a real one, so it returns ErrForShow for that.
func (m *Memory) Save(path string) (err error) {
	if m.show {
		return ErrForShow
	}
	body, err := json.Marshal(m)
	if err != nil {
		return fmt.Errorf("collector: %w", err)
	}
	sum := sha256.Sum256(body)
	f, err := os.CreateTemp(filepath.Dir(path), filepath.Base(path)+".*.tmp")
	if err != nil {
		return fmt.Errorf("collector: %w", err)
	}
	defer func() {
		if err != nil {
			_ = os.Remove(f.Name())
			err = fmt.Errorf("collector: write memory: %w", err)
		}
	}()
	_, err = f.Write(append([]byte(hex.EncodeToString(sum[:])+"\n"), body...))
	if err = errors.Join(err, f.Sync(), f.Close()); err != nil {
		return err
	}
	// If the new name is lost in a crash, the old file is there, which only delays.
	return os.Rename(f.Name(), path)
}

// usable returns m if it is about this log and not from the future, or else an
// empty one. now is the server's time.
func (m *Memory) usable(space string, logID metalog.ID, now time.Time) *Memory {
	if m == nil || m.Format != memoryFormat || m.Space != space || m.LogID != logID {
		return &Memory{}
	}
	if now.Before(time.UnixMilli(m.Time).Add(-clockSlack)) {
		// One of the times is wrong, so no wait can be trusted. The rest does not
		// depend on the time.
		c := *m
		c.Packs, c.Time, c.CheckpointSince = nil, 0, 0
		return &c
	}
	return m
}
