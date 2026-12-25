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

const (
	fileFormat = 1
	maxNews    = 50
)

// file is all that a Collector keeps on this machine.
type file struct {
	Format int    `json:"format"`
	Space  string `json:"space"`
	// Owner is this machine in the lease. It stays for as long as the file does.
	Owner metalog.ID `json:"owner"`
	// Generation is that of the namespace that the memory belongs to.
	Generation string  `json:"generation"`
	Memory     *Memory `json:"memory,omitempty"`

	// Next is when to sweep again, by the clock of this machine, and Fails how often
	// in a row it did not work.
	Next  int64 `json:"next,omitempty"`
	Fails int   `json:"fails,omitempty"`
	// Extra says that Next is the one sweep after a normal one, see moreAfter.
	Extra bool `json:"extra,omitempty"`

	Last  Summary `json:"last"`
	Lease Lease   `json:"lease"`
	// Mark is the epoch of the alarm that this machine has seen in ROOT, 0 for none.
	Mark       uint64    `json:"mark,omitempty"`
	AlarmSince time.Time `json:"alarm_since,omitzero"`
	// Marked are the packs of the alarm in Memory at that time. Who clears the alarm of
	// ROOT on another machine knows nothing of those that were found after it.
	Marked []pack.ID `json:"marked,omitempty"`
	News   []News    `json:"news,omitempty"`
	// Floor is the oldest ROOT with the present log floor that this machine has seen. Without
	// it a drive on which ROOT changes all the time would keep its old segments.
	Floor *floor `json:"floor,omitempty"`
	Err   string `json:"err,omitempty"`
	Freed int64  `json:"freed,omitempty"`
}

type floor struct {
	LogID metalog.ID `json:"log_id"`
	Seq   uint64     `json:"seq"`
	Seen  int64      `json:"seen"` // when ROOT was written, by the server's clock
}

// errDamaged is for a file that will never be readable again.
var errDamaged = errors.New("collector: the memory is damaged")

// Load reads the memory of a Collector, for a dry run by somebody else. If there is
// none, or it cannot be used, the result is nil: then all waiting begins again. The
// error is only for the log.
func Load(path, space string) (*Memory, error) {
	f, err := loadFile(path, space)
	if f == nil {
		return nil, err
	}
	return f.Memory, nil
}

func loadFile(path, space string) (*file, error) {
	b, err := os.ReadFile(path)
	if errors.Is(err, fs.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("collector: read memory: %w", err)
	}
	sum, body, _ := bytes.Cut(b, []byte("\n"))
	if want := sha256.Sum256(body); string(sum) != hex.EncodeToString(want[:]) {
		return nil, fmt.Errorf("%w: %s has a wrong checksum", errDamaged, path)
	}
	f := &file{}
	if err := json.Unmarshal(body, f); err != nil {
		return nil, fmt.Errorf("%w: %s: %v", errDamaged, path, err)
	}
	if f.Format != fileFormat || f.Space != space || f.Owner.IsZero() {
		return nil, fmt.Errorf("%w: %s has format %d and is of space %q", errDamaged, path, f.Format, f.Space)
	}
	return f, nil
}

// encode returns the bytes of the file. The memory of a sweep that was only for show
// must not take the place of a real one.
func (f *file) encode() ([]byte, error) {
	if f.Memory != nil && f.Memory.show {
		return nil, ErrForShow
	}
	body, err := json.Marshal(f)
	if err != nil {
		return nil, fmt.Errorf("collector: %w", err)
	}
	sum := sha256.Sum256(body)
	return append([]byte(hex.EncodeToString(sum[:])+"\n"), body...), nil
}

// replace puts data in the place of the file at path.
func replace(path string, data []byte) (err error) {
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
	_, err = f.Write(data)
	if err = errors.Join(err, f.Sync(), f.Close()); err != nil {
		return err
	}
	// If the new name is lost in a crash, the old file is there, which only delays.
	return os.Rename(f.Name(), path)
}
