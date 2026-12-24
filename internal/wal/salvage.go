package wal

import (
	"context"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"io/fs"
	"math"
	"os"
	"path/filepath"
	"slices"
)

// State says whether a salvaged record still has to be replayed.
type State uint8

const (
	// StateUnknown: what would tell whether the record was released is damaged
	// or missing. Replaying it might put old data over newer data, so somebody
	// has to decide.
	StateUnknown State = iota
	// StateLive: the record was not released.
	StateLive
	// StateReleased: the record is finished and must not be replayed.
	StateReleased
)

func (s State) String() string {
	return [...]string{"unknown", "live", "released"}[s]
}

// SalvagedRecord is an intact record found in a damaged log.
type SalvagedRecord struct {
	Record
	State State
	// Why explains StateUnknown.
	Why string
	// Doubtful: this may not be a record of the log at all, but an old one that
	// a user stored inside a file, for example with a copy of this directory.
	// It is then never reported as live.
	Doubtful bool

	crc uint32
}

// Damage is a part of a file that could not be used.
type Damage struct {
	Path   string
	Offset int64
	Length int64 // 0 if the file is missing or cannot be opened
	Reason string
}

// SeqRange is an inclusive range.
type SeqRange struct{ First, Last uint64 }

// SalvageReport sums up what is left of a log.
type SalvageReport struct {
	ID uint64 // 0 if no file reveals it

	// Intact records, and the size of their payloads.
	Live, Released, Unknown                int
	LiveBytes, ReleasedBytes, UnknownBytes int64

	Damage []Damage
	// Damaged lists records of which only the header is intact.
	Damaged []SalvagedRecord
	// Missing has the numbers of all places where a record was lost without a
	// trace of its own, unless it is known to be released. That number is the
	// record's Seq, except for a relocated copy: then the record had some lower
	// Seq, which cannot be told. So if Missing is not empty, any older record not
	// found may be lost as well. Some numbers may never have been used. Last is
	// math.MaxUint64 if there is no telling where the loss ends.
	Missing []SeqRange
	// SyncedLoss: Damaged or Missing includes records that had been synced and
	// are not known to be released. If false, nothing indicates such a loss; the
	// end of the log can still have been cut off without leaving a trace.
	SyncedLoss bool
	// Truncated: one of the lists above has reached 100,000 entries and is cut
	// off there.
	Truncated bool
	// Unlocked: the lock file is missing, so a process that has the log open
	// would not have been noticed.
	Unlocked bool
}

// Salvage gives read-only access to a log that Open refuses with ErrCorrupt. It
// never changes, creates or deletes anything in the directory. It is not safe
// for concurrent use.
//
// A program that repairs a log should:
//
//  1. Make sure that nothing uses the log, and call OpenSalvage. ErrLocked means
//     that something does. ErrUnsupported means that a newer build is needed; stop.
//  2. Show the Report: the damage, the damaged and missing records, whether
//     synced data was lost. If Unlocked, ask whether any process is running.
//  3. Go through Records. Drop those known, by (ID, Seq), to be committed.
//     Live ones are kept without asking.
//  4. For the unknown ones, show the file, offset, size and Why, and ask, per
//     file: keep or leave out? The default is to leave them out, because an old
//     write replayed over a newer one destroys data. Doubtful ones are asked
//     about separately. Save the payload of whatever is left out elsewhere, with
//     Read, if the user wants to look at it. Released records need no question.
//  5. Ask for confirmation, then Rewrite into a new directory next to the old
//     one and Close.
//  6. Rename the damaged directory to a name that says so, then the new one into
//     its place, and sync the parent directory. Tell the user where the old one
//     is, that it must never be put back, and that only they should delete it.
//
// Missing or damaged records can leave holes in files. The program must name
// the files that Damaged refers to, and say that others may be affected too if
// Missing is not empty.
type Salvage struct {
	dir  string
	fs   fsys
	lock io.Closer

	id     uint64
	report SalvageReport

	segs   []*salvageSeg // by ID
	copies []salvageCopy // relocated or damaged ones, by Seq, then LSN
	// released holds the Seqs marked as released in any segment.
	released  ranges
	explained ranges // IDs of segments that were deleted on purpose
	lost      ranges // LSNs of frames that were not found
	maxLost   uint64
	synced    uint64 // highest LSN known to have been durable
	// unsure is the first segment that may have held any record and whose
	// release marks are damaged; 0 if there is none.
	unsure     uint64
	maxPayload int64
	items      int // see salvageMaxItems

	cur *salvageFile // last file used by Read
}

// OpenSalvage examines the log in dir, reading it in full. Memory use does not
// depend on the amount of data: it is about 40 bytes per relocated record,
// damaged place and release mark. With more than 16 million of these in total it
// gives up with an error.
func OpenSalvage(dir string) (*Salvage, error) { return openSalvage(dir, osFS{}) }

func openSalvage(dir string, fsys fsys) (_ *Salvage, err error) {
	s := &Salvage{fs: fsys}
	if s.dir, err = filepath.Abs(dir); err != nil {
		return nil, fmt.Errorf("wal: %w", err)
	}
	s.lock, err = s.fs.Lock(filepath.Join(s.dir, "lock"), false)
	if errors.Is(err, fs.ErrNotExist) {
		s.report.Unlocked = true
	} else if err != nil {
		return nil, err
	}
	defer func() {
		if err != nil {
			s.Close()
		}
	}()
	if err := s.load(); err != nil {
		return nil, err
	}
	if err := s.scan(); err != nil {
		return nil, err
	}
	if err := s.sum(); err != nil {
		return nil, err
	}
	return s, nil
}

// Close releases the lock.
func (s *Salvage) Close() error {
	if s.cur != nil {
		s.cur.f.Close()
		s.cur = nil
	}
	if s.lock == nil {
		return nil
	}
	lock := s.lock
	s.lock = nil
	return lock.Close()
}

// ID is the ID of the damaged log, or 0 if no file reveals it.
func (s *Salvage) ID() uint64 { return s.id }

// Report describes the damage. The caller must not change it.
func (s *Salvage) Report() SalvageReport { return s.report }

// Records calls fn for each intact record in Seq order, exactly once even if
// there are several copies. It stops at the first error from fn or from reading.
func (s *Salvage) Records(fn func(SalvagedRecord) error) error {
	return s.walk(func(r SalvagedRecord, intact bool) error {
		if !intact {
			return nil
		}
		return fn(r)
	})
}

// Read returns the verified payload of a record passed to Records.
func (s *Salvage) Read(r SalvagedRecord) ([]byte, error) {
	i, ok := s.find(r.Segment)
	if !ok {
		return nil, fmt.Errorf("wal: no segment %d", r.Segment)
	}
	f, err := s.file(s.segs[i])
	if err != nil {
		return nil, err
	}
	if r.Location.Offset < 0 || r.Length < 0 || r.Location.Offset > f.size-r.Length {
		return nil, fmt.Errorf("wal: invalid location %+v", r.Location)
	}
	b := make([]byte, r.Length)
	f.readAt(b, r.Location.Offset)
	if crc32.Checksum(b, castagnoli) != r.crc {
		return nil, &CorruptError{f.path, r.Location.Offset - frameHeaderSize, "payload checksum mismatch"}
	}
	return b, nil
}

// Rewrite creates a new log in dir with those live and unknown records for which
// keep returns true. They keep their order but get new Seqs, and the log a new
// ID. Released records are never offered to keep. If written is not nil, it is
// told the place of each record in the new log; none of it counts until Rewrite
// returns nil.
//
// Dir must not exist. It appears complete and durable, or not at all: the log is
// built in dir+".partial", which must not exist either and stays behind only
// if the process dies.
func (s *Salvage) Rewrite(ctx context.Context, dir string, keep func(SalvagedRecord) bool, written func(SalvagedRecord, Location)) error {
	return s.rewrite(ctx, osFS{}, dir, keep, written)
}

func (s *Salvage) rewrite(ctx context.Context, fsys fsys, dir string, keep func(SalvagedRecord) bool, written func(SalvagedRecord, Location)) (err error) {
	if dir, err = filepath.Abs(dir); err != nil {
		return fmt.Errorf("wal: %w", err)
	}
	partial := dir + ".partial"
	for _, d := range []string{dir, partial} {
		if _, err := os.Lstat(d); err == nil {
			return fmt.Errorf("wal: %s: %w", d, fs.ErrExist)
		} else if !errors.Is(err, fs.ErrNotExist) {
			return fmt.Errorf("wal: %w", err)
		}
	}
	if rel, err := filepath.Rel(s.dir, dir); err == nil && filepath.IsLocal(rel) {
		return fmt.Errorf("wal: %s is inside the damaged log", dir)
	}
	// Nothing is released here, so an append that hits a cap would never return.
	l, err := Open(partial, Options{
		SegmentSize: max(DefaultSegmentSize, segHeaderSize+frameHeaderSize+s.maxPayload),
		MaxBytes:    1 << 62, MaxRecords: math.MaxInt, fs: fsys,
	})
	defer func() {
		if err != nil {
			names, _ := fsys.ReadDir(partial)
			for _, name := range names {
				_ = fsys.Remove(filepath.Join(partial, name))
			}
			_ = fsys.Remove(partial)
		}
	}()
	if err != nil {
		return err
	}
	err = s.Records(func(r SalvagedRecord) error {
		if r.State == StateReleased || !keep(r) {
			return nil
		}
		b, err := s.Read(r)
		if err != nil {
			return err
		}
		loc, err := l.Append(ctx, r.Header, b)
		if err == nil && written != nil {
			written(r, loc)
		}
		return err
	})
	if err = errors.Join(err, l.Close()); err != nil {
		return err
	}
	if err = fsys.SyncDir(partial); err == nil {
		err = fsys.Rename(partial, dir)
	}
	if err != nil {
		return fmt.Errorf("wal: %w", err)
	}
	if err := fsys.SyncDir(filepath.Dir(dir)); err != nil {
		return fmt.Errorf("wal: %s is complete but may not survive a power loss: %w", dir, err)
	}
	return nil
}

func (s *Salvage) find(id uint64) (int, bool) {
	return slices.BinarySearchFunc(s.segs, id, func(seg *salvageSeg, id uint64) int {
		if seg.id < id {
			return -1
		} else if seg.id > id {
			return 1
		}
		return 0
	})
}
