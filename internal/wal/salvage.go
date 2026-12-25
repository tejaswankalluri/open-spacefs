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
	// StateLive: there is no sign that the record was released. The package
	// documentation says under Damage which signs can be lost without a trace.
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
	// Damaged lists records of which only the header is intact. A record that
	// was intact at first, but can no longer be read when Records or Rewrite
	// gets to it, is added here, possibly without its Header and length; the
	// counts above remain as they were.
	Damaged []SalvagedRecord
	// Missing has the numbers of all places where a record was lost without a
	// trace of its own, unless it is known to be released. That number is the
	// record's Seq, except for a relocated copy: then the record had some lower
	// Seq, which is listed as well if a mark with the old copy names it, and no
	// newer segment was deleted in which it may have been released. So if Missing is not empty, any older record not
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
//     The Salvage stays open, and thereby the log locked, until the last step.
//  2. Show the Report: the damage, the damaged and missing records, whether
//     synced data was lost. If Unlocked, ask whether any process is running.
//  3. Go through Records. Drop those known, by (ID, Seq), to be committed.
//     Live ones are kept without asking only if the program can also tell from
//     the metadata that no newer version of the same data was committed. If it
//     cannot, say how many live ones there are and that some may have been
//     released nevertheless (see Damage in the package documentation), and ask
//     once for all of them. The default is to keep them.
//  4. For the unknown ones, show the file, offset, size and Why, and ask, per
//     file: keep or leave out? The default is to leave them out, because an old
//     write replayed over a newer one destroys data. Doubtful ones are asked
//     about separately. Save the payload of whatever is left out elsewhere, with
//     Read, if the user wants to look at it. Released records need no question.
//  5. Ask for confirmation. Check that the disk has room for the payloads kept,
//     plus 80 bytes for each and a few KiB: the old log stays where it is. Then
//     Rewrite into a new directory next to the old one. A directory with that
//     name and the suffix ".partial" is left from an earlier attempt that was
//     killed; ask the user, then delete it. If the target itself exists, choose
//     another name and delete nothing: if Replace was interrupted, it may be the
//     damaged log.
//  6. Look at Report().Damaged again: it lists what could not be read any more
//     and is therefore not in the new log.
//  7. Drop or translate everything that refers to records of the old log: lists
//     of committed (ID, Seq) and stored Locations mean nothing in the new one,
//     which has another ID and starts over with Seq 1. The written callback of
//     Rewrite has the new places.
//  8. Call Replace, with a name for the damaged log that says what it is, and
//     Close. Tell the user where the damaged log is now, that it must never be
//     put back, and that only they should delete it.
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
	// released holds the Seqs marked as released in any segment, and moved those
	// of which there must be a relocated copy. No mark is for a Seq above marked.
	released  ranges
	moved     ranges
	marked    uint64
	explained ranges // IDs of segments that were deleted on purpose
	lost      ranges // LSNs of frames that were not found
	maxLost   uint64
	synced    uint64 // highest LSN known to have been durable
	// unsure is the first segment that may have held any record and whose
	// release marks are damaged; 0 if there is none.
	unsure     uint64
	maxPayload int64
	items      int // see salvageMaxItems

	relocated ranges          // LSNs of relocated copies, once needed
	inReport  map[uint64]bool // Seqs in report.Damaged
	rewritten string          // result of the last successful Rewrite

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
	if err := checkReplacing(s.fs, s.dir); err != nil {
		return nil, err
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
// there are several copies. It stops at the first error from fn. A record that
// can no longer be read is not passed on but added to Report().Damaged.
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
// A record that can no longer be read is left out and added to
// Report().Damaged, even if keep returned true for it.
//
// Dir must not exist, nor be inside the damaged log. It appears complete and durable, or not at all: the log is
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
	if in, err := isInside(dir, s.dir); err != nil {
		return fmt.Errorf("wal: %w", err)
	} else if in {
		return fmt.Errorf("wal: %s is inside the damaged log", dir)
	}
	s.rewritten = ""
	// Nothing is released here, so an append that hits a cap would never return.
	l, err := Open(partial, Options{
		SegmentSize: s.segmentSize(),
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
		if errors.Is(err, ErrCorrupt) {
			s.lostRecord(r)
			return nil
		} else if err != nil {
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
	s.rewritten = dir
	return nil
}

// segmentSize has room for the largest record.
func (s *Salvage) segmentSize() int64 {
	return min(maxSegmentSize, max(DefaultSegmentSize, segHeaderSize+frameHeaderSize+s.maxPayload))
}

// isInside reports whether path, of which only some parents need exist, is
// below dir, whatever links lead there.
func isInside(path, dir string) (bool, error) {
	want, err := os.Stat(dir)
	if errors.Is(err, fs.ErrNotExist) {
		return false, nil
	} else if err != nil {
		return false, err
	}
	parent := filepath.Dir(path)
	real, err := filepath.EvalSymlinks(parent)
	for errors.Is(err, fs.ErrNotExist) && parent != filepath.Dir(parent) {
		if _, e := os.Lstat(parent); e == nil {
			return false, fmt.Errorf("%s is a link to nothing", parent)
		}
		parent = filepath.Dir(parent)
		real, err = filepath.EvalSymlinks(parent)
	}
	if err != nil {
		return false, err
	}
	for {
		st, err := os.Stat(real)
		if err != nil {
			return false, err
		}
		if os.SameFile(st, want) {
			return true, nil
		}
		if real == filepath.Dir(real) {
			return false, nil
		}
		real = filepath.Dir(real)
	}
}

const replacingSuffix = ".replacing"

// checkReplacing fails if Replace was interrupted halfway.
func checkReplacing(fsys fsys, dir string) error {
	path := dir + replacingSuffix
	f, err := fsys.OpenFile(path, os.O_RDONLY)
	if errors.Is(err, fs.ErrNotExist) {
		return nil
	} else if err != nil {
		return fmt.Errorf("wal: %w", err)
	}
	defer f.Close()
	b, err := readUpTo(f, 16<<10)
	if err != nil {
		return fmt.Errorf("wal: %w", err)
	}
	return fmt.Errorf("wal: %s exists: %s", path, b)
}

// Replace puts the log made by the last Rewrite in the place of the damaged one,
// which is renamed to aside. That must be a new name in the same directory. No
// process can open either log meanwhile, and at no time, not even after a crash,
// will Open create an empty log in their place.
//
// Where the filesystem can exchange two directories, a crash leaves either log in
// place, and the other one under its own or the other's name. Elsewhere, a file
// with the suffix ".replacing" makes Open and OpenSalvage fail until the user
// has finished the job. It says how.
//
// The error tells how far it got. Unless it is nil the Salvage remains usable
// only if the damaged log is still in place. Afterwards it is good for Close.
func (s *Salvage) Replace(aside string) error { return s.replace(osFS{}, aside) }

func (s *Salvage) replace(fsys fsys, aside string) error {
	from := s.rewritten
	if from == "" {
		return errors.New("wal: there is no new log to replace the damaged one")
	}
	aside, err := filepath.Abs(aside)
	if err != nil {
		return fmt.Errorf("wal: %w", err)
	}
	if filepath.Dir(aside) != filepath.Dir(s.dir) {
		return fmt.Errorf("wal: %s is not in the same directory as %s", aside, s.dir)
	}
	if _, err := os.Lstat(aside); err == nil {
		return fmt.Errorf("wal: %s: %w", aside, fs.ErrExist)
	} else if !errors.Is(err, fs.ErrNotExist) {
		return fmt.Errorf("wal: %w", err)
	}
	if st, err := os.Lstat(s.dir); err != nil {
		return fmt.Errorf("wal: %w", err)
	} else if !st.IsDir() {
		return fmt.Errorf("wal: %s is a link; open the log by its real path to replace it", s.dir)
	}
	lock, err := fsys.Lock(filepath.Join(from, "lock"), false)
	if err != nil {
		return fmt.Errorf("wal: new log: %w", err)
	}
	defer lock.Close()

	err = fsys.Exchange(s.dir, from)
	if errors.Is(err, errors.ErrUnsupported) {
		return s.replaceInSteps(fsys, from, aside)
	} else if err != nil {
		return fmt.Errorf("wal: nothing was replaced: %w", err)
	}
	s.gone()
	// First of all the exchange must last, or the new log might be written to
	// and then be back under its old name.
	err = syncParents(fsys, s.dir, from)
	if err == nil {
		if err = fsys.Rename(from, aside); err == nil {
			err = syncParents(fsys, from, aside)
		}
	}
	if err != nil {
		return fmt.Errorf("wal: the new log is in place, but the damaged one may still be at %s instead of %s: %w", from, aside, err)
	}
	return nil
}

// replaceInSteps does without an atomic exchange.
func (s *Salvage) replaceInSteps(fsys fsys, from, aside string) (err error) {
	marker := s.dir + replacingSuffix
	text := fmt.Sprintf("replacing a damaged log was interrupted. If %q is missing, rename %q to it. "+
		"Then delete this file. The damaged log is %q once that exists; never put it back.\n", s.dir, from, aside)
	unmark := func() error {
		if err := fsys.Remove(marker); err != nil {
			return err
		}
		return syncParents(fsys, marker)
	}
	f, err := fsys.OpenFile(marker, os.O_RDWR|os.O_CREATE|os.O_EXCL)
	if err != nil {
		return fmt.Errorf("wal: nothing was replaced: %w", err)
	}
	err = errors.Join(writeFull(f, 0, []byte(text)), f.Sync(), f.Close())
	if err == nil {
		err = syncParents(fsys, marker)
	}
	if err == nil {
		err = fsys.Rename(s.dir, aside)
	}
	if err != nil {
		return fmt.Errorf("wal: nothing was replaced: %w", errors.Join(err, unmark()))
	}
	if err := fsys.Rename(from, s.dir); err != nil {
		if e := fsys.Rename(aside, s.dir); e != nil {
			s.gone()
			return fmt.Errorf("wal: stopped halfway, see %s: %w", marker, errors.Join(err, e))
		}
		return fmt.Errorf("wal: nothing was replaced: %w", errors.Join(err, unmark()))
	}
	s.gone()
	if err = syncParents(fsys, s.dir, from); err == nil {
		err = unmark()
	}
	if err != nil {
		return fmt.Errorf("wal: the new log is in place, but %s may still exist: %w", marker, err)
	}
	return nil
}

// gone forgets the records, as the paths now lead to another log.
func (s *Salvage) gone() {
	if s.cur != nil {
		s.cur.f.Close()
		s.cur = nil
	}
	s.segs, s.copies, s.rewritten = nil, nil, ""
}

// syncParents makes the directory entries of all paths durable.
func syncParents(fsys fsys, paths ...string) error {
	done := map[string]bool{}
	for _, p := range paths {
		if dir := filepath.Dir(p); !done[dir] {
			done[dir] = true
			if err := fsys.SyncDir(dir); err != nil {
				return err
			}
		}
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
