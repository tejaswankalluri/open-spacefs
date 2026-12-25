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

	"golang.org/x/sys/unix"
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
	// Missing lists the numbers of lost records. Records that are known to be
	// released are not in it, and some of the numbers may never have been used.
	// Last is math.MaxUint64 if nothing tells where the loss ends.
	//
	// The number is the record's Seq, unless the lost record was a relocated
	// copy. Then it is the copy's own number, which is higher than its Seq. The
	// Seq is listed as well if a release mark still names it. If none does, it is
	// unknown. So if Missing is not empty, any older record may be lost too.
	Missing []SeqRange
	// Unaccounted is the number of records that were relocated and of which no
	// copy was found, although this may be in order: a newer segment was deleted
	// since, and they were either released there or are lost. Nothing tells which.
	// An intact log can have some, too.
	Unaccounted uint64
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
// never changes, creates or deletes anything in the directory, with one
// exception: Replace creates the lock file if it is missing. It is not safe for
// concurrent use.
//
// A program that repairs a log should:
//
//  1. Make sure that nothing uses the log, and call OpenSalvage. ErrLocked means
//     that something does. ErrUnsupported means that a newer build is needed; stop.
//     Use the real path: Rewrite refuses a log that was opened through a link.
//     ErrSalvageLimit means that it takes more memory than allowed. Say how much
//     that was, and offer to try again with twice the MaxItems.
//     The Salvage stays open, and thereby the log locked, until the last step.
//  2. Show the Report: the damage, the damaged and missing records, whether
//     synced data was lost, and how many records are unaccounted for. If
//     Unlocked, ask whether any process is running.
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
//  6. If Rewrite says that records were lost meanwhile, show how many. They are
//     not in the new log, whatever the user chose. Report().Damaged now lists
//     them, as far as there is room.
//  7. Drop or translate everything that refers to records of the old log: lists
//     of committed (ID, Seq) and stored Locations mean nothing in the new one,
//     which has another ID and starts over with Seq 1. The written callback of
//     Rewrite has the new places.
//  8. Call Replace, with a name for the damaged log that says what it is, and
//     Close. Tell the user where the damaged log is now, that it must never be
//     put back, and that only they should delete it. If Replace fails with
//     ErrNoExchange, nothing was changed: show the error, which says what to do.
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
	unsure          uint64
	maxPayload      int64
	items, maxItems int // see SalvageOptions

	relocated ranges          // LSNs of relocated copies, once needed
	inReport  map[uint64]bool // Seqs in report.Damaged
	changed   int             // unreleased records that turned out unreadable, over all walks
	rewritten string          // result of the last successful Rewrite
	at        *os.File        // the directory itself, wherever it is moved

	cur *salvageFile // last file used by Read
}

// SalvageOptions configures OpenSalvage. The zero value uses the defaults.
type SalvageOptions struct {
	// MaxItems limits memory use. The default is DefaultSalvageItems. An item is a
	// relocated record, a damaged place, or a release mark, where marks for
	// consecutive records count as one. Each takes up to about 200 bytes.
	MaxItems int

	fs fsys
}

// DefaultSalvageItems allows for about 800 MiB of memory.
const DefaultSalvageItems = 4 << 20

// ErrSalvageLimit: the log cannot be examined within SalvageOptions.MaxItems. It
// can be with a higher limit, given enough memory.
var ErrSalvageLimit = errors.New("wal: more memory needed to examine the log")

// OpenSalvage examines the log in dir, reading it in full. Memory use does not
// depend on the amount of data, but on the number of items that MaxItems limits.
func OpenSalvage(dir string, o SalvageOptions) (_ *Salvage, err error) {
	if o.MaxItems <= 0 {
		o.MaxItems = DefaultSalvageItems
	}
	if o.fs == nil {
		o.fs = osFS{}
	}
	s := &Salvage{fs: o.fs, maxItems: o.MaxItems}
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
	// Keeping it open also keeps its inode number from being used again.
	if s.at, err = os.OpenFile(s.dir, os.O_RDONLY|unix.O_DIRECTORY, 0); err != nil && !errors.Is(err, fs.ErrNotExist) {
		return nil, fmt.Errorf("wal: %w", err)
	}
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
	if s.at != nil {
		s.at.Close()
		s.at = nil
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

// Rewrite creates a new log in dir. It holds those live and unknown records for
// which keep returns true, in the same order. They get new Seqs, and the log gets
// a new ID. Released records are left out without asking keep.
//
// If written is not nil, it is told the new place of each record. That is only
// valid once Rewrite has returned without an error.
//
// Lost is the number of live and unknown records that OpenSalvage found intact
// but that can no longer be read. They are not in the new log. If there are any,
// tell the user: the new log is usable, but incomplete. Report().Damaged lists
// these records too, but only up to its limit.
//
// Dir must not exist, and must not be inside the damaged log. The damaged log
// must have been opened by its real path, not through a link, because Replace
// needs that. The new log is built in dir+".partial", which must not exist
// either. Dir then appears complete and durable, or not at all. The partial
// directory is only left behind if the process dies.
func (s *Salvage) Rewrite(ctx context.Context, dir string, keep func(SalvagedRecord) bool, written func(SalvagedRecord, Location)) (lost int, err error) {
	return s.rewrite(ctx, osFS{}, dir, keep, written)
}

func (s *Salvage) rewrite(ctx context.Context, fsys fsys, dir string, keep func(SalvagedRecord) bool, written func(SalvagedRecord, Location)) (lost int, err error) {
	if dir, err = filepath.Abs(dir); err != nil {
		return 0, fmt.Errorf("wal: %w", err)
	}
	if err := s.notLinked(); err != nil {
		return 0, err
	}
	partial := dir + ".partial"
	for _, d := range []string{dir, partial} {
		if _, err := os.Lstat(d); err == nil {
			return 0, fmt.Errorf("wal: %s: %w", d, fs.ErrExist)
		} else if !errors.Is(err, fs.ErrNotExist) {
			return 0, fmt.Errorf("wal: %w", err)
		}
	}
	if in, err := isInside(dir, s.dir); err != nil {
		return 0, fmt.Errorf("wal: %w", err)
	} else if in {
		return 0, fmt.Errorf("wal: %s is inside the damaged log", dir)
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
		return 0, err
	}
	before := s.changed
	err = s.Records(func(r SalvagedRecord) error {
		if r.State == StateReleased || !keep(r) {
			return nil
		}
		b, err := s.Read(r)
		if errors.Is(err, ErrCorrupt) {
			s.changed++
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
		return 0, err
	}
	if err = fsys.SyncDir(partial); err == nil {
		err = fsys.Rename(partial, dir)
	}
	if err != nil {
		return 0, fmt.Errorf("wal: %w", err)
	}
	if err := fsys.SyncDir(filepath.Dir(dir)); err != nil {
		return 0, fmt.Errorf("wal: %s is complete but may not survive a power loss: %w", dir, err)
	}
	s.rewritten = dir
	return s.changed - before, nil
}

// notLinked fails if the last part of the path is a link. Exchanging that would
// not move the log.
func (s *Salvage) notLinked() error {
	st, err := os.Lstat(s.dir)
	if errors.Is(err, fs.ErrNotExist) {
		return nil // noticed elsewhere
	} else if err != nil {
		return fmt.Errorf("wal: %w", err)
	}
	if !st.IsDir() {
		return fmt.Errorf("wal: %s is a link; open the damaged log by its real path", s.dir)
	}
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

// ErrNoExchange is returned by Replace on a file system that cannot exchange two
// directories in one step.
var ErrNoExchange = errors.New("the file system cannot exchange two directories")

// Replace puts the log made by the last Rewrite in the place of the damaged one,
// which is renamed to aside. That must be a new name in the same directory. No
// process can open either log meanwhile. The path of the log leads to one of the
// two at any time, even after a crash, so Open never creates an empty one there.
// A crash can leave the other one under the name that the new log had.
//
// ErrNoExchange means that the file system lacks what this needs, and that
// nothing was changed. All common ones have it: ext4, xfs, btrfs, tmpfs and APFS.
// There is deliberately no other way, because with two renames a daemon that
// starts in between would begin an empty log.
//
// Replace refuses if another log has taken the place of the damaged one since
// OpenSalvage. If the lock file was missing, it creates and locks one to be sure.
//
// The error says whether the logs were exchanged. If so, the Salvage is only good
// for Close.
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
	if err := s.stillThere(); err != nil {
		return err
	}
	if s.lock == nil {
		if s.lock, err = fsys.Lock(filepath.Join(s.dir, "lock"), true); err != nil {
			s.lock = nil
			return fmt.Errorf("wal: nothing was replaced: %w", err)
		}
		// Another repair may have finished just before.
		if err := s.stillThere(); err != nil {
			s.lock.Close()
			s.lock = nil
			return err
		}
	}
	lock, err := fsys.Lock(filepath.Join(from, "lock"), false)
	if err != nil {
		return fmt.Errorf("wal: new log: %w", err)
	}
	defer lock.Close()

	err = fsys.Exchange(s.dir, from)
	if errors.Is(err, ErrNoExchange) {
		return fmt.Errorf("wal: nothing was replaced: %w. The new log is complete in %s. "+
			"Move that directory to a file system that can, such as ext4, xfs, btrfs or APFS, and use the log there. "+
			"Do not remove or rename %s while a process may still open it, or an empty log will be created", err, from, s.dir)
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

// stillThere fails if the path no longer leads to the directory that was opened.
func (s *Salvage) stillThere() error {
	if s.at == nil {
		return fmt.Errorf("wal: nothing was replaced: %s: %w", s.dir, fs.ErrNotExist)
	}
	was, err := s.at.Stat()
	if err != nil {
		return fmt.Errorf("wal: nothing was replaced: %w", err)
	}
	is, err := os.Lstat(s.dir)
	if err != nil {
		return fmt.Errorf("wal: nothing was replaced: %w", err)
	}
	if !os.SameFile(is, was) {
		return fmt.Errorf("wal: nothing was replaced: %s is not the damaged log any more", s.dir)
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
