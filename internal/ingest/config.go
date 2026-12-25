package ingest

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"log/slog"
	"time"

	"github.com/tejaswankalluri/open-spacefs/internal/chunker"
	"github.com/tejaswankalluri/open-spacefs/internal/metalog"
	"github.com/tejaswankalluri/open-spacefs/internal/pack"
	"github.com/tejaswankalluri/open-spacefs/internal/store"
	"github.com/tejaswankalluri/open-spacefs/internal/wal"
)

// The chunk sizes of storage v3 (ADR-020). Files up to MinChunk are one chunk.
const (
	MinChunk    = 256 << 10
	TargetChunk = 1 << 20
	MaxChunk    = pack.MaxChunkLen
)

// MaxFileSize bounds what a stray truncate can cost: even a hole takes a chunk
// reference for each 4 MiB.
const MaxFileSize = 4 << 40

var (
	// ErrFull means the local log is at its limit and nothing was uploaded in time
	// to make room. What was saved before is safe; this change was not taken.
	ErrFull = errors.New("ingest: local write log is full, waiting for uploads")
	// ErrClosed means the Ingest or the File was closed.
	ErrClosed = errors.New("ingest: closed")
	// ErrRemoved means the file was deleted or replaced on this machine while it
	// was open.
	ErrRemoved = errors.New("ingest: file was removed")
	// ErrStopped wraps the error that stopped the upload, see Ingest.Resume.
	ErrStopped = errors.New("ingest: upload stopped")
	// ErrSmallWAL means that the caps in wal.Options are below what the WAL holds, or
	// so little above that the upload could not store what it needs to make room.
	// Open the WAL with larger ones; Config.MaxBytes can be as small as you like.
	ErrSmallWAL = errors.New("ingest: write log is above its own limits")

	ErrNotExist = fmt.Errorf("ingest: %w", fs.ErrNotExist)
	ErrExist    = fmt.Errorf("ingest: %w", fs.ErrExist)
	ErrNotDir   = errors.New("ingest: not a directory")
	ErrIsDir    = errors.New("ingest: is a directory")
	ErrNotEmpty = errors.New("ingest: directory not empty")
	ErrInvalid  = fmt.Errorf("ingest: %w", fs.ErrInvalid)
)

// WAL is the local write log, a *wal.Log.
type WAL interface {
	// ID tells one log from another, see wal.Log.ID.
	ID() uint64
	Append(ctx context.Context, h wal.Header, payload ...[]byte) (wal.Location, error)
	Sync(ctx context.Context) error
	Read(loc wal.Location) ([]byte, error)
	ReadRecord(loc wal.Location) (wal.Header, []byte, error)
	ReadAt(loc wal.Location, p []byte, off int64) (int, error)
	Live() []wal.Record
	Release(seqs ...uint64) error
	Compact(ctx context.Context, maxLive float64) (int64, error)
	Stats() wal.Stats
	MaxPayload() int64
}

// Log is the shared metadata log, a *metalog.Log.
type Log interface {
	NewIno() uint64
	Submit(metalog.Request) *metalog.Ticket
	Settled(stream metalog.ID, n uint64)
	CatchUp(ctx context.Context) error
}

// Index finds chunks that are stored already, as *nsdb.DB does.
type Index interface {
	FindChunks(ctx context.Context, hashes []pack.Hash) (map[pack.Hash]pack.Ref, error)
	AddChunks(ctx context.Context, refs []pack.Ref) error
}

// Reader reads committed chunks. The read path provides it. It has to follow
// remaps (metalog.ResolveRef) for a chunk whose pack was retired. If the store says
// that the pack does not exist, the error must be a store.ErrNotFound.
type Reader interface {
	ReadChunk(ctx context.Context, c metalog.Chunk) ([]byte, error)
}

// Config says what an Ingest works with. The caller opens and closes all of it.
type Config struct {
	WAL     WAL
	Log     Log
	State   metalog.State // of Log; only View is used
	Index   Index
	Reader  Reader
	Backend store.Backend
	Space   string

	// The rest is optional; zero values select the defaults.

	// OnEvent is told what did not go as the user meant it. It is called from the
	// upload, without locks, and must not wait for it. An event comes before the
	// outcome is stored, so after a crash it may come again, but it is never left
	// out.
	OnEvent func(Event)
	// OnNumber is told that something that was created here has another inode number
	// now: the one it had was taken or is spent, or a new folder was merged with one
	// of the same name. While it runs, both numbers lead to the inode. After that Stat
	// and all others say the new one, and the old one can be somebody else's.
	//
	// The change is stored by then, and nothing was submitted under the new number,
	// apart from the merged folder, whose number comes from the log. It is called
	// without locks, from the upload or from Open, and must not wait for either, nor
	// for Close. Conflict copies of a content are not told here, see Event.
	//
	// Open may tell something again, as it does not know whether an Ingest before it
	// got to that. By then the old number may lead to another file. So ignore what
	// this process was told before.
	OnNumber func(old, new uint64)
	// Damaged reports whether an error of State.Load means that what it had to read is
	// damaged for certain, such as checkpoint.ErrCorrupt. Then what should be created
	// under a number that cannot be looked up gets another one. Without it the upload
	// stops there.
	Damaged func(error) bool
	// Fatal marks further errors that trying again cannot solve, such as
	// nsdb.ErrDamaged.
	Fatal  func(error) bool
	Logger *slog.Logger

	// Interval is the least time between two commits, and between two packs that
	// are not full. 1 s.
	Interval time.Duration
	// Credit is how many commits and packs that are not full can go out one after
	// the other. After that there is one for each CreditEvery. It bounds the
	// requests of a slow trickle of changes, which object storage charges for. What
	// Flush waits for does not wait for it, and neither do full packs, and nothing
	// does if the WAL is nearly full. 20, and 10 s. A negative CreditEvery means no limit.
	Credit      int
	CreditEvery time.Duration
	// Linger is how long a commit waits for changes that belong together, such as
	// the rename after a write. 50 ms.
	Linger time.Duration
	// MaxAge is when a file that stays open is uploaded anyway. 30 s.
	MaxAge time.Duration
	// FlushBytes is how much new data of an open file is uploaded without waiting
	// for its end. An eighth of the WAL's cap, or of MaxBytes.
	FlushBytes int64
	// InlineBytes is the most payload a commit carries itself instead of putting
	// it into a pack. 512 KiB.
	InlineBytes int64
	// MaxBytes is how much of the WAL changes may use. It may be less than what is
	// in there already: then all of that is uploaded, and new changes wait. The WAL
	// itself needs a higher cap, as the upload stores its progress there: an eighth
	// more, or two segments if that is more. So much is subtracted from the cap of
	// the WAL if this is 0 or too large.
	MaxBytes int64
	// MaxPending is how many changes can wait for their upload. It bounds the
	// memory; writes to one file that follow each other count once. 200,000.
	MaxPending int
	// Uploads is how many packs are uploaded at once. Each takes 19 MiB. 4.
	Uploads int
	// Builders is how many files are chunked at once. Each takes up to 13 MiB. 4.
	Builders int
	// FullWait is how long a change waits for room in the WAL before it fails with
	// ErrFull. Negative means not at all. 30 s.
	FullWait time.Duration

	smallWAL bool // allow the tiny logs of tests
}

func (c *Config) setDefaults() error {
	if c.WAL == nil || c.Log == nil || c.State == nil || c.Index == nil || c.Reader == nil || c.Backend == nil || c.Space == "" {
		return fmt.Errorf("%w: incomplete config", ErrInvalid)
	}
	st, most := c.WAL.Stats(), c.WAL.MaxPayload()
	if !c.smallWAL && most < 15<<20 {
		return fmt.Errorf("%w: WAL segments of %d bytes cannot hold the chunk list of a large file, use at least 16 MiB", ErrInvalid, most)
	}
	if need := int64(6<<20 + 4*st.MaxRecords); !c.smallWAL && most < need {
		return fmt.Errorf("%w: WAL segments of %d bytes are too small for %d records, use at least %d", ErrInvalid, most, st.MaxRecords, need)
	}
	if st.MaxBytes < 4*most {
		return fmt.Errorf("%w: WAL cap of %d bytes is below four segments", ErrInvalid, st.MaxBytes)
	}
	def := func(d *time.Duration, v time.Duration) {
		if *d == 0 {
			*d = v
		}
	}
	def(&c.Interval, time.Second)
	def(&c.Linger, 50*time.Millisecond)
	def(&c.MaxAge, 30*time.Second)
	def(&c.FullWait, 30*time.Second)
	def(&c.CreditEvery, 10*time.Second)
	if c.Credit <= 0 {
		c.Credit = 20
	}
	if c.MaxBytes <= 0 {
		c.MaxBytes = st.MaxBytes
	}
	if c.MaxPending <= 0 {
		c.MaxPending = 200_000
	}
	if c.FlushBytes == 0 {
		c.FlushBytes = min(st.MaxBytes, c.MaxBytes) / 8
	}
	if c.InlineBytes == 0 {
		c.InlineBytes = 512 << 10
	}
	c.InlineBytes = min(c.InlineBytes, metalog.MaxInlineBytes)
	if c.Uploads <= 0 {
		c.Uploads = 4
	}
	if c.Builders <= 0 {
		c.Builders = 4
	}
	if c.OnNumber == nil {
		c.OnNumber = func(uint64, uint64) {}
	}
	if c.OnEvent == nil {
		c.OnEvent = func(Event) {}
	}
	if c.Fatal == nil {
		c.Fatal = func(error) bool { return false }
	}
	if c.Logger == nil {
		c.Logger = slog.Default()
	}
	return nil
}

var chunkOptions = chunker.Options{MinSize: MinChunk, TargetSize: TargetChunk, MaxSize: MaxChunk}

func mustChunker() *chunker.Chunker {
	c, err := chunker.New(chunkOptions)
	if err != nil {
		panic(err) // constant options
	}
	return c
}

// EventKind says what happened to a change.
type EventKind uint8

const (
	// Conflict: the change is in the log, but elsewhere than asked, because another
	// machine was faster. NewIno, Parent and Name say where.
	Conflict EventKind = iota + 1
	// Refused: the change will not happen, and the namespace is as other machines
	// made it. It is a rename, removal or change of attributes; content is never
	// refused for good.
	Refused
	// Parked: a change with content failed for a reason that should not exist, such
	// as damage in the WAL. It stays in the WAL and is tried again after a restart;
	// later changes of the file wait for it.
	//
	// Open uses it too, with "unreadable" as Op, for each inode that it set aside
	// because of a record that this build cannot read: the inode is as the log has
	// it, and its changes stay in the WAL for a build that can. "commit" as Op means
	// that the changes of a transaction are sent again, at worst as second copies.
	Parked
	// Delayed: the content of a file could not be made ready several times in a
	// row, for example because a committed part of it cannot be read. Attempts go
	// on, about once a minute.
	Delayed
)

func (k EventKind) String() string {
	switch k {
	case Conflict:
		return "conflict"
	case Refused:
		return "refused"
	case Parked:
		return "parked"
	case Delayed:
		return "delayed"
	}
	return fmt.Sprintf("event(%d)", uint8(k))
}

// Event is a change that did not go as the user meant it.
type Event struct {
	Kind EventKind
	Op   string // "create", "write", "setattr", "rename", "remove", or see Parked
	Ino  uint64 // as this package gave it to the caller
	// NewIno is where the change went. It differs from Ino for a conflict copy, for
	// a folder that was merged with another one, and if the number was taken.
	NewIno uint64
	Parent uint64
	Name   string
	Err    error // why it was refused or parked
}
