package checkpoint

import (
	"math/rand/v2"
	"time"

	"github.com/tejaswankalluri/open-spacefs/internal/metalog"
)

// Status is what a machine knows about how old the checkpoint is.
type Status struct {
	Position     uint64     // last applied segment
	Checkpoint   uint64     // the one in use, 0 for none
	CheckpointAt time.Time  // when it was made, by the clock of its writer
	Files        uint64     // inodes in it
	Records      int        // applied since then
	LastCommit   time.Time  // when the last segment was applied
	LastWriter   metalog.ID // of that segment
}

// Policy says when to write a checkpoint. A mount reads all segments after it, one
// request each, so the fewer there are the faster it is. A checkpoint costs two to
// four PUTs and some MB, and what it replaces takes up space for days.
type Policy struct {
	// MinAge is how old the last checkpoint must be, unless Backlog or Records is
	// reached. For a space with more than LargeFiles inodes it is LargeMinAge,
	// because scattered changes make a checkpoint of a large space larger.
	MinAge      time.Duration
	LargeMinAge time.Duration
	LargeFiles  uint64
	// Segments after the last checkpoint make one due.
	Segments uint64
	// Backlog is the number of segments that make one due at any age, because
	// mounting gets slow, and Records does the same for large segments.
	Backlog uint64
	Records int
	// After Quiet without a commit, IdleSegments are enough.
	Quiet        time.Duration
	IdleSegments uint64
	// The machine that wrote the last segment goes first. The others wait for a
	// random part of Spread, and for one Spread more, and look at ROOT again.
	Spread time.Duration
}

// DefaultPolicy is made for about one commit a second at most, and the free tier
// of R2 with one million PUTs and 10 GB a month. A drive in normal use makes at
// most 48 checkpoints a day, a large one 24. One that gets a commit each second, day
// and night, reaches Backlog every 17 minutes. A drive that was in use for a while
// and is quiet again has fewer than 32 segments after its checkpoint half an hour
// later.
//
// A mount gets 40 segments at a time, so a backlog of 1000 is 25 round trips: 2.5
// seconds at 100 ms each. More than that nobody should have to wait.
var DefaultPolicy = Policy{
	MinAge: 30 * time.Minute, LargeMinAge: time.Hour, LargeFiles: 500_000,
	Segments: 256, Backlog: 1000, Records: 200_000,
	Quiet: 2 * time.Minute, IdleSegments: 32, Spread: time.Minute,
}

// Due reports whether it is time for a checkpoint, and how long this machine
// should wait before it calls State.Advance, asks again without waiting, and then
// calls State.Checkpoint. mine says that the last segment is its own.
//
// A failed checkpoint changes nothing in s, so Due stays true. The caller has to
// pause: say for a minute after the first failure, and twice as long after each
// further one, up to an hour. ErrSuperseded and ErrNothingNew are no failures. If
// Recovery says NoCheckpoints, it must not try again until the next mount.
func (p Policy) Due(s Status, now time.Time, mine bool) (due bool, wait time.Duration) {
	if s.Position <= s.Checkpoint {
		return false, 0
	}
	behind := s.Position - s.Checkpoint
	least := p.MinAge
	if s.Files > p.LargeFiles {
		least = p.LargeMinAge
	}
	// If it seems to be from the future, a clock is wrong. Do not wait for that time.
	age := now.Sub(s.CheckpointAt)
	old := s.Checkpoint == 0 || age >= least || age < -least
	switch {
	case s.Records >= p.Records: // an import: its segments are large
	case behind >= p.Backlog:
	case old && behind >= p.Segments:
	case old && behind >= p.IdleSegments && now.Sub(s.LastCommit) >= p.Quiet:
	default:
		return false, 0
	}
	if !mine {
		wait = p.Spread + rand.N(p.Spread+1)
	}
	return true, wait
}
