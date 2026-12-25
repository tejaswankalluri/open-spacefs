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
	CheckpointAt time.Time  // when this machine went over to it
	Records      int        // applied since then
	LastCommit   time.Time  // when the last segment was applied
	LastWriter   metalog.ID // of that segment
}

// Policy says when to write a checkpoint. A mount reads all segments after it, one
// request each, so the fewer there are the faster it is. A checkpoint costs two to
// four PUTs and some MB, and what it replaces takes up space for days.
type Policy struct {
	// MinAge is the least time between two checkpoints of a machine, unless Records
	// is reached.
	MinAge time.Duration
	// Segments and Records after the last checkpoint make one due.
	Segments uint64
	Records  int
	// After Quiet without a commit, IdleSegments are enough.
	Quiet        time.Duration
	IdleSegments uint64
	// The machine that wrote the last segment goes first. The others wait for a
	// random part of Spread, and for one Spread more, and look at ROOT again.
	Spread time.Duration
}

// DefaultPolicy is made for about one commit a second at most, and the free tier
// of R2 with one million PUTs and 10 GB a month. In the worst case, a drive that
// is written to day and night, it makes 144 checkpoints a day. That is 0.6 % more
// PUTs. A drive that was in use for a while and is quiet again has fewer than 32
// segments after its checkpoint.
var DefaultPolicy = Policy{
	MinAge: 10 * time.Minute, Segments: 256, Records: 200_000,
	Quiet: 2 * time.Minute, IdleSegments: 32, Spread: time.Minute,
}

// Due reports whether it is time for a checkpoint, and how long this machine
// should wait before it calls State.Advance, asks again without waiting, and then
// calls State.Checkpoint. mine says that the last segment is its own.
func (p Policy) Due(s Status, now time.Time, mine bool) (due bool, wait time.Duration) {
	if s.Position <= s.Checkpoint {
		return false, 0
	}
	behind := s.Position - s.Checkpoint
	old := s.Checkpoint == 0 || now.Sub(s.CheckpointAt) >= p.MinAge
	switch {
	case s.Records >= p.Records: // an import: its segments are large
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
