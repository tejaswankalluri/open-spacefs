package metalog

import (
	"slices"
	"time"
)

// turns decides how long a Log waits before it tries to write, so that no writer
// keeps losing. It uses only what every writer sees in the log.
//
//   - A writer on a slow connection can lose every race to the others, and then
//     nobody knows that it exists. So every slotEvery-th segment is followed by
//     a free slot: everyone who had at least a quarter of a fair share of the
//     recent segments stays out for slotRounds rounds, or until someone used
//     the slot. In simulations a writer with twice the latency of nine others
//     never got a segment in without this. A writer that sees no other one
//     leaves the slot only every loneSlotEvery-th segment. It cannot leave it out
//     for good: whoever is slower than it would stay invisible.
//   - The losers of a race have to read the new segment, while the winner can go
//     on at once. So while others are active, a winner gives them the time of
//     one read, and more if it had more than its share. This costs about a fifth
//     of the commits per second under contention, which larger batches make up
//     for. In exchange two writers get equal shares and wait less long at worst.
//
// No measurement counts for more than maxPause and no pause is longer, so that
// one slow request or a stalled network cannot hold up a writer for long.
type turns struct {
	putTime, getTime time.Duration // moving averages
	recent           []landing     // newest last
	limit            time.Duration // changed by simulations only; 0 means maxPause
}

type landing struct {
	seq    uint64
	writer ID
	mine   bool
	at     time.Time // when this Log learnt of it
}

const (
	recentLandings = 128
	activeRounds   = 40 // a writer not seen for this long is not active
	slotEvery      = 32
	loneSlotEvery  = 128
	slotRounds     = 4
	maxPause       = 10 * time.Second
)

func (t *turns) most() time.Duration {
	if t.limit > 0 {
		return t.limit
	}
	return maxPause
}

func (t *turns) average(avg *time.Duration, d time.Duration) {
	d = min(d, t.most())
	if *avg == 0 {
		*avg = d
	} else {
		*avg += (d - *avg) / 4
	}
}

func (t *turns) put(d time.Duration) { t.average(&t.putTime, d) }
func (t *turns) get(d time.Duration) { t.average(&t.getTime, d) }

// linger is how long to collect transactions before a batch is closed. It
// matters after a commit, when all its callers come back at once.
func (t *turns) linger() time.Duration { return min(t.putTime/50, 20*time.Millisecond) }

func (t *turns) landed(seq uint64, writer ID, mine bool, at time.Time) {
	if len(t.recent) == recentLandings {
		t.recent = slices.Delete(t.recent, 0, 1)
	}
	t.recent = append(t.recent, landing{seq, writer, mine, at})
}

// pause returns how long to wait from now.
func (t *turns) pause(now time.Time) time.Duration {
	if len(t.recent) == 0 {
		return 0
	}
	last := t.recent[len(t.recent)-1]
	get := t.getTime
	if get == 0 { // nothing read yet; a read is not slower than a write
		get = t.putTime
	}
	round := t.putTime + get
	won := func(n int) (mine int) { // of the last n segments
		for _, l := range t.recent[max(0, len(t.recent)-n):] {
			if l.mine {
				mine++
			}
		}
		return mine
	}

	active := map[ID]bool{}
	for _, l := range t.recent {
		if now.Sub(l.at) < activeRounds*round {
			active[l.writer] = true
		}
	}
	var wait time.Duration
	if last.mine && len(active) > 1 {
		wait = get + get/2
		// The fair share of this window is two.
		if n := won(2 * len(active)); n > 2 {
			wait += time.Duration(n-2) * round
		}
	}
	every := uint64(slotEvery)
	if len(active) < 2 {
		every = loneSlotEvery
	}
	if last.seq%every == 0 && 4*won(recentLandings)*max(len(active), 1) >= len(t.recent) {
		wait = max(wait, slotRounds*round)
	}
	return max(0, min(wait, t.most())-now.Sub(last.at))
}
