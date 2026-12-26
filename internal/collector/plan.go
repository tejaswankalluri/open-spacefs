package collector

import (
	"cmp"
	"fmt"
	"maps"
	"slices"
	"strings"
	"time"

	"github.com/tejaswankalluri/open-spacefs/internal/metalog"
	"github.com/tejaswankalluri/open-spacefs/internal/pack"
)

// Reason says why a pack is needed or not.
type Reason string

const (
	Used    Reason = "used"       // by files
	Own     Reason = "checkpoint" // by the pages of the checkpoint
	Stuck   Reason = "stuck"      // retiring, but files still use it; compaction has to empty it
	Unused  Reason = "unused"     // live
	Dead    Reason = "dead"       // retiring and unused, for good
	GivenUp Reason = "given up"   // deleted or barred in the log, but the object is there
	Dropped Reason = "dropped"    // by the checkpoint
	Unnamed Reason = "unnamed"    // in no list
)

// Action is what comes next for a pack.
type Action string

const (
	Keep   Action = ""
	Retire Action = "retire"  // set it to retiring in the log
	GiveUp Action = "give up" // set it to deleted in the log
	Bar    Action = "bar"     // enter it into the log as barred
	Delete Action = "delete"  // delete the object
)

// Pack is one line of a Plan.
type Pack struct {
	ID     pack.ID
	Size   int64 // of the object, or what the log says if there is none
	Object bool  // it was in the listing
	Kind   pack.Kind
	State  metalog.PackState // 0 if the log does not know it
	Files  int               // contents that refer to it, also replaced ones after the checkpoint
	// Live are the bytes they use, or for Own those of the pages in use. The rest of such a
	// pack goes with a later checkpoint.
	Live   int64
	Reason Reason
	// Since is when it was first found to be garbage, and Due when the wait is over.
	// Without a Due it waits for the next checkpoint, or for nothing.
	Since, Due time.Time
	next       Action // may be done now, see Plan.Steps
}

// NextStep is what could be done now, for people to read. To do it, use Plan.Steps.
func (x Pack) NextStep() string { return string(x.next) }

// Step is something to do now with a pack.
type Step struct {
	Pack
	Do Action
}

// Plan is the result of a sweep.
type Plan struct {
	Space      string
	LogID      metalog.ID
	Checkpoint uint64 // segment of the checkpoint in ROOT, 0 for none
	End        metalog.Position
	Time       time.Time // by the server's clock

	Packs   []Pack   // all, in the order of their ids
	Foreign []string // keys among the packs that are none; they are left alone

	// Total is what the drive takes up: all packs and the v1/v2 blocks that files
	// still use, but not log segments and unused blocks.
	Total  int64
	Limit  int64         // Rules.Full
	Wait   time.Duration // Rules.Wait
	Blocks int64         // these blocks
	// HalfEmpty is what files do not use any more of the packs that they use. It is
	// freed only by compaction.
	HalfEmpty int64

	// WantCheckpoint: the log has gone on, but the checkpoint has been the same for a
	// day. Some packs may only wait for a new one.
	WantCheckpoint bool
	// Alarm are packs that were dead and are in use now. There are no steps then.
	Alarm []pack.ID
	// AlarmFiles are paths that use those that are new, as far as the checkpoint has them.
	AlarmFiles []string

	sources []source // to empty by compaction
	checked bool     // there was a Config.Local
	found   int      // how many of Alarm are new
}

// Steps is what may be done now, in the order of the ids. If nobody has compared the
// log with a Log, it returns ErrForShow.
func (p *Plan) Steps() ([]Step, error) {
	if !p.checked {
		return nil, ErrForShow
	}
	var out []Step
	for _, x := range p.Packs {
		if x.next != Keep {
			out = append(out, Step{x, x.next})
		}
	}
	return out, nil
}

// decide makes the plan and the memory for the next sweep. It does not change old.
func decide(f *facts, rules Rules, old *Memory) (*Plan, *Memory) {
	p := &Plan{
		Space: f.space, LogID: f.root.LogID, Checkpoint: f.seq, End: f.end, Time: f.begin,
		Foreign: f.foreign, Limit: rules.Full, Wait: rules.Wait, Blocks: f.uses.oldBlocks(), Alarm: slices.Clone(old.Alarm),
	}
	m := &Memory{
		Format: memoryFormat, Space: f.space, LogID: f.root.LogID, Time: f.now.UnixMilli(), End: f.end.Seq, EndNonce: f.end.Nonce,
		Checkpoint: f.seq, Packs: map[pack.ID]Entry{}, Lists: f.uses.lists,
	}
	own, dropped := map[pack.ID]int64{}, map[pack.ID]bool{}
	for _, x := range f.base.Own {
		own[x.ID] = x.Live
	}
	for _, x := range f.base.Dropped {
		dropped[x.ID] = true
	}
	ids := map[pack.ID]bool{}
	for id := range f.objects {
		ids[id] = true
	}
	for id, x := range f.packs {
		// What has no object and will never be used is only of interest to the log.
		if x.State < metalog.PackDeleted || f.uses.packs[id] != nil {
			ids[id] = true
		}
	}

	// waits notes that x is garbage and returns since when.
	waits := func(x *Pack, wait time.Duration, first time.Time) {
		if e, ok := old.Packs[x.ID]; ok && e.Reason == x.Reason {
			first = time.UnixMilli(e.Since)
		}
		m.Packs[x.ID] = Entry{x.Reason, first.UnixMilli()}
		x.Since, x.Due = first, first.Add(wait)
	}
	due := func(x *Pack) bool { return !x.Due.After(f.begin) }

	p.Total = p.Blocks
	var coming int64 // bytes that are on their way out already
	for id := range ids {
		info, logged := f.packs[id]
		x := Pack{ID: id, Size: info.Size, Kind: info.Kind, State: info.State}
		if n, ok := f.objects[id]; ok {
			x.Size, x.Object = n, true
			p.Total += n
		}
		use := f.uses.packs[id]
		if use != nil {
			x.Files, x.Live = use.files, min(use.live(), x.Size)
			if old.Packs[id].Reason == Dead && !slices.Contains(p.Alarm, id) {
				p.Alarm = append(p.Alarm, id)
			}
		}
		live, named := own[id]
		switch {
		case named:
			x.Reason, x.Live = Own, min(live, x.Size)
		case use != nil && info.State == metalog.PackRetiring:
			x.Reason = Stuck
			p.HalfEmpty += x.Size - x.Live
		case use != nil:
			x.Reason = Used
			p.HalfEmpty += x.Size - x.Live
		case info.State == metalog.PackLive:
			x.Reason = Unused
			if waits(&x, apart, f.now); due(&x) {
				x.next = Retire
			}
		case info.State == metalog.PackRetiring:
			x.Reason = Dead
			if waits(&x, rules.Wait, f.now); due(&x) {
				x.next = GiveUp
			}
		case logged:
			x.Reason = GivenUp
			waits(&x, 0, f.now)
			x.Due = time.Time{} // it does not wait for a time
			// The end of the log may get lost. Then the pack would be live again, and
			// others would use it. What is in the checkpoint of ROOT stays.
			if f.base.Packs[id].State >= metalog.PackDeleted {
				x.next = Delete
			}
		case dropped[id]:
			// This ROOT has a checkpoint without the pack, and has been there for a while.
			x.Reason = Dropped
			first := f.root.At
			if w := f.root.Written; !w.IsZero() && w.Before(first) {
				first = w
			}
			if waits(&x, droppedWait, first); due(&x) {
				x.next = Delete
			}
		default:
			x.Reason = Unnamed
			if waits(&x, unnamedWait, f.now); due(&x) {
				x.next = Bar
			}
		}
		if x.next == Delete || x.next == GiveUp || x.Reason == GivenUp {
			coming += x.Size
		}
		p.Packs = append(p.Packs, x)
	}

	// Is the drive too full to wait?
	if over := p.Total - coming - rules.Full; over > 0 {
		var dead []*Pack
		for i := range p.Packs {
			if x := &p.Packs[i]; x.Reason == Dead && x.next == Keep {
				dead = append(dead, x)
			}
		}
		slices.SortFunc(dead, func(a, b *Pack) int { return cmp.Or(a.Since.Compare(b.Since), comparePacks(a.ID, b.ID)) })
		for _, x := range dead {
			if over <= 0 {
				break
			}
			x.Due = x.Since.Add(rules.FullWait)
			if !due(x) {
				continue
			}
			x.next = GiveUp
			over -= x.Size
		}
	}

	slices.SortFunc(p.Packs, func(a, b Pack) int { return comparePacks(a.ID, b.ID) })
	p.sources = choose(p, f.uses, f.remaps, rules)
	slices.SortFunc(p.Alarm, comparePacks)
	m.Alarm = p.Alarm
	if len(p.Alarm) > 0 {
		for i := range p.Packs {
			p.Packs[i].next = Keep
		}
	}
	// A quiet drive may have no new checkpoint for any time.
	m.CheckpointSince = f.now.UnixMilli()
	if old.CheckpointSince > 0 && old.Checkpoint == f.seq {
		m.CheckpointSince = old.CheckpointSince
	}
	p.WantCheckpoint = f.end.Seq > f.seq && f.begin.Sub(time.UnixMilli(m.CheckpointSince)) >= apart
	return p, m
}

// Sum is how many packs there are for a reason, and their size.
type Sum struct {
	Packs int   `json:"packs"`
	Bytes int64 `json:"bytes"`
	Ready int64 `json:"ready"` // bytes of those that can go one step on now
	// Oldest is since when the first of them is garbage.
	Oldest time.Time `json:"oldest,omitzero"`
}

// Summary is what a person wants to know about a Plan.
type Summary struct {
	Time      time.Time      `json:"time,omitzero"` // of the sweep, by the server's clock
	Total     int64          `json:"total"`         // see Plan
	Limit     int64          `json:"limit"`
	Wait      time.Duration  `json:"wait"` // for which Next holds. It is shorter with Order.AtOnce.
	HalfEmpty int64          `json:"half_empty"`
	Blocks    int64          `json:"blocks"`
	Sums      map[Reason]Sum `json:"sums,omitempty"`
	// Waiting are the bytes that nobody needs and that are still there.
	Waiting int64 `json:"waiting"`
	// Next is when the wait of the first of them is over, and NextBytes how many can go
	// within a day after that. They are really gone one or two sweeps later. Next is
	// zero if there is nothing, or if all of it waits for a checkpoint or a second look.
	Next      time.Time `json:"next,omitzero"`
	NextBytes int64     `json:"next_bytes,omitempty"`
	// AtOnce are the bytes that would not have to wait any more with Order.AtOnce.
	AtOnce int64 `json:"at_once"`
}

// without returns p as it is after these packs were deleted.
func (p *Plan) without(gone map[pack.ID]bool) *Plan {
	q := *p
	q.Packs = nil
	for _, x := range p.Packs {
		if gone[x.ID] {
			q.Total -= x.Size
		} else {
			q.Packs = append(q.Packs, x)
		}
	}
	return &q
}

// Summary returns the sums of a plan.
func (p *Plan) Summary() Summary {
	s := Summary{Time: p.Time, Total: p.Total, Limit: p.Limit, Wait: p.Wait, HalfEmpty: p.HalfEmpty, Blocks: p.Blocks, Sums: p.Sums()}
	for _, x := range p.Packs {
		if !x.Object || x.Reason == Used || x.Reason == Own || x.Reason == Stuck {
			continue
		}
		s.Waiting += x.Size
		if x.next == Delete || x.Reason == GivenUp || x.Reason == Dead && !x.Since.Add(MinWait).After(p.Time) {
			s.AtOnce += x.Size
		}
		if x.Reason != Unused && !x.Due.IsZero() && (s.Next.IsZero() || x.Due.Before(s.Next)) {
			s.Next = x.Due
		}
	}
	for _, x := range p.Packs {
		if x.Object && x.Reason != Unused && !x.Due.IsZero() && x.Due.Before(s.Next.Add(day)) {
			s.NextBytes += x.Size
		}
	}
	return s
}

// Sums adds the packs up.
func (p *Plan) Sums() map[Reason]Sum {
	out := map[Reason]Sum{}
	for _, x := range p.Packs {
		s := out[x.Reason]
		s.Packs++
		if x.Object {
			s.Bytes += x.Size
			if x.next != Keep {
				s.Ready += x.Size
			}
		}
		if !x.Since.IsZero() && (s.Oldest.IsZero() || x.Since.Before(s.Oldest)) {
			s.Oldest = x.Since
		}
		out[x.Reason] = s
	}
	return out
}

// String is a summary for logs.
func (p *Plan) String() string {
	var b strings.Builder
	fmt.Fprintf(&b, "segment %d, checkpoint %d: %d bytes, %d of them blocks of v1/v2, %d unused in packs that are used",
		p.End.Seq, p.Checkpoint, p.Total, p.Blocks, p.HalfEmpty)
	sums := p.Sums()
	for _, r := range slices.Sorted(maps.Keys(sums)) {
		s := sums[r]
		fmt.Fprintf(&b, "; %s: %d packs, %d bytes", r, s.Packs, s.Bytes)
		if !s.Oldest.IsZero() {
			fmt.Fprintf(&b, " since %s", s.Oldest.UTC().Format(time.DateOnly))
		}
	}
	if len(p.Alarm) > 0 {
		fmt.Fprintf(&b, "; ALARM: %d dead packs are in use", len(p.Alarm))
	}
	return b.String()
}
