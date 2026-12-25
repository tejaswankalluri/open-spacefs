package collector

import (
	"context"
	"errors"
	"fmt"
	"io"
	"maps"
	"slices"
	"strings"
	"sync"
	"time"

	"golang.org/x/sync/errgroup"

	"github.com/tejaswankalluri/open-spacefs/internal/checkpoint"
	"github.com/tejaswankalluri/open-spacefs/internal/metalog"
	"github.com/tejaswankalluri/open-spacefs/internal/pack"
	"github.com/tejaswankalluri/open-spacefs/internal/store"
)

const (
	day = 24 * time.Hour

	// MinWait is the least wait for a dead pack that an owner may ask for. It is far
	// longer than any read that is under way.
	MinWait = 48 * time.Hour
	// unnamedWait is for packs that neither the log nor the checkpoint knows. They
	// may belong to an upload on a slow line, which starts over if one of them is
	// refused. So it does not get shorter when the drive is full.
	unnamedWait = 14 * day
	// droppedWait is how long the packs of a replaced checkpoint stay, see "Old packs"
	// in the doc of package checkpoint.
	droppedWait = 48 * time.Hour
	// maxSegment is more than any segment has.
	maxSegment = 64 << 20
	// apart is the least time between two sweeps that both have to find a live pack
	// unused. A new pack may be in the log before the content that uses it.
	apart = 20 * time.Hour

	// clockSlack is how far the clocks of two servers of the store may be apart.
	clockSlack = time.Minute
	listPage   = 1000
	heads      = 16
	maxFiles   = 100
)

var (
	// ErrWrongList means that the pages of a long file and its list of packs do not
	// agree. A pack that is missing in the list would be deleted although it is needed.
	ErrWrongList = errors.New("collector: a long file has a wrong list of packs")
	// ErrBehind means that the machine's own log is not as far as this sweep.
	ErrBehind = errors.New("collector: the local state is behind the log")
	// ErrAhead means that the machine's own log has segments that the log does not have
	// any more, or has others in their place. So the end of the log is lost.
	ErrAhead = errors.New("collector: the local state has segments that the log lacks")
	// ErrForShow means that a plan or a memory comes from a sweep without Config.Local.
	ErrForShow = errors.New("collector: this sweep was only for show")
	// ErrHistory means that the log is not the one an earlier sweep has read, although
	// it has the same id: its end is lost, or a listing lacked it this time.
	ErrHistory = errors.New("collector: the log has changed behind an earlier sweep")
)

// DamageError means that packs which files need do not exist.
type DamageError struct {
	Packs []pack.ID
	Files []string // paths, at most 100 of them
	More  int      // how many others there are
}

func (e *DamageError) Error() string {
	s := fmt.Sprintf("collector: %d packs are missing or deleted, but %d files need them", len(e.Packs), len(e.Files)+e.More)
	if len(e.Files) > 0 {
		s += fmt.Sprintf(", such as %q", e.Files[0])
	}
	return s
}

// Rules say how long dead packs wait. The zero value of a field is its default.
type Rules struct {
	// Wait is for all dead packs. 14 days.
	Wait time.Duration
	// Above Full bytes in the whole drive, the oldest packs only wait for FullWait,
	// until it is below that. 8 GB, of the 10 that are free on R2, and 7 days.
	Full     int64
	FullWait time.Duration

	// For compaction, see choose. Others than the defaults are for tests.
	minGain, maxCopy int64
}

func (r Rules) withDefaults() (Rules, error) {
	if r.Wait == 0 {
		r.Wait = 14 * day
	}
	if r.Full == 0 {
		r.Full = 8e9
	}
	if r.FullWait == 0 {
		r.FullWait = 7 * day
	}
	r.FullWait = min(r.FullWait, r.Wait)
	if r.maxCopy == 0 {
		r.maxCopy = maxCopy
	}
	if r.Full < 0 || r.FullWait < MinWait {
		return r, fmt.Errorf("collector: rules %+v: nothing may wait less than %v", r, MinWait)
	}
	return r, nil
}

// Config is what a sweep works with.
type Config struct {
	Store checkpoint.Store
	Rules Rules
	// Local returns the position of the machine's own Log, or an error if that has
	// stopped. A Log checks more of each record than a sweep does, so a plan that is
	// going to be carried out needs it. It is called before and after the reading.
	// Without it the plan is only for show: see ErrForShow.
	Local func(context.Context) (metalog.Position, error)

	clock func() time.Time // of this machine, for tests
}

// Sweep reads the drive and says for each pack whether it is needed, and if not, what
// comes next. It changes nothing. old is what the last sweep of this machine
// returned, or nil. After an error keep old. metalog.ErrRootChanged only means that
// there is a new checkpoint, so that the sweep has to start again.
func Sweep(ctx context.Context, cfg Config, old *Memory) (*Plan, *Memory, error) {
	rules, err := cfg.Rules.withDefaults()
	if err != nil {
		return nil, nil, err
	}
	if cfg.clock == nil {
		cfg.clock = time.Now
	}
	st := cfg.Store
	root, err := metalog.LoadRoot(ctx, st.Backend, st.Space)
	if err != nil {
		return nil, nil, err
	}
	f := &facts{space: st.Space, root: root}
	if f.begin, err = root.ServerTime(cfg.clock()); err != nil {
		return nil, nil, err
	}
	if old != nil && old.show && cfg.Local != nil {
		return nil, nil, fmt.Errorf("%w: it can't be the memory of this one", ErrForShow)
	}
	old = old.usable(st.Space, root.LogID, f.begin)
	if cfg.Local != nil {
		if f.local, err = cfg.Local(ctx); err != nil {
			return nil, nil, fmt.Errorf("collector: the local log has stopped: %w", err)
		}
	}
	old, readErr := sameLog(ctx, st, root, old)
	if readErr == nil {
		readErr = f.read(ctx, st, old)
	}
	if readErr == nil {
		readErr = f.check(ctx, st, old)
	}

	// Was that one checkpoint all the time? If not, a pack may belong to the new one,
	// and what is missing may have been deleted by the rules, so that an error says
	// nothing about the drive either. This has to be the last request.
	now, err := metalog.LoadRoot(ctx, st.Backend, st.Space)
	if err != nil {
		if readErr != nil {
			err = fmt.Errorf("%w (and before that: %v)", err, readErr)
		}
		return nil, nil, err
	}
	if now.LogID != root.LogID {
		return nil, nil, fmt.Errorf("%w: the space was made again during the sweep", metalog.ErrRootChanged)
	}
	if a, b := root.Checkpoint, now.Checkpoint; (a == nil) != (b == nil) || a != nil && *a != *b {
		return nil, nil, fmt.Errorf("%w: there is a new checkpoint since the sweep began", metalog.ErrRootChanged)
	}
	if readErr != nil {
		return nil, nil, readErr
	}
	if f.now, err = now.ServerTime(cfg.clock()); err != nil {
		return nil, nil, err
	}
	if f.now.Before(f.begin.Add(-clockSlack)) {
		return nil, nil, fmt.Errorf("%w: the server said %v, and later %v", metalog.ErrClock, f.begin, f.now)
	}
	if cfg.Local != nil {
		pos, err := cfg.Local(ctx)
		if err != nil {
			return nil, nil, fmt.Errorf("collector: the local log has stopped: %w", err)
		}
		if pos.LogID != f.end.LogID || pos.Seq < f.end.Seq {
			return nil, nil, fmt.Errorf("%w: it is at %+v, the log at %+v", ErrBehind, pos, f.end)
		}
		if pos.Seq == f.end.Seq && pos != f.end {
			return nil, nil, fmt.Errorf("%w: it is at %+v, the log at %+v", ErrAhead, pos, f.end)
		}
	}
	plan, mem := decide(f, rules, old)
	plan.checked = cfg.Local != nil
	mem.show = cfg.Local == nil
	if plan.found = len(plan.Alarm) - len(old.Alarm); plan.found > 0 { // for a person to look at, so an error does not matter
		lost := map[pack.ID]bool{}
		for _, id := range plan.Alarm {
			lost[id] = true
		}
		if e := (*DamageError)(nil); errors.As(f.damage(ctx, st, lost), &e) {
			plan.AlarmFiles = e.Files
		}
	}
	return plan, mem, nil
}

// facts are what a sweep has read.
type facts struct {
	space string
	root  *metalog.StoredRoot
	// begin and now are the server's time before and after the reading.
	begin, now time.Time
	local      metalog.Position // of the machine's own log before the reading

	base    *checkpoint.Lists // of the checkpoint; empty if there is none
	seq     uint64            // of the checkpoint
	end     metalog.Position
	packs   map[pack.ID]metalog.PackInfo // of the log at end
	remaps  map[pack.ID][]pack.Ref       // all that there were since the checkpoint
	uses    *uses
	objects map[pack.ID]int64 // sizes
	foreign []string          // keys among the packs that are none
}

// sameLog checks that the log has the end that the last sweep has seen. If the
// checkpoint is after it, f.read does not get to see that segment. If the end was lost
// before that checkpoint, a pack that was dead may have been in use since, and nothing
// else would tell. If the segment is truncated, nobody can say, so all waits begin
// again.
func sameLog(ctx context.Context, st checkpoint.Store, root *metalog.StoredRoot, old *Memory) (*Memory, error) {
	if old.End == 0 || root.Checkpoint == nil || root.Checkpoint.Seq <= old.End {
		return old, nil
	}
	rc, err := st.Backend.Get(ctx, metalog.SegmentKey(st.Space, old.End), 0, 0)
	if store.IsNotFound(err) {
		return old.restart(), nil
	}
	if err != nil {
		return old, fmt.Errorf("collector: read segment %d: %w", old.End, err)
	}
	defer rc.Close()
	b, err := io.ReadAll(io.LimitReader(rc, maxSegment))
	if err != nil {
		return old, fmt.Errorf("collector: read segment %d: %w", old.End, err)
	}
	seg, err := metalog.DecodeSegment(b, old.End)
	if err != nil {
		return old, err
	}
	if seg.Nonce != old.EndNonce && old.End < root.LogFloor {
		// Most likely it was truncated, and a machine that slept in the middle of its PUT has
		// put one in its place, which nobody reads. The user must not be told of a loss then.
		return old.restart(), nil
	}
	if seg.Nonce != old.EndNonce {
		return old, fmt.Errorf("%w: segment %d is another one", ErrHistory, old.End)
	}
	return old, nil
}

func (f *facts) read(ctx context.Context, st checkpoint.Store, old *Memory) error {
	f.uses = newUses()
	f.base = &checkpoint.Lists{}
	f.end = metalog.Position{LogID: f.root.LogID, Nonce: f.root.LogID}
	if f.root.Checkpoint != nil {
		r, err := checkpoint.OpenReader(ctx, st, f.root, 0)
		if err != nil {
			return err
		}
		f.end = r.Position()
		f.seq = f.end.Seq
		f.uses.base = true
		if f.base, err = r.Walk(ctx, func(n *metalog.Inode) error {
			f.uses.content(n.Ino, &n.Content)
			return nil
		}); err != nil {
			return err
		}
		f.uses.base = false
	}
	if err := f.list(ctx, st); err != nil {
		return err
	}

	f.packs, f.remaps = map[pack.ID]metalog.PackInfo{}, map[pack.ID][]pack.Ref{}
	maps.Copy(f.packs, f.base.Packs)
	for from, to := range f.base.Remaps {
		f.remaps[from] = slices.Clone(to)
	}
	other := func(seq uint64, nonce metalog.ID) error {
		if seq == old.End && nonce != old.EndNonce {
			return fmt.Errorf("%w: segment %d is another one", ErrHistory, seq)
		}
		if f.local.LogID == f.root.LogID && seq == f.local.Seq && nonce != f.local.Nonce {
			return fmt.Errorf("%w: segment %d is another one", ErrAhead, seq)
		}
		return nil
	}
	if f.seq > 0 {
		if err := other(f.seq, f.end.Nonce); err != nil {
			return err
		}
	}
	var err error
	if f.end, err = st.Follow(ctx, f.end, func(s *metalog.Segment) error {
		if err := other(s.Seq, s.Nonce); err != nil {
			return err
		}
		for i := range s.Txns {
			for _, r := range s.Txns[i].Records {
				if err := f.record(r); err != nil {
					return fmt.Errorf("segment %d: %w", s.Seq, err)
				}
			}
		}
		return nil
	}); err != nil {
		return err
	}
	if f.end.Seq < old.End {
		return fmt.Errorf("%w: it ends at segment %d, but there was %d", ErrHistory, f.end.Seq, old.End)
	}
	if f.local.LogID == f.root.LogID && f.end.Seq < f.local.Seq {
		return fmt.Errorf("%w: it is at segment %d, but the log ends at %d", ErrAhead, f.local.Seq, f.end.Seq)
	}
	if err := f.uses.readLists(ctx, st, old.Lists); err != nil {
		return err
	}
	f.uses.follow(f.remaps)
	return nil
}

// list reads which packs there are.
func (f *facts) list(ctx context.Context, st checkpoint.Store) error {
	f.objects = map[pack.ID]int64{}
	prefix, after := pack.KeyPrefix(st.Space), ""
	for {
		objs, err := st.Backend.ListAfter(ctx, prefix, after, listPage)
		if err != nil {
			return fmt.Errorf("collector: list packs: %w", err)
		}
		for _, o := range objs {
			if id, err := pack.ParseID(strings.TrimPrefix(o.Key, prefix)); err == nil {
				f.objects[id] = o.Size
			} else {
				f.foreign = append(f.foreign, o.Key)
			}
			after = o.Key
		}
		if len(objs) < listPage {
			return nil
		}
	}
}

// record applies what a record says about packs, and notes the uses in it.
func (f *facts) record(r metalog.Record) error {
	misfit := func(id pack.ID, what any) error {
		return fmt.Errorf("%w: pack %s has state %d, but the record is %T%+v", metalog.ErrDiverged, id, f.packs[id].State, r, what)
	}
	switch r := r.(type) {
	case *metalog.PackAddRecord:
		if _, ok := f.packs[r.Pack]; ok {
			return misfit(r.Pack, *r)
		}
		f.packs[r.Pack] = metalog.PackInfo{ID: r.Pack, Size: r.Size, Kind: r.Kind, State: metalog.PackLive}
	case *metalog.PackStateRecord:
		p, ok := f.packs[r.Pack]
		if !ok || r.State != p.State+1 {
			return misfit(r.Pack, *r)
		}
		p.State = r.State
		f.packs[r.Pack] = p
	case *metalog.ForgetPackRecord:
		if f.packs[r.Pack].State != metalog.PackDeleted {
			return misfit(r.Pack, *r)
		}
		delete(f.packs, r.Pack)
	case *metalog.RemapRecord:
		f.remaps[r.From] = append(f.remaps[r.From], r.To)
	default:
		f.uses.record(r)
	}
	return nil
}

// check looks for what contradicts the plan as a whole.
func (f *facts) check(ctx context.Context, st checkpoint.Store, old *Memory) error {
	// A state never goes back. If the log does not know the pack at all, another
	// machine may have finished with it.
	for id, e := range old.Packs {
		p, ok := f.packs[id]
		if ok && (e.Reason == Dead && p.State < metalog.PackRetiring || e.Reason == GivenUp && p.State < metalog.PackDeleted) {
			return fmt.Errorf("%w: pack %s was %s, but has state %d now", ErrHistory, id, e.Reason, p.State)
		}
	}
	// Files in the checkpoint need these. The listing may have missed one.
	damaged := map[pack.ID]bool{}
	var missed []pack.ID
	for id, x := range f.uses.packs {
		p, ok := f.packs[id]
		if !ok || p.State >= metalog.PackDeleted {
			if x.base { // in a later record it may be one that does not count
				damaged[id] = true
			}
			continue
		}
		if _, ok := f.objects[id]; !ok && x.base {
			missed = append(missed, id)
		}
	}
	var mu sync.Mutex // for damaged and f.objects
	g, gctx := errgroup.WithContext(ctx)
	g.SetLimit(heads)
	for _, id := range missed {
		g.Go(func() error {
			info, err := st.Backend.Stat(gctx, pack.Key(st.Space, id))
			if err != nil && !store.IsNotFound(err) {
				return fmt.Errorf("collector: look for pack %s: %w", id, err)
			}
			mu.Lock()
			defer mu.Unlock()
			if err != nil {
				damaged[id] = true
			} else {
				f.objects[id] = info.Size
			}
			return nil
		})
	}
	if err := g.Wait(); err != nil {
		return err
	}
	if len(damaged) == 0 {
		return nil
	}
	return f.damage(ctx, st, damaged)
}

// damage names the files that need lost packs. That takes another look at the
// checkpoint, since nobody keeps the names of a million files for it.
func (f *facts) damage(ctx context.Context, st checkpoint.Store, lost map[pack.ID]bool) error {
	r, err := checkpoint.OpenReader(ctx, st, f.root, 0)
	if err != nil {
		return err
	}
	type place struct {
		parent uint64
		name   string
	}
	dirs := map[uint64]place{}
	var files []place
	if _, err := r.Walk(ctx, func(n *metalog.Inode) error {
		if n.Type == metalog.TypeDir {
			dirs[n.Ino] = place{n.Parent, n.Name}
			return nil
		}
		hit := slices.ContainsFunc(n.Content.PagePacks, func(id pack.ID) bool { return lost[id] })
		for i := range n.Content.Chunks {
			hit = hit || n.Content.Chunks[i].Kind == metalog.ChunkPacked && lost[n.Content.Chunks[i].Pack]
		}
		for i := range n.Content.Pages {
			hit = hit || lost[n.Content.Pages[i].Ref.Pack]
		}
		if hit {
			files = append(files, place{n.Parent, n.Name})
		}
		return nil
	}); err != nil {
		return err
	}
	e := &DamageError{Packs: slices.SortedFunc(maps.Keys(lost), comparePacks)}
	for _, p := range files {
		path := p.name
		for p.parent > metalog.RootIno { // Walk has checked that this ends
			p = dirs[p.parent]
			path = p.name + "/" + path
		}
		e.Files = append(e.Files, path)
	}
	slices.Sort(e.Files)
	if n := len(e.Files); n > maxFiles {
		e.Files, e.More = e.Files[:maxFiles], n-maxFiles
	}
	return e
}

func comparePacks(a, b pack.ID) int { return slices.Compare(a[:], b[:]) }
