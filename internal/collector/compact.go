package collector

import (
	"bytes"
	"cmp"
	"context"
	"errors"
	"fmt"
	"slices"

	"github.com/tejaswankalluri/open-spacefs/internal/checkpoint"
	"github.com/tejaswankalluri/open-spacefs/internal/metalog"
	"github.com/tejaswankalluri/open-spacefs/internal/pack"
)

// Compaction empties packs of which files use only a small part. Files that were
// uploaded together share packs, so without it nothing gets free before the last of
// them is gone.
//
//  1. The chunks in use are copied to a new pack, which is then read back.
//  2. One transaction adds that pack, makes the old ones retiring, and says for each
//     chunk where it is now. From here on nothing new can use the old packs. If the log
//     refuses any of it, it refuses all, and the copy is a pack that nobody names.
//  3. The files get the new places, each only if it still has the version that was
//     looked at. The log compares all hashes and lengths, so no file can get other bytes.
//
// After that and a checkpoint an old pack is dead like any other, with all the waits.
// Who still has an old place follows the remap: open files, and changes in the write log
// of a machine that was away.
//
// Whatever ends it early, all files stay readable. Before step 2 the drive is as it was.
// After it a pack is retiring and still in use, and the next sweep goes on with it first.
// A file that somebody saves in the meantime with a chunk that was not copied, because
// nothing used it, also has to wait for that.
//
// Files whose chunk list is in pages are left alone, and so is every pack that such a
// list is in or refers to. The log can't compare these lists, so more has to be checked.
//
// At most half of a pack is copied. So for each byte that is copied at least one gets
// free, however often a chunk moves: before it is copied again, as much as it has must
// have become garbage beside it. That is why a new pack needs no rest.

const (
	// maxCopy is how much one sweep copies. The copies take up space beside the old
	// packs for the whole wait. So if the drive is above Rules.Full or would get there,
	// it is only fullCopy, and not before the packs from earlier sweeps are deleted.
	maxCopy  = 512 << 20
	fullCopy = 64 << 20
	// maxSources bounds the requests, which are about 5 for each pack at most.
	maxSources = 500

	// It is only worth it if a twentieth of the drive gets free, within these.
	leastGain = 1 << 20
	mostGain  = 64 << 20

	// moveOps and moveChunks bound one transaction that moves files. An entry has about
	// 100 bytes, and a segment holds 16 MiB.
	moveOps    = 200
	moveChunks = 40_000
	// lookAtOnce is how many files are looked up together.
	lookAtOnce = 500
)

// source is a pack to empty.
type source struct {
	id    pack.ID
	size  int64
	need  int64    // size of a pack with only what is in use
	begun bool     // an earlier sweep has copied chunks
	stuck bool     // retiring already
	inos  []uint64 // files that may use it
}

// choose returns the packs to empty: first those that were begun, then those of which at
// most half is in use, the emptiest first.
func choose(p *Plan, u *uses, remaps map[pack.ID][]pack.Ref, rules Rules) []source {
	var out []source
	waiting := int64(0)
	for _, x := range p.Packs {
		if x.Object && len(remaps[x.ID]) > 0 {
			waiting += x.Size
		}
		use := u.packs[x.ID]
		if use == nil || x.Reason != Used && x.Reason != Stuck || !x.Object || x.Kind != pack.KindData || use.paged || use.remap {
			continue
		}
		live := use.live() // sorts the spans
		s := source{
			id: x.ID, size: x.Size, need: pack.ObjectSize(len(use.spans), live),
			begun: len(remaps[x.ID]) > 0, stuck: x.Reason == Stuck, inos: use.inos,
		}
		if s.begun {
			s.need = 0 // it is known later, and most likely not much
		} else if !worth(s.need, s.size) {
			continue
		}
		out = append(out, s)
	}
	slices.SortFunc(out, func(a, b source) int {
		share := func(s source) float64 { return float64(s.need) / float64(s.size) }
		return cmp.Or(cmp.Compare(share(a), share(b)), comparePacks(a.id, b.id))
	})
	left := min(rules.maxCopy, max(rules.Full-p.Total, fullCopy-waiting, 0))
	// What later sweeps would do counts for the gain. Else it might never begin on a
	// large drive, as 500 of the packs that a checkpoint makes of small files can be less
	// than what it takes.
	begun, gain := 0, int64(0)
	for _, s := range out {
		if s.begun {
			begun++
		} else {
			gain += s.size - s.need
		}
	}
	least := rules.minGain
	if least == 0 {
		least = min(max(p.Total/20, leastGain), mostGain)
	}
	if gain < least {
		out = out[:begun]
	}
	n := 0
	for ; n < min(len(out), maxSources) && out[n].need <= left; n++ {
		left -= out[n].need
	}
	return out[:n]
}

// worth reports whether it pays to copy so much out of a pack.
func worth(need, size int64) bool { return 2*need <= size && need <= pack.TargetSize }

// moving is a source as the State has it now.
type moving struct {
	source
	files  []uint64
	chunks []pack.Ref // to copy, by their place; without those that were copied earlier
	size   int64      // of the chunks
}

// compact empties the packs that the plan has chosen, as far as it gets.
func (c *Collector) compact(ctx context.Context, p *permit, plan *Plan, rep *Report) error {
	if c.o.State == nil || len(plan.sources) == 0 || ctx.Err() != nil {
		return nil
	}
	// The State must know all that the sweep has seen, and the uses since then count too.
	pos, err := c.position(ctx)
	if err != nil {
		return err
	}
	if pos.LogID != plan.LogID || pos.Seq < plan.End.Seq {
		return fmt.Errorf("%w: it is at %+v, the sweep at %+v", ErrBehind, pos, plan.End)
	}
	since, remapped, err := c.usesSince(ctx, plan.End)
	if err != nil {
		return err
	}
	var todo []source
	left := map[pack.ID]bool{} // that are not retiring yet and will be
	for _, s := range plan.sources {
		if x := since.packs[s.id]; x != nil {
			s.inos = append(slices.Clone(s.inos), x.inos...)
		}
		if !remapped[s.id] {
			todo = append(todo, s)
			left[s.id] = true
		}
	}
	b, err := pack.NewBuilder(pack.KindData)
	if err != nil {
		return err
	}
	var group []*moving
	var later []uint64 // files that relocate has left for another group
	finish := func() error {
		if len(group) == 0 {
			return nil
		}
		err := c.empty(ctx, p, b, group, rep)
		for _, m := range group {
			delete(left, m.id)
		}
		var inos []uint64
		for _, m := range group {
			inos = append(inos, m.files...)
		}
		group = nil
		b.Reset()
		if err != nil {
			return err
		}
		skipped, err := c.relocate(ctx, p, inos, left, rep)
		later = append(later, skipped...)
		return err
	}
	size, chunks := int64(0), 0
	for _, s := range todo {
		m, err := c.look(ctx, s)
		if err != nil {
			return err
		}
		if m == nil {
			delete(left, s.id)
			continue
		}
		if pack.ObjectSize(chunks+len(m.chunks), size+m.size) > pack.TargetSize || chunks+len(m.chunks) > pack.MaxChunks {
			if err := finish(); err != nil {
				return err
			}
			size, chunks = 0, 0
		}
		// All of a pack is read before anything is done to it. If any chunk is damaged,
		// the pack stays as it is.
		data, err := c.o.Store.Pages(ctx, m.chunks)
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if errors.Is(err, checkpoint.ErrCorrupt) || errors.Is(err, checkpoint.ErrGone) {
			c.o.Logger.Warn("collector: a damaged pack can't be compacted", "pack", s.id, "err", err)
			delete(left, s.id)
			continue
		}
		if err != nil {
			return fmt.Errorf("collector: compact pack %s: %w", s.id, err)
		}
		for i, ref := range m.chunks {
			to, err := b.Add(data[i])
			if err != nil {
				return fmt.Errorf("collector: copy chunk %s: %w", ref.Hash, err)
			}
			if to.Hash != ref.Hash || to.Len != ref.Len {
				return fmt.Errorf("collector: copy of chunk %s in pack %s is %s", ref.Hash, ref.Pack, to.Hash)
			}
		}
		group, size, chunks = append(group, m), size+m.size, chunks+len(m.chunks)
	}
	if err := finish(); err != nil {
		return err
	}
	// The other pack of these may have turned out to be damaged. Those that are done have
	// nothing to move any more.
	_, err = c.relocate(ctx, p, later, nil, rep)
	return err
}

// look finds out which files use a pack now, and which of its chunks. It returns nil if
// the pack is to be left alone.
func (c *Collector) look(ctx context.Context, s source) (*moving, error) {
	m := &moving{source: s}
	seen := map[pack.Ref]bool{}
	alone := false // leave it alone
	slices.Sort(s.inos)
	for part := range slices.Chunk(slices.Compact(s.inos), lookAtOnce) {
		if err := c.view(ctx, part, func(v metalog.View, n *metalog.Inode, content *metalog.Content) error {
			alone = alone || slices.Contains(content.PagePacks, s.id)
			uses := false
			for _, ch := range content.Chunks {
				ref, packed := ch.Ref()
				if !packed || ref.Pack != s.id {
					continue
				}
				uses = true
				if seen[ref] {
					continue
				}
				seen[ref] = true
				old, err := v.Remap(s.id, ref.Hash)
				if err != nil {
					return err
				}
				if old == nil { // else it was copied earlier
					m.chunks, m.size = append(m.chunks, ref), m.size+ref.Len
				}
			}
			if uses {
				m.files = append(m.files, n.Ino)
			}
			return nil
		}); err != nil {
			return nil, err
		}
	}
	ok := false
	if err := c.o.State.View(ctx, func(v metalog.View) (err error) {
		ok, err = m.fits(v)
		return err
	}); err != nil {
		return nil, err
	}
	if !ok || alone || len(m.files) == 0 || len(m.chunks) > 0 && !worth(pack.ObjectSize(len(m.chunks), m.size), s.size) {
		return nil, nil
	}
	slices.SortFunc(m.chunks, func(a, b pack.Ref) int { return cmp.Compare(a.Off, b.Off) })
	return m, nil
}

// fits reports whether nobody else has begun to empty the pack since m was made.
func (m *moving) fits(v metalog.View) (bool, error) {
	state := metalog.PackLive
	if m.stuck {
		state = metalog.PackRetiring
	}
	if p, err := v.Pack(m.id); err != nil || p == nil || p.State != state {
		return false, err
	}
	for _, ref := range m.chunks {
		if to, err := v.Remap(m.id, ref.Hash); err != nil || to != nil {
			return false, err
		}
	}
	return true, nil
}

// present returns the live place of a chunk, or nil if there is none.
func present(v metalog.View, ref pack.Ref) (*pack.Ref, error) {
	to, err := metalog.ResolveRef(v, ref)
	if err != nil {
		return nil, err
	}
	p, err := v.Pack(to.Pack)
	if err != nil || p == nil || p.State != metalog.PackLive || to.Hash != ref.Hash || to.Len != ref.Len {
		return nil, err
	}
	return &to, nil
}

// view calls fn for those of the inodes that are files, once the State has loaded all of
// them.
func (c *Collector) view(ctx context.Context, inos []uint64, fn func(metalog.View, *metalog.Inode, *metalog.Content) error) error {
	type file struct {
		n *metalog.Inode
		c *metalog.Content
	}
	for tries := 0; ; tries++ {
		var need []*metalog.NotLoadedError
		if err := c.o.State.View(ctx, func(v metalog.View) error {
			var files []file
			for _, ino := range inos {
				n, err := v.Inode(ino)
				var content *metalog.Content
				if err == nil && n != nil && n.Type == metalog.TypeFile {
					content, err = v.Content(ino)
				}
				if e := (*metalog.NotLoadedError)(nil); errors.As(err, &e) {
					need = append(need, e)
				} else if err != nil {
					return err
				} else if content != nil {
					files = append(files, file{n, content})
				}
			}
			if len(need) > 0 {
				return nil
			}
			for _, f := range files {
				if err := fn(v, f.n, f.c); err != nil {
					return err
				}
			}
			return nil
		}); err != nil || len(need) == 0 {
			return err
		}
		l, ok := c.o.State.(metalog.Loader)
		if !ok || tries == maxLoads {
			return need[0]
		}
		if err := l.Load(ctx, need); err != nil {
			return err
		}
	}
}

// maxLoads is how often view loads what is missing.
const maxLoads = 20

// empty stores what is in b and makes the sources retiring. If another machine has
// changed one of them, nothing happens.
func (c *Collector) empty(ctx context.Context, p *permit, b *pack.Builder, group []*moving, rep *Report) error {
	size := int64(0)
	for _, m := range group {
		size += m.source.size
	}
	if b.Count() == 0 { // all of it was copied by an earlier sweep
		rep.Waits += size
		return nil
	}
	to := map[pack.Hash]pack.Ref{}
	for _, ref := range b.Refs() {
		to[ref.Hash] = ref
	}
	id := b.ID()
	body, err := b.Seal()
	if err != nil {
		return err
	}
	// An attempt that was given up may still read the body when b has the next chunks.
	body = bytes.Clone(body)
	if err := p.check(ctx); err != nil {
		return err
	}
	if err := c.o.Store.PutPack(ctx, id, body); err != nil {
		return fmt.Errorf("collector: compact: %w", err)
	}
	ops := []metalog.Op{&metalog.AddPack{Pack: id, Size: int64(len(body)), Kind: pack.KindData}}
	emptied, copied := 0, int64(0)
	for _, m := range group {
		if !m.stuck {
			ops = append(ops, &metalog.SetPackState{Pack: m.id, State: metalog.PackRetiring})
			emptied++
		}
		done := map[pack.Hash]bool{}
		for _, ref := range m.chunks {
			if !done[ref.Hash] {
				done[ref.Hash] = true
				ops = append(ops, &metalog.RemapChunk{From: m.id, To: to[ref.Hash]})
			}
		}
		copied += m.size
	}
	// The copy may have taken hours. The log refuses to make a pack retiring twice, but
	// not a second copy out of one that is stuck.
	if _, err := c.position(ctx); err != nil {
		return err
	}
	fits := true
	if err := c.o.State.View(ctx, func(v metalog.View) error {
		for _, m := range group {
			ok, err := m.fits(v)
			if fits = fits && ok; err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		return err
	}
	if !fits {
		c.o.Logger.Info("collector: another machine compacts the same packs", "copy", id)
		return nil
	}
	n, err := c.commit(ctx, p, ops, len(ops))
	if n > 0 {
		rep.Emptied += emptied
		rep.Copied += copied
		rep.Waits += size
	}
	return err
}

// relocate writes the present places into files. Those that also have chunks in packs
// that are in left come again with these, and are returned. One that somebody has changed
// is left out.
func (c *Collector) relocate(ctx context.Context, p *permit, inos []uint64, left map[pack.ID]bool, rep *Report) (later []uint64, err error) {
	slices.Sort(inos)
	var ops []metalog.Op
	chunks := 0
	flush := func() error {
		n, err := c.commit(ctx, p, ops, 1)
		rep.Moved += n
		ops, chunks = nil, 0
		return err
	}
	for part := range slices.Chunk(slices.Compact(inos), lookAtOnce) {
		var moves []*metalog.Relocate
		if err := c.view(ctx, part, func(v metalog.View, n *metalog.Inode, content *metalog.Content) error {
			if len(content.Pages) > 0 {
				return nil
			}
			now := slices.Clone(content.Chunks)
			moved := false
			for i, ch := range now {
				ref, packed := ch.Ref()
				if !packed {
					continue
				}
				if left[ref.Pack] {
					later = append(later, n.Ino)
					return nil
				}
				to, err := present(v, ref)
				if err != nil {
					return err
				}
				if to == nil { // the next sweep goes on with it
					return nil
				}
				if *to != ref {
					now[i], moved = metalog.PackedChunk(*to), true
				}
			}
			if moved {
				moves = append(moves, &metalog.Relocate{Ino: n.Ino, Ver: n.Ver, Content: metalog.NewContent(now...)})
			}
			return nil
		}); err != nil {
			return later, err
		}
		for _, m := range moves {
			if len(ops) > 0 && (len(ops) == moveOps || chunks+len(m.Content.Chunks) > moveChunks) {
				if err := flush(); err != nil {
					return later, err
				}
			}
			ops, chunks = append(ops, m), chunks+len(m.Content.Chunks)
		}
	}
	return later, flush()
}
