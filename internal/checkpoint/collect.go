package checkpoint

import (
	"context"
	"fmt"

	"github.com/tejaswankalluri/open-spacefs/internal/metalog"
	"github.com/tejaswankalluri/open-spacefs/internal/pack"
	"github.com/tejaswankalluri/open-spacefs/internal/store"
)

// This file is what the collector of old packs reads, see "Old packs" in the
// package doc.

// Lists are the parts of a checkpoint that are about packs.
type Lists struct {
	// Own are the packs that the pages of the checkpoint are in. The log does not
	// know them.
	Own []OwnPack
	// Dropped are packs of earlier checkpoints, oldest first.
	Dropped []Dropped
	// Packs are those that the log knows, and Remaps where chunks of them went.
	Packs  map[pack.ID]metalog.PackInfo
	Remaps map[pack.ID][]pack.Ref
}

// OwnPack is a pack that the checkpoint has pages in.
type OwnPack struct {
	ID   pack.ID
	Size int64 // of the object
	// Live are the bytes of the pages in use. The rest goes when a later checkpoint has
	// moved them to another pack, which happens once enough of all packs is unused. A page
	// is in use as a whole, also if a newer one hides part of it.
	Live int64
}

// Dropped is a pack that an earlier checkpoint had pages in.
type Dropped struct {
	ID   pack.ID
	Size int64
	// Seq is the first checkpoint that did without it.
	Seq uint64
}

// Lists reads the lists alone, without a look at the rest of the checkpoint.
func (r *Reader) Lists(ctx context.Context) (*Lists, error) {
	g, err := r.loadGlobals(ctx)
	if err != nil {
		return nil, err
	}
	return r.lists(g), nil
}

func (r *Reader) lists(g *globals) *Lists {
	l := &Lists{Own: r.own(), Packs: g.packs, Remaps: make(map[pack.ID][]pack.Ref, len(g.remaps))}
	for _, p := range r.top.dropped {
		l.Dropped = append(l.Dropped, Dropped{ID: p.ID, Size: p.Size, Seq: p.Seq})
	}
	for from, m := range g.remaps {
		for _, to := range m {
			l.Remaps[from] = append(l.Remaps[from], to)
		}
	}
	return l
}

func (r *Reader) own() []OwnPack {
	own := []OwnPack{{r.at.Root.Pack, r.packSize, r.packSize}} // it was made for this checkpoint
	for _, p := range r.top.packs {
		own = append(own, OwnPack(p))
	}
	return own
}

// Pages reads chunks, such as the chunk lists of long files or those of a file, and
// checks them against their hashes. If a pack does not exist the error is ErrGone.
func (s Store) Pages(ctx context.Context, refs []pack.Ref) ([][]byte, error) {
	return newClient(s.Backend, s.Space, 1).fetch(ctx, refs)
}

// PutPack stores a pack and reads all of it back. The body must stay as it is until this
// returns.
func (s Store) PutPack(ctx context.Context, id pack.ID, body []byte) error {
	return newClient(s.Backend, s.Space, 1).put(ctx, id, body)
}

// Follow calls fn for all segments after from, up to the end of the log, and
// returns the position there. It checks that each one continues the one before. A
// segment that is missing, damaged or does not follow is ErrBadLog, unless ROOT has
// moved on meanwhile and the segments were truncated: then read ROOT again.
//
// The end is where a segment does not exist by two requests. More may be there the
// moment after.
func (s Store) Follow(ctx context.Context, from metalog.Position, fn func(*metalog.Segment) error) (metalog.Position, error) {
	c := newClient(s.Backend, s.Space, 1)
	pos := from
	for {
		end, err := c.logEnd(ctx, pos.Seq)
		if err != nil {
			return pos, err
		}
		if end == pos.Seq {
			return pos, nil
		}
		if err := c.segments(ctx, pos.Seq, end, func(segs []*metalog.Segment) error {
			for _, x := range segs {
				if x.Seq != pos.Seq+1 || x.Prev != pos.Nonce {
					return fmt.Errorf("%w: segment %d follows nonce %s, the one before has %s", metalog.ErrForked, x.Seq, x.Prev, pos.Nonce)
				}
				if err := fn(x); err != nil {
					return err
				}
				pos.Seq, pos.Nonce = x.Seq, x.Nonce
			}
			return nil
		}); err != nil {
			return pos, badLog(err)
		}
	}
}

// logEnd returns the last segment after seq, or seq if there is none. If the
// listing has a gap, that is the end only if the segment does not exist.
func (c *client) logEnd(ctx context.Context, seq uint64) (uint64, error) {
	exists := func(seq uint64) (ok bool, err error) {
		err = retry(ctx, func(ctx context.Context, _ func(int64)) error {
			_, err := c.b.Stat(ctx, metalog.SegmentKey(c.space, seq))
			return err
		})
		if store.IsNotFound(err) {
			return false, nil
		}
		return err == nil, err
	}
	for {
		var objs []store.ObjectInfo
		if err := retry(ctx, func(ctx context.Context, _ func(int64)) (err error) {
			objs, err = c.b.ListAfter(ctx, metalog.LogPrefix(c.space), metalog.SegmentKey(c.space, seq), listPage)
			return err
		}); err != nil {
			return 0, fmt.Errorf("checkpoint: list segments: %w", err)
		}
		for _, x := range objs {
			for x.Key != metalog.SegmentKey(c.space, seq+1) {
				ok, err := exists(seq + 1)
				if err != nil {
					return 0, err
				}
				if !ok {
					return 0, badLog(fmt.Errorf("%w: segment %d is missing, but there is %s", metalog.ErrGap, seq+1, x.Key))
				}
				seq++
			}
			seq++
		}
		if len(objs) == listPage {
			continue
		}
		ok, err := exists(seq + 1)
		if err != nil || !ok {
			return seq, err
		}
		seq++
	}
}
