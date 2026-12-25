package collector

import (
	"cmp"
	"context"
	"fmt"
	"maps"
	"slices"

	"github.com/tejaswankalluri/open-spacefs/internal/checkpoint"
	"github.com/tejaswankalluri/open-spacefs/internal/metalog"
	"github.com/tejaswankalluri/open-spacefs/internal/pack"
)

// pagesAtOnce bounds the memory for chunk lists, which have a few MB each.
const pagesAtOnce = 4

// uses collects which packs contents refer to.
type uses struct {
	packs  map[pack.ID]*use
	blocks map[pack.Hash]int64 // of v1/v2, with their length
	long   []long
	lists  map[pack.Hash]List // of the pages in long
	listed int64              // bytes of v1/v2 blocks in lists

	n    int  // contents so far
	base bool // they are those of the checkpoint
}

// use is what is known about a pack that is in use.
type use struct {
	files int  // contents that refer to it
	last  int  // the last of them
	base  bool // one is in the checkpoint
	// spans are the chunks in use, offset<<32 | length. They have repeats, which
	// are taken out each time that they have doubled.
	spans  []uint64
	packed int
	listed int64 // bytes that chunk lists use, at most
	remap  bool  // a remap leads here from a pack in use

	inos  []uint64 // of the contents, with repeats
	paged bool     // a chunk list is in it, or refers to it
}

// long is a file whose chunk list is in pages.
type long struct {
	ino   uint64
	base  bool
	n     int
	pages []metalog.Page
	packs []pack.ID
}

func newUses() *uses {
	return &uses{packs: map[pack.ID]*use{}, blocks: map[pack.Hash]int64{}, lists: map[pack.Hash]List{}}
}

func (u *uses) of(id pack.ID, ino uint64, n int, base bool) *use {
	x := u.packs[id]
	if x == nil {
		x = &use{}
		u.packs[id] = x
	}
	if x.last != n {
		x.last = n
		x.files++
		x.inos = append(x.inos, ino)
	}
	x.base = x.base || base
	return x
}

func (x *use) add(off, n int64) {
	x.spans = append(x.spans, uint64(off)<<32|uint64(n))
	if len(x.spans) >= max(64, 2*x.packed) {
		x.pack()
	}
}

func (x *use) pack() {
	slices.Sort(x.spans)
	x.spans = slices.Compact(x.spans)
	x.packed = len(x.spans)
}

// live is how many bytes of the pack are in use. It may be too much if chunk lists
// refer to it.
func (x *use) live() int64 {
	x.pack()
	n := x.listed
	for _, s := range x.spans {
		n += int64(uint32(s))
	}
	return n
}

// content takes note of one content.
func (u *uses) content(ino uint64, c *metalog.Content) {
	u.n++
	for i := range c.Chunks {
		ch := &c.Chunks[i]
		switch ch.Kind {
		case metalog.ChunkPacked:
			u.of(ch.Pack, ino, u.n, u.base).add(ch.Off, ch.StoredLen)
		case metalog.ChunkLegacy:
			u.blocks[ch.Hash] = ch.Len
		}
	}
	if len(c.Pages) == 0 {
		return
	}
	for _, p := range c.Pages {
		x := u.of(p.Ref.Pack, ino, u.n, u.base)
		x.add(p.Ref.Off, p.Ref.StoredLen)
		x.paged = true
	}
	for _, id := range c.PagePacks {
		u.of(id, ino, u.n, u.base).paged = true
	}
	u.long = append(u.long, long{ino, u.base, u.n, slices.Clone(c.Pages), slices.Clone(c.PagePacks)})
}

// record takes note of the contents in a record. All others change no use, or end
// one, which does not count here.
func (u *uses) record(r metalog.Record) {
	switch r := r.(type) {
	case *metalog.CreateRecord:
		u.content(r.Inode.Ino, &r.Inode.Content)
	case *metalog.WriteRecord:
		u.content(r.Ino, &r.Content)
	case *metalog.RelocateRecord:
		u.content(r.Ino, &r.Content)
	}
}

// readLists reads the chunk lists of long files that known does not have, and
// compares each file with its list of packs.
func (u *uses) readLists(ctx context.Context, st checkpoint.Store, known map[pack.Hash]List) error {
	need := map[pack.Hash]metalog.Page{}
	for _, f := range u.long {
		for _, p := range f.pages {
			if l, ok := known[p.Ref.Hash]; ok && l.Len == p.Len {
				u.lists[p.Ref.Hash] = l
			} else {
				need[p.Ref.Hash] = p
			}
		}
	}
	pages := slices.SortedFunc(maps.Values(need), func(a, b metalog.Page) int {
		return cmp.Or(slices.Compare(a.Ref.Pack[:], b.Ref.Pack[:]), cmp.Compare(a.Ref.Off, b.Ref.Off))
	})
	for part := range slices.Chunk(pages, pagesAtOnce) {
		refs := make([]pack.Ref, len(part))
		for i, p := range part {
			refs[i] = p.Ref
		}
		data, err := st.Pages(ctx, refs)
		if err != nil {
			return fmt.Errorf("collector: read chunk lists: %w", err)
		}
		for i, p := range part {
			if u.lists[p.Ref.Hash], err = readList(p, data[i]); err != nil {
				return fmt.Errorf("collector: chunk list %s: %w", p.Ref.Hash, err)
			}
		}
	}
	for _, f := range u.long {
		seen := map[pack.ID]bool{}
		for _, p := range f.pages {
			l := u.lists[p.Ref.Hash]
			if l.Len != p.Len { // two files say different things about one page
				return fmt.Errorf("%w: inode %d: a page covers %d bytes, not %d", ErrWrongList, f.ino, l.Len, p.Len)
			}
			for id := range l.Packs {
				seen[id] = true
				u.of(id, f.ino, f.n, f.base).paged = true // also those that PagePacks lacks
			}
		}
		for _, id := range f.packs {
			if !seen[id] {
				return fmt.Errorf("%w: inode %d names pack %s, but no page does", ErrWrongList, f.ino, id)
			}
		}
		if len(seen) != len(f.packs) {
			return fmt.Errorf("%w: inode %d names %d packs, its pages %d", ErrWrongList, f.ino, len(f.packs), len(seen))
		}
	}
	for _, l := range u.lists {
		for id, n := range l.Packs {
			u.packs[id].listed += n
		}
		u.listed += l.Block
	}
	return nil
}

func readList(p metalog.Page, data []byte) (List, error) {
	chunks, err := p.Decode(data)
	if err != nil {
		return List{}, err
	}
	l := List{Len: p.Len, Packs: map[pack.ID]int64{}}
	type span struct {
		id  pack.ID
		off int64
	}
	seen := map[span]bool{}
	for _, ch := range chunks {
		switch ch.Kind {
		case metalog.ChunkPacked:
			if s := (span{ch.Pack, ch.Off}); !seen[s] {
				seen[s] = true
				l.Packs[ch.Pack] += ch.StoredLen
			}
		case metalog.ChunkLegacy:
			l.Block += ch.Len
		}
	}
	return l, nil
}

// follow marks everything that remaps lead to from a pack in use, whatever state it
// is in. A reader that has an old place goes the same way.
func (u *uses) follow(remaps map[pack.ID][]pack.Ref) {
	todo := slices.Collect(maps.Keys(u.packs))
	for len(todo) > 0 {
		from := todo[len(todo)-1]
		todo = todo[:len(todo)-1]
		for _, to := range remaps[from] {
			x := u.packs[to.Pack]
			if x == nil {
				x = &use{}
				u.packs[to.Pack] = x
				todo = append(todo, to.Pack)
			}
			x.remap = true
			x.add(to.Off, to.StoredLen)
		}
	}
}

// oldBlocks is how many bytes of v1/v2 blocks files still use, at most.
func (u *uses) oldBlocks() int64 {
	n := u.listed
	for _, l := range u.blocks {
		n += l
	}
	return n
}
