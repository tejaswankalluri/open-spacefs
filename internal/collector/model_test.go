package collector

import (
	"context"
	"io"
	"testing"
	"time"

	"github.com/tejaswankalluri/open-spacefs/internal/metalog"
	"github.com/tejaswankalluri/open-spacefs/internal/pack"
	"github.com/tejaswankalluri/open-spacefs/internal/store"
)

const testSpace = "sp"

var ctx = context.Background()

func must[T any](t testing.TB) func(T, error) T {
	return func(v T, err error) T {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
		return v
	}
}

func check(t testing.TB, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

// history is the reference: a simple program that has read the whole log and knows
// each use of a pack exactly. It shares nothing with the collector but the decoding of
// segments.
type history struct {
	segs   []*metalog.Segment
	files  map[uint64]metalog.Content
	states map[pack.ID]metalog.PackState
	remaps []*metalog.RemapRecord
	past   []replaced
	pages  map[pack.Hash][]metalog.Chunk // of the chunk lists that were stored
	old    map[uint64][]byte             // segments that were deleted, for one that begins anew
}

// replaced is content that was in a file until some time.
type replaced struct {
	refs  []pack.Ref
	until time.Time
}

func newHistory() *history {
	return &history{files: map[uint64]metalog.Content{}, states: map[pack.ID]metalog.PackState{}, pages: map[pack.Hash][]metalog.Chunk{}, old: map[uint64][]byte{}}
}

// catchUp reads the segments that are new.
func (h *history) catchUp(t testing.TB, b *store.Memory, now time.Time) {
	t.Helper()
	for {
		seq := uint64(len(h.segs)) + 1
		data := h.old[seq]
		if data == nil {
			rc, err := b.Get(ctx, metalog.SegmentKey(testSpace, seq), 0, 0)
			if store.IsNotFound(err) {
				return
			}
			check(t, err)
			data = must[[]byte](t)(io.ReadAll(rc))
		}
		s := must[*metalog.Segment](t)(metalog.DecodeSegment(data, seq))
		h.segs = append(h.segs, s)
		eachRecord(s, func(r metalog.Record) {
			switch r := r.(type) {
			case *metalog.PackAddRecord:
				h.states[r.Pack] = metalog.PackLive
			case *metalog.PackStateRecord:
				h.states[r.Pack] = r.State
			case *metalog.RemapRecord:
				h.remaps = append(h.remaps, r)
			}
			h.file(h.files, r, func(c metalog.Content) { h.past = append(h.past, replaced{h.refs(c), now}) })
		})
	}
}

func eachRecord(s *metalog.Segment, fn func(metalog.Record)) {
	for _, t := range s.Txns {
		for _, r := range t.Records {
			fn(r)
		}
	}
}

// file applies a record to files and calls gone with the content it replaces.
func (h *history) file(files map[uint64]metalog.Content, r metalog.Record, gone func(metalog.Content)) {
	set := func(ino uint64, c *metalog.Content) {
		if old, ok := files[ino]; ok {
			gone(old)
		}
		if delete(files, ino); c != nil {
			files[ino] = *c
		}
	}
	switch r := r.(type) {
	case *metalog.CreateRecord:
		if r.Inode.Type == metalog.TypeFile {
			set(r.Inode.Ino, &r.Inode.Content)
		}
	case *metalog.WriteRecord:
		set(r.Ino, &r.Content)
	case *metalog.RelocateRecord:
		set(r.Ino, &r.Content)
	case *metalog.RemoveRecord:
		set(r.Ino, nil)
	case *metalog.RenameRecord:
		set(r.Replaced, nil)
	}
}

// refs are all places that a content names.
func (h *history) refs(c metalog.Content) (refs []pack.Ref) {
	chunks := func(cs []metalog.Chunk) {
		for _, ch := range cs {
			if ref, ok := ch.Ref(); ok {
				refs = append(refs, ref)
			}
		}
	}
	chunks(c.Chunks)
	for _, p := range c.Pages {
		refs = append(refs, p.Ref)
		chunks(h.pages[p.Ref.Hash])
	}
	return refs
}

type place struct{ off, n int64 }

// inUse is what a sweep should find: the places that files used at segment base, or
// that any content after it names, up to end. remapped are packs that are in use only
// because a remap leads there.
func (h *history) inUse(base, end uint64) (used map[pack.ID]map[place]bool, remapped map[pack.ID]bool) {
	used, remapped = map[pack.ID]map[place]bool{}, map[pack.ID]bool{}
	add := func(refs []pack.Ref) {
		for _, r := range refs {
			if used[r.Pack] == nil {
				used[r.Pack] = map[place]bool{}
			}
			used[r.Pack][place{r.Off, r.StoredLen}] = true
		}
	}
	files := map[uint64]metalog.Content{}
	for _, s := range h.segs[:base] {
		eachRecord(s, func(r metalog.Record) { h.file(files, r, func(metalog.Content) {}) })
	}
	for _, c := range files {
		add(h.refs(c))
	}
	var remaps []*metalog.RemapRecord
	for _, s := range h.segs[:end] {
		eachRecord(s, func(r metalog.Record) {
			if s.Seq > base {
				one := map[uint64]metalog.Content{}
				h.file(one, r, nil)
				for _, c := range one {
					add(h.refs(c))
				}
			}
			if r, ok := r.(*metalog.RemapRecord); ok {
				remaps = append(remaps, r)
			}
		})
	}
	for again := true; again; {
		again = false
		for _, r := range remaps {
			if (used[r.From] != nil || remapped[r.From]) && !remapped[r.To.Pack] {
				remapped[r.To.Pack], again = true, true
			}
		}
	}
	return used, remapped
}

// statesAt are the states of all packs at a segment.
func (h *history) statesAt(end uint64) map[pack.ID]metalog.PackState {
	st := map[pack.ID]metalog.PackState{}
	for _, s := range h.segs[:end] {
		eachRecord(s, func(r metalog.Record) {
			switch r := r.(type) {
			case *metalog.PackAddRecord:
				st[r.Pack] = metalog.PackLive
			case *metalog.PackStateRecord:
				st[r.Pack] = r.State
			}
		})
	}
	return st
}
