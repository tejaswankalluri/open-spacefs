package checkpoint

import (
	"errors"
	"fmt"
	"math/rand/v2"
	"slices"
	"testing"

	"github.com/tejaswankalluri/open-spacefs/internal/metalog"
	"github.com/tejaswankalluri/open-spacefs/internal/pack"
	"github.com/tejaswankalluri/open-spacefs/internal/store"
)

// forger makes segments that are nearly right. It knows the whole state, and
// mostly names what is there, but now and then something else.
type forger struct {
	t       testing.TB
	r       *rand.Rand
	inos    []uint64
	next    uint64 // the number of the next inode
	packs   []pack.ID
	streams []metalog.ID
	n       []uint64
	floors  []uint64
}

func (f *forger) odd() bool { return f.r.IntN(25) == 0 }

func (f *forger) dir(v metalog.View) uint64 {
	if f.r.IntN(40) == 0 {
		return f.next // does not exist yet, but perhaps soon
	}
	for !f.odd() {
		ino := f.inos[f.r.IntN(len(f.inos))]
		if n := must[*metalog.Inode](f.t)(v.Inode(ino)); n != nil && n.Type == metalog.TypeDir {
			return ino
		}
	}
	return f.inos[f.r.IntN(len(f.inos))]
}

func (f *forger) name() string { return string(rune('a' + f.r.IntN(12))) }

func (f *forger) pack(v metalog.View, state metalog.PackState) pack.ID {
	for range 30 {
		id := f.packs[f.r.IntN(len(f.packs))]
		if p := must[*metalog.PackInfo](f.t)(v.Pack(id)); f.odd() || p != nil && p.State == state {
			return id
		}
	}
	return f.packs[0]
}

func (f *forger) ref(id pack.ID, seed uint64) pack.Ref {
	n := int64(1 + seed%5000)
	return pack.Ref{Pack: id, Hash: pack.Sum(fmt.Append(nil, seed)), Off: 16 + int64(f.r.IntN(1e6)), StoredLen: n, Len: n}
}

func (f *forger) content(v metalog.View) metalog.Content {
	var chunks []metalog.Chunk
	for range []int{0, 1, 2, 12}[f.r.IntN(4)] {
		if f.r.IntN(4) == 0 {
			chunks = append(chunks, metalog.InlineChunk([]byte(f.name())))
		} else {
			chunks = append(chunks, metalog.PackedChunk(f.ref(f.pack(v, metalog.PackLive), uint64(f.r.IntN(50)))))
		}
	}
	return metalog.NewContent(chunks...)
}

func (f *forger) record(v metalog.View) metalog.Record {
	r := f.r
	ino := f.inos[r.IntN(len(f.inos))]
	var n *metalog.Inode
	for range 20 { // mostly one that exists
		if n = must[*metalog.Inode](f.t)(v.Inode(ino)); n != nil && (ino != 1 || f.odd()) || f.odd() {
			break
		}
		ino = f.inos[r.IntN(len(f.inos))]
	}
	at, ver, isFile := metalog.Place{Parent: f.dir(v), Name: f.name()}, metalog.NewVersion(), false
	if n != nil && !f.odd() {
		at = metalog.Place{Parent: n.Parent, Name: n.Name}
	}
	if n != nil {
		isFile = n.Type == metalog.TypeFile
	}
	if isFile && !f.odd() {
		ver = n.Ver
	}
	mode, mtime := uint32(r.IntN(0o777)), int64(r.Uint64())
	switch k := r.IntN(30); {
	case k < 9:
		x := metalog.Inode{Ino: f.next, Parent: f.dir(v), Name: f.name(), Type: metalog.TypeDir, Mode: mode, Mtime: mtime}
		f.next = metalog.NewIno()
		switch r.IntN(12) {
		case 0: // one that was used before, and mostly is not any more
			for range 20 {
				if x.Ino = f.inos[r.IntN(len(f.inos))]; f.odd() || must[*metalog.Inode](f.t)(v.Inode(x.Ino)) == nil {
					break
				}
			}
		case 1:
			x.Ino = ino
		}
		switch r.IntN(5) {
		case 0, 1:
			x.Type, x.Ver, x.Content = metalog.TypeFile, metalog.NewVersion(), f.content(v)
			if r.IntN(3) == 0 {
				x.Origin = f.inos[r.IntN(len(f.inos))]
				if x.Origin == 1 {
					x.Origin = 0
				}
			}
		case 2:
			x.Type, x.Target = metalog.TypeSymlink, "t"
		}
		if !slices.Contains(f.inos, x.Ino) {
			f.inos = append(f.inos, x.Ino)
		}
		return &metalog.CreateRecord{Inode: x}
	case k < 12 && (isFile || f.odd()):
		return &metalog.WriteRecord{Ino: ino, At: at, Base: ver, Ver: metalog.NewVersion(), Mtime: mtime, Content: f.content(v)}
	case k < 14:
		return &metalog.AttrRecord{Ino: ino, At: at, Mode: &mode, Mtime: &mtime}
	case k < 18:
		x := &metalog.RenameRecord{Ino: ino, At: at, Parent: f.dir(v), Name: f.name()}
		if x.Replaced = must[uint64](f.t)(v.Child(x.Parent, x.Name)); f.odd() {
			x.Replaced = 0
		}
		return x
	case k < 22:
		return &metalog.RemoveRecord{Ino: ino, At: at}
	case k < 23:
		x := metalog.NewIno()
		if f.odd() {
			x = ino
		}
		f.inos = append(f.inos, x)
		return &metalog.AliasRecord{Ino: x, To: f.dir(v)}
	case k < 24:
		f.packs = append(f.packs, pack.NewID())
		return &metalog.PackAddRecord{Pack: f.packs[len(f.packs)-1], Size: 1 << 21, Kind: pack.KindData}
	case k < 26:
		s := metalog.PackState(1 + r.IntN(2))
		return &metalog.PackStateRecord{Pack: f.pack(v, s), State: s + 1}
	case k < 27:
		return &metalog.RemapRecord{From: f.pack(v, metalog.PackRetiring), To: f.ref(f.pack(v, metalog.PackLive), uint64(r.IntN(50)))}
	case k < 28:
		return &metalog.ForgetPackRecord{Pack: f.pack(v, metalog.PackDeleted)}
	case k < 29 && isFile:
		c := *must[*metalog.Content](f.t)(v.Content(ino))
		c.Chunks = slices.Clone(c.Chunks)
		for i, ch := range c.Chunks {
			if ch.Kind == metalog.ChunkPacked && !f.odd() {
				ref, _ := ch.Ref()
				ref.Pack = f.pack(v, metalog.PackLive)
				c.Chunks[i] = metalog.PackedChunk(ref)
			}
		}
		return &metalog.RelocateRecord{Ino: ino, At: at, Ver: ver, Content: c}
	default:
		for range 40 {
			x := f.inos[r.IntN(len(f.inos))]
			if to := must[uint64](f.t)(v.Alias(x)); to != 0 || f.odd() {
				return &metalog.DropAliasRecord{Ino: x}
			}
		}
		return &metalog.DropStreamRecord{Stream: f.streams[r.IntN(len(f.streams))]}
	}
}

// segment makes one on top of the state m. All its records are made for that
// state, so later ones often do not fit any more.
func (f *forger) segment(m *metalog.MemState) *metalog.Segment {
	s := &metalog.Segment{}
	check(f.t, m.View(ctx, func(v metalog.View) error {
		pos, err := v.Position()
		s.Header = metalog.Header{Seq: pos.Seq + 1, Nonce: metalog.NewID(), Prev: pos.Nonce, Writer: metalog.NewID()}
		for i := range f.streams {
			if had := must[uint64](f.t)(v.Floor(f.streams[i])); f.r.IntN(5) == 0 {
				if n := had + f.r.Uint64N(max(f.n[i]-min(had, f.n[i]), 1)+1); n > had {
					s.Floors = append(s.Floors, metalog.Floor{Stream: f.streams[i], N: n})
				}
			}
		}
		for range 1 + f.r.IntN(3) {
			i := f.r.IntN(len(f.streams))
			f.n[i]++
			if f.r.IntN(8) == 0 {
				f.n[i] += 2
			}
			x := metalog.Txn{ID: metalog.TxnID{Stream: f.streams[i], N: f.n[i]}}
			for range f.r.IntN(3) {
				x.Records = append(x.Records, f.record(v))
			}
			s.Txns = append(s.Txns, x)
		}
		return err
	}))
	return s
}

// segmentSeq is the number of the segment after m.
func segmentSeq(t testing.TB, m *metalog.MemState) (seq uint64) {
	t.Helper()
	check(t, m.View(ctx, func(v metalog.View) error {
		pos, err := v.Position()
		seq = pos.Seq + 1
		return err
	}))
	return seq
}

// TestForgedSegments: a fold takes exactly the segments that a complete state
// takes, and makes the same of them. A refused one leaves nothing behind.
func TestForgedSegments(t *testing.T) {
	tiny(t)
	defer func(n int64) { lookAhead, directFactor = true, n }(directFactor)
	var good, bad, stored, second, twice int
	for seed := range uint64(*worlds * size(16, 4)) {
		lookAhead = seed%2 == 0
		if directBytes, directFactor = 1500, 8; seed%4 < 2 { // all changes go to the second run at first
			directBytes, directFactor = 0, 0
		}
		f := &forger{t: t, r: rand.New(rand.NewPCG(seed, 13)), inos: []uint64{1}, next: metalog.NewIno(), packs: []pack.ID{pack.NewID()}}
		for range 3 {
			f.streams, f.n = append(f.streams, metalog.NewID()), append(f.n, f.r.Uint64N(3)*100)
		}
		b := store.NewMemory()
		c := newClient(b, testSpace, 0)
		logID := metalog.NewID()
		m := metalog.NewMemState()
		check(t, m.Init(ctx, logID))
		wr := &writer{c: c, root: &metalog.StoredRoot{Root: metalog.Root{LogID: logID}}, stats: &Stats{}}
		var err error
		wr.f, err = newFold(ctx, c, nil, logID)
		check(t, err)
		var since []*metalog.Segment // the good ones after the checkpoint
		var had []string             // the pages of wr.base
		for round := range 120 {
			var batch []*metalog.Segment
			var want error
			for range 1 + f.r.IntN(5) {
				body, err := f.segment(m).Encode()
				if err != nil { // no log can hold it
					continue
				}
				s := must[*metalog.Segment](t)(metalog.DecodeSegment(body, segmentSeq(t, m)))
				next := m.Clone()
				batch = append(batch, s)
				if want = next.Apply(ctx, s); want != nil {
					bad++
					break
				}
				good++
				m = next
			}
			before := len(since)
			since = append(since, batch...)
			if want != nil {
				since = since[:len(since)-1]
			}
			err := wr.f.batch(ctx, batch)
			if err == nil && (want != nil || f.r.IntN(4) == 0) {
				err = wr.f.prove(ctx)
			}
			if err != nil && (want == nil || wr.f.pos.Seq+1 != segmentSeq(t, m)) {
				// A number was taken for new and is not. This may also show at an earlier
				// segment. The fold is lost, as is the whole checkpoint in Write.
				twice++
				var ferr error
				wr.f, ferr = newFold(ctx, c, wr.base, logID)
				check(t, ferr)
				check(t, wr.f.batch(ctx, since[:before]))
				check(t, wr.f.batch(ctx, since[before:]))
			}
			if (err == nil) != (want == nil) || err != nil && errors.Is(want, metalog.ErrDiverged) != errors.Is(err, metalog.ErrDiverged) {
				t.Fatalf("seed %d round %d: got %v, a full state says %v", seed, round, err, want)
			}
			if f.r.IntN(6) > 0 {
				continue
			}
			check(t, wr.f.flush(ctx))
			if f.r.IntN(2) > 0 || wr.f.pos.Seq == 0 || wr.base != nil && wr.f.pos == wr.base.top.pos {
				continue
			}
			check(t, wr.f.flushGlobals(ctx))
			at := must[*metalog.Checkpoint](t)(wr.store(ctx))
			if wr.base != nil && !slices.Equal(leavesOf(wr.base), had) {
				t.Fatalf("seed %d round %d: the writer has changed pages of the reader it began with", seed, round)
			}
			wr.base = must[*Reader](t)(c.open(ctx, logID, *at))
			check(t, wr.base.Verify(ctx))
			had = leavesOf(wr.base)
			if readerDigest(t, wr.base) != m.Digest() {
				t.Fatalf("seed %d round %d: the checkpoint differs", seed, round)
			}
			stored++
			for _, id := range []tableID{tEntries, tInos} {
				if len(wr.base.tables[id].runs[runChanges]) > 0 {
					second++
				}
			}
			since = nil
			wr.f, err = newFold(ctx, c, wr.base, logID)
			check(t, err)
		}
	}
	t.Logf("%d good segments, %d bad ones, %d of them because a number is in use, %d checkpoints, %d second runs", good, bad, twice, stored, second)
}
