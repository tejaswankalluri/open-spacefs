package metalog

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"math/rand/v2"
	"slices"
	"strings"
	"testing"

	"github.com/tejaswankalluri/open-spacefs/internal/pack"
)

// StateRounds is also used by the test against nsdb, which has to be outside of
// this package.
var StateRounds = flag.Int("states", 60, "random worlds for TestLayers; a tenth of it for TestStatesAgree")

// Blender makes segments in which the same few inode numbers, names, versions,
// packs and streams are used, given up and used again, many times over. No healthy
// writer makes such segments, but all states have to agree on what they mean.
type Blender struct {
	t testing.TB
	r *rand.Rand
	// truth gets each record in a segment of its own. So it never sees two changes
	// to one thing at once, which is what the others can get wrong.
	truth *MemState
	n     uint64 // records so far
	seq   uint64
	prev  ID
}

const (
	blendInos  = 7
	blendVers  = 4
	blendPacks = 4
	blendTxns  = 6
)

var (
	blendNames  = []string{"a", "b", "c"}
	blendChunks = []string{"one", "two", "three"}
	blendFiller = ID(fill16(99))
)

func blendStream(i int) ID { return ID(fill16(byte(10 + i))) }

func blendPack(i int) pack.ID { return pack.ID(fill16(byte(20 + i))) }

// blendKind: the last pack is one for pages.
func blendKind(i int) pack.Kind {
	if i == blendPacks-1 {
		return pack.KindMeta
	}
	return pack.KindData
}

// NewBlender starts a world for the log id.
func NewBlender(t testing.TB, seed uint64, logID ID) *Blender {
	b := &Blender{t: t, r: rand.New(rand.NewPCG(seed, 1)), truth: NewMemState(), prev: logID}
	check(t, b.truth.Init(context.Background(), logID))
	return b
}

// alone applies one thing to the truth.
func (b *Blender) alone(floors []Floor, txns ...Txn) error {
	pos, err := b.truth.l.Position()
	check(b.t, err)
	return b.truth.Apply(context.Background(), &Segment{
		Header: Header{Seq: pos.Seq + 1, Writer: NewID(), Nonce: NewID(), Prev: pos.Nonce}, Floors: floors, Txns: txns,
	})
}

func (b *Blender) record(rec Record) error {
	b.n++
	return b.alone(nil, Txn{ID: TxnID{blendFiller, b.n}, Records: []Record{rec}})
}

// Next returns the next segment and what the truth looks like after each of its
// transactions. If bad, the segment ends with a record that does not fit.
func (b *Blender) Next(bad bool) (*Segment, []string) {
	b.seq++
	s := &Segment{Header: Header{Seq: b.seq, Created: 1, Writer: NewID(), Nonce: NewID(), Prev: b.prev}}
	b.prev = s.Nonce
	for i := range 3 {
		f := Floor{blendStream(i), 1 + b.r.Uint64N(blendTxns)}
		if b.r.IntN(4) == 0 && b.alone([]Floor{f}) == nil {
			s.Floors = append(s.Floors, f)
		}
	}
	var after []string
	for range 1 + b.r.IntN(6) {
		x := Txn{ID: TxnID{blendStream(b.r.IntN(3)), b.r.Uint64N(blendTxns)}}
		floor, _ := b.truth.l.Floor(x.ID.Stream)
		if seq, _ := b.truth.l.TxnSeq(x.ID); seq != 0 || x.ID.N < floor {
			continue
		}
		for range 1 + b.r.IntN(100) {
			if rec := b.pick(); rec.validate() == nil && b.record(rec) == nil {
				x.Records = append(x.Records, rec)
			}
		}
		if len(x.Records) == 0 {
			continue
		}
		check(b.t, b.alone(nil, Txn{ID: x.ID}))
		s.Txns = append(s.Txns, x)
		after = append(after, Describe(b.t, b.truth.l))
	}
	for x := (Txn{ID: TxnID{NewID(), 1}}); bad; {
		rec := b.pick()
		if rec.validate() != nil {
			continue
		}
		x.Records = append(x.Records, rec)
		if err := b.record(rec); err != nil {
			wantErr(b.t, err, ErrDiverged)
			s.Txns = append(s.Txns, x)
			break
		}
	}
	// As it would be read from the log.
	got, err := DecodeSegment(must[[]byte](b.t)(s.Encode()), s.Seq)
	check(b.t, err)
	return got, after
}

func (b *Blender) ino() uint64 { return RootIno + 1 + b.r.Uint64N(blendInos) }

func (b *Blender) dir() uint64 { return RootIno + b.r.Uint64N(blendInos+1) }

func (b *Blender) name() string { return blendNames[b.r.IntN(len(blendNames))] }

func (b *Blender) ver() uint64 { return 1 + b.r.Uint64N(blendVers) }

// chunk returns the same bytes at a random place.
func (b *Blender) chunk(i int) Chunk {
	data := []byte(blendChunks[i])
	switch p := b.r.IntN(blendPacks + 1); p {
	case blendPacks - 1:
		return LegacyChunk(pack.Sum(data), int64(len(data)))
	case blendPacks:
		return InlineChunk(data)
	default:
		return PackedChunk(testRef(blendPack(p), blendChunks[i], int64(len(data))))
	}
}

func (b *Blender) content(chunks ...int) (c Content) {
	for _, i := range chunks {
		ch := b.chunk(i)
		c.Chunks = append(c.Chunks, ch)
		c.Size += ch.Len
	}
	return c
}

// some chooses chunks. Many of them make nsdb store the content elsewhere.
func (b *Blender) some() (chunks []int) {
	for range []int{0, 1, 2, 12}[b.r.IntN(4)] {
		chunks = append(chunks, b.r.IntN(len(blendChunks)))
	}
	return chunks
}

// pick returns a record that has a fair chance to fit.
func (b *Blender) pick() Record {
	v := b.truth.l
	ino := b.ino()
	n, _ := v.Inode(ino)
	place := Place{b.dir(), b.name()}
	if n != nil {
		place = n.place()
	}
	attr := uint32(b.r.IntN(8))
	switch k := b.r.IntN(100); {
	case k < 32:
		n := Inode{Ino: ino, Parent: b.dir(), Name: b.name(), Mode: attr, Mtime: 5}
		switch b.r.IntN(5) {
		case 0:
			n.Type, n.Target = TypeSymlink, strings.Repeat("t", 1+299*b.r.IntN(2))
		case 1, 2:
			n.Type, n.Ver, n.Content = TypeFile, b.ver(), b.content(b.some()...)
			if b.r.IntN(2) == 0 {
				n.Origin = b.ino()
			}
		default:
			n.Type = TypeDir
		}
		return &CreateRecord{n}
	case k < 58:
		// A folder that is not empty loses an entry instead, and so gets empty and
		// goes too in the end.
		for deeper := b.r.IntN(8) > 0; deeper; {
			deeper = false
			for _, name := range blendNames {
				if c, _ := v.Child(ino, name); c != 0 {
					ino, place, deeper = c, Place{ino, name}, true
					break
				}
			}
		}
		return &RemoveRecord{ino, place}
	case k < 72:
		r := &RenameRecord{Ino: ino, At: place, Parent: b.dir(), Name: b.name()}
		if b.r.IntN(8) > 0 {
			r.Replaced, _ = v.Child(r.Parent, r.Name)
		}
		return r
	case k < 78:
		r := &WriteRecord{Ino: ino, At: place, Base: b.ver(), Ver: b.ver(), Mtime: 6, Content: b.content(b.some()...)}
		if n != nil && n.Ver != 0 {
			r.Base = n.Ver
		}
		return r
	case k < 80:
		return &AttrRecord{Ino: ino, At: place, Mode: &attr}
	case k < 82:
		r := &RelocateRecord{Ino: ino, At: place, Ver: b.ver()}
		if n != nil && n.Type == TypeFile {
			r.Ver = n.Ver
			c, _ := v.Content(ino)
			var same []int
			for _, ch := range c.Chunks {
				same = append(same, slices.IndexFunc(blendChunks, func(s string) bool { return pack.Sum([]byte(s)) == ch.Hash }))
			}
			r.Content = b.content(same...)
		}
		return r
	case k < 84:
		return &AliasRecord{ino, b.ino()}
	case k < 86:
		return &DropAliasRecord{ino}
	case k < 88:
		return &DropStreamRecord{blendStream(b.r.IntN(3))}
	}
	i := b.r.IntN(blendPacks)
	id := blendPack(i)
	p, _ := v.Pack(id)
	switch {
	case p == nil:
		return &PackAddRecord{id, 1000 + b.r.Int64N(3), blendKind(i)}
	case p.State == PackRetiring && b.r.IntN(2) == 0:
		s := blendChunks[b.r.IntN(len(blendChunks))]
		return &RemapRecord{id, testRef(blendPack(b.r.IntN(blendPacks)), s, int64(len(s)))}
	case p.State == PackDeleted:
		return &ForgetPackRecord{id}
	default:
		return &PackStateRecord{id, p.State + 1}
	}
}

// Describe asks v everything there is to ask about what a Blender uses.
func Describe(t testing.TB, v View) string {
	t.Helper()
	var s strings.Builder
	for ino := uint64(RootIno); ino <= RootIno+blendInos; ino++ {
		n := must[*Inode](t)(v.Inode(ino))
		if n != nil {
			fmt.Fprintf(&s, "inode %d in %d %q type %d mode %o mtime %d ver %d origin %d size %d target %.9q %d",
				ino, n.Parent, n.Name, n.Type, n.Mode, n.Mtime, n.Ver, n.Origin, n.Content.Size, n.Target, len(n.Target))
		}
		if c := must[*Content](t)(v.Content(ino)); c != nil {
			fmt.Fprintf(&s, " content %x", must[[]byte](t)(AppendContent(nil, c)))
			if n == nil || c.Size != n.Content.Size {
				t.Errorf("inode %d is %+v, its content has size %d", ino, n, c.Size)
			}
		}
		entries := 0
		for _, name := range blendNames {
			if c := must[uint64](t)(v.Child(ino, name)); c != 0 {
				entries++
				fmt.Fprintf(&s, " %q:%d", name, c)
			}
		}
		if c := must[int64](t)(v.ChildCount(ino)); c != int64(entries) {
			t.Errorf("directory %d has %d entries and counts %d", ino, entries, c)
		}
		if to := must[uint64](t)(v.Alias(ino)); to != 0 {
			fmt.Fprintf(&s, " alias %d>%d", ino, to)
		}
		for ver := range uint64(blendVers) {
			if c := must[uint64](t)(v.CopyOf(ino, ver+1)); c != 0 {
				fmt.Fprintf(&s, " copy %d/%d:%d", ino, ver+1, c)
			}
		}
		s.WriteByte('\n')
	}
	for i := range blendPacks {
		id := blendPack(i)
		if p := must[*PackInfo](t)(v.Pack(id)); p != nil {
			fmt.Fprintf(&s, "pack %d %d %d %d", i, p.Size, p.Kind, p.State)
		}
		for _, c := range blendChunks {
			if to := must[*pack.Ref](t)(v.Remap(id, pack.Sum([]byte(c)))); to != nil {
				fmt.Fprintf(&s, " remap %d %s %+v", i, c, *to)
			}
		}
		s.WriteByte('\n')
	}
	for i := range 3 {
		id := blendStream(i)
		fmt.Fprintf(&s, "stream %d floor %d", i, must[uint64](t)(v.Floor(id)))
		for n := range uint64(blendTxns) { // the segment differs in the truth
			fmt.Fprintf(&s, " %v %v", must[uint64](t)(v.TxnSeq(TxnID{id, n})) != 0, must[bool](t)(v.HasTxn(id, n)))
		}
		s.WriteByte('\n')
	}
	return s.String()
}

// TestLayers applies the segments of a Blender as a reader does, and as the Log
// does when it builds them: a layer for each transaction, over one for the batch,
// over the state.
func TestLayers(t *testing.T) {
	ctx := t.Context()
	records := 0
	for seed := range uint64(*StateRounds) {
		logID := NewID()
		b, m := NewBlender(t, seed, logID), NewMemState()
		check(t, m.Init(ctx, logID))
		for range 6 {
			s, after := b.Next(false)
			batch := &layer{base: m.l}
			for _, f := range s.Floors {
				check(t, applyFloor(batch, f))
			}
			for i, x := range s.Txns {
				records += len(x.Records)
				tx := &layer{base: batch}
				for j, rec := range x.Records {
					if err := (applier{tx: tx}).record(rec); err != nil {
						t.Fatalf("seed %d, segment %d, transaction %d, record %d %+v: %v", seed, s.Seq, i, j, rec, err)
					}
				}
				check(t, tx.PutTxn(x.ID, s.Seq))
				agree := func(name string, l *layer) {
					if got := Describe(t, l); got != after[i] || t.Failed() {
						t.Fatalf("seed %d, segment %d: the layer of the %s after transaction %d has\n%s\nwant\n%s", seed, s.Seq, name, i, got, after[i])
					}
				}
				agree("transaction", tx)
				tx.mergeInto(batch)
				agree("batch", batch)
			}
			if err := m.Apply(ctx, s); err != nil {
				t.Fatalf("seed %d: %v", seed, err)
			}
			if got, want := Describe(t, m.l), Describe(t, b.truth.l); got != want {
				t.Fatalf("seed %d, segment %d: the state has\n%s\nwant\n%s", seed, s.Seq, got, want)
			}
			if t.Failed() {
				t.Fatalf("seed %d", seed)
			}
		}
		before := m.Digest()
		s, _ := b.Next(true)
		if err := m.Apply(ctx, s); !errors.Is(err, ErrDiverged) {
			last := s.Txns[len(s.Txns)-1].Records
			t.Fatalf("seed %d: the last of %+v was refused in a segment of its own, but not in a larger one: %v", seed, last, err)
		}
		if m.Digest() != before {
			t.Fatalf("seed %d: a refused segment changed the state", seed)
		}
	}
	t.Logf("%d records", records)
}

// TestNumberUsedAgain: a folder with an entry in the state is emptied, removed and
// made again with the same number, all in one segment.
func TestNumberUsedAgain(t *testing.T) {
	ctx := t.Context()
	const dir, file, other = 2, 3, 4
	mkdir := &CreateRecord{Inode{Ino: dir, Parent: RootIno, Name: "d", Type: TypeDir}}
	rmdir := &RemoveRecord{dir, Place{RootIno, "d"}}
	put := func(ino uint64) Record {
		return &CreateRecord{Inode{Ino: ino, Parent: dir, Name: "f", Type: TypeFile, Ver: 1}}
	}
	drop := &RemoveRecord{file, Place{dir, "f"}}
	setup := func(t *testing.T) (*MemState, func(...Txn) error) {
		m, seq, prev := NewMemState(), uint64(0), NewID()
		check(t, m.Init(ctx, prev))
		apply := func(txns ...Txn) error {
			s := &Segment{Header: Header{Seq: seq + 1, Writer: NewID(), Nonce: NewID(), Prev: prev}, Txns: txns}
			err := m.Apply(ctx, s)
			if err == nil {
				seq, prev = s.Seq, s.Nonce
			}
			return err
		}
		check(t, apply(Txn{TxnID{NewID(), 1}, []Record{mkdir, put(file)}}))
		return m, apply
	}
	for _, c := range []struct {
		name    string
		recs    []Record
		entries int64
		want    error
	}{
		{"twice", []Record{drop, rmdir, mkdir, rmdir, mkdir}, 0, nil},
		{"twice, then filled", []Record{drop, rmdir, mkdir, rmdir, mkdir, put(other)}, 1, nil},
		{"the same file again", []Record{drop, rmdir, mkdir, put(file), drop, rmdir, mkdir, put(file)}, 1, nil},
		// The count was one too low, so this folder seemed to be empty.
		{"filled, then removed", []Record{drop, rmdir, mkdir, put(other), rmdir}, 0, ErrDiverged},
	} {
		t.Run(c.name, func(t *testing.T) {
			m, apply := setup(t)
			err := apply(Txn{TxnID{NewID(), 1}, c.recs})
			if !errors.Is(err, c.want) {
				t.Fatalf("got error %v, want %v", err, c.want)
			}
			if err != nil {
				return
			}
			if n := must[int64](t)(m.l.ChildCount(dir)); n != c.entries {
				t.Errorf("%d entries, want %d", n, c.entries)
			}
			// The next segment sees the right count, too.
			want := error(nil)
			if c.entries > 0 {
				want = ErrDiverged
			}
			if err := apply(Txn{TxnID{NewID(), 1}, []Record{rmdir}}); !errors.Is(err, want) {
				t.Errorf("removing it: %v, want %v", err, want)
			}
		})
	}

	// The Log judges in the same way. It must not publish the last case, which every
	// other state would refuse.
	t.Run("submitted", func(t *testing.T) {
		m := newMachine(t, newSpace(t), "A")
		d, f := newDir(RootIno, "d"), newFile(0, "f", "x")
		f.Inode.Parent = d.Inode.Ino
		m.do(d, f)
		g := newFile(d.Inode.Ino, "g", "x")
		_, err := m.try(&Remove{f.Inode.Ino, f.Inode.Ver}, &Remove{Ino: d.Inode.Ino}, d, g, &Remove{Ino: d.Inode.Ino})
		wantErr(t, err, ErrNotEmpty)
		m.do(&Remove{f.Inode.Ino, f.Inode.Ver}, &Remove{Ino: d.Inode.Ino}, d, &Remove{Ino: d.Inode.Ino}, d, g)
		if n := must[int64](t)(m.st.l.ChildCount(d.Inode.Ino)); n != 1 {
			t.Errorf("%d entries", n)
		}
	})
}

// TestStreamUsedAgain: a stream that was dropped starts from nothing, even if its
// old floor and transactions are only one layer below.
func TestStreamUsedAgain(t *testing.T) {
	base := &layer{}
	check(t, InitState(base, NewID()))
	s := NewID()
	for n := range uint64(5) {
		check(t, base.PutTxn(TxnID{s, n}, 1))
	}
	top := &layer{base: base}
	check(t, applyFloor(top, Floor{s, 5}))
	check(t, applier{tx: top}.record(&DropStreamRecord{s}))
	for name, l := range map[string]*layer{"one": top, "two": {base: top}} {
		if any := must[bool](t)(l.HasTxn(s, 0)); any {
			t.Errorf("%s: there is a transaction", name)
		}
		if seq := must[uint64](t)(l.TxnSeq(TxnID{s, 3})); seq != 0 {
			t.Errorf("%s: transaction 3 is in segment %d", name, seq)
		}
	}
	check(t, top.PutTxn(TxnID{s, 3}, 2))
	top.mergeInto(base)
	if n := len(base.txns[s]); n != 1 || len(base.floors)+len(base.dropped) != 0 {
		t.Errorf("%d transactions, floors %v, dropped %v", n, base.floors, base.dropped)
	}
}
