package ingest

import (
	"context"
	"errors"
	"fmt"
	"io"
	"slices"
	"sort"
	"sync"

	"github.com/tejaswankalluri/open-spacefs/internal/metalog"
	"github.com/tejaswankalluri/open-spacefs/internal/pack"
	"github.com/tejaswankalluri/open-spacefs/internal/store"
	"github.com/tejaswankalluri/open-spacefs/internal/wal"
)

// resyncLimit is how far after a change new chunk boundaries may differ from the
// old ones. Usually they meet after one or two chunks. If they do not, as in a
// long run of zeros or a file cut into blocks of a fixed size, a chunk is ended
// early at an old boundary, so that a small change never costs the whole file.
const resyncLimit = 4 * MaxChunk

// prep is the new content of a file, ready for a transaction.
type prep struct {
	// raw is the whole of a small file until it is decided whether it goes into a
	// pack or travels inline.
	raw   []byte
	isRaw bool

	content metalog.Content
	packs   packSet // of the chunks
	meta    packSet // of the pages
	// certain contents cannot be refused with ErrPackNotLive, so other changes can
	// follow in the same commit.
	certain bool
	// refs are the chunks that no segment lists, for Index.AddChunks.
	refs []pack.Ref
}

func (g *Ingest) releasePrep(p *prep) {
	g.data.release(p.packs)
	g.meta.release(p.meta)
	if p.isRaw {
		g.rawBytes -= int64(len(p.raw))
	}
}

// errDamaged marks a failure that trying again cannot solve.
var errDamaged = errors.New("ingest: saved data cannot be read")

// build makes the content of one write.
type build struct {
	g    *Ingest
	ctx  context.Context
	id   uint64 // of the inode, as in the records
	l    *layer // frozen
	old  []metalog.Chunk
	at   []int64 // where each old chunk begins, and the end
	base *metalog.Content
	prep *prep

	out  []metalog.Chunk
	live map[pack.ID]bool // packs of old chunks

	// The last pieces read, as the chunker reads in small steps.
	rec    wal.Location
	recB   []byte
	chunkI int
	chunkB []byte
}

// prepare builds the content that base becomes under l. l must not change any
// more. The caller owns the result, see releasePrep.
func (g *Ingest) prepare(ctx context.Context, id uint64, base *metalog.Content, l *layer) (*prep, error) {
	b := &build{g: g, ctx: ctx, id: id, l: l, base: base, prep: &prep{packs: packSet{}, meta: packSet{}}, live: map[pack.ID]bool{}, chunkI: -1}
	err := b.run()
	if err != nil {
		g.data.release(b.prep.packs)
		g.meta.release(b.prep.meta)
		return nil, err
	}
	return b.prep, nil
}

func (b *build) run() error {
	if b.l.size == 0 {
		b.prep.certain = true
		return nil
	}
	if err := b.loadOld(); err != nil {
		return err
	}
	if b.l.size <= MinChunk {
		b.prep.raw, b.prep.isRaw = make([]byte, b.l.size), true
		_, err := io.ReadFull(&fileReader{b: b, end: b.l.size}, b.prep.raw)
		return err
	}
	if err := b.chunks(); err != nil {
		return err
	}
	return b.finish()
}

// loadOld gets the chunk list of the base as far as it still shows.
func (b *build) loadOld() error {
	if b.l.cut == 0 {
		b.at = []int64{0}
		return nil
	}
	b.old = b.base.Chunks
	for _, p := range b.base.Pages {
		data, err := b.read(metalog.PackedChunk(p.Ref))
		if err != nil {
			return fmt.Errorf("read chunk list: %w", err)
		}
		chunks, err := p.Decode(data)
		if err != nil {
			return fmt.Errorf("%w: chunk list: %w", errDamaged, err)
		}
		b.old = append(b.old, chunks...)
	}
	off := int64(0)
	for _, c := range b.old {
		b.at = append(b.at, off)
		off += c.Len
	}
	b.at = append(b.at, off)
	return nil
}

// read returns the bytes of a committed chunk.
func (b *build) read(c metalog.Chunk) ([]byte, error) {
	if c.Kind == metalog.ChunkInline {
		return c.Data, nil
	}
	data, err := b.g.cfg.Reader.ReadChunk(b.ctx, c)
	if err != nil {
		if b.gone(c, err) {
			err = fmt.Errorf("%w: a part of the old content of the file was deleted for good: %w", errDamaged, err)
		}
		return nil, err
	}
	// What is wrong here would be committed for good, under a hash that fits.
	if int64(len(data)) != c.Len || pack.Sum(data) != c.Hash {
		return nil, fmt.Errorf("ingest: read path returned wrong bytes for chunk %s", c.Hash)
	}
	return data, nil
}

// gone reports whether nobody can read c any more, now that reading it has failed
// with err. That happens to a content that is not the last one, some time after it
// was replaced. If there is any doubt, the answer is no: the build is tried again. A
// pack that the log has as deleted can still be there for days, so it counts only if the
// store does not have it.
func (b *build) gone(c metalog.Chunk, err error) bool {
	ref, ok := c.Ref()
	if !ok || !store.IsNotFound(err) {
		return false
	}
	p, e := b.pack(ref)
	if e == nil && p == nil {
		// The log forgets a deleted pack after a while. But the State may also be
		// behind, and not have heard of this one yet. After CatchUp it has heard of
		// all that were there when the store gave its answer.
		if e = b.g.cfg.Log.CatchUp(b.ctx); e == nil {
			p, e = b.pack(ref)
		}
		if e == nil && p == nil {
			return true
		}
	}
	return e == nil && p != nil && p.State >= metalog.PackDeleted
}

// pack returns what the State knows of the pack that has the chunk at ref now, nil
// if nothing.
func (b *build) pack(ref pack.Ref) (p *metalog.PackInfo, err error) {
	err = b.g.cfg.State.View(b.ctx, func(v metalog.View) error {
		to, err := metalog.ResolveRef(v, ref)
		if err == nil {
			p, err = v.Pack(to.Pack)
		}
		return err
	})
	return p, err
}

// keeps reports whether the chunker would cut old chunk i again if it began at
// the same place: neither its bytes changed nor the one after, on which the cut
// depends. The last chunk ended because the file did.
func (b *build) keeps(i int) bool {
	from, end := b.at[i], b.at[i+1]
	if end > b.l.size {
		return false
	}
	if end < b.l.size && b.old[i].Len < MaxChunk {
		end++ // in a file that grew, this is new
	}
	_, _, touched := b.l.touched(from, end)
	return !touched
}

// oldAt returns the index of the old chunk that begins at off, or -1.
func (b *build) oldAt(off int64) int {
	i := sort.Search(len(b.old), func(i int) bool { return b.at[i] >= off })
	if i < len(b.old) && b.at[i] == off {
		return i
	}
	return -1
}

// chunks goes through the file. A chunk depends only on where it begins and the
// bytes from there on, so work can stop and begin again at any boundary.
func (b *build) chunks() error {
	for pos := int64(0); pos < b.l.size; {
		if err := b.ctx.Err(); err != nil {
			return err
		}
		if i := b.oldAt(pos); i >= 0 && b.keeps(i) {
			if err := b.reuse(i); err != nil {
				return err
			}
			pos = b.at[i+1]
			continue
		}
		if n := b.zeroChunks(pos); n > 0 {
			z := zeros()
			c, err := b.store(z.hash, z.data)
			if err != nil {
				return err
			}
			for range n {
				b.out = append(b.out, c)
			}
			pos += n * c.Len
			continue
		}
		var err error
		if pos, err = b.stream(pos); err != nil {
			return err
		}
	}
	return nil
}

// zeroChunks returns how many chunks of nothing but zeros begin at pos, so that
// a hole of any size is neither read nor hashed.
func (b *build) zeroChunks(pos int64) int64 {
	z, hole := zeros(), b.l.hole(pos)
	if hole <= int64(len(z.data)) { // the byte after a chunk may matter
		return 0
	}
	return (hole - 1) / int64(len(z.data))
}

type zeroChunk struct {
	data []byte
	hash pack.Hash
}

// zeros is what the chunker makes of a long run of zeros.
var zeros = sync.OnceValue(func() zeroChunk {
	data := make([]byte, 2*MaxChunk)
	ch, err := mustChunker().Split(data)
	if err != nil {
		panic(err) // reading from memory
	}
	data = data[:len(ch[0].Data)]
	return zeroChunk{data, pack.Sum(data)}
})

var errResync = errors.New("chunk boundaries meet")

// stream chunks the file from pos until the boundaries meet the old ones again,
// and returns where that is.
func (b *build) stream(pos int64) (int64, error) {
	r := &fileReader{b: b, off: pos, end: b.limit(pos)}
	next := pos
	err := b.g.chunker.SplitFunc(r, func(off int64, data []byte) error {
		c, err := b.store(pack.Sum(data), data)
		if err != nil {
			return err
		}
		b.out = append(b.out, c)
		next = pos + off + c.Len
		if next == b.l.size {
			return nil
		}
		if i := b.oldAt(next); i >= 0 && b.keeps(i) || b.zeroChunks(next) > 0 {
			return errResync
		}
		return b.ctx.Err()
	})
	if err != nil && !errors.Is(err, errResync) {
		return next, err
	}
	return next, nil
}

// limit returns where a stream that begins at pos has to end at the latest: at
// the first old boundary that is resyncLimit after all changes near it.
func (b *build) limit(pos int64) int64 {
	quiet := pos // no change between here and i
	for i := sort.Search(len(b.old), func(i int) bool { return b.at[i] >= pos }); i < len(b.old); i++ {
		if b.at[i] >= b.l.size {
			break
		}
		if b.at[i]-quiet >= resyncLimit && b.keeps(i) {
			return b.at[i]
		}
		if _, end, touched := b.l.touched(b.at[i], min(b.at[i+1], b.l.size)); touched {
			quiet = max(quiet, end)
		}
	}
	return b.l.size
}

// reuse takes over old chunk i. If its pack is about to go, it is stored again.
func (b *build) reuse(i int) error {
	c := b.old[i]
	ref, packed := c.Ref()
	live := false
	if packed {
		var known bool
		live, known = b.live[ref.Pack]
		if !known {
			err := b.g.cfg.State.View(b.ctx, func(v metalog.View) error {
				p, err := v.Pack(ref.Pack)
				live = p != nil && p.State == metalog.PackLive
				return err
			})
			if err != nil {
				return err
			}
			b.live[ref.Pack] = live
		}
		if !live {
			found := false
			err := b.g.cfg.State.View(b.ctx, func(v metalog.View) (err error) {
				if ref, err = metalog.ResolveRef(v, ref); err != nil {
					return err
				}
				p, err := v.Pack(ref.Pack)
				found = p != nil && p.State == metalog.PackLive
				return err
			})
			if err != nil {
				return err
			}
			if live = found; live {
				c = metalog.PackedChunk(ref)
			}
		}
	}
	if packed && !live || c.Kind == metalog.ChunkInline {
		data, err := b.read(c)
		if err != nil {
			return err
		}
		if c, err = b.store(c.Hash, data); err != nil {
			return err
		}
	}
	b.out = append(b.out, c)
	return nil
}

// store finds or uploads a chunk. data is copied.
func (b *build) store(h pack.Hash, data []byte) (metalog.Chunk, error) {
	if ref, ok := b.g.data.find(h, b.prep.packs); ok {
		return metalog.PackedChunk(ref), nil
	}
	found, err := b.g.cfg.Index.FindChunks(b.ctx, []pack.Hash{h})
	if err != nil {
		return metalog.Chunk{}, fmt.Errorf("find chunk: %w", err)
	}
	if ref, ok := found[h]; ok && ref.Len == int64(len(data)) {
		return metalog.PackedChunk(ref), nil
	}
	ref, err := b.g.data.add(b.ctx, h, data, b.prep.packs)
	return metalog.PackedChunk(ref), err
}

// finish makes the Content of the chunks.
func (b *build) finish() error {
	if len(b.out) <= metalog.MaxChunks {
		b.prep.content = metalog.NewContent(b.out...)
		b.prep.certain = !slices.ContainsFunc(b.out, func(c metalog.Chunk) bool { return c.Kind == metalog.ChunkPacked })
		return nil
	}
	encoded, err := metalog.SplitPages(b.out)
	if err != nil {
		return err
	}
	if len(encoded) > metalog.MaxPages {
		return fmt.Errorf("%w: file needs %d pages", errDamaged, len(encoded))
	}
	old := map[pack.Hash]pack.Ref{}
	for _, p := range b.base.Pages {
		old[p.Ref.Hash] = p.Ref
	}
	pages := make([]metalog.Page, len(encoded))
	for i, e := range encoded {
		h := pack.Sum(e.Data)
		ref, ok := old[h]
		if ok {
			err := b.g.cfg.State.View(b.ctx, func(v metalog.View) error {
				p, err := v.Pack(ref.Pack)
				ok = p != nil && p.State == metalog.PackLive
				return err
			})
			if err != nil {
				return err
			}
		}
		if !ok {
			if ref, err = b.g.meta.add(b.ctx, h, e.Data, b.prep.meta); err != nil {
				return err
			}
		}
		pages[i] = metalog.Page{Ref: ref, Len: e.Len}
	}
	b.prep.content = metalog.NewPagedContent(b.out, pages)
	for _, c := range b.out {
		if ref, ok := c.Ref(); ok {
			b.prep.refs = append(b.prep.refs, ref)
		}
	}
	return nil
}

// fileReader reads the new content of a file.
type fileReader struct {
	b        *build
	off, end int64
}

func (r *fileReader) Read(p []byte) (int, error) {
	if r.off >= r.end {
		return 0, io.EOF
	}
	if int64(len(p)) > r.end-r.off {
		p = p[:r.end-r.off]
	}
	var err error
	r.b.l.pieces(r.off, r.off+int64(len(p)), func(c piece) {
		if err != nil {
			return
		}
		err = r.b.copyPiece(p[c.off-r.off:][:c.n], c)
	})
	if err != nil {
		return 0, err
	}
	r.off += int64(len(p))
	return len(p), nil
}

func (b *build) copyPiece(p []byte, c piece) error {
	switch c.kind {
	case pieceZero:
		clear(p)
	case pieceData:
		if b.recB == nil || b.rec.Seq != c.ext.loc.Seq {
			// All of the record, so that its checksum is verified.
			h, data, err := b.g.cfg.WAL.ReadRecord(c.ext.loc)
			if errors.Is(err, wal.ErrCorrupt) || errors.Is(err, wal.ErrReleased) {
				// If it was released because the file was deleted meanwhile, nobody looks
				// at this error. Otherwise it is a mistake here, and trying again is no use.
				return fmt.Errorf("%w: %w", errDamaged, err)
			}
			if err != nil {
				return err
			}
			if err := dataVersion(data); err != nil {
				return fmt.Errorf("%w: %w", errDamaged, err)
			}
			// The checksum says that the record is intact, not that it is the right one.
			// This is the last chance to find a wrong reference: what is read here is
			// uploaded.
			if id, _ := parseIDs(h); h.Type != recData || id != b.id {
				return fmt.Errorf("%w: record %d has type %d and is about inode %d, but should be data of inode %d", errDamaged, c.ext.loc.Seq, h.Type, id, b.id)
			}
			b.rec, b.recB = c.ext.loc, data
		}
		copy(p, b.recB[c.ext.skip:][:c.n])
	case pieceBelow:
		for off := c.off; len(p) > 0; {
			i := sort.Search(len(b.old), func(i int) bool { return b.at[i+1] > off })
			if i == len(b.old) {
				return fmt.Errorf("%w: committed content is shorter than its size", errDamaged)
			}
			if b.chunkI != i {
				data, err := b.read(b.old[i])
				if err != nil {
					return err
				}
				b.chunkI, b.chunkB = i, data
			}
			n := copy(p, b.chunkB[off-b.at[i]:])
			p, off = p[n:], off+int64(n)
		}
	}
	return nil
}

// needsBase reports whether building the content of l needs committed chunks from
// the read path, which may take a request.
func needsBase(l *layer, base *metalog.Content) bool {
	if l.cut == 0 || len(base.Pages) == 0 && !slices.ContainsFunc(base.Chunks, func(c metalog.Chunk) bool { return c.Kind != metalog.ChunkInline }) {
		return false
	}
	need := false
	l.pieces(0, l.size, func(p piece) { need = need || p.kind == pieceBelow })
	return need
}

var _ io.ReadSeeker = (*bodyReader)(nil)
