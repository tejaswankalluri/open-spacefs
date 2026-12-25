package nsdb

import (
	"context"
	"database/sql/driver"
	"encoding/binary"
	"errors"
	"fmt"
	"maps"
	"slices"

	"github.com/tejaswankalluri/open-spacefs/internal/metalog"
	"github.com/tejaswankalluri/open-spacefs/internal/pack"
)

// liveRef returns the location of a stored chunk if its pack is live, or nil.
// This is what keeps stale entries from being used, see the package doc.
func liveRef(c *chunkRow, p *packRow) (*pack.Ref, error) {
	if p == nil {
		return nil, nil
	}
	ref, err := c.valid(p.ID)
	if err != nil {
		return nil, err
	}
	if !usable(p) {
		return nil, nil
	}
	if err := ref.Validate(); err != nil {
		return nil, damaged("chunk %s: %v", c.hash, err)
	}
	if !p.holds(ref) {
		return nil, damaged("chunk %s is outside pack %s", c.hash, p.ID)
	}
	return &ref, nil
}

// usable reports whether new content may refer to p.
func usable(p *packRow) bool {
	return p != nil && p.State == metalog.PackLive && p.Kind == pack.KindData
}

// holds reports whether ref is a place within p.
func (p *packRow) holds(ref pack.Ref) bool {
	return ref.Off >= 0 && ref.StoredLen >= 0 && ref.Off <= p.Size && ref.StoredLen <= p.Size-ref.Off
}

// FindChunks returns where chunks are already stored, for those of the hashes it
// knows, all from one snapshot. A chunk that is missing from the result may be
// stored nevertheless; storing it again is only a waste. Use the locations only
// in content that is committed through a metalog.Log, which refuses them if
// their pack has been given up since.
func (d *DB) FindChunks(ctx context.Context, hashes []pack.Hash) (map[pack.Hash]pack.Ref, error) {
	found := make(map[pack.Hash]pack.Ref)
	err := d.read(ctx, func(v *view) error {
		packs := map[uint64]*packRow{}
		for _, h := range hashes {
			if _, ok := found[h]; ok {
				continue
			}
			r, err := v.row(sChunk, 1, chunkKey(h))
			if err != nil {
				return err
			}
			if r == nil {
				continue
			}
			c, err := decodeChunk(chunkKey(h), r[0])
			if err != nil {
				return err
			}
			if c.hash != h {
				continue
			}
			if packs[c.n] == nil {
				if packs[c.n], err = v.packByN(c.n); err != nil {
					return err
				}
			}
			ref, err := liveRef(c, packs[c.n])
			if err != nil {
				return err
			}
			if ref != nil {
				found[h] = *ref
			}
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return found, nil
}

// AddChunks tells the index about chunks that no segment lists: those in the
// pages of a file too long for one record. Call it after the commit; a chunk is
// left out if its pack is not live in the database. A place outside its pack is an
// error.
func (d *DB) AddChunks(ctx context.Context, refs []pack.Ref) error {
	for _, ref := range refs {
		if err := ref.Validate(); err != nil {
			return err
		}
	}
	for len(refs) > 0 {
		n := min(len(refs), reindexBatch)
		if err := d.update(ctx, func(t *tx) error {
			for _, ref := range refs[:n] {
				if p, err := t.pack(ref.Pack); err != nil {
					return err
				} else if p != nil && !p.holds(ref) {
					return fmt.Errorf("nsdb: chunk %s at %d is outside pack %s of %d bytes", ref.Hash, ref.Off, p.ID, p.Size)
				}
				if err := t.putChunk(ref); err != nil {
					return err
				}
			}
			return t.flushChunks()
		}); err != nil {
			return err
		}
		refs = refs[n:]
	}
	return nil
}

// putChunk puts ref into the index, in place of an older location. Nothing reads
// the index in a transaction that adds to it, so the rows are kept for flush.
func (t *tx) putChunk(ref pack.Ref) error {
	p, err := t.pack(ref.Pack)
	if err != nil || !usable(p) || !p.holds(ref) {
		return err
	}
	t.chunks[chunkKey(ref.Hash)] = encodeChunk(p.n, ref)
	return nil
}

// flushChunks writes the rows in the order of their keys. The keys are random,
// so in any other order the same pages would be loaded again and again.
func (t *tx) flushChunks() error {
	for _, key := range slices.Sorted(maps.Keys(t.chunks)) {
		if err := t.exec(sChunkPut, key, t.chunks[key]); err != nil {
			return err
		}
	}
	clear(t.chunks)
	return nil
}

// reindexBatch is about how many chunks one transaction of Reindex handles. It
// is small, because a segment has to wait for it.
const reindexBatch = 1000

// Phases of Reindex, stored with a cursor.
const (
	reindexNone  = 0
	reindexSweep = 1 // drops entries of packs that are not live, by key
	reindexFill  = 2 // adds the chunks of all loaded contents, by folder and name
)

// cursor says after which row a phase goes on.
type cursor struct {
	num  int64 // the key of a chunk, or a folder
	name []byte
}

// start comes before all rows of both tables.
var start = cursor{num: -1, name: []byte{0}}

// Reindex rebuilds the dedup index: it drops the entries of dead packs and adds
// the chunks of all files, at the places they have now if they were moved. The
// index stays usable, and segments can be applied meanwhile. If it is interrupted,
// also by a crash, the next call goes on where it stopped. Run it in the background
// after packs were deleted, after folders were loaded, and if Reindexing reports
// true after Open.
//
// A file that is moved meanwhile, from a folder still to come to one already
// done, is not seen. Its chunks may then be missing, which is only a waste.
func (d *DB) Reindex(ctx context.Context) error {
	packs := map[uint64]*packRow{} // a stale one keeps a useless entry at worst
	for first := true; ; first = false {
		var phase byte
		err := d.update(ctx, func(t *tx) error {
			var at cursor
			var more bool
			var err error
			if phase, at, err = t.reindex(); err != nil {
				return err
			}
			if phase == reindexNone && first {
				phase, at = reindexSweep, start
			}
			switch phase {
			case reindexSweep:
				if at, more, err = t.sweep(at, packs); err == nil && !more {
					phase, at = reindexFill, start
				}
			case reindexFill:
				if at, more, err = t.fill(at); err == nil && !more {
					phase = reindexNone
				}
			}
			if err != nil {
				return err
			}
			if err := t.flushChunks(); err != nil {
				return err
			}
			return t.setReindex(phase, at)
		})
		if err != nil || phase == reindexNone {
			return err
		}
	}
}

// Reindexing reports whether a Reindex was started and did not finish.
func (d *DB) Reindexing(ctx context.Context) (bool, error) {
	var phase byte
	err := d.point(ctx, func(v *view) (err error) {
		phase, _, err = v.reindex()
		return err
	})
	return phase != reindexNone, err
}

func (v *view) reindex() (phase byte, at cursor, err error) {
	body, err := v.meta(metaReindex)
	if err != nil || body == nil {
		return reindexNone, at, err
	}
	d := reader{b: body}
	phase, at.num = d.byte(), int64(d.fixed())
	at.name = append([]byte{}, d.b...)
	if d.bad || phase == reindexNone || phase > reindexFill {
		return 0, at, damaged("reindex progress")
	}
	return phase, at, nil
}

func (t *tx) setReindex(phase byte, at cursor) error {
	if phase == reindexNone {
		return t.setMeta(metaReindex, nil)
	}
	v := binary.LittleEndian.AppendUint64([]byte{phase}, uint64(at.num))
	return t.setMeta(metaReindex, append(v, at.name...))
}

func (t *tx) sweep(at cursor, packs map[uint64]*packRow) (next cursor, more bool, err error) {
	next = at
	var drop []int64
	n := 0
	err = t.each(sChunkScan, 2, func(r []driver.Value) error {
		key, err := num(r[0])
		if err != nil {
			return err
		}
		c, err := decodeChunk(int64(key), r[1])
		if err != nil {
			return err
		}
		if _, ok := packs[c.n]; !ok {
			if packs[c.n], err = t.packByN(c.n); err != nil {
				return err
			}
		}
		if ref, err := liveRef(c, packs[c.n]); err != nil {
			return err
		} else if ref == nil {
			drop = append(drop, int64(key))
		}
		next.num = int64(key)
		n++
		return nil
	}, at.num, int64(reindexBatch))
	if err != nil {
		return at, false, err
	}
	for _, key := range drop {
		if err := t.exec(sChunkDel, key); err != nil {
			return at, false, err
		}
	}
	return next, n == reindexBatch, nil
}

func (t *tx) fill(at cursor) (next cursor, more bool, err error) {
	next = at
	full := errors.New("enough for now")
	n := 0
	err = t.each(sWalk, 4, func(c []driver.Value) error {
		if n >= reindexBatch {
			return full
		}
		r, err := scanRow(c)
		if err != nil {
			return err
		}
		next = cursor{int64(r.Parent), []byte(r.Name)}
		n++
		var content *metalog.Content
		if !r.known() {
			p, err := t.patch(r)
			if err != nil {
				return err
			}
			content = p.Content
		} else if r.Type == metalog.TypeFile {
			if content, err = t.content(r); err != nil {
				return err
			}
		}
		if content == nil {
			return nil
		}
		for _, ch := range content.Chunks {
			if ref, ok := ch.Ref(); ok {
				n++
				if ref, err = metalog.ResolveRef(t, ref); err != nil {
					return err
				}
				if err := t.putChunk(ref); err != nil {
					return err
				}
			}
		}
		return nil
	}, at.num, at.name)
	if err == full {
		return next, true, nil
	}
	return next, false, err
}

// scanRow decodes a whole row of entries.
func scanRow(c []driver.Value) (*row, error) {
	parent, err := num(c[0])
	if err != nil {
		return nil, err
	}
	name, _ := c[1].([]byte)
	ino, err := num(c[2])
	if err != nil {
		return nil, err
	}
	r, err := decodeRow(parent, name, ino, c[3])
	return &r, err
}
