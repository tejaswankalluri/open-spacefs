package nsdb

import (
	"database/sql/driver"
	"encoding/binary"
	"fmt"
	"maps"
	"slices"

	"github.com/tejaswankalluri/open-spacefs/internal/metalog"
	"github.com/tejaswankalluri/open-spacefs/internal/pack"
)

// tx implements metalog.Tx in one write transaction. Changes go to SQLite at
// once, so reads see them. Only what nearly every record asks for again is kept
// in memory: directories, packs and streams.
//
// Unlike a view it does not confirm that something is missing: whoever wrote the
// segment has done so. So a row that is missing and should not be makes the segment
// not fit, which is noticed, but for what sure is used for.
type tx struct {
	view
	dirs    map[uint64]*metalog.Inode
	packs   map[pack.ID]*packRow
	streams map[metalog.ID]*openStream
	// last is the inode that was read last, as a change follows its read.
	last struct {
		ino uint64
		row *row // nil if there is none
	}
	touched map[uint64]touch // rows of dirs to write
	chunks  map[int64][]byte // rows for the dedup index
}

// touch is what happened to a folder. The later of made and removed counts.
type touch uint8

const (
	changed touch = iota // its entries
	made
	removed // also of files, while something is not loaded
)

// openStream is a stream with transactions that are not stored yet.
type openStream struct {
	stream
	// highest is the highest number that has a transaction, once asked for. New
	// ones are above it, which saves a search each.
	highest       uint64
	asked, hasAny bool
	now           *run // the run that grows
}

func newTx(c *conn) *tx {
	return &tx{
		view: view{conn: c}, dirs: map[uint64]*metalog.Inode{}, packs: map[pack.ID]*packRow{},
		streams: map[metalog.ID]*openStream{}, touched: map[uint64]touch{}, chunks: map[int64][]byte{},
	}
}

func diverged(format string, args ...any) error {
	return fmt.Errorf("%w: %s", metalog.ErrDiverged, fmt.Sprintf(format, args...))
}

func (t *tx) touch(ino uint64, what touch) {
	if _, ok := t.touched[ino]; !ok || what != changed {
		t.touched[ino] = what
	}
}

// stored returns the row of ino as it is now, or nil.
func (t *tx) stored(ino uint64) (*row, error) {
	if t.last.ino == ino {
		return t.last.row, nil
	}
	r, err := t.entry(ino)
	if err != nil {
		return nil, err
	}
	t.last.ino, t.last.row = ino, r
	return r, nil
}

func (t *tx) Inode(ino uint64) (*metalog.Inode, error) {
	if n := t.dirs[ino]; n != nil {
		return n, nil
	}
	r, err := t.stored(ino)
	if err != nil {
		return nil, err
	}
	if r == nil {
		return nil, t.noInode(ino)
	}
	if !r.known() {
		return nil, &metalog.NotLoadedError{Ino: ino}
	}
	n, err := t.inode(r)
	if err == nil && n.Type == metalog.TypeDir {
		t.dirs[ino] = n
	}
	return n, err
}

func (t *tx) setMeta(k uint64, body []byte) error {
	if body == nil {
		return t.exec(sMetaDel, int64(k))
	}
	return t.exec(sMetaPut, int64(k), seal(slices.Clip(body), newSum(tagMeta).num(k).of(body)))
}

func (t *tx) setPosition(k uint64, p metalog.Position) error {
	v := make([]byte, 0, 40)
	v = append(v, p.LogID[:]...)
	v = binary.LittleEndian.AppendUint64(v, p.Seq)
	return t.setMeta(k, append(v, p.Nonce[:]...))
}

func (t *tx) setNumber(k, n uint64) error {
	return t.setMeta(k, binary.LittleEndian.AppendUint64(nil, n))
}

func (t *tx) SetPosition(p metalog.Position) error { return t.setPosition(metaPosition, p) }

func (t *tx) PutInode(n *metalog.Inode) error {
	old, err := t.stored(n.Ino)
	if err != nil {
		return err
	}
	if old == nil || !old.known() {
		// Whoever called has seen a *NotLoadedError and takes the number for new,
		// as numbers are random. Here is a last chance to know better.
		if used, err := t.isUsed(n.Ino, old); err != nil {
			return err
		} else if used {
			return diverged("create: inode %d exists", n.Ino)
		}
		if n.Ino == n.Parent {
			return diverged("create: inode %d in itself", n.Ino)
		}
	}
	if err := t.put(n, old, changed); err != nil {
		return err
	}
	if old == nil && n.Type == metalog.TypeDir {
		t.touch(n.Ino, made)
	}
	return nil
}

// isUsed reports whether an inode that is not loaded is known to exist. r is its
// row, if it has one.
func (t *tx) isUsed(ino uint64, r *row) (bool, error) {
	if r != nil {
		return true, nil
	}
	partial, err := t.isPartial()
	if err != nil || !partial {
		return false, err
	}
	if what, ok := t.touched[ino]; ok && what == changed { // something was put into it just now
		return true, nil
	}
	used, err := t.row(sUsed, 1, int64(ino), int64(ino), int64(ino))
	return used != nil, err
}

// loading in place of a touch means that nothing has changed.
const loading touch = 0xff

// put stores n in place of old, which may be nil. With loading, n is complete.
func (t *tx) put(n *metalog.Inode, old *row, what touch) error {
	r := rowOf(n)
	if old != nil && old.Type == metalog.TypeFile && n.Type == old.Type && old.Ver == n.Ver {
		r.data, r.ext, r.Size = old.data, old.ext, old.Size
	} else {
		data := []byte(n.Target)
		if n.Type == metalog.TypeFile {
			var err error
			if data, err = t.encodeContent(&n.Content, old); err != nil {
				return err
			}
		}
		if err := t.putData(&r, old, data); err != nil {
			return err
		}
	}
	if err := t.putRow(&r, old, what); err != nil {
		return err
	}
	if old != nil && old.origin != 0 && (old.origin != n.Origin || old.Ver != n.Ver) {
		if err := t.exec(sCopyDel, int64(old.origin), int64(old.Ver)); err != nil {
			return err
		}
	}
	if n.Origin != 0 && what != loading && (old == nil || old.origin != n.Origin || old.Ver != n.Ver) {
		if err := t.putCopy(n.Origin, n.Ver, n.Ino); err != nil {
			return err
		}
	}
	if n.Type == metalog.TypeDir {
		c := *n
		t.dirs[n.Ino] = &c
	}
	return nil
}

// putRow stores r in place of old and moves the entry if needed.
//
// A new row can come between a damaged one and the place where that is looked for, and
// then nothing tells any more that it is there. While something is not loaded, that
// would make a known inode look unknown, and Fill would add it a second time. So the
// neighbours are checked first, which Fill does by itself.
func (t *tx) putRow(r, old *row, what touch) error {
	partial, err := t.isPartial()
	if err == nil && partial && old == nil && what != loading {
		err = t.sure(func() error { return t.noRow(r.Ino) })
	}
	if err != nil {
		return err
	}
	if old != nil && old.place() == r.place() {
		err = t.exec(sEntrySet, r.encode(), int64(r.Parent), []byte(r.Name))
	} else {
		if old != nil {
			if err := t.exec(sEntryDel, int64(old.Parent), []byte(old.Name)); err != nil {
				return err
			}
			t.touch(old.Parent, changed)
		}
		err = t.exec(sEntryAdd, int64(r.Parent), []byte(r.Name), int64(r.Ino), r.encode())
	}
	if err != nil {
		return err
	}
	if what != loading {
		t.touch(r.Parent, changed)
	}
	t.last.ino, t.last.row = r.Ino, r
	return nil
}

// putCopy adds a conflict copy. That two have the same origin and version is an
// error of the segment, or of the checkpoint, and not of the database.
func (t *tx) putCopy(origin, ver, ino uint64) error {
	if other, err := t.copyOf(origin, ver); err != nil {
		return err
	} else if other != 0 {
		return diverged("inode %d already holds version %d of %d", other, ver, origin)
	}
	sum := newSum(tagCopy).num(origin).num(ver).num(ino).of()
	return t.exec(sCopyPut, int64(origin), int64(ver), int64(ino), int64(sum))
}

// putData stores the encoded content or target of r, in r if it is short.
func (t *tx) putData(r, old *row, data []byte) error {
	if r.ext = len(data) > maxInline; r.ext {
		r.data = nil
		return t.exec(sContentPut, int64(r.Ino), seal(data, contentSum(r.Ino, r.Ver, data)))
	}
	r.data = data
	if old != nil && old.ext {
		return t.exec(sContentDel, int64(r.Ino))
	}
	return nil
}

// encodeContent also adds the chunks of a new content to the dedup index, but
// for those that were in the old one at the same place, which is most of them if
// a long file changes.
func (t *tx) encodeContent(c *metalog.Content, old *row) ([]byte, error) {
	data, err := metalog.AppendContent(nil, c)
	if err != nil {
		return nil, err
	}
	had := map[pack.Hash]pack.ID{}
	if old != nil && old.ext && old.Type == metalog.TypeFile {
		was, err := t.content(old)
		if err != nil {
			return nil, err
		}
		for i := range was.Chunks {
			had[was.Chunks[i].Hash] = was.Chunks[i].Pack
		}
	}
	return data, t.indexContent(c, had)
}

func (t *tx) indexContent(c *metalog.Content, had map[pack.Hash]pack.ID) error {
	for _, ch := range c.Chunks {
		ref, ok := ch.Ref()
		if !ok || had[ref.Hash] == ref.Pack {
			continue
		}
		if err := t.putChunk(ref); err != nil {
			return err
		}
	}
	return nil
}

func (t *tx) MoveContent(ino uint64, c metalog.Content) error {
	old, err := t.stored(ino)
	if err != nil {
		return err
	}
	if old == nil || old.Type != metalog.TypeFile {
		return fmt.Errorf("nsdb: move the content of inode %d, which is no loaded file", ino)
	}
	data, err := t.encodeContent(&c, old)
	if err != nil {
		return err
	}
	r := *old
	r.Size = c.Size
	if err := t.putData(&r, old, data); err != nil {
		return err
	}
	return t.putRow(&r, old, changed)
}

func (t *tx) DeleteInode(ino uint64) error {
	old, err := t.stored(ino)
	if err != nil || old == nil {
		return err
	}
	if !old.known() {
		return fmt.Errorf("nsdb: delete of inode %d, which is not loaded", ino)
	}
	return t.drop(old)
}

// drop removes an inode, or the name of one that is not loaded.
func (t *tx) drop(old *row) error {
	partial, err := t.isPartial()
	if err != nil {
		return err
	}
	if partial && (old.Type == metalog.TypeDir || !old.known()) {
		if err := t.noEntries(old.Ino); err != nil {
			return err
		}
	}
	if err := t.exec(sEntryDel, int64(old.Parent), []byte(old.Name)); err != nil {
		return err
	}
	if old.ext {
		if err := t.exec(sContentDel, int64(old.Ino)); err != nil {
			return err
		}
	}
	if old.origin != 0 {
		if err := t.exec(sCopyDel, int64(old.origin), int64(old.Ver)); err != nil {
			return err
		}
	}
	t.touch(old.Parent, changed)
	delete(t.dirs, old.Ino)
	t.last.ino, t.last.row = old.Ino, nil
	if partial {
		return t.markGone(old.Ino)
	}
	if old.Type == metalog.TypeDir {
		t.touch(old.Ino, removed)
	}
	return nil
}

// markGone notes that an inode is gone, as opposed to not loaded. The next records
// have to see that, so it does not wait for flush, which adds the segment.
func (t *tx) markGone(ino uint64) error {
	t.touch(ino, removed)
	return t.changeDir(ino, dirRemoved, 0)
}

// changeDir is putDir for a segment. While something is not loaded, it first checks
// the page: SQLite leaves out rows that it does not see when it splits or joins
// pages, and after that nothing would tell that a removed inode was forgotten.
func (t *tx) changeDir(ino, state, seq uint64) error {
	if partial, err := t.isPartial(); err != nil {
		return err
	} else if partial {
		if err := t.sure(func() error { return t.aroundDir(ino) }); err != nil {
			return err
		}
	}
	return t.putDir(ino, state, seq)
}

// noEntries refuses to remove a folder of which an entry is known, although it is
// not loaded. metalog could not count them.
func (t *tx) noEntries(dir uint64) error {
	r, err := t.row(sCount, 1, int64(dir))
	if err != nil {
		return err
	}
	n, err := num(r[0])
	if err == nil && n > 0 {
		err = diverged("directory %d has %d known entries", dir, n)
	}
	return err
}

// flush writes what the transaction has collected. It must be called last.
func (t *tx) flush() error {
	if err := t.flushChunks(); err != nil {
		return err
	}
	for _, s := range t.streams {
		if err := t.flushRun(s); err != nil {
			return err
		}
	}
	pos, err := t.Position()
	if err != nil {
		return err
	}
	for _, ino := range slices.Sorted(maps.Keys(t.touched)) {
		if ino == 0 { // the parent of the top folder
			continue
		}
		var state uint64
		switch t.touched[ino] {
		case made: // all that is in it is known
			state = dirLoaded
		case removed:
			state = dirRemoved
		default:
			if state, _, err = t.dir(ino); err != nil {
				return err
			}
			if state == dirNone {
				if partial, err := t.isPartial(); err != nil {
					return err
				} else if !partial {
					return damaged("directory %d has no row", ino)
				}
				state = dirUnloaded
			}
		}
		if err := t.changeDir(ino, state, pos.Seq); err != nil {
			return err
		}
	}
	clear(t.touched)
	return t.completed()
}

// completed notes when nothing is missing any more. After that, what is not found
// does not exist, so it reads all of dirs once.
func (t *tx) completed() error {
	if partial, err := t.isPartial(); err != nil || !partial {
		return err
	}
	if r, err := t.row(sUnloaded, 1); err != nil || r != nil {
		return err
	}
	unloaded, err := t.checkDirs()
	if err != nil {
		return err
	}
	if unloaded {
		return damaged("an unloaded directory is not in the index of them")
	}
	return t.setNumber(metaPartial, 0)
}

// checkDirs checks the pages and all rows of dirs, and reports whether a folder is
// not loaded.
func (t *tx) checkDirs() (unloaded bool, err error) {
	if err := t.integrity("dirs"); err != nil {
		return false, err
	}
	err = t.each(sAllDirs, 4, func(r []driver.Value) error {
		ino, err := num(r[0])
		if err != nil {
			return err
		}
		state, _, err := dirRow(ino, r[1:])
		unloaded = unloaded || state == dirUnloaded
		return err
	})
	return unloaded, err
}

func (t *tx) putDir(ino, state, seq uint64) error {
	sum := newSum(tagDir).num(ino).num(state).num(seq).of()
	return t.exec(sDirPut, int64(ino), int64(state), int64(seq), int64(sum))
}

func (t *tx) PutAlias(ino, to uint64) error {
	return t.exec(sAliasPut, int64(ino), int64(to), int64(newSum(tagAlias).num(ino).num(to).of()))
}

func (t *tx) DeleteAlias(ino uint64) error { return t.exec(sAliasDel, int64(ino)) }

func (t *tx) pack(id pack.ID) (*packRow, error) {
	if p := t.packs[id]; p != nil {
		return p, nil
	}
	p, err := t.packRow(id)
	if err == nil && p != nil {
		t.packs[id] = p
	}
	return p, err
}

func (t *tx) Pack(id pack.ID) (*metalog.PackInfo, error) {
	p, err := t.pack(id)
	if err != nil || p == nil {
		return nil, err
	}
	return &p.PackInfo, nil
}

func (t *tx) PutPack(info *metalog.PackInfo) error {
	old, err := t.pack(info.ID)
	if err != nil {
		return err
	}
	p := &packRow{PackInfo: *info}
	if old != nil {
		p.n = old.n
	} else {
		// The checksum has the number, which exists only after the insert.
		r, err := t.row(sPackAdd, 1, info.ID[:], []byte{0})
		if err != nil {
			return err
		}
		if p.n, err = num(r[0]); err != nil {
			return err
		}
	}
	if err := t.exec(sPackSet, p.encode(), int64(p.n)); err != nil {
		return err
	}
	t.packs[info.ID] = p
	return nil
}

// DeletePack leaves the entries of the dedup index alone. They have the number of
// the pack, which no other pack gets.
func (t *tx) DeletePack(id pack.ID) error {
	p, err := t.pack(id)
	if err != nil || p == nil {
		return err
	}
	delete(t.packs, id)
	if err := t.exec(sRemapsDel, id[:]); err != nil {
		return err
	}
	return t.exec(sPackDel, int64(p.n))
}

func (t *tx) PutRemap(from pack.ID, to pack.Ref) error {
	v := appendPlace(append(make([]byte, 0, 48), to.Pack[:]...), to)
	if err := t.exec(sRemapPut, from[:], to.Hash[:], seal(v, remapSum(from, to.Hash, v))); err != nil {
		return err
	}
	return t.putChunk(to)
}

// open returns a stream, or nil if there is none.
func (t *tx) open(id metalog.ID) (*openStream, error) {
	if s := t.streams[id]; s != nil {
		return s, nil
	}
	s, err := t.view.stream(id)
	if err != nil || s == nil {
		return nil, err
	}
	t.streams[id] = &openStream{stream: *s}
	return t.streams[id], nil
}

// openNew returns a stream and adds it if there is none.
func (t *tx) openNew(id metalog.ID) (*openStream, error) {
	s, err := t.open(id)
	if err != nil || s != nil {
		return s, err
	}
	r, err := t.row(sStreamAdd, 1, id[:], int64(0), int64(streamSum(id).num(0).of()))
	if err != nil {
		return nil, err
	}
	s = &openStream{stream: stream{id: id}, asked: true}
	if s.n, err = num(r[0]); err != nil {
		return nil, err
	}
	t.streams[id] = s
	return s, nil
}

// ask finds out the highest transaction of s.
func (t *tx) ask(s *openStream) error {
	if s.asked {
		return nil
	}
	r, err := t.runAt(sTxnLast, &s.stream, int64(s.n))
	if err != nil {
		return err
	}
	if s.asked = true; r != nil {
		s.hasAny, s.highest = true, r.last
	}
	return nil
}

func (t *tx) Floor(id metalog.ID) (uint64, error) {
	s, err := t.open(id)
	if err != nil || s == nil {
		return 0, err
	}
	return s.floor, nil
}

func (t *tx) TxnSeq(id metalog.TxnID) (uint64, error) {
	s, err := t.open(id.Stream)
	if err != nil || s == nil {
		return 0, err
	}
	if err := t.ask(s); err != nil || !s.hasAny || id.N > s.highest {
		return 0, err
	}
	if s.now != nil && s.now.first <= id.N && id.N <= s.now.last {
		return s.now.seq, nil
	}
	return t.txnSeq(&s.stream, id.N)
}

func (t *tx) HasTxn(id metalog.ID, from uint64) (bool, error) {
	s, err := t.open(id)
	if err != nil || s == nil {
		return false, err
	}
	err = t.ask(s)
	return s.hasAny && s.highest >= max(from, s.floor), err
}

func (t *tx) PutTxn(id metalog.TxnID, seq uint64) error {
	s, err := t.openNew(id.Stream)
	if err != nil {
		return err
	}
	if err := t.ask(s); err != nil {
		return err
	}
	if !s.hasAny || id.N > s.highest {
		s.hasAny, s.highest = true, id.N
	}
	if s.now != nil && s.now.seq == seq && id.N > s.now.last && id.N-1 == s.now.last {
		s.now.last = id.N
		return nil
	}
	if err := t.flushRun(s); err != nil {
		return err
	}
	s.now = &run{first: id.N, last: id.N, seq: seq}
	return nil
}

func (t *tx) flushRun(s *openStream) error {
	r := s.now
	if r == nil {
		return nil
	}
	s.now = nil
	return t.exec(sTxnPut, int64(s.n), order(r.last), order(r.first), int64(r.seq), int64(runSum(s.id, *r)))
}

// SetFloor keeps a run that begins below the floor, as every reader looks at the
// floor first.
func (t *tx) SetFloor(id metalog.ID, n uint64) error {
	s, err := t.openNew(id)
	if err != nil {
		return err
	}
	if err := t.flushRun(s); err != nil {
		return err
	}
	s.floor = n
	if err := t.exec(sStreamSet, int64(n), int64(streamSum(id).num(n).of()), int64(s.n)); err != nil {
		return err
	}
	return t.exec(sTxnTrim, int64(s.n), order(n))
}

func (t *tx) DeleteStream(id metalog.ID) error {
	s, err := t.open(id)
	if err != nil || s == nil {
		return err
	}
	delete(t.streams, id)
	if err := t.exec(sTxnsDel, int64(s.n)); err != nil {
		return err
	}
	return t.exec(sStreamDel, int64(s.n))
}
