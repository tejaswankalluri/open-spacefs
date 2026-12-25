package checkpoint

import (
	"bytes"
	"cmp"
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"sync"
	"time"

	"golang.org/x/sync/errgroup"

	"github.com/tejaswankalluri/open-spacefs/internal/metalog"
	"github.com/tejaswankalluri/open-spacefs/internal/nsdb"
	"github.com/tejaswankalluri/open-spacefs/internal/pack"
	"github.com/tejaswankalluri/open-spacefs/internal/store"
)

var (
	// ErrNone means that the space has no checkpoint.
	ErrNone = errors.New("checkpoint: the space has none")
	// ErrMismatch means that the state which follows from the log and the last
	// checkpoint is not the one it was compared with. Nothing was published. The
	// local database is the first suspect: condemn it, rebuild it and try again. If
	// the error stays, the log or the last checkpoint is at fault. Then stop.
	ErrMismatch = errors.New("checkpoint: states do not agree")
	// ErrBadLog means that the log has a segment that is missing, damaged or does not
	// fit what is before it, say because it uses the number of an inode again. Write
	// reads only the bucket, so the local database has nothing to do with it, and to
	// rebuild that would not help. A mount that has taken the segment can go on, but
	// nobody can make a checkpoint until the log is repaired (T6-D7). Tell the user.
	ErrBadLog = errors.New("checkpoint: no checkpoint can be made until the log is repaired")
	// ErrSuperseded means that another machine published a checkpoint in the
	// meantime, or that the space was deleted and made again. Nothing is lost.
	ErrSuperseded = errors.New("checkpoint: the one it is based on was replaced")
	// ErrNothingNew means that there is no segment after the last checkpoint.
	ErrNothingNew = errors.New("checkpoint: nothing new since the last one")

	errTooSlow = errors.New("checkpoint: it took too long since ROOT was read, start again")
)

const (
	// maxWriteTime is how long after it has read ROOT a writer may still publish, by
	// its own clocks and, once ROOT has changed, by the server's.
	// Its packs are in no list until then, and T6-13 deletes such packs, but only
	// ones that are much older.
	maxWriteTime = 6 * time.Hour

	// Segments that are fetched and applied together.
	batchSegments = 32
	batchRecords  = 100_000

	// mapLeaves bounds a map page. Most end earlier, see mapEvery.
	mapLeaves = 2048

	// maxPacks is how many packs a checkpoint may have pages in.
	maxPacks = 48
	// maxMove is how much is copied for that in one checkpoint at most.
	maxMove = 32 << 20

	// maxDropped is how many packs the list of dropped ones keeps. A checkpoint
	// drops a few, so this lasts for many days; see "Old packs" in the package doc.
	maxDropped = 20_000

	uploads = 3

	// agreeAttempts is how often a writer tries to catch up with the DB before it
	// does the rest in a View, which then may take viewTime.
	agreeAttempts = 8

	// goneAtOnce is how many of the oldest dropped packs are looked for at once.
	goneAtOnce = 8
	maxGone    = 512
)

// These are no part of the format. Tests change them.
var (
	// A map page ends after one leaf in this many.
	mapEvery uint = 512
	// Packs whose pages are mostly out of use are emptied while all packs together
	// have more than twice the size of the pages in use and this much.
	slackBytes int64 = 8 << 20
	// maxNodes is how many inodes a fold holds before it brings them into pages,
	// maxLeaves how many pages it keeps decoded.
	maxNodes  = 60_000
	maxLeaves = 2048
	// viewTime is how long a writer may keep a View of the DB open.
	viewTime = 5 * time.Minute
)

// Store says where the space is.
type Store struct {
	Backend store.Backend
	Space   string // already validated
}

// WriteOptions are for Write. Only DB should always be set.
type WriteOptions struct {
	// DB is the local state. Write goes as far as its position, compares all that
	// has changed since the last checkpoint, and publishes nothing if they do not
	// agree. It may be partly loaded: then only what it has is compared. Without a
	// DB, the checkpoint goes up to the end of the log. Write does not run the full
	// Check of the DB, see State.Checkpoint.
	DB *nsdb.DB
	// Commit commits a transaction through the machine's metalog.Log and waits for
	// the outcome. It is used to replace payload in the log by places in packs. If
	// it is nil, or fails, payload stays in the checkpoint until the next one.
	Commit func(ctx context.Context, ops []metalog.Op) error
	// Cache is how many bytes of pages to keep, 0 means DefaultCache.
	Cache int64

	step func(string) error // tests stop here
}

// Stats say what a checkpoint took.
type Stats struct {
	Position metalog.Position
	Segments int   // applied
	Inodes   int   // that were compared with the DB
	Unknown  int   // that the DB has not loaded
	Packs    int   // written
	Bytes    int64 // written
	Leaves   int   // written
	Moved    int64 // bytes of pages that were copied from old packs
	Folded   int   // files whose payload went into a pack
}

func (o *WriteOptions) at(step string) error {
	if o.step == nil {
		return nil
	}
	return o.step(step)
}

// Write makes a checkpoint and publishes it in ROOT. It does not matter how much
// of the namespace the machine has loaded: the new state is made of the last
// checkpoint and the segments after it, and pages that did not change are used
// again without reading them.
//
// Two machines may write at once. Both do so from the ROOT they have read, and
// only one can replace it; the other gets ErrSuperseded. After any error the old
// checkpoint is still good, and Write can simply be called again. After
// metalog.ErrOutcomeUnknown the new one may be published, now or later. That is
// good, too.
func Write(ctx context.Context, st Store, o WriteOptions) (*metalog.StoredRoot, *Stats, error) {
	w := &writer{o: o, c: newClient(st.Backend, st.Space, o.Cache), start: time.Now(), stats: &Stats{}}
	root, err := w.run(ctx)
	if err != nil {
		if w.overtaken(ctx, err) {
			err = fmt.Errorf("%w (%v)", ErrSuperseded, err)
		}
		return nil, nil, err
	}
	return root, w.stats, nil
}

// overtaken reports whether err comes from the deletion of what Write was reading.
// This happens if the machine sleeps for days meanwhile, or if the space is deleted
// and made again.
func (w *writer) overtaken(ctx context.Context, err error) bool {
	if w.root == nil || !errors.Is(err, ErrGone) && !errors.Is(err, metalog.ErrGap) && !errors.Is(err, metalog.ErrDiverged) && !errors.Is(err, metalog.ErrForked) {
		return false
	}
	now, rerr := metalog.LoadRoot(ctx, w.c.b, w.c.space)
	return rerr == nil && !sameCheckpoint(now, w.root)
}

type writer struct {
	o     WriteOptions
	c     *client
	start time.Time
	root  *metalog.StoredRoot
	base  *Reader // nil for the first one
	f     *fold
	stats *Stats
}

func (w *writer) run(ctx context.Context) (*metalog.StoredRoot, error) {
	// ROOT comes first. All that is written or used below is safe from deletion as
	// long as this version of it can still be replaced.
	var err error
	if w.root, err = metalog.LoadRoot(ctx, w.c.b, w.c.space); err != nil {
		return nil, err
	}
	if ck := w.root.Checkpoint; ck != nil {
		if w.base, err = w.c.open(ctx, w.root.LogID, *ck); err != nil {
			return nil, err
		}
	}
	if w.f, err = newFold(ctx, w.c, w.base, w.root.LogID); err != nil {
		return nil, err
	}
	if w.o.DB == nil {
		w.f.expect = nil // nothing to compare with
	}
	end, err := w.end(ctx)
	if err != nil {
		return nil, err
	}
	if end <= w.f.pos.Seq {
		return nil, ErrNothingNew
	}
	if err := w.apply(ctx, end); err != nil {
		return nil, err
	}
	if w.o.Commit != nil {
		if err := w.foldInline(ctx); err != nil {
			return nil, err
		}
	}
	if w.o.DB != nil {
		err = w.agree(ctx)
	} else {
		err = w.f.flush(ctx)
	}
	if err != nil {
		return nil, err
	}
	if err := w.f.flushGlobals(ctx); err != nil {
		return nil, err
	}
	at, err := w.store(ctx)
	if err != nil {
		return nil, err
	}
	return w.publish(ctx, at)
}

// end returns the last segment to apply.
func (w *writer) end(ctx context.Context) (uint64, error) {
	if w.o.DB != nil {
		pos, err := w.o.DB.Position(ctx)
		return pos.Seq, err
	}
	seq := w.f.pos.Seq
	for {
		objs, err := w.c.b.ListAfter(ctx, metalog.LogPrefix(w.c.space), metalog.SegmentKey(w.c.space, seq), 1000)
		if err != nil || len(objs) == 0 {
			return seq, err
		}
		for _, x := range objs {
			if x.Key != metalog.SegmentKey(w.c.space, seq+1) {
				return seq, nil // a gap in a listing may be closed by now; the next checkpoint has the rest
			}
			seq++
		}
	}
}

// segments fetches the segments after pos up to end, and calls fn with some at a
// time. ROOT was read before, and its floor is not above the checkpoint, so none
// of them can have been deleted, unless ROOT has changed since; and then this
// checkpoint is not published. That they follow each other is checked by
// ApplySegment.
func (c *client) segments(ctx context.Context, after, end uint64, fn func([]*metalog.Segment) error) error {
	for from := after + 1; from <= end; {
		n := int(min(end-from+1, batchSegments))
		segs := make([]*metalog.Segment, n)
		g, gctx := errgroup.WithContext(ctx)
		for i := range segs {
			g.Go(func() error {
				seq := from + uint64(i)
				for try := 1; ; try++ {
					b, _, err := c.read(gctx, metalog.SegmentKey(c.space, seq), 0, 0)
					if errors.Is(err, ErrGone) {
						return fmt.Errorf("%w: segment %d", metalog.ErrGap, seq)
					}
					if err != nil {
						return err
					}
					// What is damaged may be so only on the way, and it stops everything.
					if segs[i], err = metalog.DecodeSegment(b, seq); err == nil || try == 2 {
						return err
					}
				}
			})
		}
		if err := g.Wait(); err != nil {
			return err
		}
		if err := fn(segs); err != nil {
			return err
		}
		from += uint64(n)
	}
	return nil
}

// badLog marks an error that a segment has caused as ErrBadLog. Those about pages
// are other ones, see valueErr.
func badLog(err error) error {
	if errors.Is(err, ErrBadLog) {
		return err
	}
	for _, e := range []error{metalog.ErrDiverged, metalog.ErrForked, metalog.ErrGap, metalog.ErrCorrupt, metalog.ErrUnsupported} {
		if errors.Is(err, e) {
			return fmt.Errorf("%w: %w", ErrBadLog, err)
		}
	}
	return err
}

func (w *writer) apply(ctx context.Context, end uint64) error {
	return badLog(w.c.segments(ctx, w.f.pos.Seq, end, func(segs []*metalog.Segment) error {
		w.stats.Segments += len(segs)
		for len(segs) > 0 {
			n, records := 0, 0
			for n < len(segs) && records < batchRecords {
				for i := range segs[n].Txns {
					records += len(segs[n].Txns[i].Records)
				}
				n++
			}
			if err := w.f.batch(ctx, segs[:n]); err != nil {
				return err
			}
			segs = segs[n:]
			if len(w.f.nodes) > maxNodes || len(w.f.leaves) > maxLeaves {
				if err := w.f.flush(ctx); err != nil {
					return err
				}
			}
		}
		return nil
	}))
}

// agree brings the fold to the position of the DB and compares them. While a View
// is open the WAL of the DB cannot start anew, so all that needs the network
// happens before. If segments keep coming faster than that, the View has to wait
// for the last few of them.
func (w *writer) agree(ctx context.Context) error {
	for try := 1; ; try++ {
		end, err := w.end(ctx)
		if err != nil {
			return err
		}
		if err := w.apply(ctx, end); err != nil {
			return err
		}
		if err := w.f.flush(ctx); err != nil {
			return err
		}
		if err := w.o.at("compare"); err != nil {
			return err
		}
		behind := false
		vctx, cancel := context.WithTimeout(ctx, viewTime)
		err = w.o.DB.View(vctx, func(v metalog.View) error {
			pos, err := v.Position()
			if behind = err == nil && pos.Seq > w.f.pos.Seq && try < agreeAttempts; err != nil || behind {
				return err
			}
			return w.compare(vctx, v)
		})
		cancel()
		if err != nil || !behind {
			return err
		}
	}
}

// compare brings the fold to the position of v and compares all that has changed
// since the last checkpoint. The fold has seen only the log, and v is what the
// machine has made of it, so an error in either one shows.
func (w *writer) compare(ctx context.Context, v metalog.View) error {
	pos, err := v.Position()
	if err != nil {
		return err
	}
	if err := w.apply(ctx, pos.Seq); err != nil {
		return err
	}
	if w.f.pos != pos {
		return fmt.Errorf("%w: the local state is at %+v, the log at %+v", ErrMismatch, pos, w.f.pos)
	}
	if err := w.f.flush(ctx); err != nil {
		return err
	}
	for ino, want := range w.f.expect {
		if err := ctx.Err(); err != nil {
			return err
		}
		got, err := hashInode(v, ino)
		if errors.Is(err, metalog.ErrNotLoaded) {
			w.stats.Unknown++
			continue
		}
		if err != nil {
			return err
		}
		if got != want {
			return fmt.Errorf("%w: inode %d", ErrMismatch, ino)
		}
		w.stats.Inodes++
	}
	for _, id := range globalTables {
		for _, r := range w.f.changed(id) {
			if ok, err := sameGlobal(v, id, r, w.f.started[id][r.key]); err != nil {
				return err
			} else if !ok {
				return fmt.Errorf("%w: table %d, key %x", ErrMismatch, id, r.key)
			}
		}
	}
	return nil
}

// hashInode returns what fold.expect has for the inode, if v is right.
func hashInode(v metalog.View, ino uint64) (sum, error) {
	n, err := v.Inode(ino)
	if err != nil || n == nil {
		return sum{}, err
	}
	e := &entry{Inode: *n}
	e.Content = metalog.Content{}
	if n.Type == metalog.TypeFile {
		c, err := v.Content(ino)
		if err != nil {
			return sum{}, err
		}
		if c == nil {
			return sum{}, fmt.Errorf("%w: file %d has no content", ErrMismatch, ino)
		}
		enc, err := metalog.AppendContent(nil, c)
		if err != nil {
			return sum{}, err
		}
		e.setContent(c.Size, enc)
	}
	return hashRow(tEntries, row{entryKey(e.place()), e.encode()}), nil
}

// sameGlobal reports whether v has the row r of a global table, or, if r has no
// value, does not have it. old is the row at the start.
func sameGlobal(v metalog.View, id tableID, r row, old []byte) (bool, error) {
	gone := len(r.val) == 0
	g := newGlobals()
	x := r
	if gone {
		x.val = old
	}
	if err := g.add(id, x); err != nil {
		return false, err
	}
	switch id {
	case tAliases:
		for ino, to := range g.aliases {
			got, err := v.Alias(ino)
			return got == to != gone && (!gone || got == 0), err
		}
	case tCopies:
		for k, ino := range g.copies {
			got, err := v.CopyOf(k.origin, k.ver)
			return got == ino != gone && (!gone || got == 0), err
		}
	case tPacks:
		for pid, p := range g.packs {
			got, err := v.Pack(pid)
			return gone && got == nil || !gone && got != nil && *got == p, err
		}
	case tRemaps:
		for from, m := range g.remaps {
			for h, to := range m {
				got, err := v.Remap(from, h)
				return gone && got == nil || !gone && got != nil && *got == to, err
			}
		}
	case tStreams:
		for s, n := range g.floors {
			got, err := v.Floor(s)
			return gone && got == 0 || !gone && got == n, err
		}
	case tTxns:
		if gone { // the transactions may be in a run that ends elsewhere now
			return true, nil
		}
		for s, runs := range g.txns {
			for _, n := range []uint64{runs[0].first, runs[0].last} {
				if got, err := v.TxnSeq(metalog.TxnID{Stream: s, N: n}); err != nil || got != runs[0].seq {
					return false, err
				}
			}
		}
	}
	return true, nil // tInline follows from the contents
}

// foldInline puts the payload that files carry themselves into packs, through the
// log, so that all machines see it. A file that is changed by someone meanwhile
// stays as it is.
func (w *writer) foldInline(ctx context.Context) error {
	if len(w.f.g.inline) == 0 {
		return nil
	}
	if err := w.f.flush(ctx); err != nil {
		return err
	}
	inos := slices.Sorted(maps.Keys(w.f.g.inline))
	for len(inos) > 0 {
		n, size := 0, uint64(0)
		for n < len(inos) && n < 500 && (n == 0 || size+w.f.g.inline[inos[n]] <= 8<<20) {
			size += w.f.g.inline[inos[n]]
			n++
		}
		if err := w.foldSome(ctx, inos[:n]); err != nil {
			return err
		}
		inos = inos[n:]
	}
	// A transaction that landed is in the DB by now.
	end, err := w.end(ctx)
	if err != nil {
		return err
	}
	return w.apply(ctx, end)
}

func (w *writer) foldSome(ctx context.Context, inos []uint64) error {
	var files []*entry
	contents := map[uint64]*metalog.Content{}
	for {
		clear(contents)
		files = files[:0]
		for _, ino := range inos {
			c, err := w.f.Content(ino)
			if err != nil && !errors.Is(err, metalog.ErrNotLoaded) {
				return err
			}
			if err == nil && c != nil {
				contents[ino], files = c, append(files, w.f.nodes[ino].now)
			}
		}
		if len(w.f.missing) == 0 {
			break
		}
		if err := w.f.loadMissing(ctx); err != nil {
			return err
		}
	}
	b, err := pack.NewBuilder(pack.KindData)
	if err != nil {
		return err
	}
	var moves []metalog.Op
	for _, e := range files {
		c := *contents[e.Ino]
		c.Chunks = slices.Clone(c.Chunks)
		var err error
		for i, ch := range c.Chunks {
			if ch.Kind == metalog.ChunkInline {
				var ref pack.Ref
				if ref, err = b.AddHashed(ch.Hash, ch.Data); err != nil {
					break
				}
				c.Chunks[i] = metalog.PackedChunk(ref)
			}
		}
		if errors.Is(err, pack.ErrFull) { // very many tiny chunks; next time
			continue
		} else if err != nil {
			return err
		}
		moves = append(moves, &metalog.Relocate{Ino: e.Ino, Ver: e.Ver, Content: c})
	}
	if len(moves) == 0 {
		return nil
	}
	body, err := b.Seal()
	if err != nil {
		return err
	}
	if err := w.c.put(ctx, b.ID(), body); err != nil {
		return err
	}
	add := &metalog.AddPack{Pack: b.ID(), Size: int64(len(body)), Kind: pack.KindData}
	if err := w.o.at("payload stored"); err != nil {
		return err
	}
	if w.o.Commit(ctx, append([]metalog.Op{add}, moves...)) == nil {
		w.stats.Folded += len(moves)
		return nil
	}
	// One file that changed is enough to refuse them all.
	if err := w.o.Commit(ctx, []metalog.Op{add}); err != nil {
		return ctx.Err() // payload may stay where it is
	}
	for _, m := range moves {
		if w.o.Commit(ctx, []metalog.Op{m}) == nil {
			w.stats.Folded++
		}
	}
	return ctx.Err()
}

// store writes all new pages, the top page last, and returns where that is.
func (w *writer) store(ctx context.Context) (*metalog.Checkpoint, error) {
	if err := w.compact(ctx); err != nil {
		return nil, err
	}
	dropped := w.stillThere(ctx)
	g, gctx := errgroup.WithContext(ctx)
	g.SetLimit(uploads)
	b, err := pack.NewBuilder(pack.KindMeta)
	if err != nil {
		return nil, err
	}
	sizes := map[pack.ID]int64{}
	seal := func() ([]byte, error) {
		body, err := b.Seal()
		if err != nil {
			return nil, err
		}
		w.stats.Packs++
		w.stats.Bytes += int64(len(body))
		sizes[b.ID()] = int64(len(body))
		return body, nil
	}
	next := func() error { // sends b off and starts another pack
		body, err := seal()
		if err != nil {
			return err
		}
		id := b.ID()
		g.Go(func() error { return w.c.put(gctx, id, body) })
		b, err = pack.NewBuilder(pack.KindMeta)
		return err
	}
	add := func(page []byte) (pack.Ref, error) {
		if len(page) > MaxPage {
			return pack.Ref{}, fmt.Errorf("%w: page of %d bytes", ErrUnsupported, len(page))
		}
		if !b.Fits(len(page)) {
			if err := next(); err != nil {
				return pack.Ref{}, err
			}
		}
		return b.Add(page)
	}
	for _, id := range append([]tableID{tContents, tEntries, tInos}, globalTables...) {
		for _, run := range w.f.tables[id].runs {
			for _, l := range run {
				if l.data == nil {
					continue
				}
				if l.ref, err = add(l.data); err != nil {
					return nil, errors.Join(err, g.Wait())
				}
				l.data = nil
				w.stats.Leaves++
			}
		}
	}
	top := &topPage{pos: w.f.pos, created: time.Now().UnixMilli(), writer: metalog.NewID()}
	if err := w.addMaps(top, add); err != nil {
		return nil, errors.Join(err, g.Wait())
	}
	live := map[pack.ID]int64{}
	eachRef(top, w.f.tables, func(r pack.Ref) { live[r.Pack] += r.StoredLen })
	w.list(top, dropped, live, sizes, b.ID())
	page := encodeTop(top)
	if b.Count() > 0 && !b.Fits(len(page)) {
		// The lists name the pack the top page is in. The maps are not in front of it
		// then, which only costs a read.
		if err := next(); err != nil {
			return nil, errors.Join(err, g.Wait())
		}
		w.list(top, dropped, live, sizes, b.ID())
		page = encodeTop(top)
	}
	ref, err := b.Add(page)
	if err != nil {
		return nil, errors.Join(err, g.Wait())
	}
	body, err := seal()
	if err != nil {
		return nil, errors.Join(err, g.Wait())
	}
	// The pack that ROOT is going to name comes last, though nothing depends on it.
	if err := g.Wait(); err != nil {
		return nil, err
	}
	if err := w.c.put(ctx, b.ID(), body); err != nil {
		return nil, err
	}
	w.stats.Position = w.f.pos
	return &metalog.Checkpoint{Seq: w.f.pos.Seq, Nonce: w.f.pos.Nonce, Root: ref}, w.o.at("pages stored")
}

// eachRef calls fn for all pages below the top one.
func eachRef(top *topPage, tables [lastTable + 1]*table, fn func(pack.Ref)) {
	for id := tEntries; id <= lastTable; id++ {
		for run := range top.tables[id].runs {
			for _, m := range top.tables[id].runs[run] {
				fn(m.ref)
			}
			for _, l := range tables[id].runs[run] {
				fn(l.ref)
			}
		}
	}
}

// addMaps writes the map pages. Where one ends depends only on the leaves in it,
// so that a large checkpoint can use those again that did not change.
func (w *writer) addMaps(top *topPage, add func([]byte) (pack.Ref, error)) error {
	type page struct {
		ref  *pack.Ref
		data []byte
	}
	var pages []page
	total := int64(0)
	for id := tEntries; id <= lastTable; id++ {
		t := w.f.tables[id]
		x := &top.tables[id]
		x.rows, x.sum = t.rows, t.sum
		for r, run := range t.runs {
			var parts [][]*leaf
			from := 0
			for i, l := range run {
				if h := l.ref.Hash; i+1 == len(run) || i+1-from == mapLeaves || (uint(h[0])|uint(h[1])<<8)%mapEvery == 0 {
					parts = append(parts, run[from:i+1])
					from = i + 1
				}
			}
			x.runs[r] = make([]mapRef, len(parts))
			for i, p := range parts {
				x.runs[r][i] = mapRef{first: p[0].first, leaves: len(p), rows: countRows(p)}
				pages = append(pages, page{&x.runs[r][i].ref, encodeMap(id, r, p)})
				total += int64(len(pages[len(pages)-1].data))
			}
		}
	}
	old := map[pack.Hash]pack.Ref{}
	// A few maps are written anew each time, so that they are in front of the top
	// page and come with it in one read.
	if total > hotBytes*3/4 && w.base != nil {
		eachRef(w.base.top, w.base.tables, func(r pack.Ref) { old[r.Hash] = r })
	}
	for _, p := range pages {
		ref, ok := old[pack.Sum(p.data)]
		if !ok {
			var err error
			if ref, err = add(p.data); err != nil {
				return err
			}
		}
		*p.ref = ref
	}
	return nil
}

// list fills in the lists of packs. own is the pack of the top page.
func (w *writer) list(top *topPage, dropped []droppedPack, live, sizes map[pack.ID]int64, own pack.ID) {
	top.packs, top.dropped = nil, slices.Clone(dropped)
	known := map[pack.ID]int64{}
	if w.base != nil {
		for _, p := range w.base.top.packs {
			known[p.ID] = p.Size
		}
		known[w.base.at.Root.Pack] = w.base.packSize
	}
	for id, n := range sizes {
		known[id] = n
	}
	for id, n := range live {
		if id != own {
			top.packs = append(top.packs, usedPack{ID: id, Size: known[id], Live: n})
		}
	}
	slices.SortFunc(top.packs, func(a, b usedPack) int { return bytes.Compare(a.ID[:], b.ID[:]) })
	var gone []droppedPack
	for id, n := range known {
		if live[id] == 0 && id != own {
			gone = append(gone, droppedPack{ID: id, Size: n, Seq: top.pos.Seq, By: own})
		}
	}
	slices.SortFunc(gone, func(a, b droppedPack) int { return bytes.Compare(a.ID[:], b.ID[:]) })
	top.dropped = append(top.dropped, gone...)
	top.dropped = top.dropped[max(0, len(top.dropped)-maxDropped):]
}

// stillThere returns the list of dropped packs without the oldest ones, as far as
// they do not exist any more. Only the collector (T6-13) deletes packs, so it is
// done with those. The time says nothing here: a pack that is long due may still
// be there, and must stay in the list. If nothing was deleted this costs a few
// HEADs.
func (w *writer) stillThere(ctx context.Context) []droppedPack {
	if w.base == nil {
		return nil
	}
	list := w.base.top.dropped
	for looked := 0; looked < maxGone && len(list) > 0; looked += goneAtOnce {
		some := list[:min(goneAtOnce, len(list))]
		gone := make([]bool, len(some))
		var wg sync.WaitGroup
		for i, p := range some {
			wg.Go(func() {
				ctx, cancel := context.WithTimeout(ctx, tryTime)
				defer cancel()
				_, err := w.c.b.Stat(ctx, pack.Key(w.c.space, p.ID))
				gone[i] = store.IsNotFound(err)
			})
		}
		wg.Wait()
		if slices.Contains(gone, false) {
			var out []droppedPack
			for i, p := range some {
				if !gone[i] {
					out = append(out, p)
				}
			}
			return append(out, list[len(some):]...)
		}
		list = list[len(some):]
	}
	return list
}

// compact marks the pages for writing that are in packs with much out of use.
func (w *writer) compact(ctx context.Context) error {
	if w.base == nil {
		return nil
	}
	in := map[pack.ID][]*leaf{}
	live := map[pack.ID]int64{}
	for id := tEntries; id <= lastTable; id++ {
		for _, run := range w.f.tables[id].runs {
			for _, l := range run {
				if l.data == nil {
					in[l.ref.Pack] = append(in[l.ref.Pack], l)
					live[l.ref.Pack] += l.ref.StoredLen
				}
			}
		}
	}
	type packUse struct {
		id         pack.ID
		size, live int64
	}
	var packs []packUse
	var size, used int64
	for _, p := range append(slices.Clone(w.base.top.packs), usedPack{ID: w.base.at.Root.Pack, Size: w.base.packSize}) {
		if live[p.ID] > 0 {
			packs = append(packs, packUse{p.ID, p.Size, live[p.ID]})
			size += p.Size
			used += live[p.ID]
		}
	}
	slices.SortFunc(packs, func(a, b packUse) int {
		return cmp.Compare(float64(a.live)/float64(a.size), float64(b.live)/float64(b.size))
	})
	var move []*leaf
	n := len(packs)
	for _, p := range packs {
		if size <= 2*used+slackBytes && n <= maxPacks || w.stats.Moved+p.live > maxMove {
			break
		}
		move = append(move, in[p.id]...)
		w.stats.Moved += p.live
		size += p.live - p.size
		n--
	}
	pages, err := w.c.load(ctx, move)
	if err != nil {
		return err
	}
	for i, l := range move {
		// Leaves are shared with the Reader of the base, which must not change.
		c := *l
		c.data = pages[i]
		w.f.swap(l, &c)
	}
	return nil
}

// swap puts another leaf with the same rows in the place of l.
func (f *fold) swap(l, by *leaf) {
	for _, t := range f.tables[tEntries:] {
		for _, run := range t.runs {
			if i := find(run, l.first); i >= 0 && run[i] == l {
				run[i] = by
				return
			}
		}
	}
}

// publish puts the checkpoint into ROOT.
func (w *writer) publish(ctx context.Context, at *metalog.Checkpoint) (*metalog.StoredRoot, error) {
	// Read it once as a stranger would.
	r, err := newClient(w.c.b, w.c.space, w.o.Cache).open(ctx, w.root.LogID, *at)
	if err != nil {
		return nil, err
	}
	for id := tEntries; id <= lastTable; id++ {
		if a, b := r.tables[id], w.f.tables[id]; a.rows != b.rows || a.sum != b.sum || !slices.EqualFunc(a.runs[0], b.runs[0], sameLeaf) || !slices.EqualFunc(a.runs[1], b.runs[1], sameLeaf) {
			return nil, corrupt("table %d is not what was written", id)
		}
	}
	base := w.root
	for {
		if err := w.o.at("publish"); err != nil {
			return nil, err
		}
		if longerThan(w.start, maxWriteTime) {
			return nil, errTooSlow
		}
		root, err := metalog.UpdateRoot(ctx, w.c.b, w.c.space, w.root, func(r *metalog.Root) error {
			r.Checkpoint = at
			return nil
		})
		if !errors.Is(err, metalog.ErrRootChanged) {
			return root, err
		}
		// Perhaps only the lease or the floor. While the checkpoint is the same, so
		// are the packs that must not be deleted. That goes for one log: a new one may
		// have no checkpoint either.
		if w.root, err = metalog.LoadRoot(ctx, w.c.b, w.c.space); err != nil {
			return nil, err
		}
		if !sameCheckpoint(w.root, base) {
			return nil, ErrSuperseded
		}
		// The clocks of a virtual machine stand still while it is paused, all of them.
		// So the new ROOT may be from days later, and the packs written here deleted.
		if base.At.IsZero() || w.root.At.IsZero() {
			return nil, fmt.Errorf("%w: ROOT has changed, and the server does not say its time", errTooSlow)
		}
		if gap := w.root.At.Sub(base.At); tooLong(gap, gap, maxWriteTime) {
			return nil, fmt.Errorf("%w: %v by the server's clock", errTooSlow, gap)
		}
	}
}

func sameLeaf(a, b *leaf) bool { return a.first == b.first && a.rows == b.rows && a.ref == b.ref }
