package ingest

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"slices"
	"sort"
	"time"

	"github.com/tejaswankalluri/open-spacefs/internal/metalog"
	"github.com/tejaswankalluri/open-spacefs/internal/pack"
	"github.com/tejaswankalluri/open-spacefs/internal/wal"
)

var (
	// ErrNoSuchChange means that nothing with this ID is kept, or something about it has
	// changed since. Ask for the list again.
	ErrNoSuchChange = errors.New("ingest: no kept change has this ID; there may be a newer one of the file")
	// ErrTied means that Discard would take others along that were not named.
	ErrTied = errors.New("ingest: other kept changes belong to this one, and are given up only together with it")
	// ErrInUse means that the change cannot be given up now: a program has the file open, or
	// it is being uploaded.
	ErrInUse = errors.New("ingest: the file is in use")
	// ErrNotStored means that Discard has given the changes up, but could not store that yet.
	// It is tried again. If the process ends before, they are kept again.
	ErrNotStored = errors.New("ingest: the changes are given up, but that is not stored yet")
)

// Kept is all that is pending of one file or folder and cannot be uploaded: it is parked,
// or Open has set it aside.
type Kept struct {
	// ID names it in the state it has now. It is the same after a restart, if nothing
	// has changed.
	ID     string
	Ino    uint64 // as in Event
	Parent uint64
	Name   string // empty if it is not known
	Type   metalog.FileType
	Op     string // as in Event
	Err    error
	Size   int64     // of the file with the change, if HasData
	Time   time.Time // the file's time of change then
	// HasData says that it is about the content of a file, so Save is of use.
	HasData bool
	// New says that the log does not have the file. It is gone after Discard.
	New bool
	// With are the IDs of others that can only be given up together with this one.
	With []string
}

// Missing is a part of a file that could not be read. Len is negative if it is not known
// how long it is.
type Missing struct {
	Off, Len int64
	Err      error
}

// Saved says what Save has written.
type Saved struct {
	Size    int64
	Missing []Missing
	// Notes are about changes that may be missing without any trace of where.
	Notes []error
}

// asideFile is an inode that Open has set aside. with are those that are given up with it:
// the other one of a rename that replaces a file, and what is in a new folder.
type asideFile struct {
	kept Kept
	recs []wal.Record
	with []*asideFile
}

// Kept lists what is kept here and cannot be uploaded. What only waits for one of these is
// not in it.
func (g *Ingest) Kept() []Kept {
	g.mu.Lock()
	defer g.mu.Unlock()
	var all []Kept
	seen := map[*node]bool{}
	for _, s := range g.steps {
		if n := s.node; s.state == stepParked && s.held == nil && !seen[n] {
			seen[n] = true
			all = append(all, g.keptOf(n))
		}
	}
	for _, a := range g.asides {
		k := a.kept
		k.Ino, k.Parent = g.callerIno(k.Ino), g.callerIno(k.Parent)
		for _, o := range g.tied(a) {
			k.With = append(k.With, o.kept.ID)
		}
		all = append(all, k)
	}
	return all
}

// tied returns those that are given up with a, and are still there.
func (g *Ingest) tied(a *asideFile) (all []*asideFile) {
	for _, o := range a.with {
		if slices.Contains(g.asides, o) {
			all = append(all, o)
		}
	}
	return all
}

// given returns the changes of n that end if it is given up: all if the log does not have n,
// and else the parked ones, and every write after the first of them, as it was made on top
// of that. The renames and attributes in between can go on alone, and so can the rename
// with which another file has replaced n.
func (n *node) given() []*step {
	var all []*step
	if n.created() {
		for _, s := range n.steps {
			if s.node == n {
				all = append(all, s)
			}
		}
		return all
	}
	for _, s := range n.steps {
		if s.state == stepParked || len(all) > 0 && s.kind == stepWrite {
			all = append(all, s)
		}
	}
	return all
}

func (g *Ingest) keptOf(n *node) Kept {
	all := n.given()
	i := slices.IndexFunc(all, func(s *step) bool { return s.state == stepParked })
	ino := g.callerIno(n.base.logIno)
	k := Kept{
		Ino: ino, Parent: g.callerIno(n.view.parent), Name: n.view.name, Type: n.base.typ,
		Op: all[i].kind.String(), Err: g.why[all[i]], Size: n.view.size, New: n.created(),
		HasData: slices.ContainsFunc(all, func(s *step) bool { return s.kind == stepWrite }),
	}
	var seqs []uint64
	for _, s := range all {
		seqs = append(seqs, s.seqs...)
		if s.w != nil {
			k.Time = time.Unix(0, s.w.mtime)
		}
	}
	k.ID = g.keptID(seqs)
	return k
}

// keptID is made of the records, so any new one makes another ID.
func (g *Ingest) keptID(seqs []uint64) string {
	seqs = slices.Clone(seqs)
	slices.Sort(seqs)
	b := binary.LittleEndian.AppendUint64(nil, g.cfg.WAL.ID())
	for _, seq := range slices.Compact(seqs) {
		b = binary.LittleEndian.AppendUint64(b, seq)
	}
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:6])
}

// findKept returns what has this ID: a node with a parked change, or what was set aside.
func (g *Ingest) findKept(id string) (*node, *asideFile) {
	for _, s := range g.steps {
		if s.state == stepParked && s.held == nil && g.keptOf(s.node).ID == id {
			return s.node, nil
		}
	}
	for _, a := range g.asides {
		if a.kept.ID == id {
			return nil, a
		}
	}
	return nil, nil
}

// Save writes the file as it is with the kept change to w, as far as it can be read, and
// says what is missing. Nothing is written for that, nor for a part that was never
// written and reads as zeros. The change stays as it is.
//
// An error means that the result is of no use: ErrNoSuchChange, ErrInvalid if the change
// has no content, or one of w or ctx.
func (g *Ingest) Save(ctx context.Context, id string, w io.WriterAt) (Saved, error) {
	g.mu.Lock()
	n, a := g.findKept(id)
	r := &salvor{g: g, ctx: ctx, w: w}
	switch {
	case n != nil:
		if !g.keptOf(n).HasData {
			g.mu.Unlock()
			return Saved{}, fmt.Errorf("%w: the change has no content", ErrInvalid)
		}
		r.base, r.known, r.out.Size = n.base.content, n.base.hasContent || n.created(), n.view.size
		for _, s := range n.steps {
			if s.kind == stepWrite {
				l := &s.w.layer
				if own := s.w.rare().own; own != nil && s.state == stepParked {
					l = own
				}
				r.writes = append(r.writes, &write{layer: layer{ext: slices.Clone(l.ext), cut: l.cut, size: l.size}})
			}
		}
		g.mu.Unlock()
	case a != nil:
		g.mu.Unlock()
		if !a.kept.HasData {
			return Saved{}, fmt.Errorf("%w: the change has no content", ErrInvalid)
		}
		r.aside(a)
	default:
		g.mu.Unlock()
		return Saved{}, ErrNoSuchChange
	}
	if err := r.run(); err != nil {
		return Saved{}, err
	}
	return r.out, nil
}

// noteAsides makes the list of what is set aside, with the names that report has found.
func (r *replayer) noteAsides(names map[uint64]Event) {
	g := r.g
	files := map[uint64]*asideFile{}
	folders := map[uint64]*asideFile{} // all that is new, by its number in the log
	for i := range r.recs {
		e := &r.recs[i]
		if e.id == 0 || r.aside[e.id] == nil {
			continue
		}
		a := files[e.id]
		if a == nil {
			ev := names[e.id]
			a = &asideFile{kept: Kept{Ino: ev.Ino, Parent: ev.Parent, Name: ev.Name, Op: ev.Op, Err: ev.Err}}
			files[e.id] = a
			g.asides = append(g.asides, a)
		}
		a.recs = append(a.recs, e.Record)
		if e.op == nil && (e.Type == recCreate || e.Type == recRename) { // nothing before a barrier was read
			if b, err := g.cfg.WAL.Read(e.Location); err != nil || r.decode(e, b) != nil {
				e.op = nil
			}
		}
		switch op := e.op.(type) {
		case *info:
			a.kept.Type = op.typ
		case *createRec:
			a.kept.Type = op.typ
		}
		if e.Type == recCreate && r.landed[e.id] == nil { // even if it cannot be read
			a.kept.New, folders[g.numberIn(e.id, e.Seq)] = true, a
		}
		if e.Type == recData || e.Type == recTruncate {
			_, mtime := parseDataHeader(e.Header)
			a.kept.HasData, a.kept.Type, a.kept.Time = true, metalog.TypeFile, time.Unix(0, mtime)
		}
	}
	needs := map[*asideFile][]*asideFile{}
	for _, e := range r.recs {
		a := files[e.id]
		if a == nil {
			continue
		}
		var into uint64
		switch op := e.op.(type) {
		case *createRec:
			into = op.parent
		case *renameRec:
			into = op.parent
		}
		if dir := folders[into]; dir != nil {
			needs[dir] = append(needs[dir], a)
		}
		if e.Type != recData && e.Type != recTruncate {
			if _, id := parseIDs(e.Header); files[id] != nil {
				needs[a], needs[files[id]] = append(needs[a], files[id]), append(needs[files[id]], a)
			}
		}
	}
	for _, a := range g.asides {
		var seqs []uint64
		for _, rec := range a.recs {
			seqs = append(seqs, rec.Seq)
		}
		a.kept.ID = g.keptID(seqs)
		if a.kept.HasData {
			s := &salvor{g: g}
			s.aside(a)
			a.kept.Size = s.out.Size
		}
		seen := map[*asideFile]bool{a: true}
		for todo := needs[a]; len(todo) > 0; todo = todo[1:] {
			if o := todo[0]; !seen[o] {
				seen[o] = true
				a.with = append(a.with, o)
				todo = append(todo, needs[o]...)
			}
		}
	}
}

// errShort means that the content in the log ends before its size.
var errShort = fmt.Errorf("%w: committed content is shorter than its size", errDamaged)

// salvor reads what is left of a file.
type salvor struct {
	g      *Ingest
	ctx    context.Context
	w      io.WriterAt
	base   metalog.Content // the content below
	known  bool            // base is
	writes []*write
	out    Saved
}

// aside finds out what the file was from its records, as a restart would (replayer.apply):
// the last base counts, and on top of it goes every write that is still there. A base of
// type next has a higher number than writes that are not in it. One of type base has all
// before it. Data records say in their header where they belong.
func (r *salvor) aside(a *asideFile) {
	bad := func(rec wal.Record, err error) {
		r.out.Notes = append(r.out.Notes, fmt.Errorf("record %d: %w", rec.Seq, err))
	}
	if errors.Is(a.kept.Err, errBarrier) {
		r.out.Notes = append(r.out.Notes, errors.New("it is not known which of the changes in the write log are in the space already, so some may be old"))
	}
	from, size, created := 0, int64(0), false
	for i, rec := range a.recs {
		if rec.Type != recBase && rec.Type != recNext && rec.Type != recCreate || created {
			continue // of a new file all is there from the beginning
		}
		b, err := r.g.cfg.WAL.Read(rec.Location)
		var base info
		switch {
		case err != nil:
		case rec.Type == recCreate:
			var c createRec
			if c, err = decodeCreate(b); err == nil {
				created, base.hasContent = true, c.typ == metalog.TypeFile
			}
		default:
			base, err = decodeBase(b)
		}
		switch {
		case err != nil:
			bad(rec, err)
		case base.hasContent:
			r.base, r.known, size = base.content, true, base.size
			if rec.Type == recBase {
				from = i
			}
		case rec.Type == recNext:
			r.known = false // something has landed since, and it is not known what is there now
		}
	}
	l := layer{cut: size, size: size}
	if !r.known {
		from = 0
		l = layer{cut: MaxFileSize} // as long as nobody knows what is below, and how long that is
		r.out.Notes = append(r.out.Notes, errors.New("the content that the file had before the change is not known, so what was not written since is missing"))
	}
	for i, rec := range a.recs {
		if i < from && (rec.Type == recData || rec.Type == recTruncate) {
			continue
		}
		switch rec.Type {
		case recData:
			n := rec.Length - 1
			if off := rec.Header.Offset; n < 0 || off < 0 || off > MaxFileSize-n {
				bad(rec, errRecord)
			} else if n > 0 {
				l.write(extent{off, n, rec.Location, 1})
			}
		case recTruncate:
			if size := rec.Header.Offset; size < 0 || size > MaxFileSize {
				bad(rec, errRecord)
			} else {
				l.truncate(size)
			}
		case recLost:
			bad(rec, errors.New("changes may be missing, as the write log was damaged and repaired"))
		case recBase, recNext, recCreate, recAttr, recRename, recRemove: // seen above, or not about the content
		default:
			bad(rec, fmt.Errorf("%w: unknown type %d", errRecord, rec.Type))
		}
	}
	r.writes, r.out.Size = []*write{{layer: l}}, l.size
}

func (r *salvor) missing(off, n int64, err error) {
	if all := r.out.Missing; len(all) > 0 {
		if last := &all[len(all)-1]; last.Off+last.Len == off && last.Err.Error() == err.Error() {
			last.Len += n
			return
		}
	}
	r.out.Missing = append(r.out.Missing, Missing{off, n, err})
}

func (r *salvor) put(p []byte, off int64) error {
	if _, err := r.w.WriteAt(p, off); err != nil {
		return fmt.Errorf("ingest: save a kept change: %w", err)
	}
	return nil
}

func (r *salvor) run() error {
	var all []piece
	if r.out.Size > 0 {
		readThrough(r.writes, 0, r.out.Size, func(p piece) { all = append(all, p) })
	}
	b := &build{g: r.g, ctx: r.ctx, base: &r.base, l: &layer{cut: 1}, live: map[pack.ID]bool{}, chunkI: -1}
	var old error // why nothing of the content below can be read
	switch {
	case !r.known:
		old = errRecord
	case slices.ContainsFunc(all, func(p piece) bool { return p.kind == pieceBelow }):
		old = b.loadOld()
	}
	for _, p := range all {
		if err := r.ctx.Err(); err != nil {
			return err
		}
		var err error
		switch p.kind {
		case pieceData:
			err = r.data(p)
		case pieceBelow:
			if old != nil {
				r.missing(p.off, p.n, old)
				continue
			}
			err = r.below(b, p)
		}
		if err != nil {
			return err
		}
	}
	return r.ctx.Err()
}

// data copies a piece from the WAL. The whole record is read, as its checksum is about that.
func (r *salvor) data(p piece) error {
	b, err := r.g.cfg.WAL.Read(p.ext.loc)
	if errors.Is(err, wal.ErrClosed) {
		return err
	}
	if errors.Is(err, wal.ErrReleased) {
		return ErrNoSuchChange // it was uploaded or given up meanwhile
	}
	if err == nil {
		err = dataVersion(b)
	}
	if err == nil && int64(len(b)) < p.ext.skip+p.n {
		err = errRecord
	}
	if err != nil {
		r.missing(p.off, p.n, err)
		return nil
	}
	return r.put(b[p.ext.skip:][:p.n], p.off)
}

// below copies a piece of the content that is in the log.
func (r *salvor) below(b *build, p piece) error {
	end := p.off + p.n
	for i := sort.Search(len(b.old), func(i int) bool { return b.at[i+1] > p.off }); i < len(b.old) && b.at[i] < end; i++ {
		from, to := max(p.off, b.at[i]), min(end, b.at[i+1])
		data, err := b.read(b.old[i])
		if r.ctx.Err() != nil {
			return r.ctx.Err()
		}
		if err != nil {
			r.missing(from, to-from, err)
			continue
		}
		if err := r.put(data[from-b.at[i]:to-b.at[i]], from); err != nil {
			return err
		}
	}
	if top := max(p.off, b.at[len(b.old)]); top < end {
		r.missing(top, end-top, errShort)
	}
	return nil
}

// Discard gives up kept changes for good. Afterwards their files are as the log has them,
// and new ones are gone. Later renames and attributes of a file go on. If a new one was
// replaced by yet another file since, that one goes on too. But it no longer replaces
// anything: if the name is taken in the log, it gets a name beside it, with a Conflict.
// ids has to name all that is given up: if others belong to one of them (Kept.With), and
// are not there too, the error is ErrTied. In case of an error nothing was given up, unless it is ErrNotStored.
// Like any change it waits if nothing can be stored, and fails with ErrFull after a while.
//
// The caller has to look at the files again (Lookup, Stat). There is no Event.
func (g *Ingest) Discard(ctx context.Context, ids ...string) error {
	if len(ids) == 0 {
		return fmt.Errorf("%w: no change was named", ErrInvalid)
	}
	if err := g.lockDone(ctx); err != nil {
		return err
	}
	defer g.doneMu.Unlock()
	if err := g.discardKept(ids); err != nil {
		return err
	}
	g.kick()
	if err := g.saveDone(); err != nil {
		return fmt.Errorf("%w: %w", ErrNotStored, err)
	}
	return nil
}

// lockDone locks doneMu. As long as the outcome of a commit cannot be stored that is taken,
// so like any other change this ends with ErrFull after a while.
func (g *Ingest) lockDone(ctx context.Context) error {
	for end := time.Now().Add(g.cfg.FullWait); ; {
		if err := ctx.Err(); err != nil {
			return err
		}
		if g.doneMu.TryLock() {
			return nil
		}
		if g.ctx.Err() != nil {
			return ErrClosed
		}
		if !time.Now().Before(end) {
			return g.full()
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func (g *Ingest) discardKept(ids []string) error {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.closed {
		return ErrClosed
	}
	var nodes []*node
	var asides []*asideFile
	for _, id := range ids {
		n, a := g.findKept(id)
		switch {
		case n == nil && a == nil:
			return fmt.Errorf("%w: %q", ErrNoSuchChange, id)
		case a != nil:
			for _, o := range g.tied(a) {
				if !slices.Contains(ids, o.kept.ID) {
					return fmt.Errorf("%w: %q, %s", ErrTied, o.kept.Name, o.kept.ID)
				}
			}
			if !slices.Contains(asides, a) {
				asides = append(asides, a)
			}
		default:
			if err := g.canGive(n); err != nil {
				return err
			}
			if !slices.Contains(nodes, n) {
				nodes = append(nodes, n)
			}
		}
	}
	for _, n := range nodes {
		g.give(n)
	}
	for _, a := range asides {
		for _, rec := range a.recs {
			g.finish(rec.Seq)
			g.asideSize.bytes -= rec.Length
			g.asideSize.recs--
		}
		g.asides = slices.DeleteFunc(g.asides, func(x *asideFile) bool { return x == a })
	}
	g.countAside()
	g.unsaved = true // nothing is sent until it is stored
	g.progress()
	return nil
}

func (g *Ingest) canGive(n *node) error {
	if n.handles > 0 {
		return fmt.Errorf("%w: a program has %q open", ErrInUse, n.view.name)
	}
	by := n.replacedBy()
	if by != nil && by.state != stepPending && n.created() {
		return fmt.Errorf("%w: a change of %q is on its way", ErrInUse, n.view.name)
	}
	for _, s := range n.given() {
		if s.state != stepPending && s.state != stepParked || s.held != nil && s.held != by || s.w != nil && s.w.building {
			return fmt.Errorf("%w: a change of %q is on its way", ErrInUse, n.view.name)
		}
	}
	if u := g.dirs[n.base.logIno]; n.created() && u != nil {
		for s := range u.users {
			if s.state != stepSettled && s.node != n {
				return fmt.Errorf("%w: %q has things in it that are not uploaded either", ErrTied, n.view.name)
			}
		}
	}
	return nil
}

// replacedBy returns the pending rename of another file that replaces n, or nil.
func (n *node) replacedBy() *step {
	if i := slices.IndexFunc(n.steps, func(s *step) bool { return s.node != n }); i >= 0 {
		return n.steps[i]
	}
	return nil
}

// give ends what n.given returns, the last one first, as if the log had refused it.
func (g *Ingest) give(n *node) {
	made := n.created()
	for _, s := range slices.Backward(n.given()) {
		if s.kind == stepRemove {
			g.unhold(n, s, false)
		} else if s.other != nil {
			g.unhold(s.other, s, false)
		}
		other := s.other
		g.drop(s)
		if other != nil {
			other.refresh()
			g.remember(other)
		}
	}
	if made {
		if by := n.replacedBy(); by != nil {
			// The next process finds no records of n, so it is the same for that.
			by.other = nil
			n.steps = slices.DeleteFunc(n.steps, func(s *step) bool { return s == by })
		}
		n.gone, n.dead = true, true
	} else {
		n.refresh()
	}
	g.forget(n)
}

// countAside sets what the numbers of the set aside say.
func (g *Ingest) countAside() {
	if g.aside = len(g.asides); g.aside == 0 {
		g.asideErr = nil
		return
	}
	g.asideErr = fmt.Errorf("ingest: changes of %d files are set aside: %w", g.aside, g.asides[len(g.asides)-1].kept.Err)
}
