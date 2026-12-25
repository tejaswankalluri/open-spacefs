package nsdb

import (
	"context"
	"database/sql/driver"
	"encoding/binary"
	"errors"
	"fmt"
	"slices"

	"github.com/tejaswankalluri/open-spacefs/internal/metalog"
	"github.com/tejaswankalluri/open-spacefs/internal/pack"
)

const (
	patchMode = 1 << iota
	patchMtime
	patchContent
)

func patchSum(ino uint64, v []byte) uint32 { return newSum(tagPatch).num(ino).of(v) }

// encodePatch leaves out At, which is where the entry of the inode is.
//
//	flags | uvarint seq | [uvarint mode] | [mtime] | [version | uvarint length | content] |
//	for each move: uvarint seq | parent | uvarint length | name    (where it was)
func encodePatch(ino uint64, p *metalog.Patch) ([]byte, error) {
	v := binary.AppendUvarint([]byte{0}, p.Seq)
	if p.Mode != nil {
		v[0] |= patchMode
		v = binary.AppendUvarint(v, uint64(*p.Mode))
	}
	if p.Mtime != nil {
		v[0] |= patchMtime
		v = binary.LittleEndian.AppendUint64(v, uint64(*p.Mtime))
	}
	if p.Content != nil {
		v[0] |= patchContent
		c, err := metalog.AppendContent(nil, p.Content)
		if err != nil {
			return nil, err
		}
		v = binary.LittleEndian.AppendUint64(v, p.Ver)
		v = append(binary.AppendUvarint(v, uint64(len(c))), c...)
	}
	for _, m := range p.Moves {
		v = binary.AppendUvarint(v, m.Seq)
		v = binary.LittleEndian.AppendUint64(v, m.From.Parent)
		v = append(binary.AppendUvarint(v, uint64(len(m.From.Name))), m.From.Name...)
	}
	return seal(v, patchSum(ino, v)), nil
}

func (r *reader) bytes() []byte {
	n := r.uvarint()
	if n > uint64(len(r.b)) {
		r.bad = true
		return nil
	}
	return r.take(int(n))
}

// patch returns what happened to an inode that is not loaded. r is its row.
func (v *view) patch(r *row) (*metalog.Patch, error) {
	c, err := v.row(sPatch, 1, int64(r.Ino))
	if err != nil {
		return nil, err
	}
	if c == nil {
		return nil, damaged("nothing is known about inode %d", r.Ino)
	}
	body, sum, err := unseal(c[0])
	if err != nil {
		return nil, err
	}
	if sum != patchSum(r.Ino, body) {
		return nil, damaged("checksum of the changes to inode %d", r.Ino)
	}
	d := reader{b: body}
	flags := d.byte()
	p := &metalog.Patch{Seq: d.uvarint(), At: r.place()}
	if flags&patchMode != 0 {
		mode := uint32(d.uvarint())
		p.Mode = &mode
	}
	if flags&patchMtime != 0 {
		mtime := int64(d.fixed())
		p.Mtime = &mtime
	}
	if flags&patchContent != 0 {
		p.Ver = d.fixed()
		content, err := metalog.DecodeContent(d.bytes())
		if err != nil {
			return nil, damaged("changed content of inode %d: %v", r.Ino, err)
		}
		p.Content = &content
	}
	for !d.bad && len(d.b) > 0 {
		m := metalog.Move{Seq: d.uvarint(), From: metalog.Place{Parent: d.fixed(), Name: string(d.bytes())}, To: p.At}
		if n := len(p.Moves); n > 0 {
			p.Moves[n-1].To = m.From
		}
		p.Moves = append(p.Moves, m)
	}
	if d.bad {
		return nil, damaged("changes to inode %d", r.Ino)
	}
	return p, nil
}

func (t *tx) putPatch(ino uint64, p *metalog.Patch) error {
	v, err := encodePatch(ino, p)
	if err != nil {
		return err
	}
	return t.exec(sPatchPut, int64(ino), v)
}

// Patch implements metalog.Tx. A full state would refuse a record that does not
// fit, and so does this one if it can tell: what it returns then must not look like
// damage.
func (t *tx) Patch(ino uint64, c *metalog.Change) error {
	partial, err := t.isPartial()
	if err != nil {
		return err
	}
	r, err := t.stored(ino)
	if err != nil {
		return err
	}
	if !partial || r != nil && r.known() {
		return fmt.Errorf("nsdb: patch of inode %d, which is loaded", ino)
	}
	p := &metalog.Patch{At: c.At}
	if r != nil {
		if p, err = t.patch(r); err != nil {
			return err
		}
		if p.At != c.At {
			return diverged("inode %d is at %+v, not %+v", ino, p.At, c.At)
		}
	} else if err := t.fits(ino, c.At); err != nil {
		return err
	}
	if err := p.Add(c); err != nil {
		return err
	}
	if c.Removed || c.Content != nil {
		if err := t.patchCopy(ino, c); err != nil {
			return err
		}
	}
	if c.Removed {
		if r == nil {
			if err := t.noEntries(ino); err != nil {
				return err
			}
			t.touch(c.At.Parent, changed)
			t.last.ino, t.last.row = ino, nil
			return t.markGone(ino)
		}
		if err := t.exec(sPatchDel, int64(ino)); err != nil {
			return err
		}
		return t.drop(r)
	}
	if c.Content != nil {
		if err := t.indexContent(c.Content, nil); err != nil {
			return err
		}
	}
	if p.At.Parent == ino {
		return diverged("inode %d into itself", ino)
	}
	to := &row{Entry: Entry{Ino: ino, Parent: p.At.Parent, Name: p.At.Name}}
	if r == nil || r.place() != to.place() {
		if other, err := t.find(to.Parent, []byte(to.Name)); err != nil {
			return err
		} else if other != nil {
			return diverged("name %q in %d is taken by inode %d", to.Name, to.Parent, other.Ino)
		}
		if err := t.putRow(to, r, changed); err != nil {
			return err
		}
	}
	t.touch(c.At.Parent, changed)
	return t.putPatch(ino, p)
}

// fits checks the place of an inode of which nothing is known yet.
func (t *tx) fits(ino uint64, at metalog.Place) error {
	if other, err := t.find(at.Parent, []byte(at.Name)); err != nil {
		return err
	} else if other != nil {
		return diverged("name %q in %d is taken by inode %d, not %d", at.Name, at.Parent, other.Ino, ino)
	}
	if missing, err := t.unloaded(at.Parent); err != nil {
		return err
	} else if !missing {
		return diverged("inode %d is not in directory %d", ino, at.Parent)
	}
	return nil
}

// patchCopy keeps copies right, which always has all conflict copies.
func (t *tx) patchCopy(ino uint64, c *metalog.Change) error {
	r, err := t.row(sCopyByIno, 2, int64(ino))
	if err != nil || r == nil {
		return err
	}
	origin, err := num(r[0])
	if err != nil {
		return err
	}
	ver, err := num(r[1])
	if err != nil {
		return err
	}
	if !c.Removed && c.Ver == ver {
		return nil
	}
	if err := t.exec(sCopyDel, int64(origin), int64(ver)); err != nil || c.Removed {
		return err
	}
	return t.putCopy(origin, c.Ver, ino)
}

// Base takes the parts of a checkpoint that have to be complete.
type Base struct{ t *tx }

// Root adds the top folder, which is not optional. Its entries are not loaded.
func (b *Base) Root(n *metalog.Inode) error {
	if n.Ino != metalog.RootIno || n.Type != metalog.TypeDir || n.Parent != 0 || n.Name != "" {
		return diverged("inode %d is not the top directory", n.Ino)
	}
	if err := b.t.put(n, nil, loading); err != nil {
		return err
	}
	return b.t.putDir(n.Ino, dirUnloaded, 0)
}

// Copy says that inode ino is the conflict copy with this origin and version.
func (b *Base) Copy(origin, ver, ino uint64) error { return b.t.putCopy(origin, ver, ino) }

// Alias adds an alias.
func (b *Base) Alias(ino, to uint64) error { return b.t.PutAlias(ino, to) }

// Pack adds a pack.
func (b *Base) Pack(p *metalog.PackInfo) error { return b.t.PutPack(p) }

// Remap adds a remap of a chunk of the pack from. The packs come first, or the
// dedup index lacks the chunk.
func (b *Base) Remap(from pack.ID, to pack.Ref) error { return b.t.PutRemap(from, to) }

// Floor sets the floor of a stream.
func (b *Base) Floor(stream metalog.ID, n uint64) error { return b.t.SetFloor(stream, n) }

// Txn adds a transaction the state remembers.
func (b *Base) Txn(id metalog.TxnID, seq uint64) error { return b.t.PutTxn(id, seq) }

// Replace puts a checkpoint in the place of all that is stored, in one
// transaction. fn adds what must be complete: the top folder and all conflict
// copies, aliases, packs, remaps, floors and transactions. No folder is loaded
// then; add them with Fill. The dedup index starts from empty.
//
// It returns metalog.ErrDiverged if the checkpoint contradicts itself.
func (d *DB) Replace(ctx context.Context, pos metalog.Position, fn func(*Base) error) error {
	return d.update(ctx, func(t *tx) error {
		for _, table := range []string{"entries", "contents", "copies", "aliases", "dirs", "patches", "packs", "remaps", "streams", "txns", "chunks"} {
			if err := t.ctx.Err(); err != nil {
				return err
			}
			if err := t.conn.run("DELETE FROM " + table); err != nil {
				return err
			}
		}
		partial := true
		t.partial = &partial
		err := fn(&Base{t})
		if err == nil {
			if t.dirs[metalog.RootIno] == nil {
				return diverged("a checkpoint without the top directory")
			}
			if err = t.setMeta(metaReindex, nil); err == nil {
				err = t.setNumber(metaBase, pos.Seq)
			}
			if err == nil {
				err = t.setNumber(metaPartial, 1)
			}
		}
		if err == nil {
			err = t.SetPosition(pos)
		}
		if err == nil {
			err = t.flush()
		}
		if isConstraint(err) { // there was nothing else it could contradict
			return diverged("checkpoint %d: %v", pos.Seq, err)
		}
		return err
	})
}

// Part is a part of a checkpoint.
type Part struct {
	// Inodes come with their content, as the checkpoint has them.
	Inodes []*metalog.Inode
	// Absent are numbers that the checkpoint has no inode for.
	Absent []uint64
	// Folders are those of which all entries were given, in Inodes or before.
	Folders []uint64
}

// Missing is an inode that Fill needs.
type Missing struct {
	Ino uint64
	// At is where the checkpoint has it, or the zero Place if that is not known.
	At metalog.Place
}

// Fill loads parts of the checkpoint of segment seq, which must be the one of
// Replace or a newer one, but not newer than the Position. It brings them up to
// date with the changes since, and skips what is known already or gone. So it can
// be called with any part at any time, also while segments are applied, and a
// large folder can come in several calls.
//
// Folders are loaded from then on, unless something else is needed first: inodes
// that have moved there, or the folder itself. These are returned. Call Fill
// again with them, in Inodes or Absent, and with the same Folders. Fill does the
// same for a folder that is loaded, but got an inode that is not.
//
// It returns metalog.ErrDiverged if the part contradicts what is known. As that could
// also come from a damaged row, it runs Check first, and returns ErrDamaged if that
// finds something.
func (d *DB) Fill(ctx context.Context, seq uint64, part Part) ([]Missing, error) {
	var missing []Missing
	err := d.update(ctx, func(t *tx) error {
		pos, err := t.Position()
		if err != nil {
			return err
		}
		base, err := t.metaNumber(metaBase)
		if err != nil {
			return err
		}
		if seq < base || seq > pos.Seq {
			return fmt.Errorf("nsdb: checkpoint %d cannot be used between %d and %d", seq, base, pos.Seq)
		}
		for rest := part.Inodes; len(rest) > 0; {
			n := 1
			for n < len(rest) && rest[n].Parent == rest[0].Parent {
				n++
			}
			if err := t.fillInodes(rest[:n], seq); err != nil {
				return err
			}
			rest = rest[n:]
		}
		for _, ino := range part.Absent {
			if err := t.fillAbsent(ino); err != nil {
				return err
			}
		}
		missing = nil
		for _, dir := range part.Folders {
			more, err := t.fillFolder(dir, seq)
			if err != nil {
				return err
			}
			missing = append(missing, more...)
		}
		if err := stillMissing(missing, part); err != nil {
			return err
		}
		return t.flush()
	})
	if errors.Is(err, metalog.ErrDiverged) && !errors.Is(err, ErrDamaged) {
		if cerr := d.awaitCheck(ctx, anew); cerr != nil {
			err = cerr
		}
	}
	if err != nil {
		return nil, err
	}
	return missing, nil
}

// stillMissing returns ErrDamaged if something is missing that part had. Or else the
// caller would load it again and again.
func stillMissing(missing []Missing, part Part) error {
	if len(missing) == 0 {
		return nil
	}
	had := map[uint64]bool{}
	for _, n := range part.Inodes {
		had[n.Ino] = true
	}
	for _, ino := range part.Absent {
		had[ino] = true
	}
	for _, m := range missing {
		if had[m.Ino] {
			return damaged("inode %d was loaded and is still not known", m.Ino)
		}
	}
	return nil
}

// isOpen reports whether ino may exist without being loaded. r is its row, and state
// is that in dirs, if it is open.
func (t *tx) isOpen(ino uint64, r *row) (open bool, state uint64, err error) {
	if r != nil && r.known() {
		return false, 0, nil
	}
	partial, err := t.isPartial()
	if err == nil && r != nil && !partial {
		err = damaged("inode %d is not known, but everything is loaded", ino)
	}
	if err != nil || !partial {
		return false, 0, err
	}
	state, _, err = t.dir(ino)
	return state != dirRemoved, state, err
}

// fillInodes adds inodes that are in the same folder. Of most files in a large one
// nothing is known, and to find that out for each takes longer than to add it. So it
// asks for all of them at once, and leaves the others to fillInode.
func (t *tx) fillInodes(ns []*metalog.Inode, seq uint64) error {
	known, err := t.knownAmong(ns)
	if err != nil {
		return err
	}
	for _, n := range ns {
		if known != nil && n.Type != metalog.TypeDir && n.Origin == 0 && !known.inos[n.Ino] && !known.names[n.Name] {
			if added, err := t.addFile(n); err != nil {
				return err
			} else if added {
				continue
			}
		}
		if err := t.fillInode(n, seq); err != nil {
			return err
		}
	}
	return nil
}

type known struct {
	names map[string]bool
	inos  map[uint64]bool // those in dirs, which also has removed files
}

// knownAmong returns what is known of inodes of the same folder, or nil if each is to
// be looked at alone. It does not find inodes that are now in another folder.
func (t *tx) knownAmong(ns []*metalog.Inode) (*known, error) {
	if len(ns) < dirsAtOnce/5 {
		return nil, nil
	}
	if missing, err := t.unloaded(ns[0].Parent); err != nil || !missing {
		return nil, err
	}
	first, last := ns[0].Name, ns[0].Name
	for _, n := range ns {
		if n.Ino == n.Parent { // then the folder is known from there on
			return nil, nil
		}
		first, last = min(first, n.Name), max(last, n.Name)
	}
	k := &known{names: map[string]bool{}, inos: map[uint64]bool{}}
	// There can be many more than are asked for if these are not neighbours.
	if err := t.each(sNames, 1, func(c []driver.Value) error {
		name, _ := c[0].([]byte)
		k.names[string(name)] = true
		return nil
	}, int64(ns[0].Parent), []byte(first), []byte(last), int64(len(ns)+1)); err != nil {
		return nil, err
	}
	if len(k.names) > len(ns) {
		return nil, nil
	}
	args := make([]driver.Value, dirsAtOnce)
	for some := range slices.Chunk(ns, dirsAtOnce) {
		for i := range args {
			args[i] = int64(some[min(i, len(some)-1)].Ino)
		}
		if err := t.each(sDirsAmong, 1, func(c []driver.Value) error {
			ino, err := num(c[0])
			k.inos[ino] = true
			return err
		}, args...); err != nil {
			return nil, err
		}
	}
	return k, nil
}

// addFile adds a file or symlink of the checkpoint of which nothing is known. If that
// is not so, the entry collides with another one. It is written first, so that nothing
// has changed then.
func (t *tx) addFile(n *metalog.Inode) (bool, error) {
	r := rowOf(n)
	data := []byte(n.Target)
	if n.Type == metalog.TypeFile {
		var err error
		if data, err = metalog.AppendContent(nil, &n.Content); err != nil {
			return false, err
		}
	}
	if r.ext = len(data) > maxInline; !r.ext {
		r.data = data
	}
	err := t.exec(sEntryAdd, int64(r.Parent), []byte(r.Name), int64(r.Ino), r.encode())
	if isConstraint(err) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	t.last.ino, t.last.row = r.Ino, &r
	if r.ext {
		if err := t.putData(&r, nil, data); err != nil {
			return false, err
		}
	}
	return true, t.indexContent(&n.Content, nil)
}

func (t *tx) fillInode(n *metalog.Inode, seq uint64) error {
	r, err := t.stored(n.Ino)
	if err != nil {
		return err
	}
	open, state, err := t.isOpen(n.Ino, r)
	if err != nil || !open {
		return err
	}
	now := *n
	if r != nil {
		p, err := t.patch(r)
		if err != nil {
			return err
		}
		if at := p.PlaceAt(seq); at != (metalog.Place{Parent: n.Parent, Name: n.Name}) {
			return diverged("inode %d is at %d/%q in checkpoint %d, but was at %+v", n.Ino, n.Parent, n.Name, seq, at)
		}
		if err := p.Apply(&now); err != nil {
			return err
		}
		if err := t.exec(sPatchDel, int64(n.Ino)); err != nil {
			return err
		}
	} else if err := t.fits(n.Ino, metalog.Place{Parent: n.Parent, Name: n.Name}); err != nil {
		return err
	}
	if now.Origin != 0 {
		if ino, err := t.CopyOf(now.Origin, now.Ver); err != nil {
			return err
		} else if ino != now.Ino {
			return diverged("inode %d is not among the copies of %d", now.Ino, now.Origin)
		}
	}
	if err := t.put(&now, r, loading); err != nil {
		return err
	}
	if n.Type != metalog.TypeDir {
		if state != dirNone {
			return diverged("inode %d has entries and is not a directory", n.Ino)
		}
		return nil
	}
	if state == dirNone {
		return t.putDir(n.Ino, dirUnloaded, 0)
	}
	return nil
}

func (t *tx) fillAbsent(ino uint64) error {
	r, err := t.stored(ino)
	if err != nil {
		return err
	}
	open, state, err := t.isOpen(ino, r)
	if err != nil || !open {
		return err
	}
	if r != nil || state != dirNone {
		return diverged("inode %d has changes but is not in the checkpoint", ino)
	}
	return t.putDir(ino, dirRemoved, 0)
}

func (t *tx) fillFolder(dir, seq uint64) ([]Missing, error) {
	r, err := t.stored(dir)
	if err != nil {
		return nil, err
	}
	if open, _, err := t.isOpen(dir, r); err != nil {
		return nil, err
	} else if open {
		m := Missing{Ino: dir}
		if r != nil {
			p, err := t.patch(r)
			if err != nil {
				return nil, err
			}
			m.At = p.PlaceAt(seq)
		}
		return []Missing{m}, nil
	}
	if r == nil || r.Type != metalog.TypeDir {
		return nil, nil
	}
	var missing []Missing
	if err := t.each(sListUnknown, 1, func(c []driver.Value) error {
		ino, err := num(c[0])
		if err != nil {
			return err
		}
		e, err := t.entry(ino)
		if err != nil {
			return err
		}
		if e == nil {
			return damaged("inode %d has a name only", ino)
		}
		p, err := t.patch(e)
		if err != nil {
			return err
		}
		missing = append(missing, Missing{Ino: ino, At: p.PlaceAt(seq)})
		return nil
	}, int64(dir)); err != nil || len(missing) > 0 {
		return missing, err
	}
	state, seqChanged, err := t.dir(dir)
	if err != nil || state == dirLoaded {
		return nil, err
	}
	if state != dirUnloaded {
		return nil, damaged("directory %d has state %d", dir, state)
	}
	return nil, t.putDir(dir, dirLoaded, seqChanged)
}

// Rebase says that from now on Fill is only called with checkpoints of segment
// seq or later. So the database forgets the changes to unloaded inodes, and which
// ones were removed, as far as that checkpoint has them. A checkpoint must have
// dropped the folders marked as removed before that.
func (d *DB) Rebase(ctx context.Context, seq uint64) error {
	return d.update(ctx, func(t *tx) error {
		pos, err := t.Position()
		if err != nil {
			return err
		}
		base, err := t.metaNumber(metaBase)
		if err != nil {
			return err
		}
		if seq < base || seq > pos.Seq {
			return fmt.Errorf("nsdb: checkpoint %d cannot be used between %d and %d", seq, base, pos.Seq)
		}
		var done []uint64
		if err := t.each(sAllPatches, 1, func(c []driver.Value) error {
			ino, err := num(c[0])
			if err != nil {
				return err
			}
			r, err := t.entry(ino)
			if err != nil {
				return err
			}
			if r == nil || r.known() {
				return damaged("inode %d has changes, but is not an unknown one", ino)
			}
			p, err := t.patch(r)
			if err == nil && p.Seq <= seq {
				done = append(done, ino)
			}
			return err
		}); err != nil {
			return err
		}
		// The name stays, as the folder may be loaded and need it.
		for _, ino := range done {
			if err := t.putPatch(ino, &metalog.Patch{}); err != nil {
				return err
			}
		}
		if err := t.exec(sDirsForget, int64(seq)); err != nil {
			return err
		}
		return t.setNumber(metaBase, seq)
	})
}
