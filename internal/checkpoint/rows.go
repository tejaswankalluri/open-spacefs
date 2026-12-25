package checkpoint

import (
	"bytes"
	"cmp"
	"encoding/binary"
	"errors"
	"slices"
	"strings"

	"github.com/tejaswankalluri/open-spacefs/internal/metalog"
	"github.com/tejaswankalluri/open-spacefs/internal/pack"
)

// Keys are big-endian, so that they sort by number.

func inoKey(ino uint64) string { return string(binary.BigEndian.AppendUint64(nil, ino)) }

func pairKey(a, b uint64) string {
	return string(binary.BigEndian.AppendUint64(binary.BigEndian.AppendUint64(nil, a), b))
}

func entryKey(p metalog.Place) string { return inoKey(p.Parent) + p.Name }

func partKey(parent, ino uint64, part int) string {
	return pairKey(parent, ino) + string(binary.BigEndian.AppendUint16(nil, uint16(part)))
}

func keyNum(k string) uint64 { return binary.BigEndian.Uint64([]byte(k[:8])) }

// inodeKeys returns the range of keys that begin with ino.
func inodeKeys(ino uint64) (lo, hi string) { return inoKey(ino), inoKey(ino + 1) }

const maxNumber = 1<<63 - 1

// valueErr turns an error of metalog about stored bytes into one of this package.
func valueErr(err error) error {
	if errors.Is(err, metalog.ErrUnsupported) {
		return unsupported("%v", err)
	}
	return corrupt("%v", err)
}

// entry is a row of tEntries.
type entry struct {
	// Inode has only the size of the content.
	metalog.Inode
	enc []byte // the encoded content, nil if it is long
	// Of a long content:
	extLen int
	extSum [32]byte
}

func (e *entry) place() metalog.Place { return metalog.Place{Parent: e.Parent, Name: e.Name} }

// parts is how many rows of tContents the content takes.
func (e *entry) parts() int { return (e.extLen + partSize - 1) / partSize }

// setContent stores an encoded content of the given size.
func (e *entry) setContent(size int64, enc []byte) {
	e.Content = metalog.Content{Size: size}
	e.enc, e.extLen, e.extSum = enc, 0, [32]byte{}
	if len(enc) > maxShort {
		e.enc, e.extLen, e.extSum = nil, len(enc), pack.Sum(enc)
	}
}

const (
	hasOrigin = 1 << iota
	isLong
)

// encode returns the value of the row.
//
//	u64 inode | u8 type | uvarint mode | u64 mtime |
//	file: u64 version | u8 flags | [u64 origin] | uvarint size |
//	      content, or if it is long: uvarint length | SHA-256
//	symlink: target
func (e *entry) encode() []byte {
	le := binary.LittleEndian
	b := le.AppendUint64(make([]byte, 0, 48+len(e.enc)+len(e.Target)), e.Ino)
	b = append(b, byte(e.Type))
	b = binary.AppendUvarint(b, uint64(e.Mode))
	b = le.AppendUint64(b, uint64(e.Mtime))
	switch e.Type {
	case metalog.TypeSymlink:
		b = append(b, e.Target...)
	case metalog.TypeFile:
		b = le.AppendUint64(b, e.Ver)
		var flags byte
		if e.Origin != 0 {
			flags |= hasOrigin
		}
		if e.extLen > 0 {
			flags |= isLong
		}
		b = append(b, flags)
		if e.Origin != 0 {
			b = le.AppendUint64(b, e.Origin)
		}
		b = binary.AppendUvarint(b, uint64(e.Content.Size))
		if e.extLen == 0 {
			return append(b, e.enc...)
		}
		b = binary.AppendUvarint(b, uint64(e.extLen))
		b = append(b, e.extSum[:]...)
	}
	return b
}

func decodeEntry(r row) (*entry, error) {
	if len(r.key) < 8 {
		return nil, corrupt("entry with a key of %d bytes", len(r.key))
	}
	d := decoder{b: r.val}
	e := &entry{}
	e.Parent, e.Name = keyNum(r.key), r.key[8:]
	e.Ino, e.Type, e.Mode, e.Mtime = d.u64(), metalog.FileType(d.byte()), uint32(min(d.uvarint(), 1<<32-1)), int64(d.u64())
	if d.err == nil && (e.Mode > metalog.MaxMode || e.Type < metalog.TypeFile || e.Type > metalog.TypeSymlink) {
		return nil, unsupported("inode %d has type %d and mode %o", e.Ino, e.Type, e.Mode)
	}
	if isTop := e.Ino == metalog.RootIno; d.err == nil && (e.Ino == 0 || e.Ino > maxNumber || isTop != (e.Parent == 0) || isTop != (e.Name == "") ||
		isTop && e.Type != metalog.TypeDir || !isTop && !goodName(e.Name)) {
		return nil, corrupt("inode %d at %d/%q", e.Ino, e.Parent, e.Name)
	}
	switch e.Type {
	case metalog.TypeSymlink:
		if n := len(d.b); d.err == nil && (n == 0 || n > metalog.MaxTarget || bytes.IndexByte(d.b, 0) >= 0) {
			d.fail("symlink target of %d bytes", n)
		}
		e.Target = string(d.b)
		d.b = nil
	case metalog.TypeFile:
		e.Ver = d.u64()
		flags := d.byte()
		if d.err == nil && flags&^(hasOrigin|isLong) != 0 {
			return nil, unsupported("flags %#x of inode %d", flags, e.Ino)
		}
		if flags&hasOrigin != 0 {
			if e.Origin = d.u64(); d.err == nil && (e.Origin <= metalog.RootIno || e.Origin > maxNumber) {
				d.fail("origin %d", e.Origin)
			}
		}
		if d.err == nil && (e.Ver == 0 || e.Ver > maxNumber) {
			d.fail("version %d", e.Ver)
		}
		e.Content.Size = d.length()
		if flags&isLong == 0 {
			e.enc, d.b = d.b, nil
			if d.err == nil && (len(e.enc) == 0 || len(e.enc) > maxShort) {
				d.fail("content of %d bytes in an entry", len(e.enc))
			}
			break
		}
		n := d.uvarint()
		copy(e.extSum[:], d.take(32))
		if d.err == nil && (n <= maxShort || n > maxContent) {
			d.fail("content of %d bytes on its own", n)
		}
		e.extLen = int(n)
	}
	if err := d.end(); err != nil {
		return nil, err
	}
	return e, nil
}

func goodName(s string) bool {
	return s != "" && s != "." && s != ".." && len(s) <= metalog.MaxName && !strings.ContainsAny(s, "/\x00")
}

// inode returns the inode with its content. enc is the encoded content if it is
// long.
func (e *entry) inode(enc []byte) (*metalog.Inode, error) {
	n := e.Inode
	if e.Type != metalog.TypeFile {
		return &n, nil
	}
	if e.extLen == 0 {
		enc = e.enc
	} else if len(enc) != e.extLen || pack.Sum(enc) != e.extSum {
		return nil, corrupt("content of inode %d", e.Ino)
	}
	c, err := metalog.DecodeContent(enc)
	if err != nil {
		return nil, valueErr(err)
	}
	if c.Size != e.Content.Size {
		return nil, corrupt("inode %d has size %d, its content %d", e.Ino, e.Content.Size, c.Size)
	}
	n.Content = c
	return &n, nil
}

// inlineBytes is how much payload a content carries itself.
func inlineBytes(c *metalog.Content) (n int64) {
	for i := range c.Chunks {
		if c.Chunks[i].Kind == metalog.ChunkInline {
			n += c.Chunks[i].Len
		}
	}
	return n
}

// decodePlace takes a row of tInos.
func decodePlace(r row) (ino uint64, p metalog.Place, err error) {
	if len(r.key) != 8 || len(r.val) < 8 {
		return 0, p, corrupt("place of an inode")
	}
	return keyNum(r.key), metalog.Place{Parent: keyNum(string(r.val[:8])), Name: string(r.val[8:])}, nil
}

func u64Val(n uint64) []byte { return binary.LittleEndian.AppendUint64(nil, n) }

func readU64Val(r row, keyLen int) (uint64, error) {
	if len(r.key) != keyLen || len(r.val) != 8 {
		return 0, corrupt("row with a key of %d and a value of %d bytes", len(r.key), len(r.val))
	}
	n := binary.LittleEndian.Uint64(r.val)
	if n == 0 || n > maxNumber {
		return 0, corrupt("number %d", n)
	}
	return n, nil
}

type copyKey struct{ origin, ver uint64 }

// txnRun says that the transactions first to last of a stream are in segment seq.
type txnRun struct{ first, last, seq uint64 }

// globals are the parts of a state that are always complete.
type globals struct {
	aliases map[uint64]uint64
	copies  map[copyKey]uint64
	packs   map[pack.ID]metalog.PackInfo
	remaps  map[pack.ID]map[pack.Hash]pack.Ref
	floors  map[metalog.ID]uint64
	txns    map[metalog.ID][]txnRun // sorted
	// inline are the files that carry payload themselves, and how much.
	inline map[uint64]uint64
}

var globalTables = []tableID{tAliases, tCopies, tPacks, tRemaps, tStreams, tTxns, tInline}

func newGlobals() *globals {
	return &globals{
		aliases: map[uint64]uint64{}, copies: map[copyKey]uint64{}, packs: map[pack.ID]metalog.PackInfo{},
		remaps: map[pack.ID]map[pack.Hash]pack.Ref{}, floors: map[metalog.ID]uint64{}, txns: map[metalog.ID][]txnRun{},
		inline: map[uint64]uint64{},
	}
}

// add takes a row of one of the global tables, in the order of their keys.
func (g *globals) add(table tableID, r row) error {
	switch table {
	case tAliases:
		to, err := readU64Val(r, 8)
		if err != nil {
			return err
		}
		g.aliases[keyNum(r.key)] = to
	case tCopies:
		ino, err := readU64Val(r, 16)
		if err != nil {
			return err
		}
		g.copies[copyKey{keyNum(r.key), keyNum(r.key[8:])}] = ino
	case tPacks:
		d := decoder{b: r.val}
		p := metalog.PackInfo{Size: d.length(), Kind: pack.Kind(d.byte()), State: metalog.PackState(d.byte())}
		if copy(p.ID[:], r.key); len(r.key) != 16 || p.ID.IsZero() || p.Size < 1 {
			d.fail("pack")
		}
		if err := d.end(); err != nil {
			return err
		}
		if p.Kind != pack.KindData && p.Kind != pack.KindMeta || p.State < metalog.PackLive || p.State > metalog.PackBarred {
			return unsupported("pack of %s and state %d", p.Kind, p.State)
		}
		g.packs[p.ID] = p
	case tRemaps:
		if len(r.key) != 48 {
			return corrupt("remap with a key of %d bytes", len(r.key))
		}
		d := decoder{b: r.val}
		to := d.ref(d.id())
		if err := d.end(); err != nil {
			return err
		}
		if string(to.Hash[:]) != r.key[16:] {
			return corrupt("remap to another chunk")
		}
		from := pack.ID([]byte(r.key[:16]))
		if g.remaps[from] == nil {
			g.remaps[from] = map[pack.Hash]pack.Ref{}
		}
		g.remaps[from][to.Hash] = to
	case tStreams:
		d := decoder{b: r.val}
		n := d.uvarint()
		if err := d.end(); err != nil || len(r.key) != 16 || n == 0 {
			return corrupt("floor of a stream")
		}
		g.floors[metalog.ID([]byte(r.key))] = n
	case tTxns:
		if len(r.key) != 24 {
			return corrupt("transactions with a key of %d bytes", len(r.key))
		}
		d := decoder{b: r.val}
		more, seq := d.uvarint(), d.uvarint()
		x := txnRun{last: keyNum(r.key[16:]), seq: seq}
		x.first = x.last - more
		stream := metalog.ID([]byte(r.key[:16]))
		had := g.txns[stream]
		// A segment holds at most MaxTxns, so nobody has to believe in more.
		if d.end() != nil || seq == 0 || more > x.last || more >= metalog.MaxTxns || len(had) > 0 && had[len(had)-1].last >= x.first {
			return corrupt("transactions up to %d of stream %s", x.last, stream)
		}
		g.txns[stream] = append(had, x)
	case tInline:
		d := decoder{b: r.val}
		n := d.uvarint()
		if err := d.end(); err != nil || len(r.key) != 8 || n == 0 {
			return corrupt("size of a payload")
		}
		g.inline[keyNum(r.key)] = n
	}
	return nil
}

func packKey(id pack.ID) string { return string(id[:]) }

// rows returns all rows of a table, sorted.
func (g *globals) rows(table tableID) []row {
	var out []row
	switch table {
	case tAliases:
		for ino, to := range g.aliases {
			out = append(out, row{inoKey(ino), u64Val(to)})
		}
	case tCopies:
		for k, ino := range g.copies {
			out = append(out, row{pairKey(k.origin, k.ver), u64Val(ino)})
		}
	case tPacks:
		for id, p := range g.packs {
			out = append(out, row{packKey(id), append(binary.AppendUvarint(nil, uint64(p.Size)), byte(p.Kind), byte(p.State))})
		}
	case tRemaps:
		for from, m := range g.remaps {
			for h, to := range m {
				out = append(out, row{packKey(from) + string(h[:]), appendRef(append([]byte(nil), to.Pack[:]...), to)})
			}
		}
	case tStreams:
		for id, n := range g.floors {
			out = append(out, row{string(id[:]), binary.AppendUvarint(nil, n)})
		}
	case tTxns:
		for id, runs := range g.txns {
			for _, x := range runs {
				k := string(id[:]) + inoKey(x.last)
				out = append(out, row{k, binary.AppendUvarint(binary.AppendUvarint(nil, x.last-x.first), x.seq)})
			}
		}
	case tInline:
		for ino, n := range g.inline {
			out = append(out, row{inoKey(ino), binary.AppendUvarint(nil, n)})
		}
	}
	slices.SortFunc(out, func(a, b row) int { return cmp.Compare(a.key, b.key) })
	return out
}

// txnSeq returns the segment of transaction n, or 0.
func txnSeq(runs []txnRun, n uint64) uint64 {
	i, _ := slices.BinarySearchFunc(runs, n, func(r txnRun, n uint64) int { return cmp.Compare(r.last, n) })
	if i < len(runs) && runs[i].first <= n {
		return runs[i].seq
	}
	return 0
}
