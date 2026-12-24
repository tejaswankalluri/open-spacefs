package metalog

import (
	"crypto/sha256"
	"encoding/binary"
	"math/bits"

	"github.com/tejaswankalluri/open-spacefs/internal/pack"
)

// Digest sums up what a State holds, however it stores it. Add everything once,
// in any order: each inode, alias, pack, remap, stream and transaction, and the
// position. States at the same position of the same log have the same sum.
// Indexes, such as the entries of a directory, are not part of it: they follow
// from the inodes and have to be checked on their own. The value is for tests and
// self-checks and may change between builds, so do not store it.
type Digest struct{ sum [4]uint64 }

// Sum returns the digest of all that was added.
func (d *Digest) Sum() (s [sha256.Size]byte) {
	for i, w := range d.sum {
		binary.BigEndian.PutUint64(s[8*i:], w)
	}
	return s
}

// add hashes one thing. The hashes are added up, so order does not matter, but
// something that is there twice does.
func (d *Digest) add(tag byte, fields ...any) {
	h := sha256.New()
	h.Write([]byte{tag})
	for _, f := range fields {
		switch f := f.(type) {
		case string:
			_ = binary.Write(h, binary.LittleEndian, uint64(len(f)))
			h.Write([]byte(f))
		case []byte:
			_ = binary.Write(h, binary.LittleEndian, uint64(len(f)))
			h.Write(f)
		default: // integers and arrays of fixed size
			if err := binary.Write(h, binary.LittleEndian, f); err != nil {
				panic(err)
			}
		}
	}
	s := h.Sum(nil)
	var carry uint64
	for i := 3; i >= 0; i-- {
		d.sum[i], carry = bits.Add64(d.sum[i], binary.BigEndian.Uint64(s[8*i:]), carry)
	}
}

// Position adds how far the state is.
func (d *Digest) Position(p Position) { d.add(1, p.LogID, p.Seq, p.Nonce) }

// Inode adds an inode. n.Content is ignored, as a View does not fill it; c is
// the content of a file and nil for anything else.
func (d *Digest) Inode(n *Inode, c *Content) error {
	var content []byte
	if c != nil {
		var err error
		if content, err = AppendContent(nil, c); err != nil {
			return err
		}
	}
	d.add(2, n.Ino, n.Parent, n.Name, n.Type, n.Mode, n.Mtime, n.Ver, n.Origin, n.Target, content)
	return nil
}

// Alias adds an alias.
func (d *Digest) Alias(ino, to uint64) { d.add(3, ino, to) }

// Pack adds a pack.
func (d *Digest) Pack(p *PackInfo) { d.add(4, p.ID, p.Size, p.Kind, p.State) }

// Remap adds a remap of the chunk to.Hash of pack from.
func (d *Digest) Remap(from pack.ID, to pack.Ref) {
	d.add(5, from, to.Hash, to.Pack, to.Off, to.StoredLen, to.Len, to.Codec, to.Cipher)
}

// Floor adds the floor of a stream, unless it is 0.
func (d *Digest) Floor(stream ID, n uint64) {
	if n > 0 {
		d.add(6, stream, n)
	}
}

// Txn adds a transaction the state remembers.
func (d *Digest) Txn(id TxnID, seq uint64) { d.add(7, id.Stream, id.N, seq) }
