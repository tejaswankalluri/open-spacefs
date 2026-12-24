package metalog

import (
	"testing"

	"github.com/tejaswankalluri/open-spacefs/internal/pack"
)

// TestDigest: the order of adding does not matter, everything else does.
func TestDigest(t *testing.T) {
	n := Inode{Ino: 5, Parent: 1, Name: "f", Type: TypeFile, Mode: 0o644, Mtime: 7, Ver: 8, Origin: 9}
	c := Content{Size: 1, Chunks: []Chunk{{Kind: ChunkInline, Len: 1, Data: []byte("x"), Hash: pack.Sum([]byte("x"))}}}
	inode := func(change func(*Inode)) func(*Digest) {
		n := n
		change(&n)
		return func(d *Digest) { check(t, d.Inode(&n, &c)) }
	}
	id, other := ID{1}, ID{2}
	ref := pack.Ref{Pack: pack.ID{2}, Hash: pack.Hash{3}, Off: 4, StoredLen: 5, Len: 6}
	far := ref
	far.Off++
	parts := []func(*Digest){
		inode(func(*Inode) {}),
		inode(func(n *Inode) { n.Ino++ }),
		inode(func(n *Inode) { n.Parent++ }),
		inode(func(n *Inode) { n.Name = "g" }),
		inode(func(n *Inode) { n.Mode++ }),
		inode(func(n *Inode) { n.Mtime++ }),
		inode(func(n *Inode) { n.Ver++ }),
		inode(func(n *Inode) { n.Origin++ }),
		func(d *Digest) { check(t, d.Inode(&n, &Content{})) },
		func(d *Digest) {
			check(t, d.Inode(&Inode{Ino: 5, Parent: 1, Name: "f", Type: TypeSymlink, Target: "a"}, nil))
		},
		func(d *Digest) {
			check(t, d.Inode(&Inode{Ino: 5, Parent: 1, Name: "f", Type: TypeSymlink, Target: "b"}, nil))
		},
		func(d *Digest) { d.Alias(1, 2) },
		func(d *Digest) { d.Alias(2, 1) },
		func(d *Digest) { d.Pack(&PackInfo{ID: pack.ID{1}, Size: 1, Kind: pack.KindData, State: PackLive}) },
		func(d *Digest) { d.Pack(&PackInfo{ID: pack.ID{1}, Size: 1, Kind: pack.KindData, State: PackRetiring}) },
		func(d *Digest) { d.Remap(pack.ID{1}, ref) },
		func(d *Digest) { d.Remap(pack.ID{1}, far) },
		func(d *Digest) { d.Floor(id, 1) },
		func(d *Digest) { d.Floor(other, 1) },
		func(d *Digest) { d.Txn(TxnID{id, 1}, 1) },
		func(d *Digest) { d.Txn(TxnID{id, 1}, 2) },
		func(d *Digest) { d.Position(Position{id, 1, other}) },
	}
	var up, down Digest
	seen := map[Digest]int{{}: -1}
	for i, add := range parts {
		var d Digest
		add(&d)
		if j, ok := seen[d]; ok {
			t.Errorf("parts %d and %d are the same", i, j)
		}
		seen[d] = i
		add(&up)
		parts[len(parts)-1-i](&down)
	}
	if up.Sum() != down.Sum() {
		t.Error("the order matters")
	}
	parts[0](&down)
	if up.Sum() == down.Sum() {
		t.Error("something added twice is not seen")
	}
	var none Digest
	none.Floor(id, 0)
	if none != (Digest{}) {
		t.Error("floor 0 is not the same as none")
	}
	// The size in an inode without content does not matter: the content has it.
	var a, b Digest
	bare := n
	bare.Content = Content{Size: 1}
	check(t, a.Inode(&n, &c))
	check(t, b.Inode(&bare, &c))
	if a != b {
		t.Error("Content of the inode counts")
	}
}
