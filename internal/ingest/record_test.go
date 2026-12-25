package ingest

import (
	"bytes"
	"encoding/hex"
	"errors"
	"flag"
	"fmt"
	"math/rand/v2"
	"os"
	"reflect"
	"strings"
	"testing"

	"github.com/tejaswankalluri/open-spacefs/internal/metalog"
	"github.com/tejaswankalluri/open-spacefs/internal/pack"
)

var update = flag.Bool("update", false, "write the golden file")

type sample struct {
	name   string
	b      []byte
	want   any
	decode func([]byte) (any, error)
}

func dec[T any](fn func([]byte) (T, error)) func([]byte) (any, error) {
	return func(b []byte) (any, error) { return fn(b) }
}

func samples(t testing.TB) []sample {
	mode, mtime := uint32(0o640), int64(-5)
	id := metalog.ID{1, 2, 3}
	p := pack.ID{9, 8, 7}
	ref := pack.Ref{Hash: pack.Sum([]byte("x")), Pack: p, Off: pack.HeaderSize, StoredLen: 700, Len: 700}
	c := metalog.NewContent(metalog.PackedChunk(ref), metalog.InlineChunk([]byte("inline")))
	n := info{
		id: 77, typ: metalog.TypeFile, parent: 1, name: "a.txt", parentName: "docs", mode: 0o644, mtime: 123456789,
		size: c.Size, logIno: 78, ver: 5, inLog: true, hasContent: true, content: c,
	}
	bare := info{id: 6, typ: metalog.TypeDir, parent: 1, name: "d", logIno: 6}
	create := createRec{id: 300, typ: metalog.TypeSymlink, parent: 1, name: "l", parentName: "top", mode: 0o777, mtime: 9, target: "to"}
	attr := attrRec{id: 300, mode: &mode, mtime: &mtime}
	rename := renameRec{id: 300, from: metalog.Place{Parent: 4, Name: "l"}, parent: 2, name: "m", parentName: "docs", replaced: 77}
	remove := removeRec{id: 300, from: metalog.Place{Parent: 2, Name: "m"}}
	intent := intentRec{id: metalog.TxnID{Stream: id, N: 12}, covers: []uint64{3, 9, 200}, ops: []metalog.Op{
		&metalog.Create{Inode: metalog.Inode{Ino: 300, Parent: 1, Name: "f", Type: metalog.TypeFile, Mode: 0o600, Mtime: 4, Ver: 8, Content: c}, ParentName: "top"},
		&metalog.Write{Ino: 300, Base: 8, Ver: 9, Mtime: 5, Content: c, Parent: 1, Name: "f", ParentName: "top", Mode: 0o600},
		&metalog.SetAttr{Ino: 300, Seen: 9, Mode: &mode},
		&metalog.SetAttr{Ino: 300, Seen: 9, SeenInLog: true, Mtime: &mtime},
		&metalog.Rename{Ino: 300, Seen: 9, SeenInLog: true, Parent: 2, Name: "g", ParentName: "docs", Replace: 77, ReplaceSeen: 5},
		&metalog.Remove{Ino: 300, Seen: 9},
		&metalog.AddPack{Pack: p, Size: 1000, Kind: pack.KindData},
	}}
	done := doneRec{live: []uint64{1, 2, 500}, moved: []movedIno{{300, 301}}, bases: []info{n, bare}}
	enc := func(b []byte, err error) []byte { check(t, err); return b }
	return []sample{
		{"stream", encodeStream(id), id, dec(decodeStream)},
		{"base", enc(encodeBase(&n)), n, dec(decodeBase)},
		{"create", create.encode(), create, dec(decodeCreate)},
		{"setattr", attr.encode(), attr, dec(decodeAttr)},
		{"rename", rename.encode(), rename, dec(decodeRename)},
		{"remove", remove.encode(), remove, dec(decodeRemove)},
		{"intent", enc(intent.encode()), intent, dec(decodeIntent)},
		{"done", enc(done.encode()), done, dec(decodeDone)},
	}
}

// TestGolden pins the format of the WAL payloads: a new build must read what an
// old one left there. To change it, raise recVersion and keep the old decoder.
func TestGolden(t *testing.T) {
	var out strings.Builder
	h := dataHeader(recData, 77, 123, 4096)
	fmt.Fprintf(&out, "data header type %d file %x offset %d\n", h.Type, h.File, h.Offset)
	if id, mtime := parseDataHeader(h); id != 77 || mtime != 123 {
		t.Fatal(id, mtime)
	}
	fmt.Fprintln(&out, "types", recStream, recBase, recData, recTruncate, recCreate, recAttr, recRename, recRemove, recIntent, recDone)
	for _, s := range samples(t) {
		fmt.Fprintf(&out, "%s %s\n", s.name, hex.EncodeToString(s.b))
		got, err := s.decode(s.b)
		check(t, err)
		if !reflect.DeepEqual(got, s.want) {
			t.Errorf("%s: got  %+v\nwant %+v", s.name, got, s.want)
		}
	}
	const file = "testdata/records-v1.golden"
	if *update {
		check(t, os.MkdirAll("testdata", 0o755))
		check(t, os.WriteFile(file, []byte(out.String()), 0o644))
	}
	want, err := os.ReadFile(file)
	check(t, err)
	if out.String() != string(want) {
		t.Fatalf("the format changed:\n%s", out.String())
	}
}

// TestDecodeDamaged feeds the decoders with broken payloads. They must refuse
// them, or accept only something that they would encode in the same way.
func TestDecodeDamaged(t *testing.T) {
	r := rand.New(rand.NewPCG(1, 1))
	for _, s := range samples(t) {
		for n := range s.b {
			if _, err := s.decode(s.b[:n]); !errors.Is(err, errRecord) {
				t.Errorf("%s cut to %d bytes: %v", s.name, n, err)
			}
		}
		if _, err := s.decode(append(bytes.Clone(s.b), 0)); !errors.Is(err, errRecord) {
			t.Errorf("%s with a byte too many: %v", s.name, err)
		}
		b := bytes.Clone(s.b)
		b[0] = 2
		if _, err := s.decode(b); !errors.Is(err, errRecord) {
			t.Errorf("%s of version 2: %v", s.name, err)
		}
		for range 3000 {
			b := bytes.Clone(s.b)
			for range 1 + r.IntN(3) {
				b[r.IntN(len(b))] = byte(r.Uint32())
			}
			_, _ = s.decode(b) // must not panic or take much memory
		}
	}
}
