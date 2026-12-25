package ingest

import (
	"bytes"
	"encoding/hex"
	"errors"
	"fmt"
	"math/rand/v2"
	"os"
	"reflect"
	"strings"
	"testing"

	"github.com/tejaswankalluri/open-spacefs/internal/metalog"
	"github.com/tejaswankalluri/open-spacefs/internal/pack"
	"github.com/tejaswankalluri/open-spacefs/internal/wal"
)

type sample struct {
	name   string
	h      wal.Header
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
	intent := intentRec{wal: 0xA1B2C3D4E5F60718, id: metalog.TxnID{Stream: id, N: 12}, credit: 1234567890123, covers: []uint64{3, 9, 200}, ops: []metalog.Op{
		&metalog.Create{Inode: metalog.Inode{Ino: 300, Parent: 1, Name: "f", Type: metalog.TypeFile, Mode: 0o600, Mtime: 4, Ver: 8, Content: c}, ParentName: "top"},
		&metalog.Write{Ino: 300, Base: 8, Ver: 9, Mtime: 5, Content: c, Parent: 1, Name: "f", ParentName: "top", Mode: 0o600},
		&metalog.SetAttr{Ino: 300, Seen: 9, Mode: &mode},
		&metalog.SetAttr{Ino: 300, Seen: 9, SeenInLog: true, Mtime: &mtime},
		&metalog.Rename{Ino: 300, Seen: 9, SeenInLog: true, Parent: 2, Name: "g", ParentName: "docs", Replace: 77, ReplaceSeen: 5},
		&metalog.Remove{Ino: 300, Seen: 9},
		&metalog.AddPack{Pack: p, Size: 1000, Kind: pack.KindData},
	}}
	done := doneRec{wal: 0xA1B2C3D4E5F60718, credit: 1234567890123, sent: 400, live: []uint64{1, 2, 500}, late: []uint64{2}, moved: []movedIno{{300, 301, 0}, {301, 302, 77}}}
	enc := func(b []byte, err error) []byte { check(t, err); return b }
	return []sample{
		{"stream", wal.Header{Type: recStream}, encodeStream(id), id, dec(decodeStream)},
		{"base", recHeader(recBase, 77, 0), enc(encodeBase(&n)), n, dec(decodeBase)},
		{"base-without-content", recHeader(recBase, 6, 0), enc(encodeBase(&bare)), bare, dec(decodeBase)},
		{"data", dataHeader(recData, 77, 123, 4096), []byte("\x01some bytes"), nil, nil},
		{"truncate", dataHeader(recTruncate, 77, -5, 1<<40), []byte{recVersion}, nil, nil},
		{"create", recHeader(recCreate, 300, 0), create.encode(), create, dec(decodeCreate)},
		{"setattr", recHeader(recAttr, 300, 0), attr.encode(), attr, dec(decodeAttr)},
		{"rename", recHeader(recRename, 300, 77), rename.encode(), rename, dec(decodeRename)},
		{"remove", recHeader(recRemove, 300, 0), remove.encode(), remove, dec(decodeRemove)},
		{"intent", wal.Header{Type: recIntent}, enc(intent.encode()), intent, dec(decodeIntent)},
		{"done", wal.Header{Type: recDone}, done.encode(), done, dec(decodeDone)},
		{"next", recHeader(recNext, 77, 0), enc(encodeBase(&n)), n, dec(decodeBase)},
		{"lost", recHeader(recLost, 77, 0), []byte{recVersion}, nil, nil},
	}
}

// TestGolden pins the format of the WAL payloads: a new build must read what an
// old one left there. The file is made by testdata/records_v1.py, which knows only
// the package doc.
func TestGolden(t *testing.T) {
	file, err := os.ReadFile("testdata/records_v1.golden")
	check(t, err)
	lines := strings.Split(strings.TrimSpace(string(file)), "\n")
	all := samples(t)
	if len(lines) != len(all) {
		t.Fatalf("%d lines for %d records", len(lines), len(all))
	}
	for i, s := range all {
		got := fmt.Sprintf("%s %d %x %d %x", s.name, s.h.Type, s.h.File, s.h.Offset, s.b)
		if got != lines[i] {
			t.Errorf("encoded:\n%s\nwant:\n%s", got, lines[i])
		}
		f := strings.Fields(lines[i])
		b, err := hex.DecodeString(f[4])
		check(t, err)
		if s.decode == nil {
			check(t, dataVersion(b))
			continue
		}
		v, err := s.decode(b)
		check(t, err)
		if !reflect.DeepEqual(v, s.want) {
			t.Errorf("%s: got  %+v\nwant %+v", s.name, v, s.want)
		}
	}
	if id, mtime := parseDataHeader(dataHeader(recTruncate, 77, -5, 1)); id != 77 || mtime != -5 {
		t.Error(id, mtime)
	}
}

// TestDecodeDamaged feeds the decoders with broken payloads. They must refuse
// them, or accept only something that they would encode in the same way.
func TestDecodeDamaged(t *testing.T) {
	r := rand.New(rand.NewPCG(1, 1))
	for _, s := range samples(t) {
		if s.decode == nil {
			continue
		}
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
