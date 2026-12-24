package wal

import (
	"bytes"
	"hash/crc32"
	"os"
	"path/filepath"
	"slices"
	"testing"
)

// TestGolden pins the on-disk format to files written by an independent encoder,
// testdata/gen_golden.py. If it fails, existing logs can no longer be read.
func TestGolden(t *testing.T) {
	const (
		dir   = "testdata/golden"
		logID = 0x1122334455667789
	)
	fileA := [16]byte{0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15}
	fileB := [16]byte(bytes.Repeat([]byte{0xff}, 16))

	// The encoders give the same bytes.
	frame := func(lsn, seq, synced uint64, h Header, payload string) []byte {
		b := make([]byte, frameHeaderSize)
		fh := frameHeader{
			lsn: lsn, seq: seq, synced: synced, length: uint32(len(payload)),
			payloadCRC: crc32.Checksum([]byte(payload), castagnoli), hdr: h, logID: logID,
		}
		fh.encode(b)
		return append(b, payload...)
	}
	rel := func(h segHeader, dead bool, mark relEntry) []byte {
		b := relInitial(h)
		if dead {
			copy(b[segHeaderSize:], relEntry{kind: relDead}.encode(h.id))
		}
		copy(b[relFirstMark:], mark.encode(h.id))
		return b
	}
	alpha := Header{Type: 1, File: fileA}
	bravo := Header{Type: 0xfffe, File: fileB, Offset: -5}
	charlie := Header{Type: 2, File: fileA, Offset: 1 << 40}
	h1 := segHeader{logID: logID, id: 1, first: 1, low: 1}
	h3 := segHeader{logID: logID, id: 3, first: 4, prevLast: 3, low: 1}
	h4 := segHeader{logID: logID, id: 4, first: 6, prevLast: 5, low: 1, absent: []idRange{{2, 1, 2}}}
	want := map[string][]byte{
		segName(1): slices.Concat(h1.encode(segMagic),
			frame(1, 1, 0, alpha, "alpha"), frame(2, 2, 1, bravo, "bravo bravo")),
		relName(1): rel(h1, false, relEntry{relMoved, 1, 1}),
		relName(3): rel(h3, true, relEntry{relReleased, 4, 2}),
		segName(4): slices.Concat(h4.encode(segMagic),
			frame(6, 6, 5, charlie, "charlie"), frame(7, 1, 6, alpha, "alpha"),
			frame(8, 8, 7, Header{Type: 3, File: fileB, Offset: 7}, "released"), frame(9, 9, 8, Header{}, "")),
		relName(4): rel(h4, false, relEntry{relReleased, 8, 1}),
		"synced":   encodeSynced(logID, 8),
	}
	entries, err := os.ReadDir(dir)
	noErr(t, err)
	if len(entries) != len(want) {
		t.Fatalf("%d files, want %d", len(entries), len(want))
	}
	copied := t.TempDir()
	for name, b := range want {
		golden, err := os.ReadFile(filepath.Join(dir, name))
		noErr(t, err)
		if !bytes.Equal(golden, b) {
			t.Errorf("%s: encoders give different bytes", name)
		}
		noErr(t, os.WriteFile(filepath.Join(copied, name), golden, 0o600))
	}

	// The files decode to what they were made from. Damaged marks are ignored
	// by design, so those are checked separately.
	for id, marks := range map[uint64][]relEntry{1: {{relMoved, 1, 1}}, 3: {{relReleased, 4, 2}}, 4: {{relReleased, 8, 1}}} {
		b, err := os.ReadFile(filepath.Join(dir, relName(id)))
		noErr(t, err)
		r, ok, err := decodeRelFile(b, id)
		if err != nil || !ok || r.dead != (id == 3) || !slices.Equal(r.entries, marks) {
			t.Errorf("%s: %+v, %v, %v", relName(id), r, ok, err)
		}
	}
	b, err := os.ReadFile(filepath.Join(dir, "synced"))
	noErr(t, err)
	if id, lsn, ok, err := decodeSynced(b); id != logID || lsn != 8 || !ok || err != nil {
		t.Errorf("synced: %x, %d, %v, %v", id, lsn, ok, err)
	}

	l, err := Open(copied, Options{})
	noErr(t, err)
	defer l.Close()
	if l.ID() != logID || l.Stats().TornBytes != 0 {
		t.Errorf("ID %x, %d torn bytes", l.ID(), l.Stats().TornBytes)
	}
	live := []Record{
		{alpha, Location{Seq: 1, Segment: 4, Offset: 64 + 24 + 80 + 7 + 80, Length: 5}},
		{bravo, Location{Seq: 2, Segment: 1, Offset: 64 + 80 + 5 + 80, Length: 11}},
		{charlie, Location{Seq: 6, Segment: 4, Offset: 64 + 24 + 80, Length: 7}},
		{Header{}, Location{Seq: 9, Segment: 4, Offset: 64 + 24 + 4*80 + 7 + 5 + 8, Length: 0}},
	}
	if got := l.Live(); !slices.Equal(got, live) {
		t.Errorf("live records:\n%+v, want\n%+v", got, live)
	}
	if got := payloads(t, l); !slices.EqualFunc(got, []string{"alpha", "bravo bravo", "charlie", ""},
		func(b []byte, s string) bool { return string(b) == s }) {
		t.Errorf("payloads: %q", got)
	}
	if loc := mustAppend(t, l, nil); loc.Seq != 6+1<<32 || loc.Segment != 5 {
		t.Errorf("next record: %+v", loc)
	}
}
