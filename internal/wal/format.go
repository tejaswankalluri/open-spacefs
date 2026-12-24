package wal

import (
	"bytes"
	"encoding/binary"
	"hash/crc32"
)

const (
	segHeaderSize   = 64
	frameHeaderSize = 80
	relSlotSize     = 32
	// relInitialSize is written in full when a segment is created, so that
	// marking the segment deletable never needs a new disk block: reclaim must
	// work on a full disk.
	relInitialSize = 4096
	syncedSize     = 32

	formatVersion = 1
	segMagic      = "OSPWAL01"
	relMagic      = "OSPREL01"
	syncedMagic   = "OSPSYN01"
	frameMagic    = "WREC"

	// lsnEpoch is how far LSNs jump at every reopen. It exceeds the number of
	// frames a segment can hold, so numbers handed out before a power loss are
	// never reused even though the records themselves are gone.
	lsnEpoch = 1 << 32
)

var (
	le         = binary.LittleEndian
	castagnoli = crc32.MakeTable(crc32.Castagnoli)
)

// segHeader starts both files of a segment (with different magics).
type segHeader struct {
	logID    uint64
	id       uint64
	first    uint64 // LSN of the first frame
	prevLast uint64 // last LSN of segment id-1: detects a shortened predecessor
	low      uint64 // oldest segment that still existed at creation
}

func (h segHeader) encode(magic string) []byte {
	b := make([]byte, segHeaderSize)
	copy(b, magic)
	le.PutUint32(b[12:], formatVersion)
	le.PutUint64(b[16:], h.logID)
	le.PutUint64(b[24:], h.id)
	le.PutUint64(b[32:], h.first)
	le.PutUint64(b[40:], h.prevLast)
	le.PutUint64(b[48:], h.low)
	le.PutUint32(b[8:], crc32.Checksum(b[12:], castagnoli))
	return b
}

func decodeSegHeader(b []byte, magic string) (segHeader, bool) {
	if len(b) < segHeaderSize || string(b[:8]) != magic ||
		le.Uint32(b[8:]) != crc32.Checksum(b[12:segHeaderSize], castagnoli) ||
		le.Uint32(b[12:]) != formatVersion {
		return segHeader{}, false
	}
	return segHeader{
		logID:    le.Uint64(b[16:]),
		id:       le.Uint64(b[24:]),
		first:    le.Uint64(b[32:]),
		prevLast: le.Uint64(b[40:]),
		low:      le.Uint64(b[48:]),
	}, true
}

type frameHeader struct {
	lsn        uint64
	seq        uint64
	synced     uint64 // highest LSN known durable when this frame was written
	length     uint32
	payloadCRC uint32
	hdr        Header
	logID      uint64
}

func (h *frameHeader) encode(b []byte) {
	_ = b[frameHeaderSize-1]
	copy(b, frameMagic)
	le.PutUint64(b[8:], h.lsn)
	le.PutUint64(b[16:], h.seq)
	le.PutUint64(b[24:], h.synced)
	le.PutUint32(b[32:], h.length)
	le.PutUint32(b[36:], h.payloadCRC)
	le.PutUint16(b[40:], h.hdr.Type)
	clear(b[42:48])
	copy(b[48:64], h.hdr.File[:])
	le.PutUint64(b[64:], uint64(h.hdr.Offset))
	le.PutUint64(b[72:], h.logID)
	le.PutUint32(b[4:], crc32.Checksum(b[8:frameHeaderSize], castagnoli))
}

func decodeFrameHeader(b []byte) (h frameHeader, ok bool) {
	if len(b) < frameHeaderSize || string(b[:4]) != frameMagic ||
		le.Uint32(b[4:]) != crc32.Checksum(b[8:frameHeaderSize], castagnoli) {
		return h, false
	}
	h.lsn = le.Uint64(b[8:])
	h.seq = le.Uint64(b[16:])
	h.synced = le.Uint64(b[24:])
	h.length = le.Uint32(b[32:])
	h.payloadCRC = le.Uint32(b[36:])
	h.hdr.Type = le.Uint16(b[40:])
	copy(h.hdr.File[:], b[48:64])
	h.hdr.Offset = int64(le.Uint64(b[64:]))
	h.logID = le.Uint64(b[72:])
	return h, true
}

const (
	relReleased = 1 // the records are done, wherever copies of them exist
	relMoved    = 2 // this segment's copies are superseded by relocated ones
	relDead     = 3 // the whole segment is dead and may be deleted
)

// relEntry marks the records with Seq in [first, first+count).
type relEntry struct {
	kind  uint32
	first uint64
	count uint64
}

func (e relEntry) encode(segID uint64) []byte {
	b := make([]byte, relSlotSize)
	le.PutUint32(b[4:], e.kind)
	le.PutUint64(b[8:], e.first)
	le.PutUint64(b[16:], e.count)
	le.PutUint64(b[24:], segID)
	le.PutUint32(b, crc32.Checksum(b[4:], castagnoli))
	return b
}

func decodeRelEntry(b []byte, segID uint64) (relEntry, bool) {
	if le.Uint32(b) != crc32.Checksum(b[4:relSlotSize], castagnoli) || le.Uint64(b[24:]) != segID {
		return relEntry{}, false
	}
	return relEntry{kind: le.Uint32(b[4:]), first: le.Uint64(b[8:]), count: le.Uint64(b[16:])}, true
}

// relFile is a decoded .rel file. Damaged marks are dropped: forgetting a
// release only replays a record again, which callers must handle anyway.
type relFile struct {
	hdr     segHeader
	dead    bool
	entries []relEntry
	end     int64 // where the next mark goes
}

func decodeRelFile(b []byte, id uint64) (relFile, bool) {
	h, ok := decodeSegHeader(b, relMagic)
	if !ok || h.id != id {
		return relFile{}, false
	}
	r := relFile{hdr: h, end: segHeaderSize + relSlotSize}
	var zero [relSlotSize]byte
	for off := segHeaderSize; off+relSlotSize <= len(b); off += relSlotSize {
		slot := b[off : off+relSlotSize]
		if bytes.Equal(slot, zero[:]) {
			continue
		}
		if next := int64(off + relSlotSize); next > r.end {
			r.end = next
		}
		e, ok := decodeRelEntry(slot, id)
		switch {
		case !ok:
		case off == segHeaderSize:
			r.dead = e.kind == relDead
		case e.kind == relReleased || e.kind == relMoved:
			r.entries = append(r.entries, e)
		}
	}
	return r, true
}

func encodeSynced(logID, lsn uint64) []byte {
	b := make([]byte, syncedSize)
	copy(b, syncedMagic)
	le.PutUint64(b[16:], logID)
	le.PutUint64(b[24:], lsn)
	le.PutUint32(b[8:], crc32.Checksum(b[12:], castagnoli))
	return b
}

func decodeSynced(b []byte) (logID, lsn uint64, ok bool) {
	if len(b) < syncedSize || string(b[:8]) != syncedMagic ||
		le.Uint32(b[8:]) != crc32.Checksum(b[12:syncedSize], castagnoli) {
		return 0, 0, false
	}
	return le.Uint64(b[16:]), le.Uint64(b[24:]), true
}
