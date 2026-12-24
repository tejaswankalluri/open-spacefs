package wal

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"hash/crc32"
)

const (
	segHeaderSize   = 64
	frameHeaderSize = 80
	idRangeSize     = 24
	relSlotSize     = 32
	// relInitialSize is written in full when a segment is created. On
	// filesystems that overwrite in place (ext4, xfs) marking the segment dead
	// then needs no new block, so space can be reclaimed on a full disk. On
	// copy-on-write ones (btrfs, APFS) every write needs a block. They usually
	// keep some in reserve; if not, reclaim fails with ENOSPC, nothing is lost,
	// and later calls succeed once something else frees space.
	relInitialSize = 4096
	relFirstMark   = segHeaderSize + relSlotSize // slot 0 is for relDead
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

// errVersion reports an intact file written by a newer build.
var errVersion = fmt.Errorf("%w: unknown version or reserved field", ErrUnsupported)

// segHeader starts both files of a segment (with different magics). In the
// .wal file it is followed by the absent ranges.
//
// Later versions must keep the magic, the checksum over [12, 64+24n) and the
// place of the version and of n, so that older builds can tell a newer file from
// a damaged one.
type segHeader struct {
	logID    uint64
	id       uint64
	first    uint64 // LSN of the first frame
	prevLast uint64 // last LSN of segment id-1: detects a shortened predecessor
	low      uint64 // oldest segment that still existed at creation
	// absent lists the segments between low and id that had been deleted by
	// then. Together with low it explains every gap, so that a segment that is
	// missing for any other reason is noticed.
	absent []idRange
}

type idRange struct {
	first, count uint64
	// prevLast is the last LSN of segment first-1, or 0 if unknown. It replaces
	// the prevLast in the header of the deleted segment that followed.
	prevLast uint64
}

// valid checks what the checksum cannot: that the fields make sense together.
func (h *segHeader) valid() bool {
	if h.logID == 0 || h.first <= h.prevLast || h.low == 0 || h.low > h.id {
		return false
	}
	next := h.low
	for _, r := range h.absent {
		if r.first < next || r.first >= h.id || r.count == 0 || r.count > h.id-r.first {
			return false
		}
		next = r.first + r.count
	}
	return true
}

func (h *segHeader) size() int64 { return segHeaderSize + int64(len(h.absent))*idRangeSize }

// gapAt returns the recorded gap that starts at segment id.
func (h *segHeader) gapAt(id uint64) (idRange, bool) {
	for _, r := range h.absent {
		if r.first == id {
			return r, true
		}
	}
	return idRange{}, false
}

// explains reports whether segment id was already deleted when h was written.
func (h *segHeader) explains(id uint64) bool {
	if id < h.low {
		return true
	}
	for _, r := range h.absent {
		if id >= r.first && id-r.first < r.count {
			return true
		}
	}
	return false
}

func (h segHeader) encode(magic string) []byte {
	b := make([]byte, h.size())
	copy(b, magic)
	le.PutUint32(b[12:], formatVersion)
	le.PutUint64(b[16:], h.logID)
	le.PutUint64(b[24:], h.id)
	le.PutUint64(b[32:], h.first)
	le.PutUint64(b[40:], h.prevLast)
	le.PutUint64(b[48:], h.low)
	le.PutUint32(b[56:], uint32(len(h.absent)))
	for i, r := range h.absent {
		e := b[segHeaderSize+i*idRangeSize:]
		le.PutUint64(e, r.first)
		le.PutUint64(e[8:], r.count)
		le.PutUint64(e[16:], r.prevLast)
	}
	le.PutUint32(b[8:], crc32.Checksum(b[12:], castagnoli))
	return b
}

// segHeaderLen returns the full length of the header starting with b, which the
// checksum has yet to confirm.
func segHeaderLen(b []byte) int64 {
	return segHeaderSize + int64(le.Uint32(b[56:]))*idRangeSize
}

// decodeSegHeader returns ok = false for damage and errVersion for an intact
// header it does not understand.
func decodeSegHeader(b []byte, magic string) (h segHeader, ok bool, err error) {
	if len(b) < segHeaderSize || string(b[:8]) != magic {
		return h, false, nil
	}
	n := segHeaderLen(b)
	if int64(len(b)) < n || le.Uint32(b[8:]) != crc32.Checksum(b[12:n], castagnoli) {
		return h, false, nil
	}
	if le.Uint32(b[12:]) != formatVersion || le.Uint32(b[60:]) != 0 {
		return h, false, errVersion
	}
	h = segHeader{
		logID:    le.Uint64(b[16:]),
		id:       le.Uint64(b[24:]),
		first:    le.Uint64(b[32:]),
		prevLast: le.Uint64(b[40:]),
		low:      le.Uint64(b[48:]),
	}
	for off := int64(segHeaderSize); off < n; off += idRangeSize {
		h.absent = append(h.absent, idRange{le.Uint64(b[off:]), le.Uint64(b[off+8:]), le.Uint64(b[off+16:])})
	}
	return h, true, nil
}

type frameHeader struct {
	lsn        uint64
	seq        uint64
	synced     uint64 // highest LSN known durable when this frame was written
	length     uint32
	payloadCRC uint32
	hdr        Header
	logID      uint64
	reserved   bool // a field that must be zero is not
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
	h.reserved = le.Uint16(b[42:]) != 0 || le.Uint32(b[44:]) != 0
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
	hdr     segHeader // absent is not set
	dead    bool
	entries []relEntry
	end     int64 // where the next mark goes
}

func decodeRelFile(b []byte, id uint64) (relFile, bool, error) {
	h, ok, err := decodeSegHeader(b, relMagic)
	if err != nil || !ok || h.id != id {
		return relFile{}, false, err
	}
	if len(h.absent) > 0 {
		return relFile{}, false, errVersion
	}
	r := relFile{hdr: h, end: relFirstMark}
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
		default:
			return relFile{}, false, errVersion
		}
	}
	return r, true, nil
}

func encodeSynced(logID, lsn uint64) []byte {
	b := make([]byte, syncedSize)
	copy(b, syncedMagic)
	le.PutUint32(b[12:], formatVersion)
	le.PutUint64(b[16:], logID)
	le.PutUint64(b[24:], lsn)
	le.PutUint32(b[8:], crc32.Checksum(b[12:], castagnoli))
	return b
}

func decodeSynced(b []byte) (logID, lsn uint64, ok bool, err error) {
	if len(b) < syncedSize || string(b[:8]) != syncedMagic ||
		le.Uint32(b[8:]) != crc32.Checksum(b[12:syncedSize], castagnoli) {
		return 0, 0, false, nil
	}
	if le.Uint32(b[12:]) != formatVersion {
		return 0, 0, false, errVersion
	}
	return le.Uint64(b[16:]), le.Uint64(b[24:]), true, nil
}
