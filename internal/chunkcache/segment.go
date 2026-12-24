package chunkcache

import (
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"path/filepath"
	"sync"
)

// Segment file format, integers little-endian, checksums CRC-32C:
//
//	header  magic[8] id:u32 kind:u32 crc:u32 zero[12]
//	record  crc:u32 len:u32 sha256[32] payload[len]     repeated
//	footer  { sha256[32] off:u32 len:u32 }*count
//	        count:u32 dataEnd:u32 id:u32 crc:u32 magic[8]
//
// A record's crc covers the segment id, len and hash; the payload is covered by
// the hash itself. The footer is written when a segment is sealed, so a restart
// need not walk the records. A file without a valid footer (crash, truncation)
// is walked from the start up to the first bad record.
const (
	segMagic      = "OSFCSEG1"
	footMagic     = "OSFCIDX1"
	segHeaderSize = 32
	recHeaderSize = 40
	footEntrySize = 40
	footTailSize  = 24
	maxSegment    = 1 << 30 // keeps offsets well inside uint32

	segPrefix = "seg-"
	segSuffix = ".dat"
)

var crcTable = crc32.MakeTable(crc32.Castagnoli)

type segKind uint32

const (
	kindProbation segKind = iota
	kindMain
	numKinds
)

// file and fileSystem are the disk operations used, separated so that tests can
// inject failures.
type file interface {
	io.ReaderAt
	io.WriterAt
	io.Closer
	Truncate(size int64) error
	Size() (int64, error)
}

type fileSystem interface {
	Create(path string) (file, error)
	Open(path string) (file, error)
	Remove(path string) error
}

type osFile struct{ *os.File }

func (f osFile) Size() (int64, error) {
	st, err := f.Stat()
	if err != nil {
		return 0, err
	}
	return st.Size(), nil
}

type osFS struct{}

func (osFS) Create(path string) (file, error) {
	return osOpen(path, os.O_RDWR|os.O_CREATE|os.O_EXCL)
}
func (osFS) Open(path string) (file, error) { return osOpen(path, os.O_RDWR) }
func (osFS) Remove(path string) error       { return os.Remove(path) }

func osOpen(path string, flag int) (file, error) {
	f, err := os.OpenFile(path, flag, 0o600)
	if err != nil {
		return nil, err
	}
	return osFile{f}, nil
}

type record struct {
	hash Hash
	off  uint32 // payload offset
	size uint32
}

type segment struct {
	id   uint32
	kind segKind
	path string
	f    file

	// mu is held shared while reading f and exclusively to close it. Waiting
	// for readers before the unlink means the space is really freed when the
	// budget says so.
	mu   sync.RWMutex
	dead bool

	// The rest is guarded by disk.wmu.
	charge  int64    // bytes counted against the budget
	end     int64    // end of the flushed records
	records []record // flushed records; nil once a footer holds them
	buf     []byte   // records waiting for one write at end
	pending []pendingRecord
}

type pendingRecord struct {
	record
	moved bool // copied by eviction from the location below
	from  location
}

func segPath(dir string, id uint32) string {
	return filepath.Join(dir, fmt.Sprintf("%s%08x%s", segPrefix, id, segSuffix))
}

// fits reports whether a payload of n bytes plus the footer stays within limit.
func (s *segment) fits(n int, limit int64) bool {
	count := int64(len(s.records) + len(s.pending) + 1)
	return s.end+int64(len(s.buf))+recHeaderSize+int64(n)+count*footEntrySize+footTailSize <= limit
}

func appendSegHeader(b []byte, id uint32, kind segKind) []byte {
	start := len(b)
	b = append(b, segMagic...)
	b = binary.LittleEndian.AppendUint32(b, id)
	b = binary.LittleEndian.AppendUint32(b, uint32(kind))
	b = binary.LittleEndian.AppendUint32(b, crc32.Checksum(b[start:], crcTable))
	return append(b, make([]byte, segHeaderSize-(len(b)-start))...)
}

func parseSegHeader(b []byte, id uint32) (segKind, error) {
	kind := segKind(binary.LittleEndian.Uint32(b[12:]))
	if string(b[:8]) != segMagic || binary.LittleEndian.Uint32(b[8:]) != id || kind >= numKinds ||
		binary.LittleEndian.Uint32(b[16:]) != crc32.Checksum(b[:16], crcTable) {
		return 0, errors.New("bad segment header")
	}
	return kind, nil
}

func recordCRC(id uint32, lenAndHash []byte) uint32 {
	var b [4]byte
	binary.LittleEndian.PutUint32(b[:], id)
	return crc32.Update(crc32.Checksum(b[:], crcTable), crcTable, lenAndHash)
}

func appendRecHeader(b []byte, id uint32, h *Hash, size int) []byte {
	start := len(b)
	b = append(b, 0, 0, 0, 0)
	b = binary.LittleEndian.AppendUint32(b, uint32(size))
	b = append(b, h[:]...)
	binary.LittleEndian.PutUint32(b[start:], recordCRC(id, b[start+4:]))
	return b
}

func appendFooter(b []byte, id uint32, recs []record, dataEnd int64) []byte {
	start := len(b)
	for i := range recs {
		b = append(b, recs[i].hash[:]...)
		b = binary.LittleEndian.AppendUint32(b, recs[i].off)
		b = binary.LittleEndian.AppendUint32(b, recs[i].size)
	}
	b = binary.LittleEndian.AppendUint32(b, uint32(len(recs)))
	b = binary.LittleEndian.AppendUint32(b, uint32(dataEnd))
	b = binary.LittleEndian.AppendUint32(b, id)
	b = binary.LittleEndian.AppendUint32(b, crc32.Checksum(b[start:], crcTable))
	return append(b, footMagic...)
}

// readFooter returns a sealed segment's records and where they end.
func readFooter(f file, id uint32, fileSize int64) ([]record, int64, error) {
	bad := errors.New("no valid footer")
	if fileSize < segHeaderSize+footTailSize {
		return nil, 0, bad
	}
	var tail [footTailSize]byte
	if err := readFull(f, tail[:], fileSize-footTailSize); err != nil {
		return nil, 0, err
	}
	count := int64(binary.LittleEndian.Uint32(tail[0:]))
	dataEnd := int64(binary.LittleEndian.Uint32(tail[4:]))
	if string(tail[16:]) != footMagic || binary.LittleEndian.Uint32(tail[8:]) != id ||
		dataEnd < segHeaderSize || dataEnd+count*footEntrySize+footTailSize != fileSize {
		return nil, 0, bad
	}
	b := make([]byte, count*footEntrySize)
	if err := readFull(f, b, dataEnd); err != nil {
		return nil, 0, err
	}
	if crc32.Update(crc32.Checksum(b, crcTable), crcTable, tail[:12]) != binary.LittleEndian.Uint32(tail[12:]) {
		return nil, 0, bad
	}
	recs := make([]record, count)
	for i := range recs {
		e := b[i*footEntrySize:]
		r := &recs[i]
		copy(r.hash[:], e)
		r.off = binary.LittleEndian.Uint32(e[32:])
		r.size = binary.LittleEndian.Uint32(e[36:])
		if r.size == 0 || r.size > MaxChunkSize || r.off < segHeaderSize+recHeaderSize ||
			int64(r.off)+int64(r.size) > dataEnd {
			return nil, 0, bad
		}
	}
	return recs, dataEnd, nil
}

// scanRecords walks record headers from the start and stops at the first one
// that is invalid or runs past the end of the file.
func scanRecords(f file, id uint32, fileSize int64) ([]record, int64) {
	var recs []record
	window := make([]byte, 256<<10)
	var winOff, winLen int64
	pos := int64(segHeaderSize)
	for pos+recHeaderSize < fileSize {
		if pos < winOff || pos+recHeaderSize > winOff+winLen {
			winOff, winLen = pos, min(int64(len(window)), fileSize-pos)
			if readFull(f, window[:winLen], winOff) != nil {
				break
			}
		}
		b := window[pos-winOff:][:recHeaderSize]
		size := binary.LittleEndian.Uint32(b[4:])
		if size == 0 || size > MaxChunkSize || pos+recHeaderSize+int64(size) > fileSize ||
			binary.LittleEndian.Uint32(b) != recordCRC(id, b[4:]) {
			break
		}
		r := record{off: uint32(pos + recHeaderSize), size: size}
		copy(r.hash[:], b[8:])
		recs = append(recs, r)
		pos += recHeaderSize + int64(size)
	}
	return recs, pos
}

// readFull treats a short read as an error even when the file reports io.EOF
// together with all requested bytes.
func readFull(f io.ReaderAt, p []byte, off int64) error {
	n, err := f.ReadAt(p, off)
	if n == len(p) {
		return nil
	}
	if err == nil || err == io.EOF {
		return io.ErrUnexpectedEOF
	}
	return err
}
