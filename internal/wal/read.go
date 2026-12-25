package wal

import (
	"cmp"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"slices"
)

// ReadAt reads from the payload of a live record, starting off bytes into it,
// with the semantics of io.ReaderAt. It is safe against concurrent appends,
// relocation and reclaim: it returns the record's bytes or ErrReleased, never
// anything else's.
//
// The checksum is verified only when p covers the whole payload; a partial read
// can return damaged data without noticing. Data to be uploaded must be read
// with Read, or damage on the local disk would be committed for good.
func (l *Log) ReadAt(loc Location, p []byte, off int64) (int, error) {
	r, err := l.pin(loc.Seq)
	if err != nil {
		return 0, err
	}
	defer l.unref(r.seg)
	return r.readAt(p, off)
}

// Read returns the verified payload of a live record.
func (l *Log) Read(loc Location) ([]byte, error) {
	r, err := l.pin(loc.Seq)
	if err != nil {
		return nil, err
	}
	defer l.unref(r.seg)
	return r.read()
}

// ReadRecord is Read for a caller that has to be sure that it is the right record.
// The header is the one on disk, next to the payload, and is verified with it. If
// it is damaged, or not that of loc, the error is a *CorruptError.
func (l *Log) ReadRecord(loc Location) (Header, []byte, error) {
	r, err := l.pin(loc.Seq)
	if err != nil {
		return Header{}, nil, err
	}
	defer l.unref(r.seg)
	b := make([]byte, r.frameSize())
	if n, err := r.seg.f.ReadAt(b, r.off-frameHeaderSize); n < len(b) {
		if err == io.EOF {
			err = r.corrupt("segment is shorter than the record")
		}
		return Header{}, nil, err
	}
	h, ok := decodeFrameHeader(b)
	switch payload := b[frameHeaderSize:]; {
	case !ok:
		return Header{}, nil, r.corrupt("frame header is damaged")
	case h.seq != r.seq || h.logID != l.logID || h.length != r.len:
		return Header{}, nil, r.corrupt("frame of another record")
	case h.payloadCRC != crc32.Checksum(payload, castagnoli):
		return Header{}, nil, r.corrupt("payload checksum mismatch")
	default:
		return h.hdr, payload, nil
	}
}

// pin looks up a live record and keeps its segment file open until unref. The
// result is a copy, since relocation changes the original.
func (l *Log) pin(seq uint64) (record, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.closed {
		return record{}, ErrClosed
	}
	r := l.index[seq]
	if r == nil {
		return record{}, fmt.Errorf("%w: %d", ErrReleased, seq)
	}
	r.seg.refs++
	return *r, nil
}

func (r *record) read() ([]byte, error) {
	b := make([]byte, r.len)
	if _, err := r.readAt(b, 0); err != nil && err != io.EOF {
		return nil, err
	}
	return b, nil
}

func (r *record) readAt(p []byte, off int64) (int, error) {
	if off < 0 {
		return 0, errors.New("wal: negative offset")
	}
	size := int64(r.len)
	if off >= size {
		if len(p) == 0 {
			return 0, nil
		}
		return 0, io.EOF
	}
	atEnd := int64(len(p)) > size-off
	if atEnd {
		p = p[:size-off]
	}
	n, err := r.seg.f.ReadAt(p, r.off+off)
	if n < len(p) {
		if err == io.EOF {
			err = r.corrupt("segment is shorter than the record")
		}
		return n, err
	}
	if int64(n) == size && crc32.Checksum(p, castagnoli) != r.crc {
		return 0, r.corrupt("payload checksum mismatch")
	}
	if atEnd {
		return n, io.EOF
	}
	return n, nil
}

func (r *record) corrupt(reason string) error {
	return &CorruptError{Path: r.seg.path, Offset: r.off - frameHeaderSize, Reason: reason}
}

// Live lists the live records in Seq order. The oldest come first, which is
// also where to look for records that hold back reclaim.
func (l *Log) Live() []Record {
	l.mu.Lock()
	out := make([]Record, 0, len(l.index))
	for _, r := range l.index {
		out = append(out, Record{Header: r.hdr, Location: r.location()})
	}
	l.mu.Unlock()
	slices.SortFunc(out, func(a, b Record) int { return cmp.Compare(a.Seq, b.Seq) })
	return out
}

// Replay calls fn for the live records in Seq order, with their verified
// payloads. Records released meanwhile are skipped. It stops at the first error
// from fn or from reading. Use Live to avoid loading payloads.
func (l *Log) Replay(fn func(r Record, payload []byte) error) error {
	for _, r := range l.Live() {
		b, err := l.Read(r.Location)
		if errors.Is(err, ErrReleased) {
			continue
		}
		if err != nil {
			return err
		}
		if err := fn(r, b); err != nil {
			return err
		}
	}
	return nil
}
