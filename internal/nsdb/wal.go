package nsdb

import (
	"bufio"
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"time"

	"modernc.org/sqlite"
)

const (
	pageSize      = 4096
	headerSize    = 100 // of the database
	walHeaderSize = 32
	walFrameSize  = 24 + pageSize

	// checkpointEvery frames, 16 MiB, are copied to the database at once.
	checkpointEvery = 4096
	// maxFrames, 64 MiB, is when readers have to wait for the WAL to start anew.
	maxFrames = 16384
	// restartWait is how long that waits for readers, in milliseconds. Segments
	// are held up meanwhile.
	restartWait = 500
	busyWait    = 10_000
)

// markFile says what the database file needs from the WAL to be consistent. While
// pages are copied, the file is a mixture of old and new ones, and only the WAL
// makes it whole. If that is lost or ends early, SQLite does not notice.
//
//	magic, 8 bytes | salts of the WAL, 8 | frames that may have been copied, 8 | CRC-32C, 4
//
// Zero frames mean that the file is whole on its own. The salts then say whether a
// Check is still due, see closedMark. The mark is synced before frames are copied. A
// WAL that started anew has other salts, and SQLite does that only once all frames of
// the old one are in the database and synced. So the mark does not have to be taken
// back then.
const markFile = "ns.db-mark"

const markMagic = "nsdbwal1"

type walMark struct {
	salts  [8]byte
	frames uint64
}

// closedMark makes the mark of a database that is closed. In the place of the salts:
//
//	1 if a Check is still due | 1 if there is a list of pages | 0, 0 | checksum of the list, 4 bytes
//
// To store earlier that a Check is due would take a transaction, for which Open would
// have to wait, or which could come too late.
func closedMark(due, listed bool, list uint32) (m walMark) {
	if due {
		m.salts[0] = 1
	}
	if listed {
		m.salts[1] = 1
		binary.LittleEndian.PutUint32(m.salts[4:], list)
	}
	return m
}

// closed returns what closedMark was given.
func (m walMark) closed() (due, listed bool, list uint32) {
	return m.salts[0] != 0, m.salts[1] != 0, binary.LittleEndian.Uint32(m.salts[4:])
}

// writeMark writes in place: a sector is written whole or not at all, and a bad mark
// only costs a rebuild.
func writeMark(f *os.File, m walMark) error {
	b := append([]byte(markMagic), m.salts[:]...)
	b = binary.LittleEndian.AppendUint64(b, m.frames)
	b = binary.LittleEndian.AppendUint32(b, crc32.Checksum(b, castagnoli))
	_, err := f.WriteAt(b, 0)
	if err == nil {
		err = syncFile(f)
	}
	if err != nil {
		return fmt.Errorf("nsdb: %w", err)
	}
	return nil
}

func createMark(dir string) error {
	f, err := os.OpenFile(filepath.Join(dir, markFile), os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0o600)
	if err != nil {
		return fmt.Errorf("nsdb: %w", err)
	}
	return errors.Join(writeMark(f, walMark{}), f.Close())
}

func readMark(dir string) (m walMark, err error) {
	b, err := os.ReadFile(filepath.Join(dir, markFile))
	if errors.Is(err, fs.ErrNotExist) {
		return m, damaged("%s is missing", markFile)
	}
	if err != nil {
		return m, fmt.Errorf("nsdb: %w", err)
	}
	if len(b) != 28 || string(b[:8]) != markMagic || binary.LittleEndian.Uint32(b[24:]) != crc32.Checksum(b[:24], castagnoli) {
		return m, damaged("%s is not valid", markFile)
	}
	copy(m.salts[:], b[8:])
	m.frames = binary.LittleEndian.Uint64(b[16:])
	return m, nil
}

// checkWAL returns ErrDamaged if the database file needs frames that the WAL does
// not have. closed is false if the last user did not close the database; else see
// closedMark. It reads only as much of the WAL as may have been copied. SQLite does
// the same again, but does not know how far the WAL has to go.
func checkWAL(dir string) (m walMark, closed bool, err error) {
	if m, err = readMark(dir); err != nil {
		return m, false, err
	}
	f, err := os.Open(filepath.Join(dir, dbFile+"-wal"))
	if err != nil && !errors.Is(err, fs.ErrNotExist) {
		return m, false, fmt.Errorf("nsdb: %w", err)
	}
	var r io.Reader = bytes.NewReader(nil)
	if err == nil {
		defer f.Close()
		r = bufio.NewReaderSize(f, 1<<20)
	}
	h := make([]byte, walHeaderSize)
	n, err := io.ReadFull(r, h)
	if err != nil && err != io.EOF && err != io.ErrUnexpectedEOF {
		return m, false, fmt.Errorf("nsdb: %w", err)
	}
	if m.frames == 0 {
		return m, n == 0, nil
	}
	if n < len(h) {
		return m, false, damaged("the WAL is missing")
	}
	var words binary.ByteOrder = binary.LittleEndian
	if h[3]&1 != 0 {
		words = binary.BigEndian
	}
	sum := walSum{order: words}
	sum.add(h[:24])
	if binary.BigEndian.Uint32(h)&^1 != 0x377f0682 || !sum.is(h[24:]) {
		return m, false, damaged("the header of the WAL is not valid")
	}
	if !bytes.Equal(h[16:24], m.salts[:]) {
		return m, false, nil
	}
	frame := make([]byte, walFrameSize)
	for i := range m.frames {
		if _, err := io.ReadFull(r, frame); err == io.EOF || err == io.ErrUnexpectedEOF {
			return m, false, damaged("the WAL has %d frames, and %d may have been copied", i, m.frames)
		} else if err != nil {
			return m, false, fmt.Errorf("nsdb: %w", err)
		}
		sum.add(frame[:8])
		sum.add(frame[24:])
		if !bytes.Equal(frame[8:16], m.salts[:]) || !sum.is(frame[16:24]) {
			return m, false, damaged("frame %d of the WAL is not valid, and %d may have been copied", i+1, m.frames)
		}
	}
	return m, false, nil
}

// walSum is the running checksum of the WAL, as the file format of SQLite
// describes it.
type walSum struct {
	order  binary.ByteOrder
	s0, s1 uint32
}

func (s *walSum) add(b []byte) {
	s0, s1 := s.s0, s.s1
	if s.order == binary.LittleEndian { // the loop is much faster without the interface
		for ; len(b) >= 8; b = b[8:] {
			s0 += binary.LittleEndian.Uint32(b) + s1
			s1 += binary.LittleEndian.Uint32(b[4:]) + s0
		}
	} else {
		for ; len(b) >= 8; b = b[8:] {
			s0 += binary.BigEndian.Uint32(b) + s1
			s1 += binary.BigEndian.Uint32(b[4:]) + s0
		}
	}
	s.s0, s.s1 = s0, s1
}

func (s *walSum) is(b []byte) bool {
	return binary.BigEndian.Uint32(b) == s.s0 && binary.BigEndian.Uint32(b[4:]) == s.s1
}

// wal runs one of the sWal statements.
func (c *conn) wal(id stmtID) (busy bool, frames, copied int64, err error) {
	r, err := c.row(id, 3)
	if err != nil {
		return false, 0, 0, err
	}
	var n [3]int64
	for i := range n {
		n[i], _ = r[i].(int64)
	}
	return n[0] != 0, n[1], n[2], nil
}

// mark must be called before any checkpoint.
func (d *DB) mark(frames int64) error {
	if frames <= 0 {
		return nil
	}
	if d.walFile == nil {
		return errors.New("nsdb: the WAL is not open")
	}
	// Or else a power loss could leave a mark for frames that are not there, though
	// nothing was copied yet.
	if err := syncFile(d.walFile); err != nil {
		return fmt.Errorf("nsdb: %w", err)
	}
	m := walMark{frames: uint64(frames)}
	if _, err := d.walFile.ReadAt(m.salts[:], 16); err != nil {
		return fmt.Errorf("nsdb: %w", err)
	}
	return writeMark(d.markFile, m)
}

// checkpoint is called with the writing connection after each commit. SQLite could
// do it by itself within the commit, but could not set the mark, and would let the
// WAL grow for as long as there is always some reader: it starts anew only at a
// moment when nobody reads from it.
//
// If something fails, nothing is lost. The next call tries again.
func (d *DB) checkpoint(c *conn) error {
	_, frames, copied, err := c.wal(sWalState)
	if err != nil {
		return err
	}
	d.walFrames.Store(frames)
	if frames < d.tried {
		d.tried = 0 // it started anew
	}
	if frames > 4*d.maxFrames {
		d.stopCheck()
	}
	// After a try that a reader held up, wait for the WAL to grow.
	if frames-max(copied, d.tried) < d.every {
		return nil
	}
	d.tried = frames
	if err := d.mark(frames); err != nil {
		return err
	}
	// A Check reads for long. It would be waited for in vain, again and again, so let
	// the WAL grow until stopCheck ends it.
	if frames < d.maxFrames || len(d.checking) > 0 && frames <= 4*d.maxFrames {
		_, _, _, err = c.wal(sWalCopy)
		return err
	}
	if err := c.run(fmt.Sprintf("PRAGMA busy_timeout = %d", restartWait)); err != nil {
		return err
	}
	_, _, _, err = c.wal(sWalRestart)
	return errors.Join(err, c.run(fmt.Sprintf("PRAGMA busy_timeout = %d", busyWait)))
}

// closeWriter closes the last connection, which removes the WAL.
func (d *DB) closeWriter(c *conn) error {
	whole, err := d.copyAll(c)
	if !whole {
		// SQLite would copy the rest by itself and remove the WAL. But the mark still
		// says that the WAL is needed, or does not say that a Check is due.
		err = errors.Join(err, c.keepWAL())
	}
	err = errors.Join(err, wrap(c.close()), d.markFile.Close())
	if d.walFile != nil {
		err = errors.Join(err, d.walFile.Close())
	}
	followPages(d.path(), nil)
	return err
}

// copyAll makes the database whole without the WAL, and notes that. It is false if
// somebody else is reading.
func (d *DB) copyAll(c *conn) (whole bool, err error) {
	_, frames, _, err := c.wal(sWalState)
	if err != nil {
		return false, err
	}
	if err := d.mark(frames); err != nil {
		return false, err
	}
	busy, frames, copied, err := c.wal(sWalCopyAll)
	if err != nil || busy || frames != copied {
		return false, err
	}
	// Without a list, a Check has to do.
	list, lerr := d.pages.store(d.live())
	err = writeMark(d.markFile, closedMark(d.due.Load() || lerr != nil, lerr == nil, list))
	return err == nil, err
}

// keepWAL lets the WAL stay as it is when the last connection is closed.
func (c *conn) keepWAL() error {
	if err := c.run("PRAGMA journal_size_limit = -1"); err != nil {
		return err
	}
	_, err := c.dc.(sqlite.FileControl).FileControlPersistWAL("main", 1)
	return wrap(err)
}

// Stats is what someone who looks after a DB wants to know.
type Stats struct {
	// WALBytes is how much the WAL held after the last segment. It starts anew
	// above 64 MiB, which takes a moment without readers.
	WALBytes int64
	// LongestRead is for how long the longest call that still runs has been
	// reading. A View that never ends makes the WAL grow without limit.
	LongestRead time.Duration
}

// Stats returns numbers about the running DB. It is cheap.
func (d *DB) Stats() Stats {
	s := Stats{WALBytes: d.walFrames.Load() * walFrameSize}
	d.mu.Lock()
	defer d.mu.Unlock()
	for _, start := range d.reads {
		s.LongestRead = max(s.LongestRead, time.Since(start))
	}
	return s
}
