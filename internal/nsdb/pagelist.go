package nsdb

import (
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"os"
	"path/filepath"
	"sync"
)

// pagesFile has the checksum of each page of the database, 4 bytes each, or zero for
// one that is not known. Close writes it, and the mark has its checksum, so a list is
// used only with the database that it was written for, and not after a kill.
const pagesFile = "ns.db-pages"

// pageList knows what the pages of the database file have to be. An older one is valid
// by itself, and comes back if the disk lost a write. What was never written or read
// since the last list is taken as it is.
type pageList struct {
	mu   sync.Mutex
	sums []uint32
}

// put notes what was written.
func (l *pageList) put(page int64, sum uint32) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if n := int(page) + 1 - len(l.sums); n > 0 {
		l.sums = append(l.sums, make([]uint32, n)...)
	}
	l.sums[page] = sum
}

// fits compares a page that was read, and notes it if it was not known. SQLite never
// reads a page of the file while a checkpoint may write it.
func (l *pageList) fits(page int64, sum uint32) bool {
	l.mu.Lock()
	if page < int64(len(l.sums)) && l.sums[page] != 0 {
		defer l.mu.Unlock()
		return l.sums[page] == sum
	}
	l.mu.Unlock()
	l.put(page, sum)
	return true
}

// store writes the list and returns its checksum.
func (l *pageList) store(dir string) (uint32, error) {
	l.mu.Lock()
	b := make([]byte, 0, 4*len(l.sums))
	for _, s := range l.sums {
		b = binary.LittleEndian.AppendUint32(b, s)
	}
	l.mu.Unlock()
	f, err := os.OpenFile(filepath.Join(dir, pagesFile), os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0o600)
	if err != nil {
		return 0, fmt.Errorf("nsdb: %w", err)
	}
	_, err = f.Write(b)
	if err == nil {
		err = syncFile(f)
	}
	if err := errors.Join(err, f.Close()); err != nil {
		return 0, fmt.Errorf("nsdb: %w", err)
	}
	return crc32.Checksum(b, castagnoli), nil
}

// loadPages returns the list that was stored with this checksum, or false.
func loadPages(dir string, sum uint32) (*pageList, bool) {
	b, err := os.ReadFile(filepath.Join(dir, pagesFile))
	if err != nil || len(b)%4 != 0 || crc32.Checksum(b, castagnoli) != sum {
		return nil, false
	}
	l := &pageList{sums: make([]uint32, len(b)/4)}
	for i := range l.sums {
		l.sums[i] = binary.LittleEndian.Uint32(b[4*i:])
	}
	return l, true
}
