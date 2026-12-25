package wal

import (
	"errors"
	"fmt"
	"io"
	"io/fs"
	"maps"
	"math/rand/v2"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"
)

const simSector = 64 // small, so that torn records are common

// simFS is an in-memory file layer that separates the page cache from the disk.
// powerLoss drops unsynced state adversarially: every dirty sector, file size
// and directory entry independently either reached the disk or did not.
type simFS struct {
	mu      sync.Mutex
	names   map[string]*simInode // as programs see it
	durable map[string]*simInode // as of the last SyncDir
	locked  bool
	gen     int // handles from before a power loss are dead

	capacity  int64 // 0 = unlimited; counts all file bytes
	syncDelay time.Duration
	syncs     atomic.Int64 // segment file syncs
	onSync    func(path string) error
	synced    func(path string)                     // after a successful sync, without the lock
	onWrite   func(path string, n int) (int, error) // limits a write
	onTrunc   func(path string) error
	onRemove  func(path string) error
	onSyncDir func() error

	fuse int  // when > 0, the operation that brings it to 0 is the last
	dead bool // the machine or process is gone: nothing works any more
}

var errDead = errors.New("simulated crash")

// step counts one modifying operation. Needs mu.
func (s *simFS) step() error {
	if s.dead {
		return errDead
	}
	if s.fuse > 0 {
		if s.fuse--; s.fuse == 0 {
			s.dead = true
			return errDead
		}
	}
	return nil
}

func (s *simFS) isDead() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.dead
}

func (s *simFS) clone() *simFS {
	s.mu.Lock()
	defer s.mu.Unlock()
	c := newSimFS()
	for name, ino := range s.names {
		b := append([]byte(nil), ino.cache...)
		c.names[name] = &simInode{cache: b, disk: append([]byte(nil), b...), dirty: map[int]bool{}}
	}
	c.durable = maps.Clone(c.names)
	return c
}

type simInode struct {
	cache, disk []byte
	dirty       map[int]bool // sectors
}

func newSimFS() *simFS {
	return &simFS{names: map[string]*simInode{}, durable: map[string]*simInode{}}
}

func (s *simFS) powerLoss(rng *rand.Rand) {
	s.mu.Lock()
	defer s.mu.Unlock()
	keepP := rng.Float64() // sometimes nearly all is lost, sometimes nearly none
	keep := func() bool { return rng.Float64() < keepP }
	all := maps.Clone(s.names)
	maps.Copy(all, s.durable)
	after := map[string]*simInode{}
	names := slices.Sorted(maps.Keys(all)) // keeps a seed reproducible
	for _, name := range names {
		ino := s.durable[name]
		if keep() {
			ino = s.names[name]
		}
		if ino != nil {
			after[name] = ino
		}
	}
	seen := map[*simInode]bool{}
	for _, name := range names {
		ino := after[name]
		if ino == nil || seen[ino] {
			continue
		}
		seen[ino] = true
		size := len(ino.disk)
		if len(ino.cache) != size && keep() {
			lo, hi := min(size, len(ino.cache)), max(size, len(ino.cache))
			size = lo + rng.IntN(hi-lo+1)
		}
		out := make([]byte, size)
		copy(out, ino.disk)
		for _, sec := range slices.Sorted(maps.Keys(ino.dirty)) {
			from := sec * simSector
			if keep() && from < size && from < len(ino.cache) {
				copy(out[from:min(size, from+simSector)], ino.cache[from:])
			}
		}
		ino.disk, ino.cache, ino.dirty = out, append([]byte(nil), out...), map[int]bool{}
	}
	s.names, s.durable = after, maps.Clone(after)
	s.locked, s.dead, s.fuse = false, false, 0
	s.gen++
}

// writeback stores a random part of the dirty state, as the kernel may do at any
// time. What it stores stays dirty, so a later sync or powerLoss is unaffected
// except that the older contents are gone.
func (s *simFS) writeback(rng *rand.Rand) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, name := range slices.Sorted(maps.Keys(s.names)) {
		ino := s.names[name]
		if rng.IntN(3) == 0 {
			s.durable[name] = ino
		}
		if rng.IntN(2) == 0 {
			disk := make([]byte, len(ino.cache))
			copy(disk, ino.disk)
			ino.disk = disk
		}
		for _, sec := range slices.Sorted(maps.Keys(ino.dirty)) {
			from := sec * simSector
			if rng.IntN(2) == 0 && from < len(ino.disk) && from < len(ino.cache) {
				copy(ino.disk[from:min(len(ino.disk), from+simSector)], ino.cache[from:])
			}
		}
	}
	for _, name := range slices.Sorted(maps.Keys(s.durable)) {
		if s.names[name] == nil && rng.IntN(3) == 0 {
			delete(s.durable, name)
		}
	}
}

// inject arms one randomly chosen kind of fault; hooks use their own source of
// randomness because they may run on other goroutines.
func (s *simFS) inject(seed uint64) (kind string) {
	s.heal()
	s.mu.Lock()
	defer s.mu.Unlock()
	rng := rand.New(rand.NewPCG(seed, 99))
	oneIn := func(n int, err error) error {
		if rng.IntN(n) == 0 {
			return err
		}
		return nil
	}
	switch rng.IntN(8) {
	case 0:
		s.onSync = func(string) error { return oneIn(12, syscall.EIO) }
		return "sync"
	case 1:
		s.onSyncDir = func() error { return oneIn(6, syscall.EIO) }
		return "syncdir"
	case 2:
		s.onRemove = func(string) error { return oneIn(3, syscall.EROFS) }
		return "remove"
	case 3:
		s.onWrite = func(_ string, n int) (int, error) {
			switch rng.IntN(6) {
			case 0:
				return rng.IntN(n), syscall.EIO
			case 1:
				return 1 + rng.IntN(n), nil // short
			}
			return n, nil
		}
		s.onTrunc = func(string) error { return oneIn(2, syscall.EIO) }
		return "write"
	case 4, 5:
		s.capacity = s.usedBytes() + int64(rng.IntN(9000))
		return "full"
	}
	return "none"
}

func (s *simFS) heal() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.onSync, s.onSyncDir, s.onRemove, s.onWrite, s.onTrunc, s.capacity = nil, nil, nil, nil, nil, 0
}

// processCrash keeps the page cache but ends all handles and the lock.
func (s *simFS) processCrash() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.locked, s.dead, s.fuse = false, false, 0
	s.gen++
}

func (s *simFS) usedBytes() (n int64) {
	for _, ino := range s.names {
		n += int64(len(ino.cache))
	}
	return n
}

func (s *simFS) MkdirAll(string) error { return nil }

func (s *simFS) OpenFile(path string, flag int) (file, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	ino := s.names[path]
	if ino == nil {
		if flag&os.O_CREATE == 0 {
			return nil, fmt.Errorf("open %s: %w", path, fs.ErrNotExist)
		}
		if err := s.step(); err != nil {
			return nil, err
		}
		ino = &simInode{dirty: map[int]bool{}}
		s.names[path] = ino
	}
	f := &simFile{s: s, ino: ino, path: path, gen: s.gen}
	if flag&os.O_TRUNC != 0 {
		f.truncate(0)
	}
	return f, nil
}

func (s *simFS) ReadDir(dir string) (out []string, err error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for name := range s.names {
		if filepath.Dir(name) == dir {
			out = append(out, filepath.Base(name))
		}
	}
	return out, nil
}

func (s *simFS) Rename(from, to string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.step(); err != nil {
		return err
	}
	ino := s.names[from]
	if ino == nil {
		return fs.ErrNotExist
	}
	delete(s.names, from)
	s.names[to] = ino
	return nil
}

func (s *simFS) Exchange(string, string) error { return errors.ErrUnsupported }

func (s *simFS) Remove(path string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.step(); err != nil {
		return err
	}
	if s.onRemove != nil {
		if err := s.onRemove(path); err != nil {
			return err
		}
	}
	if s.names[path] == nil {
		return fs.ErrNotExist
	}
	delete(s.names, path)
	return nil
}

func (s *simFS) SyncDir(string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.step(); err != nil {
		return err
	}
	if s.onSyncDir != nil {
		if err := s.onSyncDir(); err != nil {
			return err
		}
	}
	s.durable = maps.Clone(s.names)
	return nil
}

type closerFunc func() error

func (f closerFunc) Close() error { return f() }

func (s *simFS) Lock(string, bool) (io.Closer, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.locked {
		return nil, ErrLocked
	}
	s.locked = true
	gen := s.gen
	return closerFunc(func() error {
		s.mu.Lock()
		defer s.mu.Unlock()
		if s.gen == gen {
			s.locked = false
		}
		return nil
	}), nil
}

type simFile struct {
	s      *simFS
	ino    *simInode
	path   string
	gen    int
	closed bool
}

func (f *simFile) check() error {
	if f.closed {
		return fs.ErrClosed
	}
	if f.gen != f.s.gen {
		return syscall.EBADF
	}
	return nil
}

func (f *simFile) ReadAt(p []byte, off int64) (int, error) {
	f.s.mu.Lock()
	defer f.s.mu.Unlock()
	if err := f.check(); err != nil {
		return 0, err
	}
	if off >= int64(len(f.ino.cache)) {
		return 0, io.EOF
	}
	n := copy(p, f.ino.cache[off:])
	if n < len(p) {
		return n, io.EOF
	}
	return n, nil
}

func (f *simFile) WriteVec(bufs [][]byte, off int64) (int, error) {
	f.s.mu.Lock()
	defer f.s.mu.Unlock()
	if err := f.check(); err != nil {
		return 0, err
	}
	var p []byte
	for _, b := range bufs {
		p = append(p, b...)
	}
	limit := len(p)
	var err error
	if wasDead := f.s.dead; f.s.step() != nil {
		if wasDead {
			return 0, errDead
		}
		limit, err = limit/2, errDead // dies halfway through
	} else if f.s.onWrite != nil {
		limit, err = f.s.onWrite(f.path, len(p))
	}
	if grow := off + int64(limit) - int64(len(f.ino.cache)); f.s.capacity > 0 && grow > 0 {
		if free := f.s.capacity - f.s.usedBytes(); grow > free {
			limit -= int(grow - max(free, 0))
			if limit <= 0 {
				return 0, syscall.ENOSPC
			}
		}
	}
	p = p[:limit]
	if need := int(off) + len(p); need > len(f.ino.cache) && len(p) > 0 {
		f.ino.cache = append(f.ino.cache, make([]byte, need-len(f.ino.cache))...)
	}
	copy(f.ino.cache[min(int(off), len(f.ino.cache)):], p)
	f.touch(int(off), int(off)+len(p))
	if err != nil {
		return 0, err // some bytes landed all the same
	}
	return len(p), nil
}

func (f *simFile) touch(from, to int) {
	for sec := from / simSector; sec*simSector < to; sec++ {
		f.ino.dirty[sec] = true
	}
}

func (f *simFile) truncate(size int) {
	old := len(f.ino.cache)
	if size <= old {
		f.ino.cache = f.ino.cache[:size:size]
	} else {
		f.ino.cache = append(f.ino.cache, make([]byte, size-old)...)
	}
	f.touch(min(size, old), max(size, old))
}

func (f *simFile) Truncate(size int64) error {
	f.s.mu.Lock()
	defer f.s.mu.Unlock()
	if err := f.check(); err != nil {
		return err
	}
	if err := f.s.step(); err != nil {
		return err
	}
	if f.s.onTrunc != nil {
		if err := f.s.onTrunc(f.path); err != nil {
			return err
		}
	}
	f.truncate(int(size))
	return nil
}

func (f *simFile) Size() (int64, error) {
	f.s.mu.Lock()
	defer f.s.mu.Unlock()
	return int64(len(f.ino.cache)), f.check()
}

func (f *simFile) Sync() error {
	if strings.Contains(f.path, ".wal") {
		f.s.syncs.Add(1)
	}
	if f.s.syncDelay > 0 {
		time.Sleep(f.s.syncDelay)
	}
	f.s.mu.Lock()
	defer f.s.mu.Unlock()
	if err := f.check(); err != nil {
		return err
	}
	if err := f.s.step(); err != nil {
		return err
	}
	if f.s.onSync != nil {
		if err := f.s.onSync(f.path); err != nil {
			// Like Linux: the pages are marked clean although they never
			// reached the disk, so a retry finds nothing to do and succeeds.
			f.ino.dirty = map[int]bool{}
			return err
		}
	}
	disk := make([]byte, len(f.ino.cache))
	copy(disk, f.ino.disk)
	for sec := range f.ino.dirty {
		if from := sec * simSector; from < len(disk) {
			copy(disk[from:min(len(disk), from+simSector)], f.ino.cache[from:])
		}
	}
	f.ino.disk, f.ino.dirty = disk, map[int]bool{}
	if f.s.synced != nil {
		f.s.mu.Unlock()
		f.s.synced(f.path)
		f.s.mu.Lock()
	}
	return nil
}

func (f *simFile) Close() error {
	f.s.mu.Lock()
	defer f.s.mu.Unlock()
	f.closed = true
	return nil
}
