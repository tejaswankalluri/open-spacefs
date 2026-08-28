package nfs

// NFS transport adapters for the shared ADR-017 write registry: billy.File
// handles are thin per-RPC views over writes.Entry (go-nfs opens one handle
// per WRITE with no close/fsync signal).

import (
	"context"
	"io"
	"syscall"
	"time"

	billy "github.com/go-git/go-billy/v5"

	"github.com/tejaswankalluri/open-spacefs/internal/cache"
	"github.com/tejaswankalluri/open-spacefs/internal/fscore"
	"github.com/tejaswankalluri/open-spacefs/internal/store"
	"github.com/tejaswankalluri/open-spacefs/internal/vfs/writes"
)

// Deps is an alias so existing call sites (daemon, tests) keep compiling.
type Deps = writes.Deps

// Host methods on backend for writes.Registry.
func (b *backend) Tree() *fscore.Tree     { return b.tree }
func (b *backend) Store() store.Backend   { return b.backend }
func (b *backend) Clean(p string) string  { return b.clean(p) }
func (b *backend) InvalidateReaders(p string) {
	b.readers.Remove(p)
}

func (b *backend) CommittedReader(p string) *cache.CachedReader {
	node, err := b.tree.Resolve(p)
	if err != nil || node.File == nil {
		return nil
	}
	cr, cerr := b.readers.getOrAdd(p, func() (*cache.CachedReader, error) {
		var r *fscore.FileReader
		var rerr error
		for attempt := 0; attempt < 4; attempt++ {
			r, rerr = fscore.OpenReader(context.Background(), b.backend, node.File)
			if rerr == nil || !store.IsTransient(rerr) {
				break
			}
			time.Sleep(time.Duration(250*(attempt+1)) * time.Millisecond)
		}
		if rerr != nil {
			return nil, rerr
		}
		return cache.NewCachedReader(b.cacheH, r, node.File.Space, node.File.UUID,
			node.File.Version, cache.ReaderOpts{MaxReadahead: b.maxAhead})
	})
	if cerr != nil {
		return nil
	}
	return cr
}

func (b *backend) enableWrites(d Deps) {
	b.w = writes.New(b.space, b, d)
}

// --- billy.File for writable opens ---

type rwFile struct {
	reg  *writes.Registry
	ent  *writes.Entry
	off  int64
	name string
}

func (f *rwFile) Name() string { return f.name }

func (f *rwFile) Write(p []byte) (int, error) {
	n, err := f.reg.WriteAt(f.ent, p, f.off)
	f.off += n
	return int(n), err
}

type overlayROFile struct{ rwFile }

func (f *overlayROFile) Write([]byte) (int, error) { return 0, errReadOnly }
func (f *overlayROFile) Truncate(int64) error      { return errReadOnly }

func (f *rwFile) Read(p []byte) (int, error) {
	n, err := f.ReadAt(p, f.off)
	f.off += int64(n)
	return n, err
}

func (f *rwFile) ReadAt(p []byte, off int64) (int, error) {
	return f.reg.ReadAt(f.ent, p, off)
}

func (f *rwFile) Seek(offset int64, whence int) (int64, error) {
	size := f.ent.Size()
	switch whence {
	case io.SeekEnd:
		offset += size
	case io.SeekCurrent:
		offset += f.off
	}
	if offset < 0 {
		return 0, syscall.EINVAL
	}
	f.off = offset
	return offset, nil
}

func (f *rwFile) Truncate(size int64) error {
	return f.reg.Truncate(f.ent, size)
}

func (f *rwFile) Sync() error {
	return f.reg.Flush(context.Background(), f.ent)
}

func (f *rwFile) Close() error  { return nil }
func (f *rwFile) Lock() error   { return nil }
func (f *rwFile) Unlock() error { return nil }

var _ billy.File = (*rwFile)(nil)

type sinkFile struct{ name string }

func (s *sinkFile) Name() string                      { return s.name }
func (s *sinkFile) Read([]byte) (int, error)          { return 0, io.EOF }
func (s *sinkFile) ReadAt([]byte, int64) (int, error) { return 0, io.EOF }
func (s *sinkFile) Write(p []byte) (int, error)       { return len(p), nil }
func (s *sinkFile) Seek(off int64, _ int) (int64, error) {
	return off, nil
}
func (s *sinkFile) Truncate(int64) error { return nil }
func (s *sinkFile) Sync() error          { return nil }
func (s *sinkFile) Close() error         { return nil }
func (s *sinkFile) Lock() error          { return nil }
func (s *sinkFile) Unlock() error        { return nil }

var _ billy.File = (*sinkFile)(nil)

func wrapEntry(reg *writes.Registry, ent *writes.Entry, name string) billy.File {
	if ent == nil {
		return &sinkFile{name: name}
	}
	return &rwFile{reg: reg, ent: ent, name: name}
}

func (b *backend) createFile(filename string) (billy.File, error) {
	if writes.IsMetaNoise(filename) {
		return &sinkFile{name: filename}, nil
	}
	ent, err := b.w.Create(filename)
	if err != nil {
		return nil, err
	}
	return wrapEntry(b.w, ent, b.clean(filename)), nil
}

func (b *backend) openWriteFile(p string, flag int) (billy.File, error) {
	if writes.IsMetaNoise(p) {
		return &sinkFile{name: p}, nil
	}
	ent, err := b.w.OpenWrite(p, flag)
	if err != nil {
		return nil, err
	}
	if ent == nil {
		return &sinkFile{name: p}, nil
	}
	return wrapEntry(b.w, ent, b.clean(p)), nil
}
