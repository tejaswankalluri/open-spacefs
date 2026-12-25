package drive

import (
	"context"
	"errors"
	"io"
	"os"
	"path/filepath"
	"slices"

	"github.com/tejaswankalluri/open-spacefs/internal/ingest"
	"github.com/tejaswankalluri/open-spacefs/internal/metalog"
)

// kept is the content of a file that was removed here while it is open. It is
// guarded by file.mu.
type kept struct {
	dir   string
	below metalog.Content
	// cut is how much of below still counts: a truncate takes the rest away for good.
	cut   int64
	size  int64
	mode  uint32
	mtime int64
	tmp   *os.File
	local []span // what is in tmp instead of below, sorted and apart
}

type span struct{ from, to int64 }

func (k *kept) file() error {
	if k.tmp != nil {
		return nil
	}
	if err := os.MkdirAll(k.dir, 0o700); err != nil {
		return err
	}
	f, err := os.CreateTemp(k.dir, "removed-*")
	if err != nil {
		return err
	}
	if err := os.Remove(f.Name()); err != nil {
		return errors.Join(err, f.Close())
	}
	k.tmp = f
	return nil
}

func (k *kept) close() {
	if k.tmp != nil {
		_ = k.tmp.Close()
		k.tmp = nil
	}
}

func (k *kept) add(from, to int64) {
	if from >= to {
		return
	}
	i, _ := slices.BinarySearchFunc(k.local, from, func(s span, v int64) int {
		if s.to < v {
			return -1
		}
		return 1
	})
	j := i
	for ; j < len(k.local) && k.local[j].from <= to; j++ {
		from, to = min(from, k.local[j].from), max(to, k.local[j].to)
	}
	k.local = slices.Replace(k.local, i, j, span{from, to})
}

func (k *kept) write(p []byte, off, mtime int64) error {
	if off < 0 || off > ingest.MaxFileSize-int64(len(p)) {
		return ingest.ErrInvalid
	}
	if err := k.file(); err != nil {
		return err
	}
	if _, err := k.tmp.WriteAt(p, off); err != nil {
		return err
	}
	end := off + int64(len(p))
	k.add(off, end)
	k.size, k.mtime = max(k.size, end), mtime
	return nil
}

func (k *kept) truncate(size, mtime int64) error {
	if size < 0 || size > ingest.MaxFileSize {
		return ingest.ErrInvalid
	}
	k.cut = min(k.cut, size)
	for i := len(k.local) - 1; i >= 0 && k.local[i].to > size; i-- {
		if k.local[i].from >= size {
			k.local = k.local[:i]
		} else {
			k.local[i].to = size
		}
	}
	k.size, k.mtime = size, mtime
	return nil
}

func (k *kept) read(s *source, p []byte, off int64) error {
	s.n = int(max(0, min(int64(len(p)), k.size-off)))
	s.below, s.gaps = k.below, nil
	end := off + int64(s.n)
	other := func(from, to int64) {
		if mid := min(to, k.cut); mid > from {
			s.gaps = append(s.gaps, ingest.Range{Off: from, Len: mid - from})
			from = mid
		}
		if from < to {
			clear(p[from-off : to-off])
		}
	}
	at := off
	for _, l := range k.local {
		if l.to <= at {
			continue
		}
		if l.from >= end {
			break
		}
		if l.from > at {
			other(at, l.from)
			at = l.from
		}
		to := min(l.to, end)
		b := p[at-off : to-off]
		n, err := k.tmp.ReadAt(b, at)
		if errors.Is(err, io.EOF) { // a hole at the end
			clear(b[n:])
		} else if err != nil {
			return err
		}
		at = to
	}
	if at < end {
		other(at, end)
	}
	return nil
}

// keepOpen prepares for the removal of the file ino. If there are handles, their
// content is copied to where the removal does not reach it. Until done is called,
// which says whether the file was removed, nobody can use the file.
func (d *Drive) keepOpen(ctx context.Context, e *engine, ino uint64) (done func(bool), err error) {
	d.come(info{ino: ino})
	d.mu.Lock()
	n := d.inos[ino]
	if n == nil {
		d.mu.Unlock()
		return func(bool) {}, nil
	}
	f := d.holdLocked(n, false)
	d.mu.Unlock()
	f.mu.Lock()
	d.mu.Lock()
	alone := f.refs == 1
	d.mu.Unlock()
	var k *kept
	if !alone && f.kept == nil && !f.lost {
		if k, err = f.keep(ctx, e, ino); err != nil {
			f.mu.Unlock()
			d.unhold(f, false)
			return nil, err
		}
	}
	other := !alone && k == nil && f.kept == nil && !f.lost
	return func(removed bool) {
		switch {
		case other:
		case !removed:
			if k != nil {
				k.close()
			}
		case k != nil:
			if f.ing != nil {
				_ = f.ing.Close()
				f.ing = nil
			}
			f.kept, f.have = k, false
		default: // whoever opens it now comes too late
			f.lost = f.kept == nil
		}
		f.mu.Unlock()
		d.unhold(f, false)
	}, nil
}

// keep copies what is not in the log, before ino is removed. It returns nil if the file
// has another number by now, and stays. f.mu is held for writing.
func (f *file) keep(ctx context.Context, e *engine, ino uint64) (*kept, error) {
	dir := filepath.Join(f.d.cfg.Dir, "tmp")
	x := f.ing
	if x != nil {
		st := x.Stat()
		f.d.sameNumber(f, &st)
		if f.d.ino(f.n) != ino {
			return nil, nil
		}
	}
	if x == nil {
		if !f.have || f.stale.Load() {
			if err := f.load(ctx, e); err != nil {
				return nil, err
			}
		}
		if f.d.ino(f.n) != ino {
			return nil, nil // it is a conflict copy, which stays
		}
		if f.have {
			i, err := f.d.stat(ctx, e, f.d.ino(f.n)) // attributes may be newer
			if err != nil {
				i = f.last
			}
			return &kept{dir: dir, below: f.content, cut: f.content.Size, size: f.content.Size, mode: i.mode, mtime: i.mtime}, nil
		}
		v, err := f.look(ctx, e, e.opens(ctx))
		if err != nil {
			return nil, err
		}
		x = v.x
		defer x.Close()
		if f.d.ino(f.n) != ino {
			return nil, nil
		}
	}
	buf := make([]byte, 4<<20)
	for {
		k, again, err := copyLocal(ctx, x, dir, buf)
		if err != nil || again {
			k.close()
		}
		if err != nil {
			return nil, err
		}
		if !again {
			return k, nil
		}
	}
}

// copyLocal reports again if an upload has ended meanwhile, so that the parts do
// not fit together.
func copyLocal(ctx context.Context, x *ingest.File, dir string, buf []byte) (k *kept, again bool, err error) {
	st := x.Stat()
	k = &kept{dir: dir, size: st.Size, mode: st.Mode, mtime: st.Mtime}
	if _, k.below, _, err = x.ReadAt(nil, 0); err != nil {
		return k, false, err
	}
	k.cut = min(k.below.Size, st.Size)
	for off := int64(0); off < st.Size; off += int64(len(buf)) {
		if err := ctx.Err(); err != nil {
			return k, false, err
		}
		n, below, gaps, err := x.ReadAt(buf, off)
		if err != nil && !errors.Is(err, io.EOF) {
			return k, false, err
		}
		if !identical(&below, &k.below) {
			return k, true, nil
		}
		at := off
		take := func(to int64) error {
			if at >= to {
				return nil
			}
			b := buf[at-off : to-off]
			if slices.ContainsFunc(b, func(c byte) bool { return c != 0 }) {
				if err := k.file(); err != nil {
					return err
				}
				if _, err := k.tmp.WriteAt(b, at); err != nil {
					return err
				}
			} else if k.tmp == nil {
				if err := k.file(); err != nil {
					return err
				}
			}
			k.add(at, to)
			return nil
		}
		for _, g := range gaps {
			if err := take(g.Off); err != nil {
				return k, false, err
			}
			at = g.Off + g.Len
		}
		if err := take(off + int64(n)); err != nil {
			return k, false, err
		}
	}
	return k, false, nil
}
