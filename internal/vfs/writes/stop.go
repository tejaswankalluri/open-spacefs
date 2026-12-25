package writes

import (
	"bytes"
	"cmp"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"slices"
	"syscall"
	"time"

	"github.com/tejaswankalluri/open-spacefs/internal/pipeline"
)

func (w *Registry) stopping() bool {
	select {
	case <-w.stop:
		return true
	default:
		return false
	}
}

// refuse returns the error for a change that comes while the daemon ends.
func (w *Registry) refuse(ent *Entry) error {
	if ent != nil {
		ent.broken.Store(true)
	}
	return fmt.Errorf("ospacefs-writes: the drive is being unmounted: %w", syscall.EIO)
}

// maxNames is how many files Pending names.
const maxNames = 100

// unsaved returns the files with changes that are not uploaded, the oldest first.
func (w *Registry) unsaved() []*Entry {
	since := map[*Entry]int64{} // they change meanwhile
	var out []*Entry
	for _, ent := range w.snapshotEntries() {
		if t := ent.dirtySince.Load(); t != 0 && !ent.removed.Load() {
			since[ent] = t
			out = append(out, ent)
		}
	}
	slices.SortFunc(out, func(a, b *Entry) int {
		return cmp.Or(cmp.Compare(since[a], since[b]), cmp.Compare(a.sess.Path(), b.sess.Path()))
	})
	return out
}

// Pending says what is not uploaded yet.
func (w *Registry) Pending() pipeline.Pending {
	var p pipeline.Pending
	for _, ent := range w.unsaved() {
		since := ent.dirtySince.Load()
		if since == 0 {
			continue // just now
		}
		if n, ok := ent.sess.Unsent(); ok {
			ent.unsent.Store(n)
		}
		p.Files++
		p.Bytes += ent.unsent.Load()
		if t := time.Unix(0, since); p.Oldest.IsZero() || t.Before(p.Oldest) {
			p.Oldest = t
		}
		if len(p.Names) < maxNames {
			p.Names = append(p.Names, ent.sess.Path())
		}
	}
	w.pendingMu.Lock()
	if p.Files < w.files || p.Bytes < w.bytes {
		w.d.Flusher.Report(nil)
	}
	w.files, w.bytes = p.Files, p.Bytes
	w.pendingMu.Unlock()
	w.d.Flusher.Health(&p)
	return p
}

// StopOptions says what to do with files that are not uploaded.
type StopOptions struct {
	Dir      string          // gets a folder with them, see pipeline.UnsavedDir
	Patience time.Duration   // how long the uploads may make no progress
	GiveUp   <-chan struct{} // closed if there is no time to upload anything more
	MaxWait  time.Duration   // the longest pause between two tries; 0 = default
}

// saved is the copy of a file in the folder.
type saved struct {
	name string
	seq  uint64
	part bool // parts are missing
	half bool // see Registry.half
}

// Stop ends all writing. What is not uploaded is put into a folder on this computer
// first, since the daemon may be killed at any time. Then it is uploaded, and deleted
// from the folder when that has worked. Stop returns when each file is in the bucket or
// in the folder, and not before.
func (w *Registry) Stop(o StopOptions) {
	close(w.stop)
	started := time.Now()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go func() {
		tick := time.NewTicker(100 * time.Millisecond)
		defer tick.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-o.GiveUp:
				cancel()
			case <-tick.C:
				if p := w.Pending(); p.Stalled(started, o.Patience) {
					cancel()
				}
			}
		}
	}()

	s := &stop{w: w, dir: o.Dir, copies: map[*Entry]saved{}}
	if o.MaxWait <= 0 {
		o.MaxWait = 5 * time.Second
	}
	for wait := min(200*time.Millisecond, o.MaxWait); ; wait = min(wait*2, o.MaxWait) {
		ok := s.saveAll()
		if ok {
			s.upload(ctx)
		} else { // it is the only chance
			s.upload(context.Background())
		}
		if ok = s.saveAll() && ok; ok && (ctx.Err() != nil || len(s.uploadable()) == 0) {
			break
		}
		select { // the disk may be full, or the network away
		case <-time.After(wait):
		case <-ctx.Done():
			time.Sleep(200 * time.Millisecond)
		}
	}
	s.complete()
	for ent, c := range s.copies {
		slog.Error("ospacefs-writes: not uploaded, but kept on this computer",
			"path", ent.sess.Path(), "file", c.name)
	}
	for _, ent := range w.snapshotEntries() {
		_ = ent.sess.Release()
	}
	w.mu.Lock()
	w.entries = map[string]*Entry{}
	w.mu.Unlock()
	w.pendingMu.Lock()
	w.files, w.bytes = 0, 0 // that is no progress
	w.pendingMu.Unlock()
}

type stop struct {
	w      *Registry
	dir    string
	folder *pipeline.UnsavedFolder
	copies map[*Entry]saved
}

// saveAll puts what is not uploaded into the folder, as far as it is not there yet, and
// deletes from it what has been uploaded.
func (s *stop) saveAll() (ok bool) {
	ok = true
	for ent, c := range s.copies {
		if ent.dirtySince.Load() == 0 || ent.removed.Load() {
			s.drop(ent, c)
		}
	}
	for _, ent := range s.w.unsaved() {
		c, there := s.copies[ent]
		if there && c.seq == ent.sess.Seq() && c.half == s.w.half(ent) {
			continue
		}
		if err := s.save(ent); err != nil {
			ok = false
			s.w.d.Flusher.Report(fmt.Errorf("keep %s on this computer: %w", ent.sess.Path(), err))
			slog.Error("ospacefs-writes: a file is neither uploaded nor kept; trying again", "path", ent.sess.Path(), "err", err)
			continue
		}
		if there {
			_ = s.folder.Remove(c.name)
		}
	}
	return ok
}

func (s *stop) drop(ent *Entry, c saved) {
	if err := s.folder.Remove(c.name); err != nil {
		slog.Warn("ospacefs-writes: a file is uploaded and also kept", "file", c.name, "err", err)
	}
	delete(s.copies, ent)
}

// save writes what is staged of a file. That needs no network.
func (s *stop) save(ent *Entry) (err error) {
	if s.folder == nil {
		if s.folder, err = pipeline.NewUnsavedFolder(s.dir); err != nil {
			return err
		}
	}
	c := saved{seq: ent.sess.Seq(), half: s.w.half(ent)}
	// It has this ending until it is known to be whole.
	c.name, err = s.folder.Name(ent.sess.Path(), ent.sess.UUID(), pipeline.Incomplete)
	if err != nil {
		return err
	}
	f, err := os.OpenFile(c.name, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		_ = s.folder.Remove(c.name)
		return err
	}
	c.part, err = image(ent, f, ent.sess.ReadAt)
	if err = errors.Join(err, f.Close()); err == nil && !c.part && !c.half {
		c.name, err = s.whole(ent, c.name)
	}
	if err != nil {
		_ = s.folder.Remove(c.name)
		return err
	}
	s.copies[ent] = c
	return nil
}

// whole takes the ending away.
func (s *stop) whole(ent *Entry, name string) (string, error) {
	to, err := s.folder.Name(ent.sess.Path(), ent.sess.UUID(), "")
	if err == nil {
		err = os.Rename(name, to)
	}
	if err != nil {
		return name, err
	}
	_ = s.folder.Remove(name) // what belongs to the former name
	return to, nil
}

// image writes the file to f. Bytes that read does not have are left out.
func image(ent *Entry, f *os.File, read func([]byte, int64) (int, error)) (part bool, err error) {
	bs := ent.sess.BlockSize()
	buf := make([]byte, bs)
	zeros := make([]byte, bs)
	size := ent.sess.Size()
	for off := int64(0); off < size; off += bs {
		n, err := read(buf[:min(bs, size-off)], off)
		if errors.Is(err, pipeline.ErrNotStaged) {
			part = true
		} else if err != nil && !errors.Is(err, io.EOF) {
			return part, err
		}
		if bytes.Equal(buf[:n], zeros[:n]) {
			continue // a file can have large holes
		}
		if _, err := f.WriteAt(buf[:n], off); err != nil {
			return part, err
		}
	}
	return part, f.Truncate(size)
}

// half reports whether a program was perhaps not done with a file. If it was only
// appended to, that does not matter.
func (w *Registry) half(ent *Entry) bool {
	return !ent.onlyAppended() && (ent.broken.Load() || w.InUse != nil && w.InUse(ent))
}

func (s *stop) uploadable() []*Entry {
	return slices.DeleteFunc(s.w.unsaved(), s.w.half)
}

// upload tries each file once.
func (s *stop) upload(ctx context.Context) {
	for _, ent := range s.uploadable() {
		s.w.submitComplete(ent)
	}
	for _, ent := range s.uploadable() {
		// The next write may just be on its way. It is refused, and then the file is half.
		quiet := time.Until(time.Unix(0, ent.lastWrite.Load()).Add(min(s.w.d.CommitIdle, defaultCommitIdle)))
		select {
		case <-ctx.Done():
			return
		case <-time.After(quiet):
		}
		if ent.dirtySince.Load() == 0 || s.w.half(ent) || s.w.d.Flusher.WaitIdle(ctx) != nil {
			continue
		}
		if _, err := s.w.commitEntry(ctx, ent); err != nil {
			slog.Warn("ospacefs-writes: upload before the end", "path", ent.sess.Path(), "err", err)
			continue
		}
		if c, there := s.copies[ent]; there && ent.dirtySince.Load() == 0 {
			s.drop(ent, c)
		}
	}
}

// completeTime is how long complete may take. Without a network, each read takes that
// long and fails.
const completeTime = 10 * time.Second

// complete reads what is missing in the copies from the bucket or the cache.
func (s *stop) complete() {
	stop := time.Now().Add(completeTime)
	for ent, c := range s.copies {
		if !c.part {
			continue
		}
		done := make(chan error, 1)
		go func() { done <- s.fill(ent, c.name) }()
		select {
		case err := <-done:
			if err != nil {
				slog.Warn("ospacefs-writes: parts of a kept file are missing", "file", c.name, "err", err)
				continue // the others may be all right
			}
			if c.half {
				continue
			}
			if name, err := s.whole(ent, c.name); err == nil {
				c.name = name
				s.copies[ent] = c
			}
		case <-time.After(time.Until(stop)):
			slog.Warn("ospacefs-writes: parts of a kept file are missing", "file", c.name)
			return
		}
	}
}

func (s *stop) fill(ent *Entry, name string) error {
	f, err := os.OpenFile(name, os.O_WRONLY, 0)
	if err != nil {
		return err
	}
	_, err = image(ent, f, func(p []byte, off int64) (int, error) { return s.w.ReadAt(ent, p, off) })
	return errors.Join(err, f.Close())
}
