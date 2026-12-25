package pipeline

import (
	"bytes"
	"context"
	"time"
)

// Pending is what is not uploaded yet, and how the uploads are doing.
type Pending struct {
	Files  int       `json:"files"`
	Bytes  int64     `json:"bytes"` // without the blocks that are there already
	Oldest time.Time `json:"oldest,omitzero"`
	Names  []string  `json:"names,omitempty"` // the oldest ones first, not all if there are many

	Moved    time.Time `json:"moved,omitzero"`    // when bytes were sent last
	Uploaded time.Time `json:"uploaded,omitzero"` // when less was left than before
	Failed   time.Time `json:"failed,omitzero"`   // when one failed last
	Error    string    `json:"error,omitempty"`   // why, if none has worked since
}

// Stalled reports whether waiting longer makes no sense, for somebody who waits since
// the given time.
func (p *Pending) Stalled(since time.Time, patience time.Duration) bool {
	long := func(last time.Time) bool {
		if last.Before(since) {
			last = since
		}
		return time.Since(last) >= patience
	}
	// Without a working network, bytes may move again and again and never arrive.
	return long(p.Moved) && long(p.Uploaded) || p.Error != "" && long(p.Uploaded)
}

// health is what the Flusher knows of the uploads. Guarded by its mu.
type health struct {
	moved, uploaded, failed time.Time
	err                     error
}

// Report tells that the upload of something has failed, or that less is left than before.
// A block that was sent does not count by itself: if the last step fails each time, it may
// be sent again and again.
func (f *Flusher) Report(err error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err != nil {
		f.health.failed, f.health.err = time.Now(), err
		return
	}
	f.health.uploaded, f.health.err = time.Now(), nil
}

// Health fills in how the uploads are doing.
func (f *Flusher) Health(p *Pending) {
	f.mu.Lock()
	defer f.mu.Unlock()
	h := f.health
	p.Moved, p.Uploaded, p.Failed = h.moved, h.uploaded, h.failed
	if h.err != nil {
		p.Error = h.err.Error()
	}
}

// put uploads and notes that bytes move.
func (f *Flusher) put(ctx context.Context, key string, data []byte) error {
	err := f.b.Put(ctx, key, &sending{bytes.NewReader(data), f}, int64(len(data)))
	if err != nil && ctx.Err() == nil {
		f.Report(err)
	}
	return err
}

// sending notes when bytes are taken from r. It has the methods that the store looks
// for, to start again after an error.
type sending struct {
	r *bytes.Reader
	f *Flusher
}

func (s *sending) Seek(off int64, whence int) (int64, error) { return s.r.Seek(off, whence) }

func (s *sending) Read(p []byte) (int, error) {
	n, err := s.r.Read(p)
	s.f.moved(n)
	return n, err
}

func (s *sending) ReadAt(p []byte, off int64) (int, error) {
	n, err := s.r.ReadAt(p, off)
	s.f.moved(n)
	return n, err
}

func (f *Flusher) moved(n int) {
	if n > 0 {
		f.mu.Lock()
		f.health.moved = time.Now()
		f.mu.Unlock()
	}
}

// Unsent returns how many staged bytes are not uploaded. It does not wait for a write
// that waits for the network itself: ok is false then.
func (s *Session) Unsent() (n int64, ok bool) {
	if !s.mu.TryLock() {
		return 0, false
	}
	defer s.mu.Unlock()
	for _, b := range s.blocks {
		if b.state == blockDirty || b.state == blockUploading {
			n += b.length
		}
	}
	return n, true
}
