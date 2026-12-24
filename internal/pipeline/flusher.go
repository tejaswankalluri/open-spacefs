package pipeline

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"github.com/tejaswankalluri/open-spacefs/internal/store"
	"github.com/tejaswankalluri/open-spacefs/proto"
)

// Journal receives durable-upload notifications so crash recovery can reason
// about which staged blocks already reached the object store (architecture
// §5.3). The SQLite-backed GroupJournal provides the implementation; nil is
// valid and disables recording.
type Journal interface {
	// StageBlock records that block idx of a file exists under key.
	StageBlock(space, uuid string, idx int64, key string) error
	// ManifestCommitted records that a file's manifest version was published.
	ManifestCommitted(space, uuid string, version int64) error
}

// Stats is a point-in-time snapshot of flusher activity.
type Stats struct {
	Queued      int   // jobs waiting or running
	Uploads     int64 // completed PUTs
	Failures    int64 // uploads abandoned after retries
	InFlightMax int64 // observed concurrency ceiling (bounded by workers)
}

type job struct {
	ses *Session
	idx int64
}

// Flusher uploads completed dirty blocks with bounded parallelism. PUTs are
// idempotent (content-addressed keys), so retries and duplicate submissions
// are always safe.
type Flusher struct {
	b       store.Backend
	journal Journal
	workers int

	ch       chan job
	wg       sync.WaitGroup
	stopOnce sync.Once
	stop     chan struct{}

	mu       sync.Mutex
	pending  int
	cond     *sync.Cond
	inflight int
	maxSeen  int64
	uploads  int64
	failures int64
}

const queueDepth = 1024

// maxPutAttempts bounds transient-failure retries per block; permanent errors
// fail on first sight and surface via FlushAll/Stats. The S3 adapter makes up to
// 3 attempts of its own within each of these.
const maxPutAttempts = 5

var backoffSteps = []time.Duration{
	50 * time.Millisecond,
	100 * time.Millisecond,
	200 * time.Millisecond,
	400 * time.Millisecond,
	800 * time.Millisecond,
}

// NewFlusher starts workers draining submissions until Close. journal may be nil.
func NewFlusher(b store.Backend, workers int, journal Journal) (*Flusher, error) {
	if b == nil {
		return nil, fmt.Errorf("pipeline: nil store backend")
	}
	if workers < 1 || workers > 64 {
		return nil, fmt.Errorf("pipeline: flusher workers %d out of range 1..64", workers)
	}
	f := &Flusher{
		b:       b,
		journal: journal,
		workers: workers,
		ch:      make(chan job, queueDepth),
		stop:    make(chan struct{}),
	}
	f.cond = sync.NewCond(&f.mu)
	for i := 0; i < workers; i++ {
		f.wg.Add(1)
		go f.worker()
	}
	return f, nil
}

func (f *Flusher) worker() {
	defer f.wg.Done()
	for {
		select {
		case j := <-f.ch:
			f.process(j)
			f.mu.Lock()
			f.pending--
			if f.pending == 0 {
				f.cond.Broadcast()
			}
			f.mu.Unlock()
		case <-f.stop:
			return
		}
	}
}

// Submit schedules an async upload of block idx. Re-submissions of an
// up-to-date uploaded block re-run but converge (idempotent key).
func (f *Flusher) Submit(ses *Session, idx int64) error {
	select {
	case <-f.stop:
		return ErrClosed
	default:
	}
	f.mu.Lock()
	f.pending++
	f.mu.Unlock()
	select {
	case f.ch <- job{ses: ses, idx: idx}:
		return nil
	case <-f.stop:
		f.mu.Lock()
		f.pending--
		f.mu.Unlock()
		return ErrClosed
	}
}

// WaitIdle blocks until every queued job finished or ctx expires.
func (f *Flusher) WaitIdle(ctx context.Context) error {
	done := make(chan struct{})
	go func() {
		f.mu.Lock()
		for f.pending > 0 {
			f.cond.Wait()
		}
		f.mu.Unlock()
		close(done)
	}()
	select {
	case <-done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// FlushAll uploads every complete dirty block of ses and waits for them.
// It returns the last permanent failure, if any; transient failures retry
// internally before surfacing as permanent.
func (f *Flusher) FlushAll(ctx context.Context, ses *Session) error {
	var err error
	for _, idx := range ses.CompleteBlocks() {
		if serr := f.Submit(ses, idx); serr != nil {
			return serr
		}
	}
	if werr := f.WaitIdle(ctx); werr != nil {
		err = werr
	}
	if s := f.Stats(); s.Failures > 0 && err == nil {
		err = fmt.Errorf("pipeline: %d block upload(s) failed", s.Failures)
	}
	return err
}

// process performs one upload attempt cycle for a block snapshot.
func (f *Flusher) process(j job) {
	f.trackInflight(+1)
	defer f.trackInflight(-1)

	data, gen, ok := j.ses.snapshot(j.idx)
	if !ok {
		return // dropped/truncated before we ran
	}
	key, err := f.PutBlock(context.Background(), j.ses.Space(), data)
	if err != nil {
		f.mu.Lock()
		f.failures++
		f.mu.Unlock()
		slog.Error("pipeline: block upload failed",
			"space", j.ses.Space(), "uuid", j.ses.UUID(), "idx", j.idx, "err", err)
		return
	}

	if restaged := j.ses.markUploaded(j.idx, gen, key); restaged {
		// The block was rewritten while its upload ran; enqueue the newer
		// bytes so storage converges to the latest content.
		if serr := f.Submit(j.ses, j.idx); serr != nil {
			slog.Warn("pipeline: restage submit failed",
				"space", j.ses.Space(), "uuid", j.ses.UUID(), "idx", j.idx, "err", serr)
		}
		return
	}
	f.mu.Lock()
	f.uploads++
	f.mu.Unlock()

	if f.journal != nil {
		if jerr := f.journal.StageBlock(j.ses.Space(), j.ses.UUID(), j.idx, key); jerr != nil {
			slog.Warn("pipeline: journal stage_block failed",
				"space", j.ses.Space(), "uuid", j.ses.UUID(), "idx", j.idx, "err", jerr)
		}
	}
}

// PutBlock uploads one block payload synchronously under the transient-retry
// policy and returns its content key. Shared by background jobs and by
// Committer's merged/tail/zero-block composition. It does not touch session
// state or the journal — callers own both.
func (f *Flusher) PutBlock(ctx context.Context, space string, data []byte) (string, error) {
	key := hashKey(data)
	objKey := proto.BlockKey(space, key)
	var err error
	for attempt := 0; attempt < maxPutAttempts; attempt++ {
		err = f.b.Put(ctx, objKey, bytes.NewReader(data), int64(len(data)))
		if err == nil || !store.IsTransient(err) || attempt == maxPutAttempts-1 {
			break
		}
		if cerr := sleepBackoff(ctx, attempt); cerr != nil {
			err = fmt.Errorf("%w (last error: %w)", cerr, err)
			break
		}
	}
	if err != nil {
		return "", fmt.Errorf("pipeline: put %s: %w", objKey, err)
	}
	return key, nil
}

func (f *Flusher) trackInflight(delta int) {
	f.mu.Lock()
	f.inflight += delta
	if d := int64(f.inflight); d > f.maxSeen {
		f.maxSeen = d
	}
	f.mu.Unlock()
}

// Stats reports counters (tests, status plumbing).
func (f *Flusher) Stats() Stats {
	f.mu.Lock()
	defer f.mu.Unlock()
	return Stats{
		Queued:      f.pending,
		Uploads:     f.uploads,
		Failures:    f.failures,
		InFlightMax: f.maxSeen,
	}
}

// Close stops accepting work; queued jobs are abandoned (their sessions stay
// dirty and consistent — nothing half-happens because PUTs are atomic).
func (f *Flusher) Close() {
	f.stopOnce.Do(func() {
		close(f.stop)
		f.wg.Wait()
	})
}

func hashKey(data []byte) string {
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:])
}

// sleepBackoff waits before the next attempt, or returns ctx's error early.
func sleepBackoff(ctx context.Context, attempt int) error {
	t := time.NewTimer(backoffSteps[min(attempt, len(backoffSteps)-1)])
	defer t.Stop()
	select {
	case <-t.C:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}
