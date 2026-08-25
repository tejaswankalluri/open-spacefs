package pipeline

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"github.com/tejaswankalluri/open-spacefs/internal/meta"
)

// Journal op names stored in the payload column's sibling.
const (
	OpStageBlock        = "stage_block"
	OpManifestCommitted = "manifest_commit"
)

// stageBlockPayload / manifestCommitPayload are the JSON documents stored in
// journal.payload. Field names are part of the recovery contract.
type stageBlockPayload struct {
	Idx int64  `json:"idx"`
	Key string `json:"key"`
}

type manifestCommitPayload struct {
	Version int64 `json:"version"`
}

// GroupJournal is the production Journal implementation: entries are acked
// from RAM (POSIX durability contract — write() may be acknowledged before
// anything is persisted) and drained to SQLite as batched transactions every
// groupInterval or groupMaxBytes, whichever comes first. A crash losing
// unflushed entries can only leave undetected orphans, which mount-time
// recovery sweeps anyway; Flush() forces a drain for fsync-class callers.
type GroupJournal struct {
	db       *meta.DB
	interval time.Duration
	maxBytes int64

	mu        sync.Mutex
	buf       []queuedEntry
	bytes     int64
	flushCh   chan chan error // forced drains (Flush)
	stop      chan struct{}
	stopped   chan struct{}
	closeOnce sync.Once
}

type queuedEntry struct {
	space, uuid, op string
	payload         []byte
}

const (
	groupInterval = 5 * time.Millisecond
	groupMaxBytes = 64 << 10
)

var _ Journal = (*GroupJournal)(nil)

// NewGroupJournal starts the background drain loop.
func NewGroupJournal(db *meta.DB, interval time.Duration, maxBytes int64) *GroupJournal {
	if interval <= 0 {
		interval = groupInterval
	}
	if maxBytes <= 0 {
		maxBytes = groupMaxBytes
	}
	g := &GroupJournal{
		db:       db,
		interval: interval,
		maxBytes: maxBytes,
		flushCh:  make(chan chan error),
		stop:     make(chan struct{}),
		stopped:  make(chan struct{}),
	}
	go g.loop()
	return g
}

func (g *GroupJournal) enqueue(space, uuid, op string, payload []byte) error {
	g.mu.Lock()
	g.buf = append(g.buf, queuedEntry{space: space, uuid: uuid, op: op, payload: payload})
	g.bytes += int64(len(payload))
	over := g.bytes >= g.maxBytes
	g.mu.Unlock()
	if over {
		return g.Flush(context.Background())
	}
	return nil
}

// StageBlock records that block idx exists under key. Acked from RAM: it only
// errors when a forced size-threshold flush fails mid-call.
func (g *GroupJournal) StageBlock(space, uuid string, idx int64, key string) error {
	p, err := json.Marshal(stageBlockPayload{Idx: idx, Key: key})
	if err != nil {
		return fmt.Errorf("pipeline: journal marshal stage_block: %w", err)
	}
	return g.enqueue(space, uuid, OpStageBlock, p)
}

// ManifestCommitted records that version was published for uuid.
func (g *GroupJournal) ManifestCommitted(space, uuid string, version int64) error {
	p, err := json.Marshal(manifestCommitPayload{Version: version})
	if err != nil {
		return fmt.Errorf("pipeline: journal marshal manifest_commit: %w", err)
	}
	return g.enqueue(space, uuid, OpManifestCommitted, p)
}

// Flush drains buffered entries synchronously (fsync seam).
func (g *GroupJournal) Flush(ctx context.Context) error {
	ch := make(chan error, 1)
	select {
	case g.flushCh <- ch:
	case <-g.stop:
		return ErrClosed
	}
	select {
	case err := <-ch:
		return err
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (g *GroupJournal) loop() {
	defer close(g.stopped)
	ticker := time.NewTicker(g.interval)
	defer ticker.Stop()
	for {
		select {
		case <-ticker.C:
			g.drain()
		case ch := <-g.flushCh:
			ch <- g.drain()
		case <-g.stop:
			g.drain()
			return
		}
	}
}

// drain swaps the buffer and persists it as one transaction. Errors are
// logged and dropped: per the POSIX ack contract a lost journal entry can
// never corrupt storage, only defer orphan detection to the next sweep.
func (g *GroupJournal) drain() error {
	g.mu.Lock()
	batch := g.buf
	g.buf = nil
	g.bytes = 0
	g.mu.Unlock()
	if len(batch) == 0 {
		return nil
	}

	entries := make([]meta.JournalEntry, len(batch))
	for i, e := range batch {
		entries[i] = meta.JournalEntry{Space: e.space, FileUUID: e.uuid, Op: e.op, Payload: e.payload}
	}
	if err := g.db.JournalAppendBatch(entries); err != nil {
		slog.Error("pipeline: journal flush failed; entries lost (orphans swept at mount)",
			"count", len(batch), "err", err)
		return err
	}
	return nil
}

// Close drains remaining entries and stops the loop.
func (g *GroupJournal) Close() {
	g.closeOnce.Do(func() {
		close(g.stop)
		<-g.stopped
	})
}
