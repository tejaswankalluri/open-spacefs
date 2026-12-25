package collector

import (
	"time"

	"github.com/tejaswankalluri/open-spacefs/internal/metalog"
	"github.com/tejaswankalluri/open-spacefs/internal/pack"
)

const memoryFormat = 1

// Memory is what a machine knows from its earlier sweeps of one drive. A Collector
// keeps it in its file.
type Memory struct {
	Format int        `json:"format"`
	Space  string     `json:"space"`
	LogID  metalog.ID `json:"log_id"`
	// Time and End are of the last complete sweep: the server's time in Unix
	// milliseconds, and the end of the log. Checkpoint is the one it began with, and
	// CheckpointSince when a sweep first did so.
	Time            int64      `json:"time"`
	End             uint64     `json:"end"`
	EndNonce        metalog.ID `json:"end_nonce"`
	Checkpoint      uint64     `json:"checkpoint"`
	CheckpointSince int64      `json:"checkpoint_since"`
	// Packs are those that every sweep since then has found to be garbage of the
	// same kind.
	Packs map[pack.ID]Entry `json:"packs"`
	// Lists are the pages with the chunk lists of long files.
	Lists map[pack.Hash]List `json:"lists,omitempty"`
	// Alarm are packs that were dead and then in use. That cannot be, so either this
	// package or the log is wrong, and nothing may be deleted until somebody has
	// looked at it.
	Alarm []pack.ID `json:"alarm,omitempty"`

	show bool // from a sweep without Config.Local
}

// Entry says since when a pack is garbage, by the server's clock.
type Entry struct {
	Reason Reason `json:"reason"`
	Since  int64  `json:"since"` // Unix milliseconds
}

// List is what a page with a chunk list says. It is known by the hash of the page.
type List struct {
	Len   int64             `json:"len"`              // bytes of the file it covers
	Packs map[pack.ID]int64 `json:"packs,omitempty"`  // and how many bytes of each it uses
	Block int64             `json:"blocks,omitempty"` // bytes in blocks of v1/v2
}

// usable returns m if it is about this log and not from the future, or else an
// empty one. now is the server's time.
func (m *Memory) usable(space string, logID metalog.ID, now time.Time) *Memory {
	if m == nil || m.Format != memoryFormat || m.Space != space || m.LogID != logID {
		return &Memory{}
	}
	if now.Before(time.UnixMilli(m.Time).Add(-clockSlack)) {
		// One of the times is wrong, so no wait can be trusted. The rest does not
		// depend on the time.
		c := *m
		c.Packs, c.Time, c.CheckpointSince = nil, 0, 0
		return &c
	}
	return m
}

// restart returns a memory in which all waits begin again. An alarm stays.
func (m *Memory) restart() *Memory {
	if m == nil {
		return nil
	}
	return &Memory{Format: m.Format, Space: m.Space, LogID: m.LogID, Alarm: m.Alarm}
}

// rebuilt is restart for a new local namespace. What it knows about the end of the log
// stays, so that the next sweep can tell if that was lost.
func (m *Memory) rebuilt() *Memory {
	n := m.restart()
	if n != nil {
		n.Time, n.End, n.EndNonce = m.Time, m.End, m.EndNonce
	}
	return n
}
