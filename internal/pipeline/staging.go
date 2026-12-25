package pipeline

import (
	"fmt"
	"math"
	"os"
	"sort"
	"sync"

	"github.com/tejaswankalluri/open-spacefs/internal/chunker"
)

// Options configures a Staging instance.
type Options struct {
	// Dir receives spilled dirty blocks (ADR-014 layout). Created if missing.
	Dir string
	// RamPoolBytes caps total resident staged bytes across all sessions.
	// Pressure spills completed blocks oldest-index-first. 0 disables the RAM
	// pool entirely (everything spills).
	RamPoolBytes int64
}

// Staging owns all write sessions, the shared RAM pool, and the spill
// directory. Safe for concurrent use; one instance per daemon.
type Staging struct {
	opts Options

	mu       sync.Mutex
	sessions map[string]*Session // key: space + "/" + uuid
	ram      int64               // resident bytes charged against RamPoolBytes
}

// NewStaging validates options and prepares the spill directory.
func NewStaging(opts Options) (*Staging, error) {
	if opts.Dir == "" {
		return nil, fmt.Errorf("pipeline: staging dir required")
	}
	if opts.RamPoolBytes < 0 {
		return nil, fmt.Errorf("pipeline: ram pool %d must be >= 0", opts.RamPoolBytes)
	}
	if err := os.MkdirAll(opts.Dir, 0o755); err != nil {
		return nil, fmt.Errorf("pipeline: mkdir %s: %w", opts.Dir, err)
	}
	return &Staging{opts: opts, sessions: map[string]*Session{}}, nil
}

// Open returns the writable session for (space, uuid), creating it if needed.
// path is the slash path commits publish the file under; baseSize is the
// file's committed size — writes past it extend with holes.
func (st *Staging) Open(space, uuid, path string, blockSize, baseSize int64) (*Session, error) {
	return st.open(space, uuid, path, blockSize, baseSize, nil)
}

// OpenCDC returns the writable session for (space, uuid) in CDC mode,
// creating it if needed. Staging granularity is the chunking target; commits
// through a CDC-enabled Committer cut v2 manifests (CommitCDC). The mode is
// fixed for the session's life: opening a live session in the other mode
// fails loudly instead of mixing fixed-block and CDC accounting.
func (st *Staging) OpenCDC(space, uuid, path string, opts chunker.Options, baseSize int64) (*Session, error) {
	if err := opts.Validate(); err != nil {
		return nil, err
	}
	return st.open(space, uuid, path, int64(opts.TargetSize), baseSize, &opts)
}

func (st *Staging) open(space, uuid, path string, blockSize, baseSize int64, cdc *chunker.Options) (*Session, error) {
	if space == "" || uuid == "" {
		return nil, fmt.Errorf("pipeline: space and uuid required")
	}
	if path == "" {
		return nil, fmt.Errorf("pipeline: path required")
	}
	if blockSize <= 0 {
		return nil, fmt.Errorf("pipeline: blockSize %d must be positive", blockSize)
	}
	st.mu.Lock()
	defer st.mu.Unlock()
	key := space + "/" + uuid
	if s := st.sessions[key]; s != nil {
		s.mu.Lock()
		closed := s.closed
		s.mu.Unlock()
		if !closed {
			if s.IsCDC() != (cdc != nil) {
				return nil, fmt.Errorf("pipeline: session %s mode mismatch (cdc=%v)", key, cdc != nil)
			}
			return s, nil
		}
		delete(st.sessions, key) // released earlier this process; start fresh
	}
	s := &Session{
		space:     space,
		uuid:      uuid,
		blockSize: blockSize,
		baseSize:  baseSize,
		cdc:       cdc,
		st:        st,
		size:      baseSize,
		blocks:    map[int64]*block{},
	}
	// No truncate applied yet: every committed byte is eligible for backfill.
	s.lowWater.Store(math.MaxInt64)
	s.path.Store(path)
	st.sessions[key] = s
	return s, nil
}

// Lookup fetches an existing session without creating one. A released
// session is not returned.
func (st *Staging) Lookup(space, uuid string) (*Session, bool) {
	st.mu.Lock()
	s, ok := st.sessions[space+"/"+uuid]
	st.mu.Unlock()
	if !ok {
		return nil, false
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return s, !s.closed
}

// Sessions returns every live session (shutdown drain, status plumbing).
func (st *Staging) Sessions() []*Session {
	st.mu.Lock()
	defer st.mu.Unlock()
	out := make([]*Session, 0, len(st.sessions))
	for _, s := range st.sessions {
		out = append(out, s)
	}
	return out
}

// Forget drops the registry entry for a released session.
func (st *Staging) Forget(s *Session) {
	st.mu.Lock()
	defer st.mu.Unlock()
	key := s.space + "/" + s.uuid
	if cur := st.sessions[key]; cur == s {
		delete(st.sessions, key)
	}
}

// take charges n bytes to the pool. Callers hold their session lock; the pool
// mutex is only touched for the counter.
func (st *Staging) take(n int64) {
	st.mu.Lock()
	st.ram += n
	st.mu.Unlock()
}

// give returns n bytes to the pool.
func (st *Staging) give(n int64) {
	st.mu.Lock()
	st.ram -= n
	if st.ram < 0 {
		st.ram = 0
	}
	st.mu.Unlock()
}

// maybeSpill enforces the RAM budget by moving whole blocks of this session
// out of RAM, lowest index first, skipping blocks whose bytes an upload is
// reading (they are snapshotted copies, but re-spilling mid-upload would race
// the readback path). Caller must hold s.mu (WriteAt invokes it inline);
// never blocks on I/O errors — those surface on the next operation touching
// that block.
func (st *Staging) maybeSpill(s *Session) {
	st.mu.Lock()
	over := st.opts.RamPoolBytes <= 0 || st.ram > st.opts.RamPoolBytes
	st.mu.Unlock()
	if !over {
		return
	}
	for _, idx := range sortedResident(s) {
		st.mu.Lock()
		under := st.opts.RamPoolBytes > 0 && st.ram <= st.opts.RamPoolBytes
		st.mu.Unlock()
		if under {
			return
		}
		b := s.blocks[idx]
		if b == nil || !b.resident || b.state == blockUploading {
			continue
		}
		if err := s.spillLocked(b, idx); err != nil {
			return // disk full or similar: keep serving from RAM, retry later
		}
	}
}

// sortedResident lists indexes of in-RAM blocks ascending.
func sortedResident(s *Session) []int64 {
	var out []int64
	for idx, b := range s.blocks {
		if b.resident {
			out = append(out, idx)
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i] < out[j] })
	return out
}

// ResidentBytes reports the current RAM pool charge (tests, status).
func (st *Staging) ResidentBytes() int64 {
	st.mu.Lock()
	defer st.mu.Unlock()
	return st.ram
}
