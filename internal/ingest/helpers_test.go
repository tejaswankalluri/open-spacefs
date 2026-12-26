package ingest

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"maps"
	"math/rand/v2"
	"os"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/tejaswankalluri/open-spacefs/internal/checkpoint"
	"github.com/tejaswankalluri/open-spacefs/internal/metalog"
	"github.com/tejaswankalluri/open-spacefs/internal/nsdb"
	"github.com/tejaswankalluri/open-spacefs/internal/pack"
	"github.com/tejaswankalluri/open-spacefs/internal/store"
	"github.com/tejaswankalluri/open-spacefs/internal/wal"
)

const (
	space = "sp"
	root  = metalog.RootIno
)

var bg = context.Background()

func check(t testing.TB, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func wantErr(t testing.TB, err, want error) {
	t.Helper()
	if !errors.Is(err, want) {
		t.Fatalf("got error %v, want %v", err, want)
	}
}

var heavySlots = make(chan struct{}, 3)

// heavy is t.Parallel for tests that hold a lot of memory.
func heavy(t *testing.T) {
	t.Parallel()
	heavySlots <- struct{}{}
	t.Cleanup(func() { <-heavySlots })
}

// scale divides the sizes of load tests, so that the default suite does not take long.
// -large runs them in full size.
func scale() int {
	if *large || slow > 1 {
		return slow
	}
	return 4
}

// journal is what a test did, to print when it fails.
type journal struct {
	mu    sync.Mutex
	lines []string
}

func (j *journal) add(format string, args ...any) {
	j.mu.Lock()
	defer j.mu.Unlock()
	j.lines = append(j.lines, fmt.Sprintf(format, args...))
}

func (j *journal) print(t testing.TB) {
	j.mu.Lock()
	defer j.mu.Unlock()
	for _, l := range j.lines {
		t.Log(l)
	}
}

// gate is the end of a process: from call killAt on, nothing it does has an
// effect any more.
type gate struct {
	mu     sync.Mutex
	n      int
	killAt int
	after  bool // the fatal call still has its effect, but nobody hears of it
	dead   bool
	at     string // the fatal call
}

var errKilled = errors.New("test: process is dead")

func (g *gate) run(name string, op func() error) error {
	g.mu.Lock()
	if g.dead {
		g.mu.Unlock()
		return errKilled
	}
	g.n++
	last := g.n == g.killAt
	if last {
		g.dead, g.at = true, name
	}
	g.mu.Unlock()
	if last {
		if g.after {
			_ = op()
		}
		return errKilled
	}
	return op()
}

func (g *gate) kill() { g.mu.Lock(); g.dead = true; g.mu.Unlock() }
func (g *gate) isDead() bool {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.dead
}

// memWAL is a WAL in memory that can lose power.
var errDisk = errors.New("test: the disk does not take it")

type memWAL struct {
	id         uint64
	noDone     atomic.Bool  // no room for a done record
	flaky      atomic.Int32 // of 100 appends so many fail
	mu         sync.Mutex
	recs       map[uint64]*memRec
	last       uint64
	synced     uint64
	used       int64
	maxBytes   int64
	maxRecords int
	maxPayload int64
	zombies    map[uint64]*memRec // released, but a power loss may bring them back
	late       map[uint64]bool    // records that were late at some time, for checkTouch
	begun      map[uint64]bool    // records that some commit was for, for checkTouch
	syncErr    error
	done       []savedDone              // the last few
	intents    map[metalog.TxnID]uint64 // all there ever were
	syncs      int
	onAppend   func(wal.Header, uint64, []byte)
	onRead     func()            // once
	onLoss     func(keep uint64) // later records never existed
	holed      bool              // a test has taken out a needed record, so checkReplay has nothing to compare
}

type savedDone struct {
	doneRec
	seq uint64
}

type memRec struct {
	wal.Record
	data []byte
}

func newMemWAL() *memWAL {
	return &memWAL{id: rand.Uint64(), recs: map[uint64]*memRec{}, zombies: map[uint64]*memRec{}, intents: map[metalog.TxnID]uint64{}, maxBytes: 256 << 20, maxRecords: 1 << 20, maxPayload: 16 << 20}
}

func (w *memWAL) ID() uint64 { return w.id }

func (w *memWAL) Append(ctx context.Context, h wal.Header, parts ...[]byte) (wal.Location, error) {
	data := bytes.Join(parts, nil)
	if int64(len(data)) > w.MaxPayload() {
		return wal.Location{}, wal.ErrTooLarge
	}
	n := int64(len(data)) + 80
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.syncErr != nil {
		return wal.Location{}, wal.ErrSyncFailed
	}
	if n := w.flaky.Load(); n > 0 && rand.Int32N(100) < n {
		// A change that finds no room waits for the upload, see below.
		if slices.Contains([]uint16{recDone, recNext, recIntent, recStream}, h.Type) && rand.IntN(3) == 0 {
			return wal.Location{}, context.DeadlineExceeded
		}
		return wal.Location{}, errDisk
	}
	if w.noDone.Load() && h.Type == recDone || w.used+n > w.maxBytes || len(w.recs) >= w.maxRecords {
		// The real one waits. Here that would be forever: the caller has a lock that
		// others wait for, and meanwhile the time of a test stands still.
		return wal.Location{}, context.DeadlineExceeded
	}
	w.last += 1 + uint64(rand.IntN(2))
	loc := wal.Location{Seq: w.last, Length: int64(len(data))}
	w.recs[w.last] = &memRec{wal.Record{Header: h, Location: loc}, data}
	w.used += n
	switch h.Type {
	case recDone:
		if d, err := decodeDone(data); err == nil {
			w.done = append(w.done[max(0, len(w.done)-3):], savedDone{d, w.last})
		}
	case recIntent:
		if i, err := decodeIntent(data); err == nil {
			w.intents[i.id] = w.last
			if w.begun == nil {
				w.begun = map[uint64]bool{}
			}
			for _, seq := range i.covers {
				w.begun[seq] = true
			}
		}
	}
	if w.onAppend != nil {
		w.onAppend(h, w.last, data)
	}
	return loc, nil
}

func (w *memWAL) Sync(ctx context.Context) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.syncErr != nil {
		return wal.ErrSyncFailed
	}
	w.synced = w.last
	w.syncs++
	return ctx.Err()
}

func (w *memWAL) Read(loc wal.Location) ([]byte, error) {
	_, b, err := w.ReadRecord(loc)
	return b, err
}

func (w *memWAL) ReadRecord(loc wal.Location) (wal.Header, []byte, error) {
	w.mu.Lock()
	if fn := w.onRead; fn != nil {
		w.onRead = nil
		w.mu.Unlock()
		fn()
		w.mu.Lock()
	}
	defer w.mu.Unlock()
	r := w.recs[loc.Seq]
	if r == nil {
		return wal.Header{}, nil, wal.ErrReleased
	}
	return r.Header, slices.Clone(r.data), nil
}

func (w *memWAL) ReadAt(loc wal.Location, p []byte, off int64) (int, error) {
	b, err := w.Read(loc)
	if err != nil {
		return 0, err
	}
	return bytes.NewReader(b).ReadAt(p, off)
}

func (w *memWAL) Live() []wal.Record {
	w.mu.Lock()
	defer w.mu.Unlock()
	var out []wal.Record
	for _, seq := range slices.Sorted(maps.Keys(w.recs)) {
		out = append(out, w.recs[seq].Record)
	}
	return out
}

// finished reports whether a restart would leave record seq alone even after a
// power loss right now.
func (w *memWAL) finished(seq uint64) bool {
	if len(w.done) == 0 {
		return false
	}
	last := w.done[len(w.done)-1]
	for i := len(w.done) - 1; last.seq > w.synced; i-- {
		if i == 0 {
			return false
		}
		last = w.done[i-1]
	}
	return seq < last.seq && !last.isLive(seq)
}

func (w *memWAL) Release(seqs ...uint64) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	for _, seq := range seqs {
		if !w.finished(seq) {
			panic(fmt.Sprintf("record %d is released, but no done record on disk says so", seq))
		}
	}
	for _, seq := range seqs {
		if r := w.recs[seq]; r != nil {
			delete(w.recs, seq)
			w.used -= int64(len(r.data)) + 80
			if len(r.data) < 1<<20 {
				w.zombies[seq] = r
			}
		}
	}
	return nil
}

func (w *memWAL) Compact(ctx context.Context, _ float64) (int64, error) { return 0, ctx.Err() }
func (w *memWAL) MaxPayload() int64 {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.maxPayload
}

func (w *memWAL) Stats() wal.Stats {
	w.mu.Lock()
	defer w.mu.Unlock()
	return wal.Stats{UsedBytes: w.used, MaxBytes: w.maxBytes, LiveBytes: w.used, LiveRecords: len(w.recs), MaxRecords: w.maxRecords}
}

func (w *memWAL) set(fn func()) { w.mu.Lock(); defer w.mu.Unlock(); fn() }

// losePower drops a part of what was not synced and brings back some of what was
// released.
func (w *memWAL) losePower(r *rand.Rand) {
	w.mu.Lock()
	defer w.mu.Unlock()
	keep := w.synced + r.Uint64N(w.last-w.synced+1)
	if w.onLoss != nil {
		w.onLoss(keep)
	}
	for seq, rec := range w.zombies {
		if r.IntN(2) == 0 {
			w.recs[seq] = rec
		}
	}
	clear(w.zombies)
	w.used = 0
	for seq, rec := range w.recs {
		if seq > keep {
			delete(w.recs, seq)
		} else {
			w.used += int64(len(rec.data)) + 80
		}
	}
	w.done = slices.DeleteFunc(w.done, func(d savedDone) bool { return d.seq > keep })
	maps.DeleteFunc(w.intents, func(_ metalog.TxnID, seq uint64) bool { return seq > keep })
	w.synced = w.last // what is left is on disk; numbers are not reused
}

// gatedWAL is a WAL of a process that can be killed.
type gatedWAL struct {
	WAL
	g *gate
	m *machine
}

func (w gatedWAL) Append(ctx context.Context, h wal.Header, p ...[]byte) (loc wal.Location, err error) {
	err = w.g.run(fmt.Sprintf("append %d", h.Type), func() (err error) { loc, err = w.WAL.Append(ctx, h, p...); return err })
	return loc, err
}

func (w gatedWAL) Sync(ctx context.Context) error {
	return w.g.run("sync", func() error { return w.WAL.Sync(ctx) })
}

func (w gatedWAL) Release(seqs ...uint64) error {
	if w.m.running.Load() {
		w.m.checkNeeded(seqs)
	}
	return w.g.run("release", func() error { return w.WAL.Release(seqs...) })
}

// checkedLog checks what has to be true whenever a transaction is submitted or
// settled (rules 1 and 2 of the package doc).
type checkedLog struct {
	*metalog.Log
	m    *machine
	mu   sync.Mutex
	sent map[metalog.TxnID]bool   // must have Resubmit from now on
	made map[uint64]metalog.TxnID // contents without an outcome yet
	// packs have been announced by this process.
	packs map[pack.ID]bool
	inos  map[uint64]bool // that this process has sent a Create for
	// makers has the transactions that create the numbers.
	makers map[uint64]metalog.TxnID
}

func (l *checkedLog) created(ino uint64) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.inos[ino]
}

func (l *checkedLog) Submit(r metalog.Request) *metalog.Ticket {
	if w := l.m.mem; w != nil && !l.m.gate.isDead() {
		w.mu.Lock()
		seq, ok := w.intents[r.ID]
		synced := w.synced
		w.mu.Unlock()
		if !ok || seq > synced {
			l.m.t.Errorf("%s is submitted before its intent is on disk", r.ID)
		}
	}
	if l.m.running.Load() {
		// Only before the first of a commit. A delay between them could make two segments
		// of it, and the tests of the credit count these.
		if in := l.m.in; in.mu.TryLock() {
			if len(in.open) > 0 && in.open[0].id == r.ID {
				checkReplay(in)
				l.m.checkWaited()
			}
			in.mu.Unlock()
		}
	}
	l.m.mu.Lock()
	if l.m.txns == nil {
		l.m.txns = map[metalog.TxnID]bool{}
	}
	l.m.txns[r.ID] = true
	l.m.mu.Unlock()
	l.mu.Lock()
	defer l.mu.Unlock()
	l.checkMakers(r)
	for _, op := range r.Ops {
		var seen uint64
		switch o := op.(type) {
		case *metalog.Create:
			l.made[o.Inode.Ver], l.inos[o.Inode.Ino] = r.ID, true
		case *metalog.Write:
			l.made[o.Ver] = r.ID
		case *metalog.SetAttr:
			if o.SeenInLog {
				seen = o.Seen
			}
		case *metalog.Rename:
			if o.SeenInLog {
				seen = o.Seen
			}
		}
		if by, ok := l.made[seen]; ok && seen != 0 && !l.known(by) {
			l.m.t.Errorf("%s says that the log has shown a content, but %s has no outcome yet", r.ID, by)
		}
		if p, ok := op.(*metalog.AddPack); ok {
			if _, err := l.m.b.Backend.Stat(bg, pack.Key(space, p.Pack)); err != nil {
				l.m.t.Errorf("pack %s is announced before it is stored", p.Pack)
			}
			l.packs[p.Pack] = true
		}
		if w, ok := op.(*metalog.Write); ok {
			for _, c := range w.Content.Chunks {
				if ref, ok := c.Ref(); ok && !l.packs[ref.Pack] && !r.Resubmit {
					check(l.m.t, l.m.st.State.View(bg, func(v metalog.View) error {
						p, err := v.Pack(ref.Pack)
						if p == nil && err == nil {
							l.m.t.Errorf("%s uses pack %s, which the log does not know", r.ID, ref.Pack)
						}
						return err
					}))
				}
			}
		}
	}
	if l.sent[r.ID] && !r.Resubmit {
		l.m.t.Errorf("%s is submitted again without Resubmit", r.ID)
	}
	l.sent[r.ID] = true
	if l.m.onSubmit != nil {
		l.m.onSubmit(&r)
	}
	return l.Log.Submit(r)
}

// checkMakers makes sure that nothing is on its way that names something by its number,
// while it is not known whether that was created as ours (see makers).
func (l *checkedLog) checkMakers(r metalog.Request) {
	if l.m.mem == nil {
		return
	}
	for _, op := range r.Ops {
		if c, ok := op.(*metalog.Create); ok {
			l.makers[c.Inode.Ino] = r.ID
		}
	}
	for _, op := range r.Ops {
		var uses []uint64
		switch o := op.(type) {
		case *metalog.Create:
			uses = []uint64{o.Inode.Parent}
		case *metalog.Write:
			uses = []uint64{o.Ino, o.Parent}
		case *metalog.SetAttr:
			uses = []uint64{o.Ino}
		case *metalog.Rename:
			uses = []uint64{o.Ino, o.Parent}
			if o.ReplaceSeen == 0 { // or else only a file with that content is replaced
				uses = append(uses, o.Replace)
			}
		case *metalog.Remove:
			uses = []uint64{o.Ino}
		}
		for _, ino := range uses {
			if by, ok := l.makers[ino]; ok && by != r.ID && !l.known(by) {
				l.m.t.Errorf("%s has %T of %d, but %s, which creates %d, has no outcome yet", r.ID, op, uses[0], by, ino)
			}
		}
	}
}

// known reports whether the outcome of id is stored.
func (l *checkedLog) known(id metalog.TxnID) bool {
	w := l.m.mem
	if w == nil {
		return false
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.finished(w.intents[id])
}

func (l *checkedLog) Settled(stream metalog.ID, n uint64) {
	if w := l.m.mem; w != nil {
		w.mu.Lock()
		for id, seq := range w.intents {
			if id.Stream == stream && id.N < n && !w.finished(seq) {
				l.m.t.Errorf("%s is settled, but a restart would submit it again", id)
			}
		}
		w.mu.Unlock()
	}
	l.mu.Lock()
	maps.DeleteFunc(l.made, func(_ uint64, id metalog.TxnID) bool { return id.Stream == stream && id.N < n })
	l.mu.Unlock()
	l.Log.Settled(stream, n)
}

// netStore is object storage behind a network. The zero values of its settings
// make it perfect.
type netStore struct {
	store.Backend
	latency time.Duration
	copied  bool    // logTree lets a number come back after a removal
	rate    float64 // bytes per second for all uploads together
	lineMu  sync.Mutex
	lineEnd time.Time

	down     atomic.Bool
	noWrites atomic.Bool // everything can be read, but nothing is stored
	// Chances in percent.
	failPut, lostBefore, lostAfter, late, conflict int

	packs, commits, roots, reads  atomic.Int64 // requests
	packBytes, logBytes, packPuts atomic.Int64
	inFlight, mostInFlight        atomic.Int64
	onPut                         func(key string)
	slowPack                      func(size int64) time.Duration // more latency
	nsdb                          bool                           // machines keep their State in the real one

	late_ sync.WaitGroup
}

var errDown = errors.New("test: network is down")

func newStore(t testing.TB) *netStore {
	t.Helper()
	m := store.NewMemory()
	_, err := metalog.CreateRoot(bg, m, space)
	check(t, err)
	s := &netStore{Backend: m}
	t.Cleanup(s.late_.Wait) // a goroutine that is left would hide why a test failed
	return s
}

func (s *netStore) setLatency(d time.Duration) {
	s.lineMu.Lock()
	defer s.lineMu.Unlock()
	s.latency = d
}

func (s *netStore) travel(ctx context.Context, n int64) error {
	s.lineMu.Lock()
	d := s.latency
	s.lineMu.Unlock()
	if s.rate > 0 && n > 0 {
		s.lineMu.Lock()
		now := time.Now()
		if s.lineEnd.Before(now) {
			s.lineEnd = now
		}
		s.lineEnd = s.lineEnd.Add(time.Duration(float64(n) / s.rate * float64(time.Second)))
		d += s.lineEnd.Sub(now)
		s.lineMu.Unlock()
	}
	if d > 0 {
		select {
		case <-time.After(d):
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	if s.down.Load() {
		return errDown
	}
	return ctx.Err()
}

// travelPut is travel for a request that stores something.
func (s *netStore) travelPut(ctx context.Context, n int64) error {
	if err := s.travel(ctx, n); err != nil {
		return err
	}
	if s.noWrites.Load() {
		return errDown
	}
	return nil
}

func hit(chance int) bool { return chance > 0 && rand.IntN(100) < chance }

func (s *netStore) Put(ctx context.Context, key string, r io.Reader, size int64) error {
	if s.slowPack != nil {
		time.Sleep(s.slowPack(size))
	}
	s.packs.Add(1)
	n := s.inFlight.Add(1)
	defer s.inFlight.Add(-1)
	for m := s.mostInFlight.Load(); n > m && !s.mostInFlight.CompareAndSwap(m, n); m = s.mostInFlight.Load() {
	}
	if s.onPut != nil {
		s.onPut(key)
	}
	if err := s.travelPut(ctx, size); err != nil {
		return err
	}
	if hit(s.failPut) {
		return errDown
	}
	s.packBytes.Add(size)
	s.packPuts.Add(1)
	if err := s.Backend.Put(ctx, key, r, size); err != nil {
		return err
	}
	if hit(s.failPut) {
		return errDown
	}
	return nil
}

func (s *netStore) PutIfAbsent(ctx context.Context, key string, body []byte) (string, error) {
	s.commits.Add(1)
	if s.onPut != nil {
		s.onPut(key)
	}
	lost := fmt.Errorf("%w: injected", store.ErrAmbiguousWrite)
	if err := s.travelPut(ctx, int64(len(body))); err != nil {
		return "", fmt.Errorf("%w: %w", store.ErrAmbiguousWrite, err)
	}
	s.logBytes.Add(int64(len(body)))
	switch {
	case hit(s.conflict):
		return "", store.ErrConditionalConflict
	case hit(s.lostBefore):
		return "", lost
	case hit(s.lostAfter):
		_, _ = s.Backend.PutIfAbsent(bg, key, body)
		return "", lost
	case hit(s.late):
		s.late_.Go(func() {
			time.Sleep(rand.N(20 * time.Second))
			_, _ = s.Backend.PutIfAbsent(bg, key, body)
		})
		return "", lost
	}
	return s.Backend.PutIfAbsent(ctx, key, body)
}

func (s *netStore) GetWithInfo(ctx context.Context, key string, off, n int64) (io.ReadCloser, store.ObjectInfo, error) {
	s.reads.Add(1)
	if err := s.travel(ctx, 0); err != nil {
		return nil, store.ObjectInfo{}, err
	}
	return s.Backend.GetWithInfo(ctx, key, off, n)
}

func (s *netStore) Stat(ctx context.Context, key string) (store.ObjectInfo, error) {
	s.reads.Add(1)
	if err := s.travel(ctx, 0); err != nil {
		return store.ObjectInfo{}, err
	}
	return s.Backend.Stat(ctx, key)
}

func (s *netStore) ListAfter(ctx context.Context, p, after string, n int) ([]store.ObjectInfo, error) {
	s.reads.Add(1)
	if err := s.travel(ctx, 0); err != nil {
		return nil, err
	}
	return s.Backend.ListAfter(ctx, p, after, n)
}

// gatedStore is the store as a process sees it that can be killed.
type gatedStore struct {
	store.Backend
	g *gate
}

func (s gatedStore) Put(ctx context.Context, key string, r io.Reader, size int64) error {
	return s.g.run("put pack", func() error { return s.Backend.Put(ctx, key, r, size) })
}

func (s gatedStore) PutIfAbsent(ctx context.Context, key string, body []byte) (tag string, err error) {
	err = s.g.run("put segment", func() (err error) { tag, err = s.Backend.PutIfAbsent(ctx, key, body); return err })
	if errors.Is(err, errKilled) {
		err = fmt.Errorf("%w: %w", store.ErrAmbiguousWrite, err)
	}
	return tag, err
}

// testState is a State that also knows all inodes and chunks, as nsdb does.
type testState struct {
	metalog.State
	db     *nsdb.DB // is the State, or nil
	mu     sync.Mutex
	inodes map[uint64]bool
	chunks map[pack.Hash][]pack.Ref
	fail   error      // of View
	refuse error      // of Apply
	freeze sync.Mutex // held while nothing may arrive from others
	// applied runs after Apply, before the metadata log tells anybody.
	applied func()
}

func newState() *testState {
	return &testState{State: metalog.NewMemState(), inodes: map[uint64]bool{root: true}, chunks: map[pack.Hash][]pack.Ref{}}
}

// newState returns an empty State for a machine.
func (b *netStore) newState(t testing.TB) *testState {
	t.Helper()
	s := newState()
	if b.nsdb {
		var err error
		s.db, err = nsdb.Open(t.TempDir())
		check(t, err)
		t.Cleanup(func() { check(t, s.db.Close()) })
		s.State = s.db
	}
	return s
}

func (s *testState) View(ctx context.Context, fn func(metalog.View) error) error {
	s.mu.Lock()
	err := s.fail
	s.mu.Unlock()
	if err != nil {
		return err
	}
	return s.State.View(ctx, fn)
}

func (s *testState) Apply(ctx context.Context, seg *metalog.Segment) error {
	err := s.apply(ctx, seg)
	s.mu.Lock()
	fn := s.applied
	s.mu.Unlock()
	if fn != nil {
		fn()
	}
	return err
}

func (s *testState) apply(ctx context.Context, seg *metalog.Segment) error {
	s.freeze.Lock()
	defer s.freeze.Unlock()
	s.mu.Lock()
	err := s.refuse
	s.mu.Unlock()
	if err != nil {
		return err
	}
	// First, so that nobody finds an inode in the State that is not in the index.
	s.mu.Lock()
	add := func(c metalog.Content) {
		for _, c := range c.Chunks {
			if ref, ok := c.Ref(); ok {
				s.chunks[ref.Hash] = append(s.chunks[ref.Hash][:len(s.chunks[ref.Hash]):len(s.chunks[ref.Hash])], ref)
			}
		}
	}
	for _, x := range seg.Txns {
		for _, r := range x.Records {
			switch r := r.(type) {
			case *metalog.CreateRecord:
				s.inodes[r.Inode.Ino] = true
				add(r.Inode.Content)
			case *metalog.WriteRecord:
				add(r.Content)
			}
		}
	}
	s.mu.Unlock()
	return s.State.Apply(ctx, seg)
}

// all returns the numbers of all inodes there ever were.
func (s *testState) all() []uint64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	return slices.Sorted(maps.Keys(s.inodes))
}

func (s *testState) AddChunks(ctx context.Context, refs []pack.Ref) error {
	if s.db != nil {
		return s.db.AddChunks(ctx, refs)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, ref := range refs {
		s.chunks[ref.Hash] = append(s.chunks[ref.Hash], ref)
	}
	return nil
}

func (s *testState) FindChunks(ctx context.Context, hashes []pack.Hash) (map[pack.Hash]pack.Ref, error) {
	if s.db != nil {
		return s.db.FindChunks(ctx, hashes)
	}
	out := map[pack.Hash]pack.Ref{}
	err := s.View(ctx, func(v metalog.View) error {
		s.mu.Lock()
		defer s.mu.Unlock()
		for _, h := range hashes {
			for _, ref := range s.chunks[h] {
				if p, _ := v.Pack(ref.Pack); p != nil && p.State == metalog.PackLive {
					out[h] = ref
				}
			}
		}
		return nil
	})
	return out, err
}

// chunkReader is a small read path.
type chunkReader struct {
	b     store.Backend
	st    *testState
	bytes atomic.Int64
	fail  atomic.Bool
	lie   atomic.Int32 // so many times, say that there is no such object
}

func (r *chunkReader) ReadChunk(ctx context.Context, c metalog.Chunk) ([]byte, error) {
	if r.fail.Load() {
		return nil, errDown
	}
	if r.lie.Load() > 0 {
		r.lie.Add(-1)
		return nil, store.ErrNotFound
	}
	if c.Kind == metalog.ChunkInline {
		return c.Data, nil
	}
	ref, _ := c.Ref()
	var err error
	if e := r.st.View(ctx, func(v metalog.View) error { ref, err = metalog.ResolveRef(v, ref); return err }); e != nil {
		return nil, e
	}
	body, err := r.b.Get(ctx, pack.Key(space, ref.Pack), ref.Off, ref.StoredLen)
	if err != nil {
		return nil, err
	}
	defer body.Close()
	data, err := io.ReadAll(body)
	r.bytes.Add(int64(len(data)))
	return data, err
}

// machine is one computer.
type machine struct {
	t    testing.TB
	b    *netStore
	wal  WAL
	mem  *memWAL // wal, if it is one
	st   *testState
	gate *gate
	log  *metalog.Log
	in   *Ingest
	// running is for OnEvent, which may be called before start has set in.
	running atomic.Bool
	reader  *chunkReader
	tune    func(*Config)
	host    string
	behind  bool // start without CatchUp
	// mounted is a folder for a State that begins with the checkpoint and loads the
	// rest when it is needed, and part that State. seen does not work with it.
	mounted string
	part    *checkpoint.State
	broken  bool // checkNeeded finds nothing
	// onSubmit may change what the log gets, or let time pass.
	onSubmit func(*metalog.Request)
	onNumber func() // called when OnNumber has been told something

	mu      sync.Mutex
	events  []Event
	numbers [][2]uint64            // what OnNumber was told
	landed  map[[2]uint64]bool     // numbers and versions that OnLanded was told
	txns    map[metalog.TxnID]bool // sent by all processes of this machine
	// During the last commit there was a LandingError, or one of its changes became a
	// conflict copy.
	waited, copied bool
}

// checkWaited makes sure that nobody has to wait if there was no conflict, see
// LandingError.
func (m *machine) checkWaited() {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.waited && !m.copied {
		m.t.Error("somebody had to wait for a conflict copy, and there is none")
	}
	m.waited, m.copied = false, false
}

// set changes a field that the machine reads at the same time.
func (s *testState) set(fn func()) { s.mu.Lock(); defer s.mu.Unlock(); fn() }

func newMachine(t testing.TB, b *netStore, tune func(*Config)) *machine {
	t.Helper()
	w := newMemWAL()
	m := &machine{t: t, b: b, wal: w, mem: w, st: b.newState(t), tune: tune, host: "me"}
	check(t, m.start(&gate{}))
	return m
}

func quiet() *slog.Logger {
	if os.Getenv("INGEST_LOG") != "" {
		return slog.New(slog.NewTextHandler(os.Stderr, nil))
	}
	return slog.New(slog.DiscardHandler)
}

// start is a new process on the machine.
func (m *machine) start(g *gate) error {
	m.gate = g
	b := gatedStore{m.b, g}
	down := m.b.down.Swap(false) // the metadata log cannot be opened without a network
	var l *metalog.Log
	var err error
	if m.mounted == "" {
		l, err = metalog.Open(bg, metalog.Config{Backend: b, Space: space, Host: m.host, State: m.st})
	} else if m.part, l, err = checkpoint.Mount(bg, checkpoint.Config{Store: checkpoint.Store{Backend: b, Space: space}, Dir: m.mounted, Host: m.host}); err == nil {
		m.st.State = m.part
	}
	if err == nil {
		m.log = l
		if !m.behind {
			err = l.CatchUp(bg)
		}
	}
	m.b.down.Store(down)
	if err != nil {
		return err
	}
	m.reader = &chunkReader{b: m.b.Backend, st: m.st}
	checked := &checkedLog{Log: l, m: m, sent: map[metalog.TxnID]bool{}, made: map[uint64]metalog.TxnID{}, packs: map[pack.ID]bool{}, inos: map[uint64]bool{}, makers: map[uint64]metalog.TxnID{}}
	for _, r := range m.wal.Live() {
		if r.Type == recIntent { // whatever is known of them
			b, err := m.wal.Read(r.Location)
			check(m.t, err)
			if i, err := decodeIntent(b); err == nil { // see TestUnreadable
				checked.sent[i.id] = true
			}
		}
	}
	cfg := Config{
		WAL: gatedWAL{m.wal, g, m}, Log: checked, State: m.st, Index: m.st, Reader: m.reader, Backend: b, Space: space,
		Logger: quiet(), smallWAL: true, AnyNumbers: true,
		OnEvent: func(e Event) {
			m.mu.Lock()
			defer m.mu.Unlock()
			m.events = append(m.events, e)
		},
	}
	cfg.OnNumber = func(old, now uint64) {
		m.mu.Lock()
		again := slices.ContainsFunc(m.numbers, func(n [2]uint64) bool { return n[0] == now }) // it has its old one back
		m.numbers = append(m.numbers, [2]uint64{old, now})
		m.mu.Unlock()
		// A folder can be merged with one that this machine made as well.
		merged := false
		_ = m.st.View(bg, func(v metalog.View) error {
			n, _ := v.Inode(now)
			merged = n != nil && n.Type == metalog.TypeDir
			return nil
		})
		if !again && !merged && checked.created(now) {
			m.t.Errorf("%d was sent as %d before the caller was told", old, now)
		}
		if m.running.Load() {
			for _, ino := range []uint64{old, now} {
				if s, err := m.in.Stat(WithNumbers(bg, m.in.Numbers()), ino); errors.Is(err, ErrNotExist) {
					// It was removed since.
				} else if err != nil || s.LogIno != now && s.Type != metalog.TypeDir { // that can have been merged once more
					m.t.Errorf("%d leads to %+v while the caller is told of %d: %v", ino, s, now, err)
				}
			}
		}
		if m.onNumber != nil {
			m.onNumber()
		}
	}
	cfg.OnLanded = func(l Landing) {
		if m.running.Load() && m.in.mu.TryLock() {
			m.in.mu.Unlock()
			m.t.Errorf("%+v is told without the lock", l)
		}
		if l.Ver == 0 {
			return
		}
		m.mu.Lock()
		defer m.mu.Unlock()
		if m.running.Load() {
			m.waited = m.waited || m.in.landing != nil
			m.copied = m.copied || l.Now != l.Ino
		}
		if m.landed == nil {
			m.landed = map[[2]uint64]bool{}
		}
		m.landed[[2]uint64{l.Now, l.Ver}] = true
	}
	if m.part != nil {
		cfg.State = m.part
	}
	if m.tune != nil {
		m.tune(&cfg)
	}
	m.in, err = Open(cfg)
	m.running.Store(err == nil)
	if err == nil {
		m.checkNeeded(nil)
	}
	return err
}

// checkNeeded makes sure that the pending changes still have all their records if
// some are released now, and that what they take for data is data of their file.
func (m *machine) checkNeeded(released []uint64) {
	m.in.mu.Lock()
	defer m.in.mu.Unlock()
	if m.mem == nil || m.broken {
		return
	}
	m.mem.mu.Lock()
	defer m.mem.mu.Unlock()
	need := func(what string, n *node, seq uint64) *memRec {
		r := m.mem.recs[seq]
		if r == nil || slices.Contains(released, seq) {
			m.t.Errorf("%s of %q needs record %d, which is released", what, n.view.name, seq)
			return nil
		}
		return r
	}
	for _, s := range m.in.steps {
		if s.state == stepSettled {
			continue
		}
		for _, seq := range s.seqs {
			need(s.kind.String(), s.node, seq)
		}
		if s.node.intro != 0 {
			need("the base", s.node, s.node.intro)
		}
		if s.w == nil {
			continue
		}
		for _, x := range s.w.ext {
			if r := need("the content", s.node, x.loc.Seq); r != nil {
				if id, _ := parseIDs(r.Header); r.Type != recData || id != s.node.base.id || r.Length != x.loc.Length {
					m.t.Errorf("%q takes record %d of type %d for its content", s.node.view.name, r.Seq, r.Type)
				}
			}
		}
	}
}

// stop ends the process, in whatever state it is.
func (m *machine) stop() {
	m.checkWaited()
	if m.in != nil {
		m.running.Store(false)
		_ = m.in.Close()
		m.in = nil
	}
	if m.log != nil {
		ctx, cancel := context.WithCancel(bg)
		cancel()
		_ = m.log.Close(ctx)
		m.log = nil
	}
	if m.part != nil {
		_ = m.part.Close()
		m.part = nil
	}
}

func (m *machine) crash() { m.gate.kill(); m.stop() }

// forgetIntents makes it look as if no commit had been formed. m must not run.
func (m *machine) forgetIntents() {
	for _, r := range m.mem.Live() {
		if r.Type == recIntent {
			check(m.t, m.mem.Release(r.Seq))
		}
	}
	clear(m.mem.intents)
}

func (m *machine) restart() {
	m.t.Helper()
	m.crash()
	check(m.t, m.start(&gate{}))
}

func (m *machine) flush() {
	m.t.Helper()
	ctx, cancel := context.WithTimeout(bg, time.Hour)
	defer cancel()
	if err := m.in.Flush(ctx); err != nil {
		m.in.mu.Lock()
		for _, s := range m.in.steps {
			m.t.Logf("pending: %v %q state %d seqs %v handles %d, %d deps, write %+v", s.kind, s.node.view.name, s.state, s.seqs, s.node.handles, len(s.deps), s.w)
			for _, d := range s.deps {
				m.t.Logf("   after %v %q state %d seqs %v", d.kind, d.node.view.name, d.state, d.seqs)
			}
		}
		m.in.mu.Unlock()
		m.t.Fatalf("flush: %v; %+v", err, m.in.Stats())
	}
}

// checkLanded checks that this machine was told where each content went that it has
// brought into the log. That does not hold if commits could not be read.
func (m *machine) checkLanded() {
	m.t.Helper()
	m.mu.Lock()
	defer m.mu.Unlock()
	for _, s := range segments(m.t, m.b) {
		for _, x := range s.Txns {
			if !m.txns[x.ID] {
				continue
			}
			for _, rec := range x.Records {
				var ino, ver uint64
				switch r := rec.(type) {
				case *metalog.CreateRecord:
					ino, ver = r.Inode.Ino, r.Inode.Ver
				case *metalog.WriteRecord:
					ino, ver = r.Ino, r.Ver
				}
				if ver != 0 && !m.landed[[2]uint64{ino, ver}] && !m.landed[[2]uint64{0, ver}] {
					m.t.Errorf("%s has version %d of inode %d, and %s was not told", x.ID, ver, ino, m.host)
				}
			}
		}
	}
}

func (m *machine) told() [][2]uint64 {
	m.mu.Lock()
	defer m.mu.Unlock()
	return slices.Clone(m.numbers)
}

// now is the number of what had the number ino once.
func (m *machine) now(ino uint64) uint64 {
	m.mu.Lock()
	defer m.mu.Unlock()
	for _, n := range m.numbers {
		if n[0] == ino {
			ino = n[1]
		}
	}
	return ino
}

// call repeats fn, which looks up numbers and uses them, until none changes on the way.
func (m *machine) call(fn func(ctx context.Context) error) error {
	for {
		if err := fn(WithNumbers(bg, m.in.Numbers())); !errors.Is(err, ErrNumbers) {
			return err
		}
	}
}

func (m *machine) takeEvents() []Event {
	m.mu.Lock()
	defer m.mu.Unlock()
	e := m.events
	m.events = nil
	return e
}

func (m *machine) noEvents() {
	m.t.Helper()
	if e := m.takeEvents(); len(e) > 0 {
		m.t.Fatalf("events: %+v", e)
	}
}

func (m *machine) create(dir uint64, name string) *File {
	m.t.Helper()
	f, err := m.in.Create(bg, dir, name, 0o644, 1)
	check(m.t, err)
	return f
}

func (m *machine) mkdir(dir uint64, name string) uint64 {
	m.t.Helper()
	ino, err := m.in.Mkdir(bg, dir, name, 0o755, 1)
	check(m.t, err)
	return ino
}

func (m *machine) write(f *File, off int64, p []byte) {
	m.t.Helper()
	_, err := f.WriteAt(bg, p, off, 2)
	check(m.t, err)
}

// save writes a new file and closes it.
func (m *machine) save(dir uint64, name string, p []byte) uint64 {
	m.t.Helper()
	f := m.create(dir, name)
	m.write(f, 0, p)
	ino := f.Ino()
	check(m.t, f.Close())
	return ino
}

func (m *machine) lookup(dir uint64, name string) Stat {
	m.t.Helper()
	s, err := m.in.Lookup(bg, dir, name)
	check(m.t, err)
	return s
}

func (m *machine) open(dir uint64, name string) *File {
	m.t.Helper()
	f, err := m.in.Open(bg, m.lookup(dir, name).Ino)
	check(m.t, err)
	return f
}

// readFile reads like the VFS: what is pending on top of what is committed.
func (m *machine) readFile(f *File) []byte {
	m.t.Helper()
	p := make([]byte, f.Stat().Size)
	n, below, gaps, err := f.ReadAt(p, 0)
	if err != nil && err != io.EOF || n != len(p) {
		m.t.Fatalf("read %d of %d bytes: %v", n, len(p), err)
	}
	if len(gaps) > 0 {
		c := content(m.t, &chunkReader{b: m.b.Backend, st: m.st}, &below) // does not count
		for _, g := range gaps {
			copy(p[g.Off:][:g.Len], c[g.Off:][:g.Len])
		}
	}
	return p
}

func content(t testing.TB, r *chunkReader, c *metalog.Content) []byte {
	t.Helper()
	chunks := c.Chunks
	for _, p := range c.Pages {
		b, err := r.ReadChunk(bg, metalog.PackedChunk(p.Ref))
		check(t, err)
		list, err := p.Decode(b)
		check(t, err)
		chunks = append(chunks[:len(chunks):len(chunks)], list...)
	}
	var out []byte
	for _, c := range chunks {
		b, err := r.ReadChunk(bg, c)
		check(t, err)
		if pack.Sum(b) != c.Hash {
			t.Fatal("chunk has the wrong bytes")
		}
		out = append(out, b...)
	}
	if int64(len(out)) != c.Size {
		t.Fatalf("content has %d bytes, size says %d", len(out), c.Size)
	}
	return out
}

// tree maps each path to a description of what is there.
type tree map[string]string

func describe(typ metalog.FileType, mode uint32, data []byte, target string) string {
	switch typ {
	case metalog.TypeDir:
		return fmt.Sprintf("dir %o", mode)
	case metalog.TypeSymlink:
		return "link " + target
	}
	return fmt.Sprintf("file %o %d %x", mode, len(data), pack.Sum(data))
}

// seen is the namespace as the user of the machine sees it.
func (m *machine) seen() tree {
	m.t.Helper()
	for {
		// The numbers must not change on the way. Numbers does when the old ones end, a
		// moment after OnNumber.
		n, told := m.in.Numbers(), len(m.told())
		same := func() bool { return m.in.Numbers() == n && len(m.told()) == told }
		if out := m.walk(same); same() {
			return out
		}
	}
}

func (m *machine) walk(same func() bool) tree {
	m.t.Helper()
	out := tree{}
	var walk func(dir uint64, path string)
	walk = func(dir uint64, path string) {
		names := map[string]uint64{}
		over := m.in.Overlay(dir)
		check(m.t, m.st.View(bg, func(v metalog.View) error {
			d := dir
			m.in.mu.Lock()
			if i, _ := m.in.dirInLog(v, dir); i != nil {
				d = i.Ino
			}
			m.in.mu.Unlock()
			for _, ino := range m.st.all() {
				if n, _ := v.Inode(ino); n != nil && n.Parent == d && ino != root {
					names[n.Name] = ino
				}
			}
			return nil
		}))
		maps.Copy(names, over)
		for name, ino := range names {
			if ino == 0 {
				continue
			}
			s, err := m.in.Lookup(bg, dir, name)
			if !same() {
				return
			}
			if _, pending := over[name]; !pending && errors.Is(err, ErrNotExist) {
				m.in.mu.Lock()
				n := m.in.nodes[ino]
				isOurs := n != nil && n.created() || m.in.logIno(ino) != ino
				m.in.mu.Unlock()
				if isOurs { // it has a number that still leads to ours, which may be deleted already, see child
					continue
				}
			}
			m.in.mu.Lock()
			known := m.in.callerIno(ino)
			m.in.mu.Unlock()
			if err != nil || s.Name != name || s.Ino != known {
				if !same() {
					return
				}
				m.t.Fatalf("lookup %q: %+v, %v; listed as %d", name, s, err, ino)
			}
			var data []byte
			if s.Type == metalog.TypeFile {
				f, err := m.in.Open(bg, s.Ino)
				if !same() {
					return
				}
				check(m.t, err)
				data = m.readFile(f)
				check(m.t, f.Close())
			}
			out[path+name] = describe(s.Type, s.Mode, data, s.Target)
			if s.Type == metalog.TypeDir {
				walk(s.Ino, path+name+"/")
			}
		}
	}
	walk(root, "")
	return out
}

// logTree is the namespace that a new machine finds. It checks the log on the way.
func logTree(t testing.TB, b *netStore) tree {
	t.Helper()
	out, _ := logFiles(t, b)
	return out
}

func logFiles(t testing.TB, b *netStore) (tree, map[string][]byte) {
	t.Helper()
	st := newState()
	r, err := metalog.LoadRoot(bg, b.Backend, space)
	check(t, err)
	check(t, st.Init(bg, r.LogID))
	created := map[uint64]metalog.TxnID{}
	landed := map[metalog.TxnID]bool{}
	for _, s := range segments(t, b) {
		check(t, st.Apply(bg, s))
		for _, x := range s.Txns {
			if landed[x.ID] {
				t.Fatalf("%s landed twice", x.ID)
			}
			landed[x.ID] = true
			for _, r := range x.Records {
				if c, ok := r.(*metalog.CreateRecord); ok {
					if _, ok := created[c.Inode.Ino]; ok && !b.copied {
						t.Fatalf("inode %d was created twice", c.Inode.Ino)
					}
					created[c.Inode.Ino] = x.ID
				}
			}
		}
	}
	out, files := tree{}, map[string][]byte{}
	rd := &chunkReader{b: b.Backend, st: st}
	check(t, st.View(bg, func(v metalog.View) error {
		for _, ino := range st.all() {
			n, _ := v.Inode(ino)
			if n == nil || ino == root {
				continue
			}
			path := n.Name
			for d := n.Parent; d != root; {
				p, _ := v.Inode(d)
				path, d = p.Name+"/"+path, p.Parent
			}
			var data []byte
			if n.Type == metalog.TypeFile {
				c, _ := v.Content(ino)
				data = content(t, rd, c)
				files[path] = data
			}
			out[path] = describe(n.Type, n.Mode, data, n.Target)
		}
		return nil
	}))
	return out, files
}

func segments(t testing.TB, b *netStore) []*metalog.Segment {
	t.Helper()
	objs, err := b.Backend.List(bg, metalog.LogPrefix(space))
	check(t, err)
	var segs []*metalog.Segment
	for i, o := range objs {
		r, err := b.Backend.Get(bg, o.Key, 0, o.Size)
		check(t, err)
		data, err := io.ReadAll(r)
		check(t, err)
		s, err := metalog.DecodeSegment(data, uint64(i+1))
		check(t, err)
		segs = append(segs, s)
	}
	return segs
}

func diff(got, want tree) string {
	var out []string
	for p, w := range want {
		if g := got[p]; g != w {
			out = append(out, fmt.Sprintf("%s: got %q, want %q", p, g, w))
		}
	}
	for p, g := range got {
		if _, ok := want[p]; !ok {
			out = append(out, fmt.Sprintf("%s: got %q, want nothing", p, g))
		}
	}
	slices.Sort(out)
	return strings.Join(out, "\n")
}

// noise returns n bytes that do not repeat, the same for the same seed.
func noise(seed uint64, n int) []byte {
	p := make([]byte, n)
	key := [32]byte{}
	binary.LittleEndian.PutUint64(key[:], seed)
	_, _ = rand.NewChaCha8(key).Read(p)
	return p
}

// records describes what the write log has.
func (m *machine) records(say func(string)) {
	m.mem.mu.Lock()
	defer m.mem.mu.Unlock()
	m.mem.describe(say)
}

func (w *memWAL) describe(say func(string)) {
	for _, seq := range slices.Sorted(maps.Keys(w.recs)) {
		rec := w.recs[seq]
		id, other := parseIDs(rec.Header)
		var x any = ""
		switch b := rec.data; rec.Type {
		case recBase, recNext:
			if i, err := decodeBase(b); err == nil {
				x = fmt.Sprintf("v%d of %d, content %v, %d bytes, %d/%s", i.ver, i.logIno, i.hasContent, i.size, i.parent, i.name)
			}
		case recDone:
			if d, err := decodeDone(b); err == nil {
				x = fmt.Sprintf("sent %d, live %v, late %v", d.sent, d.live, d.late)
			}
		case recIntent:
			if i, err := decodeIntent(b); err == nil {
				x = fmt.Sprintf("%.4s/%d for %v", i.id.Stream, i.id.N, i.covers)
			}
		case recData, recTruncate:
			x = fmt.Sprintf("at %d, %d bytes", rec.Header.Offset, len(b)-1)
		}
		say(fmt.Sprintf("%d type %d of %d (%d) %v", rec.Seq, rec.Type, id, other, x))
	}
}
