package wal

import (
	"bytes"
	"context"
	"errors"
	"flag"
	"maps"
	"math/rand/v2"
	"slices"
	"testing"
	"time"
)

var (
	modelRuns  = flag.Int("wal.runs", 150, "scales the number of random histories")
	modelFirst = flag.Int("wal.first", 0, "seed of the first history")
	modelKeep  = flag.Bool("wal.keepgoing", false, "report all failing seeds, not just the first")
)

type modelRec struct {
	hdr      Header
	payload  []byte
	synced   bool
	released bool // as seen by this process
	stored   bool // a later Release returned nil: must survive a process crash
}

// model compares the log with a simple in-memory description of what it must
// do, through random operations, I/O faults, blocked appends, and process
// crashes and power losses at any file operation, recovery included.
type model struct {
	t      *testing.T
	rng    *rand.Rand
	fs     *simFS
	l      *Log
	o      Options
	fault  string
	failed bool // a sync failed: no more promises until reopened
	recs   map[uint64]*modelRec
	max    uint64    // highest Seq ever issued
	cut    *modelRec // append interrupted by a crash
}

// ok reports whether an operation succeeded. It may fail only because of a
// crash or an injected fault.
func (m *model) ok(err error, op string) bool {
	m.t.Helper()
	if m.fs.isDead() {
		return false
	}
	if errors.Is(err, ErrSyncFailed) {
		if m.fault != "sync" && m.fault != "syncdir" && m.fault != "full" {
			m.t.Fatalf("%s: %v although no sync failed", op, err)
		}
		m.failed = true
	} else if err != nil && m.fault == "none" {
		m.t.Fatalf("%s: %v", op, err)
	}
	return err == nil
}

func (m *model) pick() (uint64, *modelRec) {
	seqs := slices.Sorted(maps.Keys(m.recs))
	for range 8 {
		if len(seqs) == 0 {
			break
		}
		seq := seqs[m.rng.IntN(len(seqs))]
		if r := m.recs[seq]; !r.released || m.rng.IntN(8) == 0 {
			return seq, r
		}
	}
	return 0, nil
}

func (m *model) release(seqs ...uint64) {
	ok := m.ok(m.l.Release(seqs...), "release")
	for _, seq := range seqs {
		m.recs[seq].released = true
	}
	if ok { // then everything released earlier is stored as well
		for _, r := range m.recs {
			r.stored = r.released
		}
	}
}

func (m *model) newRecord() *modelRec {
	r := &modelRec{payload: make([]byte, m.rng.IntN(300))}
	if m.rng.IntN(4) != 0 { // else zeros, which look like lost sectors
		for i := range r.payload {
			r.payload[i] = byte(m.rng.Uint32())
		}
	}
	// A unique offset identifies the record.
	r.hdr = Header{Type: uint16(m.rng.Uint32()), Offset: int64(m.rng.Uint64())}
	r.hdr.File[m.rng.IntN(16)] = byte(m.rng.Uint32())
	return r
}

type appendResult struct {
	loc Location
	err error
}

func (m *model) append() {
	r := m.newRecord()
	at := m.rng.IntN(len(r.payload) + 1)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	wasFailed := m.failed // it may succeed before a Release below fails
	done := make(chan appendResult, 1)
	go func(l *Log) {
		loc, err := l.Append(ctx, r.hdr, r.payload[:at], nil, r.payload[at:])
		done <- appendResult{loc, err}
	}(m.l)

	// The append may block at the cap. Then either cancel it, or release
	// everything: that has to end the wait, with success or with an error.
	var res appendResult
	for waiting := true; waiting; {
		select {
		case res = <-done:
			waiting = false
			continue
		case <-time.After(50 * time.Microsecond):
			if m.l.Stats().Blocked == 0 {
				continue
			}
		}
		if m.rng.IntN(3) == 0 {
			cancel()
		} else {
			var all []uint64
			for _, seq := range slices.Sorted(maps.Keys(m.recs)) {
				if !m.recs[seq].released {
					all = append(all, seq)
				}
			}
			m.release(all...)
		}
		select {
		case res = <-done:
		case <-time.After(5 * time.Second):
			m.t.Fatalf("append hangs with nothing left to release: %+v", m.l.Stats())
		}
		waiting = false
	}

	if errors.Is(res.err, context.Canceled) && !m.fs.isDead() {
		return
	}
	if !m.ok(res.err, "append") {
		if m.fs.isDead() {
			m.cut = r
		}
		return
	}
	if wasFailed {
		m.t.Fatal("append succeeded after a failed sync")
	}
	if res.loc.Seq <= m.max {
		m.t.Fatalf("seq %d reused, max was %d", res.loc.Seq, m.max)
	}
	m.max = res.loc.Seq
	m.recs[res.loc.Seq] = r
}

func (m *model) step() {
	ctx := context.Background()
	if m.rng.IntN(4) == 0 {
		m.fs.writeback(m.rng)
	}
	switch p := m.rng.IntN(100); {
	case p < 50:
		m.append()
	case p < 60:
		wasFailed := m.failed
		if m.ok(m.l.Sync(ctx), "sync") {
			if wasFailed {
				m.t.Fatal("sync succeeded after a failed one")
			}
			for _, r := range m.recs {
				r.synced = true
			}
		}
	case p < 80:
		var seqs []uint64
		for range 1 + m.rng.IntN(6) {
			if seq, _ := m.pick(); seq != 0 {
				seqs = append(seqs, seq)
			}
		}
		m.release(seqs...)
	case p < 88:
		seq, r := m.pick()
		if r == nil {
			return
		}
		b, err := m.l.Read(Location{Seq: seq})
		if r.released && !errors.Is(err, ErrReleased) {
			m.t.Fatalf("read of released record: %v", err)
		} else if !r.released && (err != nil || !bytes.Equal(b, r.payload)) && !m.fs.isDead() {
			m.t.Fatalf("read %d: wrong data or %v", seq, err)
		}
	case p < 95:
		_, err := m.l.Compact(ctx, m.rng.Float64())
		m.ok(err, "compact")
	default:
		a, _ := m.pick()
		b, _ := m.pick()
		if a != 0 {
			m.ok(m.l.Relocate(ctx, a, b, a), "relocate")
		}
	}
}

// restart ends the log in some way, reopens it and compares.
func (m *model) restart() {
	power := false
	if !m.fs.isDead() && m.rng.IntN(3) == 0 {
		wasFailed := m.failed
		if m.ok(m.l.Close(), "close") {
			if wasFailed {
				m.t.Fatal("close succeeded after a failed sync")
			}
			for _, r := range m.recs {
				r.synced = true
			}
		}
	}
	if m.rng.IntN(4) != 0 {
		m.fs.heal()
		m.fault = "none"
	}
	for try := 0; ; try++ {
		if m.rng.IntN(2) == 0 {
			power = true
			m.fs.powerLoss(m.rng)
		} else {
			m.fs.processCrash()
		}
		if try == 5 {
			m.fs.heal()
			m.fault = "none"
		}
		if m.rng.IntN(3) == 0 {
			m.fs.mu.Lock()
			m.fs.fuse = 1 + m.rng.IntN(20) // crash during recovery
			m.fs.mu.Unlock()
		}
		l, err := Open("/wal", m.o)
		if m.fs.isDead() {
			continue
		}
		if errors.Is(err, ErrCorrupt) || errors.Is(err, errChanged) || err != nil && m.fault == "none" {
			m.t.Fatalf("open (power loss: %v): %v", power, err)
		}
		if err != nil {
			continue
		}
		m.fs.mu.Lock()
		m.fs.fuse = 0
		m.fs.mu.Unlock()
		m.l, m.failed = l, false
		break
	}
	m.compare(power)
}

func (m *model) compare(power bool) {
	got := map[uint64]bool{}
	prev, lastSeen := uint64(0), uint64(0)
	err := m.l.Replay(func(r Record, payload []byte) error {
		if r.Seq <= prev {
			m.t.Fatalf("replay out of order: %d after %d", r.Seq, prev)
		}
		prev = r.Seq
		want := m.recs[r.Seq]
		if want == nil {
			// Only an append cut off by the crash may show up unannounced. One
			// that returned an error must not.
			if m.cut == nil || r.Seq <= m.max {
				m.t.Fatalf("unknown record %d", r.Seq)
			}
			want, m.cut = m.cut, nil
			m.recs[r.Seq] = want
		}
		if want.hdr != r.Header || !bytes.Equal(want.payload, payload) {
			m.t.Fatalf("record %d differs", r.Seq)
		}
		if want.stored && !power {
			m.t.Fatalf("released record %d came back without a power loss", r.Seq)
		}
		if !want.released && !want.synced {
			lastSeen = r.Seq
		}
		got[r.Seq] = true
		return nil
	})
	if err != nil {
		m.t.Fatalf("replay: %v", err)
	}
	for seq, r := range m.recs {
		switch {
		case got[seq]:
			r.released, r.stored, r.synced = false, false, true
		case r.released:
			// Still tracked: a later power loss may bring it back.
			r.stored = true
		case r.synced || !power:
			m.t.Fatalf("record %d lost (synced: %v, power loss: %v)", seq, r.synced, power)
		case seq < lastSeen:
			m.t.Fatalf("unsynced record %d lost although later %d survived", seq, lastSeen)
		default:
			delete(m.recs, seq)
		}
		m.max = max(m.max, seq)
	}
	m.cut = nil
}

func (m *model) run(seed uint64, faults bool) {
	open := func() {
		var err error
		if m.l, err = Open("/wal", m.o); err != nil {
			m.t.Fatal(err)
		}
	}
	open()
	for range 7 {
		m.fault = "none"
		if faults {
			m.fault = m.fs.inject(m.rng.Uint64())
		}
		if m.rng.IntN(2) == 0 {
			m.fs.mu.Lock()
			m.fs.fuse = 1 + m.rng.IntN(100)
			m.fs.mu.Unlock()
		}
		for range m.rng.IntN(60) {
			if m.step(); m.fs.isDead() {
				break
			}
		}
		m.restart()
	}
	m.fs.heal()
	m.fault = "none"
	m.fs.processCrash()
	open()
	m.compare(false)
	// Everything can be released, and then space is really given back.
	m.release(slices.Collect(maps.Keys(m.recs))...)
	if s := m.l.Stats(); s.LiveBytes != 0 || s.LiveRecords != 0 || s.Segments > 1 {
		m.t.Fatalf("space not reclaimed: %+v", s)
	}
	m.l.Close()
}

func testModel(t *testing.T, runs int, faults bool) {
	for i := range runs {
		seed := uint64(*modelFirst + i)
		ok := t.Run("", func(t *testing.T) {
			fs := newSimFS()
			m := &model{t: t, rng: rand.New(rand.NewPCG(seed, 1)), fs: fs, recs: map[uint64]*modelRec{}}
			m.o = modelOptions(m.rng)
			m.o.fs = fs
			defer func() {
				if t.Failed() {
					t.Logf("seed %d, faults: %s", seed, m.fault)
				}
			}()
			m.run(seed, faults)
		})
		if !ok && !*modelKeep {
			return
		}
	}
}

func TestModel(t *testing.T)       { testModel(t, *modelRuns, false) }
func TestModelFaults(t *testing.T) { testModel(t, 3**modelRuns, true) }
