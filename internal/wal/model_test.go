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
)

var modelRuns = flag.Int("wal.runs", 200, "random histories for the model test")

type modelRec struct {
	hdr      Header
	payload  []byte
	synced   bool
	released bool
	maybe    bool // Release was cut off by a crash: either outcome is right
}

type model struct {
	t    *testing.T
	seed uint64
	rng  *rand.Rand
	fs   *simFS
	l    *Log
	recs map[uint64]*modelRec
	max  uint64    // highest Seq ever issued
	cut  *modelRec // append interrupted by a crash
}

func (m *model) fatalf(format string, args ...any) {
	m.t.Helper()
	m.t.Fatalf("seed %d: "+format, append([]any{m.seed}, args...)...)
}

// ok reports whether an operation succeeded; it may fail only by crashing.
func (m *model) ok(err error, op string) bool {
	m.t.Helper()
	if err != nil && !m.fs.isDead() {
		m.fatalf("%s: %v", op, err)
	}
	return err == nil && !m.fs.isDead()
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

func (m *model) step() {
	ctx := context.Background()
	switch p := m.rng.IntN(100); {
	case p < 50:
		r := &modelRec{payload: make([]byte, m.rng.IntN(200))}
		for i := range r.payload {
			r.payload[i] = byte(m.rng.Uint32())
		}
		if m.rng.IntN(4) == 0 {
			r.payload = make([]byte, m.rng.IntN(200)) // zeros look like lost sectors
		}
		r.hdr = Header{Type: uint16(m.rng.Uint32()), Offset: int64(m.rng.Uint64())}
		r.hdr.File[m.rng.IntN(16)] = byte(m.rng.Uint32())
		at := m.rng.IntN(len(r.payload) + 1)
		loc, err := m.l.Append(ctx, r.hdr, r.payload[:at], nil, r.payload[at:])
		if !m.ok(err, "append") {
			m.cut = r
			if err == nil {
				m.fatalf("append succeeded after the crash")
			}
			return
		}
		if loc.Seq <= m.max {
			m.fatalf("seq %d reused, max was %d", loc.Seq, m.max)
		}
		m.max = loc.Seq
		m.recs[loc.Seq] = r
	case p < 60:
		if m.ok(m.l.Sync(ctx), "sync") {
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
		done := m.ok(m.l.Release(seqs...), "release")
		for _, seq := range seqs {
			if r := m.recs[seq]; !r.released {
				r.released, r.maybe = done, !done
			}
		}
	case p < 90:
		seq, r := m.pick()
		if r == nil {
			return
		}
		b, err := m.l.Read(Location{Seq: seq})
		if r.released && !errors.Is(err, ErrReleased) {
			m.fatalf("read of released record: %v", err)
		} else if !r.released && (err != nil || !bytes.Equal(b, r.payload)) {
			m.fatalf("read %d: wrong data or %v", seq, err)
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
		if m.ok(m.l.Close(), "close") {
			for _, r := range m.recs {
				r.synced = true
			}
		}
	}
	for {
		if m.rng.IntN(2) == 0 {
			power = true
			m.fs.powerLoss(m.rng)
		} else {
			m.fs.processCrash()
		}
		if m.rng.IntN(3) == 0 {
			m.fs.fuse = 1 + m.rng.IntN(12) // crash during recovery
		}
		l, err := Open("/wal", Options{SegmentSize: 1024, MaxBytes: 1 << 30, fs: m.fs})
		if m.fs.isDead() {
			continue
		}
		if err != nil {
			m.fatalf("open (power loss: %v): %v", power, err)
		}
		m.fs.mu.Lock()
		m.fs.fuse = 0
		m.fs.mu.Unlock()
		m.l = l
		break
	}
	m.compare(power)
}

func (m *model) compare(power bool) {
	got := map[uint64]bool{}
	prev, lastSeen := uint64(0), uint64(0)
	err := m.l.Replay(func(r Record, payload []byte) error {
		if r.Seq <= prev {
			m.fatalf("replay out of order: %d after %d", r.Seq, prev)
		}
		prev = r.Seq
		want := m.recs[r.Seq]
		if want == nil {
			if m.cut == nil || r.Seq <= m.max {
				m.fatalf("unknown record %d", r.Seq)
			}
			want, m.cut = m.cut, nil
			m.recs[r.Seq] = want
		}
		if want.hdr != r.Header || !bytes.Equal(want.payload, payload) {
			m.fatalf("record %d differs", r.Seq)
		}
		if want.released && !want.maybe && !power {
			m.fatalf("released record %d came back without a power loss", r.Seq)
		}
		if !want.released && !want.synced {
			lastSeen = r.Seq
		}
		got[r.Seq] = true
		return nil
	})
	if err != nil {
		m.fatalf("replay: %v", err)
	}
	for seq, r := range m.recs {
		switch {
		case got[seq]:
			r.released, r.maybe, r.synced = false, false, true
		case r.released || r.maybe:
			// Still tracked: a later power loss may bring it back.
			r.released, r.maybe = true, false
		case r.synced || !power:
			m.fatalf("record %d lost (synced: %v, power loss: %v)", seq, r.synced, power)
		case seq < lastSeen:
			m.fatalf("unsynced record %d lost although later %d survived", seq, lastSeen)
		default:
			delete(m.recs, seq)
		}
	}
	for seq := range m.recs {
		m.max = max(m.max, seq)
	}
	m.cut = nil
}

func TestModel(t *testing.T) {
	runs := *modelRuns
	for i := range runs {
		seed := uint64(i)
		fs := newSimFS()
		m := &model{t: t, seed: seed, rng: rand.New(rand.NewPCG(seed, 1)), fs: fs, recs: map[uint64]*modelRec{}}
		var err error
		if m.l, err = Open("/wal", Options{SegmentSize: 1024, MaxBytes: 1 << 30, fs: fs}); err != nil {
			t.Fatal(err)
		}
		for range 8 {
			if m.rng.IntN(2) == 0 {
				fs.mu.Lock()
				fs.fuse = 1 + m.rng.IntN(80)
				fs.mu.Unlock()
			}
			for range m.rng.IntN(60) {
				if m.step(); fs.isDead() {
					break
				}
			}
			m.restart()
		}
		// Everything can be released, and then space is really given back.
		for seq := range m.recs {
			if err := m.l.Release(seq); err != nil {
				m.fatalf("%v", err)
			}
		}
		if s := m.l.Stats(); s.LiveBytes != 0 || s.LiveRecords != 0 || s.Segments > 1 {
			m.fatalf("space not reclaimed: %+v", s)
		}
		m.l.Close()
	}
}
