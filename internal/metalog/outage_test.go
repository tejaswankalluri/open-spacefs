package metalog

import (
	"context"
	"errors"
	"fmt"
	"io"
	"sync"
	"testing"
	"time"

	"github.com/tejaswankalluri/open-spacefs/internal/store"
)

// TestOpenStaysOpen: once an attempt may have landed, no later answer but a
// segment at its place makes the outcome certain.
func TestOpenStaysOpen(t *testing.T) {
	denied := errors.New("access denied")
	req := func(m *machine) Request { return Request{ID: m.id(), Ops: []Op{newFile(RootIno, "f", "x")}} }
	stillOpen := func(t *testing.T, f *faulty, m *machine, r Request) {
		t.Helper()
		f.onPut(func(string, []byte) error { return denied })
		for range 2 {
			_, err := m.l.Commit(t.Context(), r)
			wantErr(t, err, denied)
			wantErr(t, err, ErrOutcomeUnknown)
		}
	}
	t.Run("lost answer, then denied", func(t *testing.T) {
		f := &faulty{Backend: newSpace(t)}
		m := newMachine(t, f, "A", func(l *Log) { l.retry.attempts = 1 })
		f.onPut(func(string, []byte) error { return lostErr() })
		r := req(m)
		_, err := m.l.Commit(t.Context(), r)
		wantErr(t, err, ErrOutcomeUnknown)
		stillOpen(t, f, m, r)
	})
	t.Run("unreadable segment, then denied", func(t *testing.T) {
		f := &faulty{Backend: newSpace(t)}
		newMachine(t, f, "B").do(newFile(RootIno, "g", "x"))
		m := newMachine(t, f, "A", func(l *Log) { l.retry.attempts = 1 })
		m.l.b = &noReads{Backend: f}
		r := req(m)
		_, err := m.l.Commit(t.Context(), r) // 412, but by whom?
		wantErr(t, err, ErrOutcomeUnknown)
		stillOpen(t, f, m, r)
	})
	t.Run("landed but not applied, then denied", func(t *testing.T) {
		f := &faulty{Backend: newSpace(t)}
		st := &failing{MemState: NewMemState()}
		l := must[*Log](t)(open(t.Context(), Config{Backend: f, Space: testSpace, State: st}, func(l *Log) { l.retry = fastRetry }))
		m := &machine{t: t, l: l, st: st.MemState, stream: NewID()}
		t.Cleanup(m.kill)
		st.fail.Store(true)
		r := req(m)
		_, err := m.l.Commit(t.Context(), r)
		wantErr(t, err, ErrOutcomeUnknown)
		stillOpen(t, f, m, r)
	})
}

// gone is a Backend that has no segments to read, as after a truncation, but
// still finds the numbers taken.
type gone struct{ store.Backend }

func (g gone) GetWithInfo(ctx context.Context, key string, off, n int64) (io.ReadCloser, store.ObjectInfo, error) {
	if key != RootKey(testSpace) {
		return nil, store.ObjectInfo{}, store.ErrNotFound
	}
	return g.Backend.GetWithInfo(ctx, key, off, n)
}

// TestWinnerTruncated: the segment that won the race is deleted before the loser
// reads it. ROOT says why.
func TestWinnerTruncated(t *testing.T) {
	b := newSpace(t)
	m, other := newMachine(t, gone{b}, "A"), newMachine(t, b, "B")
	for i := range 3 {
		other.do(newFile(RootIno, fmt.Sprint(i), "x"))
	}
	truncate(t, b, other.st, 3, false)
	start := time.Now()
	_, err := m.try(newFile(RootIno, "f", "x"))
	wantErr(t, err, ErrNeedCheckpoint)
	if d := time.Since(start); d > 5*time.Second {
		t.Errorf("after %v", d)
	}
}

// TestFloorIsExact: the first segment that is sure to exist may be used, the one
// below it not.
func TestFloorIsExact(t *testing.T) {
	for _, reload := range []bool{false, true} {
		b := newSpace(t)
		clock := &testClock{}
		w := newMachine(t, b, "A")
		var at []*MemState
		for i := range 6 {
			at = append(at, w.st.Clone())
			w.do(newFile(RootIno, fmt.Sprint(i), "x"))
		}
		tune := func(l *Log) { l.clock = clock.now }
		if reload { // the Logs open before the floor rises and read ROOT again later
			ok, behind := openMachine(t, b, "B", at[4], tune), openMachine(t, b, "C", at[3], tune)
			truncate(t, b, w.st, 5, false)
			clock.off.Store(int64(2 * time.Hour))
			check(t, ok.l.CatchUp(t.Context()))
			wantErr(t, behind.l.CatchUp(t.Context()), ErrNeedCheckpoint)
			continue
		}
		truncate(t, b, w.st, 5, false)
		ok := openMachine(t, b, "B", at[4], tune) // next is segment 5
		check(t, ok.l.CatchUp(t.Context()))
		_, err := Open(t.Context(), Config{Backend: b, Space: testSpace, State: at[3]})
		wantErr(t, err, ErrNeedCheckpoint)
	}
}

// slowRoot advances a clock while ROOT is read.
type slowRoot struct {
	store.Backend
	during func()
	reads  int // of ROOT
}

func (s *slowRoot) GetWithInfo(ctx context.Context, key string, off, n int64) (io.ReadCloser, store.ObjectInfo, error) {
	rc, info, err := s.Backend.GetWithInfo(ctx, key, off, n)
	if key == RootKey(testSpace) {
		if s.reads++; s.during != nil {
			s.during()
		}
	}
	return rc, info, err
}

// TestRootAgeCountsFromRequest: a machine that slept while ROOT was on its way
// has an old ROOT, however new the answer looks.
func TestRootAgeCountsFromRequest(t *testing.T) {
	b := newSpace(t)
	clock := &testClock{}
	s := &slowRoot{Backend: b}
	sleep := func() { clock.off.Add(int64(3 * time.Hour)); s.during = nil }
	s.during = sleep
	m := newMachine(t, s, "A", func(l *Log) { l.clock = clock.now })
	if s.reads != 2 {
		t.Errorf("Open read ROOT %d times: it trusts an old one", s.reads)
	}
	s.during = sleep
	check(t, m.l.reloadRoot(t.Context(), 1))
	if m.l.fresh(m.l.root, m.l.rootAt, time.Time{}) {
		t.Error("ROOT that was read again counts as fresh")
	}
}

// TestHasNewAfterSleep: with an old ROOT, a missing segment does not mean that
// there is nothing new.
func TestHasNewAfterSleep(t *testing.T) {
	b := newSpace(t)
	clock := &testClock{}
	w := newMachine(t, b, "A")
	m := newMachine(t, b, "B", func(l *Log) { l.clock = clock.now })
	for i := range 5 {
		w.do(newFile(RootIno, fmt.Sprint(i), "x"))
	}
	truncate(t, b, w.st, 5, true)
	clock.off.Add(int64(3 * time.Hour))
	_, err := m.l.HasNew(t.Context())
	wantErr(t, err, ErrNeedCheckpoint)
}

// swap is a State whose content can be replaced, as by loading a checkpoint.
type swap struct {
	mu sync.RWMutex
	st *MemState
}

func (s *swap) now() *MemState { s.mu.RLock(); defer s.mu.RUnlock(); return s.st }

func (s *swap) load(st *MemState) { s.mu.Lock(); defer s.mu.Unlock(); s.st = st }

func (s *swap) View(ctx context.Context, fn func(View) error) error { return s.now().View(ctx, fn) }
func (s *swap) Init(ctx context.Context, id ID) error               { return s.now().Init(ctx, id) }
func (s *swap) Apply(ctx context.Context, x *Segment) error         { return s.now().Apply(ctx, x) }

// TestCheckpointUnderOpenLog: what ErrNeedCheckpoint advises works without
// opening a new Log, whichever call comes first.
func TestCheckpointUnderOpenLog(t *testing.T) {
	for _, first := range []string{"CatchUp", "Commit", "HasNew"} {
		t.Run(first, func(t *testing.T) {
			b := newSpace(t)
			w := newMachine(t, b, "A")
			st := &swap{st: NewMemState()}
			l := must[*Log](t)(open(t.Context(), Config{Backend: b, Space: testSpace, State: st}, func(l *Log) { l.retry = fastRetry }))
			defer l.Close(t.Context())
			for i := range 5 {
				w.do(newFile(RootIno, fmt.Sprint(i), "x"))
			}
			truncate(t, b, w.st, 5, true)
			wantErr(t, l.CatchUp(t.Context()), ErrNeedCheckpoint)
			st.load(w.st.Clone())
			switch first {
			case "CatchUp":
				check(t, l.CatchUp(t.Context()))
			case "HasNew":
				if isNew, err := l.HasNew(t.Context()); isNew || err != nil {
					t.Errorf("HasNew: %v, %v", isNew, err)
				}
			}
			r := must[Result](t)(l.Commit(t.Context(), Request{ID: TxnID{NewID(), 1}, Ops: []Op{newFile(RootIno, "z", "x")}}))
			if r.Seq != 6 {
				t.Errorf("landed at %d", r.Seq)
			}
			// Another history or an older state is not taken over.
			st.load(NewMemState())
			check(t, st.Init(t.Context(), l.root.LogID))
			wantErr(t, l.CatchUp(t.Context()), ErrForked)
			other := newMachine(t, newSpace(t), "C") // ahead, but of another log
			for i := range 9 {
				other.do(newFile(RootIno, fmt.Sprint(i), "x"))
			}
			st.load(other.st.Clone())
			wantErr(t, l.CatchUp(t.Context()), ErrForked)
		})
	}
}

// TestCheckpointDuringCommit loads a checkpoint while a batch is made.
func TestCheckpointDuringCommit(t *testing.T) {
	b := newSpace(t)
	w := newMachine(t, b, "A")
	st := &swap{st: NewMemState()}
	l := must[*Log](t)(open(t.Context(), Config{Backend: b, Space: testSpace, State: st}, func(l *Log) { l.retry = fastRetry }))
	defer l.Close(t.Context())
	w.do(newFile(RootIno, "f", "x"))
	check(t, l.enter(t.Context()))
	st.load(w.st.Clone())
	x := l.Submit(Request{ID: TxnID{NewID(), 1}, Ops: []Op{newFile(RootIno, "g", "x")}})
	_, _, err := l.build(t.Context())
	wantErr(t, err, errMoved)
	l.leave()
	if r := must[Result](t)(x.Wait(t.Context())); r.Seq != 2 {
		t.Errorf("%+v", r)
	}
}

// liar is a State whose Apply can report an error although it committed.
type liar struct {
	*MemState
	lie bool
}

func (l *liar) Apply(ctx context.Context, s *Segment) error {
	err := l.MemState.Apply(ctx, s)
	if err == nil && l.lie {
		l.lie = false
		return context.Canceled
	}
	return err
}

func TestStateAheadOfLog(t *testing.T) {
	b := newSpace(t)
	st := &liar{MemState: NewMemState()}
	l := must[*Log](t)(open(t.Context(), Config{Backend: b, Space: testSpace, State: st}, func(l *Log) { l.retry = fastRetry }))
	defer l.Close(t.Context())
	newMachine(t, b, "B").do(newFile(RootIno, "x", ""))
	st.lie = true
	wantErr(t, l.CatchUp(t.Context()), context.Canceled)
	stream := NewID()
	must[Result](t)(l.Commit(t.Context(), Request{ID: TxnID{stream, 1}, Ops: []Op{newFile(RootIno, "y", "")}}))
	// The same with a segment of its own.
	st.lie = true
	req := Request{ID: TxnID{stream, 2}, Ops: []Op{newFile(RootIno, "z", "")}}
	_, err := l.Commit(t.Context(), req)
	wantErr(t, err, ErrOutcomeUnknown)
	if r := must[Result](t)(l.Commit(t.Context(), req)); !r.Duplicate || r.Seq != 3 {
		t.Errorf("%+v", r)
	}
	wantTree(t, st.MemState, "x=", "y=", "z=")
}

// TestHungPut: with a PUT that never answers, the state can still be asked how
// far it is and whether there is more.
func TestHungPut(t *testing.T) {
	f := &faulty{Backend: newSpace(t)}
	m, other := newMachine(t, f, "A"), newMachine(t, f.Backend, "B")
	entered, release := make(chan struct{}), make(chan struct{})
	var once sync.Once
	f.onPut(func(string, []byte) error { once.Do(func() { close(entered) }); <-release; return nil })
	x := m.l.Submit(Request{ID: m.id(), Ops: []Op{newFile(RootIno, "f", "x")}})
	<-entered
	other.do(newFile(RootIno, "g", "x"))
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	if pos, err := m.l.Position(ctx); err != nil || pos.Seq != 0 {
		t.Errorf("Position: %+v, %v", pos, err)
	}
	if isNew, err := m.l.HasNew(ctx); err != nil || !isNew {
		t.Errorf("HasNew: %v, %v", isNew, err)
	}
	close(release)
	must[Result](t)(x.Wait(t.Context()))
}

// TestCommitAfterOutage: a writer without competition goes on at once when the
// network is back.
func TestCommitAfterOutage(t *testing.T) {
	f := &faulty{Backend: newSpace(t)}
	m := newMachine(t, f, "A", func(l *Log) {
		l.retry = retry{attempts: 100, first: 20 * time.Millisecond, most: 20 * time.Millisecond, timeout: time.Second}
	})
	for i := range slotEvery - 1 {
		m.do(newFile(RootIno, fmt.Sprint(i), ""))
	}
	up := time.Now().Add(800 * time.Millisecond)
	f.onPut(func(string, []byte) error {
		if time.Now().Before(up) {
			return lostErr()
		}
		return nil
	})
	m.do(newFile(RootIno, "during", ""))
	if d := m.l.turns.putTime; d > 100*time.Millisecond {
		t.Errorf("the outage counts as a PUT time of %v", d)
	}
	start := time.Now()
	m.do(newFile(RootIno, "after", ""))
	if d := time.Since(start); d > 250*time.Millisecond {
		t.Errorf("the next commit took %v", d)
	}
}

func TestPauseIsBounded(t *testing.T) {
	me, other, now := NewID(), NewID(), time.Now()
	var tr turns
	for i := uint64(1); i <= 128; i++ {
		tr.put(10 * time.Minute)
		tr.get(10 * time.Minute)
		tr.landed(i, me, true, now)
		d := tr.pause(now)
		if slot := i == loneSlotEvery; slot != (d > 0) || d > maxPause {
			t.Fatalf("alone, segment %d: pause of %v", i, d)
		}
	}
	tr = turns{}
	tr.put(time.Second)
	tr.put(10 * time.Minute)
	if tr.putTime > 4*time.Second {
		t.Errorf("one slow PUT makes the average %v", tr.putTime)
	}
	for i := uint64(1); i < 40; i++ {
		tr.landed(i, []ID{other, me}[i%2], i%2 == 1, now)
		if d := tr.pause(now); d > maxPause {
			t.Fatalf("two writers, segment %d: pause of %v", i, d)
		}
	}
}
