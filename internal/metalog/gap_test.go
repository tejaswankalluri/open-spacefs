package metalog

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/tejaswankalluri/open-spacefs/internal/store"
)

// lose deletes segments although no floor allows it, and returns a function that
// brings them back.
func lose(t *testing.T, b store.Backend, seqs ...uint64) (restore func()) {
	t.Helper()
	bodies := map[string][]byte{}
	for _, seq := range seqs {
		key := SegmentKey(testSpace, seq)
		bodies[key], _, _ = readObject(t.Context(), b, key, maxObject)
		check(t, b.Delete(t.Context(), key))
	}
	return func() {
		for key, body := range bodies {
			check(t, b.Put(context.Background(), key, bytes.NewReader(body), int64(len(body))))
		}
	}
}

// gapWorld: m has read segment 1, the log goes on to 5.
func gapWorld(t *testing.T, tune ...func(*Log)) (f *faulty, w, m *machine) {
	f = &faulty{Backend: newSpace(t)}
	w, m = newMachine(t, f.Backend, "A"), newMachine(t, f, "B", tune...)
	w.do(newFile(RootIno, "a", "x"))
	m.sync()
	for i := range 4 {
		w.do(newFile(RootIno, fmt.Sprint("b", i), "x"))
	}
	return f, w, m
}

// TestCommitIntoGap: the number of a lost segment is free, but nobody who is past
// it will ever read what is written there.
func TestCommitIntoGap(t *testing.T) {
	clock := &testClock{}
	for name, first := range map[string]func(*testing.T, *faulty, *machine){
		"at once":                func(*testing.T, *faulty, *machine) {},
		"after a cheap catch-up": func(t *testing.T, _ *faulty, m *machine) { m.sync() },
		"after ErrGap": func(t *testing.T, _ *faulty, m *machine) {
			clock.off.Add(int64(listMaxAge))
			wantErr(t, m.l.CatchUp(t.Context()), ErrGap)
		},
		"after reading ahead": func(t *testing.T, _ *faulty, m *machine) {
			check(t, m.l.enter(t.Context()))
			defer m.l.leave()
			wantErr(t, m.l.chase(t.Context()), ErrGap)
		},
		"with a lost answer": func(_ *testing.T, f *faulty, _ *machine) {
			f.lostAfter = 100
			n := 0
			f.onPut(func(string, []byte) error {
				if n++; n == 2 {
					f.lostAfter = 0
				}
				return nil
			})
		},
	} {
		t.Run(name, func(t *testing.T) {
			f, w, m := gapWorld(t, func(l *Log) { l.clock = clock.now })
			restore := lose(t, f, 2)
			f.puts.Store(0)
			first(t, f, m)
			req := Request{ID: m.id(), Ops: []Op{newFile(RootIno, "mine", "x")}}
			_, err := m.l.Commit(t.Context(), req)
			wantErr(t, err, ErrGap)
			if sent := f.puts.Load() > 0; sent != errors.Is(err, ErrOutcomeUnknown) {
				t.Errorf("sent %v, but %v", sent, err)
			}
			// From now on nothing is written, and our own segment is not taken for
			// the history, neither here nor by a new process.
			f.puts.Store(0)
			f.lists.Store(0)
			for range 3 {
				_, err = m.try(newFile(RootIno, "more", "x"))
				if !errors.Is(err, ErrGap) && !errors.Is(err, ErrOutOfOrder) {
					t.Errorf("%v", err)
				}
				_, err = m.l.Commit(t.Context(), Request{ID: TxnID{NewID(), 1}, Ops: []Op{newFile(RootIno, "more", "x")}})
				wantErr(t, err, ErrGap)
				wantErr(t, m.l.CatchUp(t.Context()), ErrGap)
			}
			if f.puts.Load() != 0 || f.lists.Load() != 0 || m.pos().Seq != 1 {
				t.Errorf("%d PUT, %d LIST, at %d", f.puts.Load(), f.lists.Load(), m.pos().Seq)
			}
			again := newMachine(t, f, "B")
			wantErr(t, again.l.CatchUp(t.Context()), ErrGap)
			if again.pos().Seq != 1 {
				t.Errorf("a new process is at %d", again.pos().Seq)
			}
			restore()
			req.Resubmit = true
			if r := must[Result](t)(m.l.Commit(t.Context(), req)); r.Duplicate || r.Seq != 6 {
				t.Errorf("after the repair: %+v", r)
			}
			w.sync()
			again.sync()
			if w.child(RootIno, "mine") == 0 || w.st.Digest() != m.st.Digest() || w.st.Digest() != again.st.Digest() {
				t.Error("states differ")
			}
		})
	}
}

// TestCheckpointHealsGap: the other way out is a checkpoint from behind the gap.
func TestCheckpointHealsGap(t *testing.T) {
	f, w, _ := gapWorld(t)
	st := &swap{st: NewMemState()}
	l := must[*Log](t)(open(t.Context(), Config{Backend: f, Space: testSpace, State: st}, func(l *Log) { l.retry = fastRetry }))
	defer l.Close(t.Context())
	lose(t, f, 2)
	wantErr(t, l.CatchUp(t.Context()), ErrGap)
	st.load(w.st.Clone())
	if r := must[Result](t)(l.Commit(t.Context(), Request{ID: TxnID{NewID(), 1}, Ops: []Op{newFile(RootIno, "z", "x")}})); r.Seq != 6 {
		t.Errorf("landed at %d", r.Seq)
	}
}

// TestWiderGap: with several lost in a row, the last of them is noticed, or all by
// the next listing.
func TestWiderGap(t *testing.T) {
	f, _, m := gapWorld(t)
	lose(t, f, 2, 3)
	m.do(newFile(RootIno, "nobody reads this", "x"))
	_, err := m.try(newFile(RootIno, "g", "x"))
	wantErr(t, err, ErrGap)

	f, _, m = gapWorld(t)
	lose(t, f, 2, 3)
	m.l.listed = stamp{}
	wantErr(t, m.l.CatchUp(t.Context()), ErrGap)
	_, err = m.try(newFile(RootIno, "g", "x"))
	wantErr(t, err, ErrGap)
}

// TestLookAhead: what the request beside the PUT may find, without a gap.
func TestLookAhead(t *testing.T) {
	t.Run("another builds on it at once", func(t *testing.T) {
		b := newSpace(t)
		a := &around{Backend: b}
		m, other := newMachine(t, a, "A"), newMachine(t, b, "B")
		m.sync()
		var once sync.Once
		a.before = func(seq uint64) {
			if seq != 2 {
				return
			}
			once.Do(func() {
				for deadline := time.Now().Add(5 * time.Second); other.pos().Seq == 0 && time.Now().Before(deadline); {
					check(t, other.l.CatchUp(context.Background()))
				}
				other.do(newFile(RootIno, "b", "x"))
			})
		}
		m.do(newFile(RootIno, "a", "x"))
		m.sync()
		wantTree(t, m.st, "a=x", "b=x")
	})
	t.Run("no answer at first", func(t *testing.T) {
		b := newSpace(t)
		x := &deaf{Backend: b}
		m := newMachine(t, x, "A")
		x.fail(4) // beside the PUT, after it, and both after a second PUT
		m.do(newFile(RootIno, "a", "x"))
		wantTree(t, m.st, "a=x")
	})
	t.Run("no answer at all", func(t *testing.T) {
		b := newSpace(t)
		x := &deaf{Backend: b}
		m := newMachine(t, x, "A")
		x.fail(1 << 30)
		req := Request{ID: m.id(), Ops: []Op{newFile(RootIno, "a", "x")}}
		_, err := m.l.Commit(t.Context(), req)
		wantErr(t, err, ErrOutcomeUnknown)
		x.fail(0)
		if r := must[Result](t)(m.l.Commit(t.Context(), req)); r.Seq != 1 {
			t.Errorf("%+v", r)
		}
	})
	t.Run("no answer about the next one only", func(t *testing.T) {
		x := &noAnswer{Backend: newSpace(t), seq: 2}
		m := newMachine(t, x, "A")
		x.left.Store(1 << 30)
		req := Request{ID: m.id(), Ops: []Op{newFile(RootIno, "a", "x")}}
		_, err := m.l.Commit(t.Context(), req)
		wantErr(t, err, ErrOutcomeUnknown) // it is in the log
		if m.l.pending == nil || m.pos().Seq != 0 {
			t.Errorf("pending %v, at %d", m.l.pending, m.pos().Seq)
		}
		x.left.Store(0)
		req.Resubmit = true
		if r := must[Result](t)(m.l.Commit(t.Context(), req)); r.Seq != 1 {
			t.Errorf("%+v", r)
		}
	})
}

// deaf is a Backend on which some reads of segments fail.
type deaf struct {
	store.Backend
	mu   sync.Mutex
	left int
}

func (d *deaf) fail(n int) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.left = n
}

func (d *deaf) GetWithInfo(ctx context.Context, key string, off, n int64) (io.ReadCloser, store.ObjectInfo, error) {
	d.mu.Lock()
	fail := d.left > 0 && key != RootKey(testSpace)
	if fail {
		d.left--
	}
	d.mu.Unlock()
	if fail {
		return nil, store.ObjectInfo{}, errors.New("no network")
	}
	return d.Backend.GetWithInfo(ctx, key, off, n)
}

// unreadable stores a segment with a record of a newer version.
func unreadable(t *testing.T, b store.Backend, seq uint64) {
	t.Helper()
	body := append([]byte{0, 0}, make([]byte, 16)...)
	body[2] = 9
	o := sealBody(append(body, 1, 1, 99, 1, 2, 3))
	binary.LittleEndian.PutUint64(o[16:], seq)
	must[string](t)(b.PutIfAbsent(t.Context(), SegmentKey(testSpace, seq), reseal(o)))
}

// TestStuckIsCheap: a Log that cannot go on is polled like any other, and must not
// use up the LISTs of the month.
func TestStuckIsCheap(t *testing.T) {
	for name, stick := range map[string]func(*testing.T, *faulty, *machine){
		"unreadable segment": func(t *testing.T, f *faulty, _ *machine) { unreadable(t, f, 2) },
		"gap": func(t *testing.T, f *faulty, w *machine) {
			w.do(newFile(RootIno, "g", "x"))
			w.do(newFile(RootIno, "h", "x"))
			lose(t, f, 2)
		},
	} {
		t.Run(name, func(t *testing.T) {
			f := &faulty{Backend: newSpace(t)}
			clock := &testClock{}
			w := newMachine(t, f.Backend, "A")
			m := newMachine(t, f, "B", func(l *Log) { l.clock = clock.now })
			w.do(newFile(RootIno, "f", "x"))
			m.sync()
			stick(t, f, w)
			clock.off.Add(int64(listMaxAge))
			f.lists.Store(0)
			f.gets.Store(0)
			const polls = 100
			for range polls {
				if m.l.CatchUp(t.Context()) == nil {
					t.Fatal("no error")
				}
			}
			if g, l := f.gets.Load(), f.lists.Load(); l != 1 || g > 3*polls {
				t.Errorf("%d polls cost %d GET, %d LIST", polls, g, l)
			}
		})
	}
}

// whileListing calls hook after each LIST, before its answer arrives.
type whileListing struct {
	store.Backend
	hook  func()
	lists int
}

func (w *whileListing) ListAfter(ctx context.Context, prefix, after string, limit int) ([]store.ObjectInfo, error) {
	objs, err := w.Backend.ListAfter(ctx, prefix, after, limit)
	w.lists++
	if w.hook != nil {
		w.hook()
	}
	return objs, err
}

// TestTruncatedWhileListing: a segment is deleted between the LIST that shows it
// and the GET.
func TestTruncatedWhileListing(t *testing.T) {
	b := newSpace(t)
	w := newMachine(t, b, "A")
	x := &whileListing{Backend: b}
	m := newMachine(t, x, "B")
	for i := range 6 {
		w.do(newFile(RootIno, fmt.Sprint(i), "x"))
	}
	x.hook = func() { x.hook = nil; truncate(t, b, w.st, 5, true) }
	wantErr(t, m.l.CatchUp(t.Context()), ErrNeedCheckpoint)

	b = newSpace(t) // without a floor it is a gap
	w = newMachine(t, b, "A")
	x = &whileListing{Backend: b}
	m = newMachine(t, x, "B")
	for i := range 6 {
		w.do(newFile(RootIno, fmt.Sprint(i), "x"))
	}
	x.hook = func() { lose(t, b, 4) }
	wantErr(t, m.l.CatchUp(t.Context()), ErrGap)
	if m.pos().Seq != 3 {
		t.Errorf("at %d", m.pos().Seq)
	}
}

// TestListingAge: a listing is as old as its request.
func TestListingAge(t *testing.T) {
	clock := &testClock{}
	x := &whileListing{Backend: newSpace(t)}
	m := newMachine(t, x, "A", func(l *Log) { l.clock = clock.now })
	x.hook = func() { clock.off.Add(int64(50 * time.Minute)) }
	m.sync()
	clock.off.Add(int64(20 * time.Minute))
	m.sync()
	if x.lists != 2 {
		t.Errorf("%d LIST", x.lists)
	}
}

// TestReadAheadIsBounded: segments that are read at once share fetchBytes.
func TestReadAheadIsBounded(t *testing.T) {
	b := newSpace(t)
	m := newMachine(t, b, "A")
	const size = 15 << 20
	for seq := range uint64(4) {
		must[string](t)(b.PutIfAbsent(t.Context(), SegmentKey(testSpace, seq+1), make([]byte, size)))
	}
	read, refused := 0, 0
	for i, f := range m.l.read(t.Context(), 1, 4) {
		switch {
		case errors.Is(f.err, errNoRoom):
			refused++
			if i == 0 {
				t.Error("the first was not read")
			}
		default:
			read++
		}
		if !f.exists() {
			t.Errorf("segment %d: %v", i+1, f.err)
		}
	}
	if read > fetchBytes/size+1 || refused == 0 {
		t.Errorf("%d read, %d refused", read, refused)
	}
}

// link stores an empty segment that continues prev and returns its nonce.
func link(t *testing.T, b store.Backend, seq uint64, prev ID) ID {
	t.Helper()
	h := Header{Seq: seq, Created: 1, Writer: NewID(), Nonce: NewID(), Prev: prev}
	enc := newEncoder()
	check(t, enc.floors(nil))
	must[string](t)(b.PutIfAbsent(t.Context(), SegmentKey(testSpace, seq), must[[]byte](t)(enc.seal(h))))
	return h.Nonce
}

// TestStrangerInGap: another machine wrote into a gap. Its segment is not part of
// the history, wherever a reader comes across it.
func TestStrangerInGap(t *testing.T) {
	t.Run("without a listing", func(t *testing.T) {
		f, _, m := gapWorld(t)
		lose(t, f, 2)
		link(t, f, 2, m.pos().Nonce)
		f.lists.Store(0)
		wantErr(t, m.l.CatchUp(t.Context()), ErrGap)
		if m.pos().Seq != 1 || f.lists.Load() != 0 {
			t.Errorf("at %d after %d LIST", m.pos().Seq, f.lists.Load())
		}
	})
	t.Run("at the end of a page", func(t *testing.T) {
		b := newSpace(t)
		m := newMachine(t, b, "A")
		prev := m.pos().Nonce
		for seq := uint64(1); seq <= listPage+1; seq++ {
			if seq == listPage+1 {
				prev = NewID() // of the segment that was lost
			}
			prev = link(t, b, seq, prev)
		}
		wantErr(t, m.l.CatchUp(t.Context()), ErrGap)
		if m.pos().Seq != listPage-1 {
			t.Errorf("at %d", m.pos().Seq)
		}
	})
}

// TestHalfRepairedGap: after a repair the log is listed, because the rest of the
// gap may be too wide to see.
func TestHalfRepairedGap(t *testing.T) {
	f, w, m := gapWorld(t)
	for i := range 6 {
		w.do(newFile(RootIno, fmt.Sprint("c", i), "x"))
	}
	restore := lose(t, f, 2)
	_, err := m.try(newFile(RootIno, "g", "x"))
	wantErr(t, err, ErrGap)
	lose(t, f, 3, 4, 5, 6, 7, 8, 9, 10)
	restore()
	wantErr(t, m.l.CatchUp(t.Context()), ErrGap)
	if m.pos().Seq != 2 {
		t.Errorf("at %d", m.pos().Seq)
	}
}

// noAnswer is a Backend on which the first reads of one segment fail.
type noAnswer struct {
	store.Backend
	seq  uint64
	left atomic.Int64
}

func (n *noAnswer) GetWithInfo(ctx context.Context, key string, off, size int64) (io.ReadCloser, store.ObjectInfo, error) {
	if key == SegmentKey(testSpace, n.seq) && n.left.Add(-1) >= 0 {
		return nil, store.ObjectInfo{}, errors.New("no network")
	}
	return n.Backend.GetWithInfo(ctx, key, off, size)
}

// TestLoserLooksAhead: whoever loses the race for a number applies the segment that
// won, but not without knowing the one after it either.
func TestLoserLooksAhead(t *testing.T) {
	// The winner is our own segment in a gap, from before a restart. Taking it for
	// the history would answer the resubmission with "done".
	for _, fail := range []int64{0, 1, 2, 1 << 30} {
		t.Run(fmt.Sprintf("resubmitted, %d reads fail", fail), func(t *testing.T) {
			f, w, m := gapWorld(t)
			restore := lose(t, f, 2)
			disk := m.st.Clone()
			req := Request{ID: m.id(), Ops: []Op{newFile(RootIno, "mine", "x")}}
			_, err := m.l.Commit(t.Context(), req)
			wantErr(t, err, ErrGap)
			wantErr(t, err, ErrOutcomeUnknown)
			m.kill()

			x := &noAnswer{Backend: f, seq: 3}
			x.left.Store(fail)
			again := openMachine(t, x, "B", disk)
			req.Resubmit = true
			_, err = again.l.Commit(t.Context(), req)
			wantErr(t, err, ErrOutcomeUnknown)
			if fail < 1<<30 {
				wantErr(t, err, ErrGap)
			}
			if again.pos().Seq != 1 {
				t.Errorf("at %d", again.pos().Seq)
			}
			x.left.Store(0)
			_, err = again.l.Commit(t.Context(), req)
			wantErr(t, err, ErrGap)
			restore()
			if r := must[Result](t)(again.l.Commit(t.Context(), req)); r.Duplicate || r.Seq != 6 {
				t.Errorf("after the repair: %+v", r)
			}
			w.sync()
			if w.st.Digest() != again.st.Digest() {
				t.Error("states differ")
			}
		})
	}
	// Without a gap it costs one more read, or the commit fails for certain.
	setup := func(t *testing.T, fail int64) (f *faulty, m *machine) {
		f = &faulty{Backend: newSpace(t)}
		x := &noAnswer{Backend: f, seq: 3}
		w, m := newMachine(t, f.Backend, "A"), newMachine(t, x, "B")
		w.do(newFile(RootIno, "a", "x"))
		m.sync()
		w.do(newFile(RootIno, "b", "x"))
		x.left.Store(fail)
		f.puts.Store(0)
		return f, m
	}
	t.Run("one read fails", func(t *testing.T) {
		f, m := setup(t, 1)
		if r := m.do(newFile(RootIno, "c", "x")); r.Seq != 3 || f.puts.Load() != 2 {
			t.Errorf("landed at %d after %d PUTs", r.Seq, f.puts.Load())
		}
	})
	t.Run("all reads fail", func(t *testing.T) {
		_, m := setup(t, 1<<30)
		_, err := m.try(newFile(RootIno, "c", "x"))
		if err == nil || errors.Is(err, ErrOutcomeUnknown) || m.l.pending != nil {
			t.Errorf("another has the number, but %v, pending %v", err, m.l.pending)
		}
		if m.pos().Seq != 1 {
			t.Errorf("at %d", m.pos().Seq)
		}
	})
}

// TestLateLook: the PUT into a gap is answered in time. Then the machine is paused,
// and when it looks at the next segment, that was truncated.
func TestLateLook(t *testing.T) {
	b := newSpace(t)
	days := newCalendar(b)
	still := now()
	a := &around{Backend: b}
	w := newMachine(t, b, "A")
	m := newMachine(t, a, "B", func(l *Log) { l.clock = func() stamp { return still } })
	w.do(newFile(RootIno, "a", "x"))
	m.sync()
	for i := range 5 {
		w.do(newFile(RootIno, fmt.Sprint(i), "x"))
	}
	lose(t, b, 2)
	var once sync.Once
	a.before = func(seq uint64) {
		if seq != 3 {
			return
		}
		once.Do(func() {
			for deadline := time.Now().Add(5 * time.Second); time.Now().Before(deadline); time.Sleep(time.Millisecond) {
				if _, err := b.Stat(context.Background(), SegmentKey(testSpace, 2)); err == nil {
					break
				}
			}
			days.pass(72 * time.Hour)
			truncate(t, b, w.st, 5, true)
		})
	}
	_, err := m.try(newFile(RootIno, "mine", "x"))
	wantErr(t, err, ErrNeedCheckpoint)
	wantErr(t, err, ErrOutcomeUnknown)
	if m.pos().Seq != 1 {
		t.Errorf("at %d", m.pos().Seq)
	}
}

// blind is a Backend whose listings miss one segment.
type blind struct {
	store.Backend
	key string
}

func (b *blind) ListAfter(ctx context.Context, prefix, after string, limit int) ([]store.ObjectInfo, error) {
	objs, err := b.Backend.ListAfter(ctx, prefix, after, limit)
	return slices.DeleteFunc(objs, func(o store.ObjectInfo) bool { return o.Key == b.key }), err
}

// TestMissedByListing: the listing shows later segments but not the next one, which
// is there. It is read by itself, and checked like any other.
func TestMissedByListing(t *testing.T) {
	setup := func(t *testing.T) (*faulty, *noAnswer, *machine, *machine) {
		f, w, m := gapWorld(t)
		x := &noAnswer{Backend: &blind{f, SegmentKey(testSpace, 2)}, seq: 3}
		m.l.b = x
		m.l.listed = stamp{}
		return f, x, w, m
	}
	t.Run("in place", func(t *testing.T) {
		_, _, w, m := setup(t)
		m.sync()
		if w.st.Digest() != m.st.Digest() {
			t.Error("states differ")
		}
	})
	t.Run("a stranger in a gap", func(t *testing.T) {
		f, _, _, m := setup(t)
		lose(t, f, 2)
		link(t, f, 2, m.pos().Nonce)
		wantErr(t, m.l.CatchUp(t.Context()), ErrGap)
		if m.pos().Seq != 1 {
			t.Errorf("at %d", m.pos().Seq)
		}
	})
	t.Run("the one after it gives no answer", func(t *testing.T) {
		_, x, _, m := setup(t)
		x.left.Store(1)
		if err := m.l.CatchUp(t.Context()); err == nil || errors.Is(err, ErrGap) {
			t.Errorf("got %v", err)
		}
		if m.pos().Seq != 1 {
			t.Errorf("at %d", m.pos().Seq)
		}
		m.sync()
	})
}
