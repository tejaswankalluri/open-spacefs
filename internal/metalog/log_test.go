package metalog

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"maps"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
	"unsafe"

	"github.com/tejaswankalluri/open-spacefs/internal/pack"
	"github.com/tejaswankalluri/open-spacefs/internal/store"
)

func (f *faulty) onPut(h func(key string, body []byte) error) {
	if h == nil {
		f.hook.Store(nil)
		return
	}
	f.hook.Store(&h)
}

func lostErr() error { return fmt.Errorf("%w: injected", store.ErrAmbiguousWrite) }

func TestCommitCosts(t *testing.T) {
	f := &faulty{Backend: newSpace(t)}
	m, other := newMachine(t, f, "A"), newMachine(t, f.Backend, "B")
	f.gets.Store(0)
	for i := range 10 {
		m.do(newFile(RootIno, fmt.Sprint("f", i), "x"))
	}
	if p, g, l, s := f.puts.Load(), f.gets.Load(), f.lists.Load(), f.stats.Load(); p != 10 || g != 10 || l+s != 0 {
		t.Errorf("10 commits cost %d PUT, %d GET, %d LIST, %d HEAD", p, g, l, s)
	}
	f.gets.Store(0)
	if isNew, err := m.l.HasNew(t.Context()); isNew || err != nil || f.stats.Load() != 1 || f.gets.Load()+f.lists.Load() != 0 {
		t.Errorf("HasNew: %v, %v", isNew, err)
	}
	other.sync()
	other.do(newFile(RootIno, "g", "x"))
	if isNew, err := m.l.HasNew(t.Context()); !isNew || err != nil {
		t.Errorf("HasNew: %v, %v", isNew, err)
	}
}

// TestGroupCommit: transactions that arrive during a PUT share the next
// segment, and a bad one among them fails alone.
func TestGroupCommit(t *testing.T) {
	f := &faulty{Backend: newSpace(t), putDelay: func() time.Duration { return 10 * time.Millisecond }}
	m := newMachine(t, f, "A")
	var tickets []*Ticket
	for i := range 200 {
		var op Op = newFile(RootIno, fmt.Sprint("f", i), "x")
		if i%10 == 3 {
			op = &Rename{Ino: 12345, Parent: RootIno, Name: "x"}
		}
		tickets = append(tickets, m.l.Submit(Request{ID: m.id(), Ops: []Op{op}}))
		if i == 0 {
			time.Sleep(3 * time.Millisecond) // the first PUT is on its way
		}
	}
	for i, x := range tickets {
		_, err := x.Wait(t.Context())
		if bad := i%10 == 3; bad != errors.Is(err, ErrNotFound) || !bad && err != nil {
			t.Errorf("transaction %d: %v", i, err)
		}
	}
	if n := len(readLog(t, f)); n > 3 {
		t.Errorf("%d segments", n)
	}
	if n := len(tree(m.st)); n != 180 {
		t.Errorf("%d files", n)
	}
}

func TestBatchSplits(t *testing.T) {
	b := newSpace(t)
	m := newMachine(t, b, "A", func(l *Log) { l.batchBytes = 2000 })
	var tickets []*Ticket
	for i := range 40 { // 64 KiB inline each: 16 per segment
		m.n++
		tickets = append(tickets, m.l.Submit(Request{ID: TxnID{m.stream, m.n}, Ops: []Op{newFile(RootIno, fmt.Sprint(i), strings.Repeat("x", MaxInlineChunk))}}))
	}
	for _, x := range tickets {
		must[Result](t)(x.Wait(t.Context()))
	}
	for _, s := range readLog(t, b) {
		if len(s.Txns) != 1 {
			t.Errorf("segment of %d transactions over the target size", len(s.Txns))
		}
	}
	m2 := newMachine(t, b, "B")
	m2.sync()
	var last *Ticket
	for i := range 40 {
		last = m2.l.Submit(Request{ID: m2.id(), Ops: []Op{newFile(RootIno, fmt.Sprint("b", i), strings.Repeat("x", MaxInlineChunk))}})
	}
	must[Result](t)(last.Wait(t.Context()))
	if len(tree(m2.st)) != 80 {
		t.Error("files are missing")
	}
	if replay(t, b).Digest() != m2.st.Digest() {
		t.Error("replay differs")
	}
}

// TestLostResponses drives each way a PUT can lie about its outcome.
func TestLostResponses(t *testing.T) {
	for name, set := range map[string]func(*faulty){
		"lost before the write":        func(f *faulty) { f.lostBefore = 60 },
		"lost after the write":         func(f *faulty) { f.lostAfter = 60 },
		"landing after the retry":      func(f *faulty) { f.late, f.lateBy = 60, 3*time.Millisecond },
		"request repeated by a proxy":  func(f *faulty) { f.repeated = 100 },
		"conflict answer, no decision": func(f *faulty) { f.conflict = 60 },
	} {
		t.Run(name, func(t *testing.T) {
			f := &faulty{Backend: newSpace(t)}
			set(f)
			m := newMachine(t, f, "A", func(l *Log) { l.retry.attempts = 100 })
			acked := map[TxnID]uint64{}
			for i := range 30 {
				id := m.id()
				r, err := m.l.Commit(t.Context(), Request{ID: id, Ops: []Op{newFile(RootIno, fmt.Sprint("f", i), "x")}})
				check(t, err)
				if r.Duplicate || r.Effects[0].Diverted {
					t.Fatalf("commit %d took its own segment for another's: %+v", i, r)
				}
				acked[id] = r.Seq
			}
			f.late_.Wait()
			got := txnSeqs(t, f)
			for id, seq := range acked {
				if got[id] != seq {
					t.Errorf("transaction %s: reported in %d, is in %d", id, seq, got[id])
				}
			}
			if len(got) != 30 || replay(t, f).Digest() != m.st.Digest() {
				t.Errorf("%d transactions in the log", len(got))
			}
		})
	}
}

// TestOpenOutcomeBlocksSeq: while the fate of a PUT is open, nothing else may
// be written at its seq or after it.
func TestOpenOutcomeBlocksSeq(t *testing.T) {
	f := &faulty{Backend: newSpace(t)}
	m := newMachine(t, f, "A", func(l *Log) { l.retry.attempts = 3 })
	var mu sync.Mutex
	bodies := map[string]string{} // body -> key
	f.onPut(func(key string, body []byte) error {
		mu.Lock()
		defer mu.Unlock()
		bodies[string(body)] = key
		return lostErr()
	})
	first := Request{ID: m.id(), Ops: []Op{newFile(RootIno, "f", "x")}}
	_, err := m.l.Commit(t.Context(), first)
	wantErr(t, err, ErrOutcomeUnknown)
	_, err = m.try(newFile(RootIno, "g", "x"))
	if err == nil || errors.Is(err, ErrOutcomeUnknown) {
		t.Fatalf("the second transaction was never sent, but: %v", err)
	}
	_, err = m.l.Commit(t.Context(), first)
	wantErr(t, err, ErrOutcomeUnknown)
	gone, cancel := context.WithCancel(t.Context())
	cancel()
	_, err = m.l.Commit(gone, first)
	wantErr(t, err, ErrOutcomeUnknown)
	mu.Lock() // the log may still be trying for the request that was given up
	sent := maps.Clone(bodies)
	mu.Unlock()
	if len(sent) != 1 {
		t.Fatalf("%d different segments were sent", len(sent))
	}
	// Now the write lands after all.
	for body, key := range sent {
		must[string](t)(f.Backend.PutIfAbsent(t.Context(), key, []byte(body)))
	}
	f.onPut(nil)
	m.fresh()
	if r := m.do(newFile(RootIno, "h", "x")); r.Seq != 2 {
		t.Errorf("landed at %d", r.Seq)
	}
	r := must[Result](t)(m.l.Commit(t.Context(), first))
	if !r.Duplicate || r.Seq != 1 {
		t.Errorf("resubmitted: %+v", r)
	}
	wantTree(t, m.st, "f=x", "h=x")
	txnSeqs(t, f)
}

// TestNoOvertaking: when a commit fails, what was queued behind it must not go
// ahead alone. It may build on the failed one.
func TestNoOvertaking(t *testing.T) {
	f := &faulty{Backend: newSpace(t)}
	m := newMachine(t, f, "A", func(l *Log) { l.retry.attempts = 2 })
	entered, release := make(chan struct{}), make(chan struct{})
	var once sync.Once
	f.onPut(func(string, []byte) error { once.Do(func() { close(entered); <-release }); return lostErr() })
	d := newDir(RootIno, "d")
	a := m.l.Submit(Request{ID: m.id(), Ops: []Op{d}})
	<-entered
	b := m.l.Submit(Request{ID: m.id(), Ops: []Op{newFile(d.Inode.Ino, "f", "x")}})
	close(release)
	_, err := a.Wait(t.Context())
	wantErr(t, err, ErrOutcomeUnknown)
	f.onPut(nil)
	if _, err = b.Wait(t.Context()); err == nil || errors.Is(err, ErrOutcomeUnknown) {
		t.Errorf("the second one: %v", err)
	}
}

// TestCatchUpSettlesPending: a reader call may be what finds the open segment.
func TestCatchUpSettlesPending(t *testing.T) {
	f := &faulty{Backend: newSpace(t)}
	m := newMachine(t, f, "A", func(l *Log) { l.retry.attempts = 2 })
	f.lostAfter = 100
	f.onPut(func(string, []byte) error { return nil })
	req := Request{ID: m.id(), Ops: []Op{newFile(RootIno, "f", "x")}}
	// The write lands, but the answer is lost and reading back fails too.
	m.l.b = &noReads{Backend: f}
	_, err := m.l.Commit(t.Context(), req)
	wantErr(t, err, ErrOutcomeUnknown)
	m.l.b, f.lostAfter = f, 0
	m.sync()
	m.fresh()
	wantTree(t, m.st, "f=x")
	m.do(newFile(RootIno, "g", "x"))
	if r := must[Result](t)(m.l.Commit(t.Context(), req)); !r.Duplicate {
		t.Errorf("%+v", r)
	}
}

type noReads struct{ store.Backend }

func (noReads) GetWithInfo(context.Context, string, int64, int64) (io.ReadCloser, store.ObjectInfo, error) {
	return nil, store.ObjectInfo{}, errors.New("no reads")
}

// TestKilledDuringPut: the process dies with a PUT on its way, which lands
// before, during or after the restarted process looks, or never.
func TestKilledDuringPut(t *testing.T) {
	for _, when := range []string{"before restart", "during the new commit", "never"} {
		t.Run(when, func(t *testing.T) {
			f := &faulty{Backend: newSpace(t)}
			m := newMachine(t, f, "A")
			m.do(newDir(RootIno, "d"))
			disk := m.st.Clone()
			var key string
			var body []byte
			sent := make(chan struct{})
			f.onPut(func(k string, b []byte) error {
				if body == nil {
					key, body = k, bytes.Clone(b)
					close(sent)
				}
				return lostErr()
			})
			// What a WAL would hold: the request with its ID.
			reqs := []Request{
				{ID: m.id(), Ops: []Op{newFile(RootIno, "f", "x")}, Resubmit: true},
				{ID: m.id(), Ops: []Op{newFile(RootIno, "g", "x")}, Resubmit: true},
			}
			first := reqs[0]
			first.Resubmit = false
			ticket := m.l.Submit(first)
			<-sent
			m.kill()
			_, err := ticket.Wait(t.Context())
			wantErr(t, err, ErrOutcomeUnknown)

			land := func() { must[string](t)(f.Backend.PutIfAbsent(context.Background(), key, body)) }
			f.onPut(nil)
			if when == "before restart" {
				land()
			}
			m2 := openMachine(t, f, "A", disk)
			m2.sync()
			if when == "during the new commit" {
				var once sync.Once
				f.onPut(func(string, []byte) error { once.Do(land); return nil })
			}
			var results []Result
			for _, r := range reqs {
				results = append(results, must[Result](t)(m2.l.Commit(t.Context(), r)))
			}
			if results[0].Duplicate != (when != "never") || results[1].Duplicate {
				t.Errorf("results %+v", results)
			}
			wantTree(t, m2.st, "d/", "f=x", "g=x")
			if len(txnSeqs(t, f)) != 3 {
				t.Error("wrong number of transactions")
			}
		})
	}
}

// TestResubmitRefusalIsFinal: refusing a resubmitted transaction must rule out
// that the old process still gets it in.
func TestResubmitRefusalIsFinal(t *testing.T) {
	f := &faulty{Backend: newSpace(t)}
	m := newMachine(t, f, "A")
	req := Request{ID: m.id(), Ops: []Op{&Rename{Ino: 99, Parent: RootIno, Name: "x"}}}
	_, err := m.l.Commit(t.Context(), req)
	wantErr(t, err, ErrNotFound)
	if n := len(readLog(t, f)); n != 0 {
		t.Fatalf("an ordinary refusal wrote %d segments", n)
	}
	req.Resubmit = true
	_, err = m.l.Commit(t.Context(), req)
	wantErr(t, err, ErrNotFound)
	if n := len(readLog(t, f)); n != 1 {
		t.Fatalf("seq 1 is still free (%d segments)", n)
	}
}

func TestRefusedPutIsDefinite(t *testing.T) {
	f := &faulty{Backend: newSpace(t)}
	m := newMachine(t, f, "A")
	denied := errors.New("access denied")
	f.onPut(func(string, []byte) error { return denied })
	_, err := m.try(newFile(RootIno, "f", "x"))
	wantErr(t, err, denied)
	if errors.Is(err, ErrOutcomeUnknown) || f.puts.Load() != 1 {
		t.Fatalf("after %d attempts: %v", f.puts.Load(), err)
	}
	// An earlier process may have sent this one, so the refusal proves nothing.
	_, err = m.l.Commit(t.Context(), Request{ID: m.id(), Ops: []Op{newFile(RootIno, "f", "x")}, Resubmit: true})
	wantErr(t, err, ErrOutcomeUnknown)
	m.fresh()
	// Refused after an answer was lost: the first attempt may still land.
	var n atomic.Int32
	f.onPut(func(string, []byte) error {
		if n.Add(1) == 1 {
			return lostErr()
		}
		return denied
	})
	_, err = m.try(newFile(RootIno, "g", "x"))
	wantErr(t, err, ErrOutcomeUnknown)
	f.onPut(nil)
	m.do(newFile(RootIno, "h", "x"))
}

func TestCancel(t *testing.T) {
	f := &faulty{Backend: newSpace(t)}
	m := newMachine(t, f, "A")
	entered, release := make(chan struct{}), make(chan struct{})
	var once sync.Once
	f.onPut(func(string, []byte) error { once.Do(func() { close(entered); <-release }); return nil })
	ctx, cancel := context.WithCancel(t.Context())
	inFlight := Request{ID: m.id(), Ops: []Op{newFile(RootIno, "f", "x")}}
	a := m.l.Submit(inFlight)
	<-entered
	b := m.l.Submit(Request{ID: m.id(), Ops: []Op{newFile(RootIno, "g", "x")}})
	cancel()
	_, err := a.Wait(ctx)
	wantErr(t, err, ErrOutcomeUnknown)
	wantErr(t, err, context.Canceled)
	_, err = b.Wait(ctx)
	wantErr(t, err, context.Canceled)
	if errors.Is(err, ErrOutcomeUnknown) {
		t.Error("a transaction that was still queued has a known outcome")
	}
	close(release)
	if r := must[Result](t)(m.l.Commit(t.Context(), inFlight)); !r.Duplicate {
		t.Errorf("%+v", r)
	}
	wantTree(t, m.st, "f=x")
}

// watched is a State that calls hook at the start of each View.
type watched struct {
	*MemState
	hook atomic.Pointer[func()]
}

func (w *watched) View(ctx context.Context, fn func(View) error) error {
	if h := w.hook.Load(); h != nil {
		(*h)()
	}
	return w.MemState.View(ctx, fn)
}

// hookedOp calls hook while the batch it is in is being made.
type hookedOp struct {
	Op
	hook func()
}

func (h hookedOp) resolve(r *resolver) (Effect, error) {
	h.hook()
	return h.Op.resolve(r)
}

// TestCancelDuringBuild: a caller that is told its transaction was not sent
// must not find it in the log, also if it gives up while a batch is made.
func TestCancelDuringBuild(t *testing.T) {
	for _, when := range []string{"before its turn", "during its turn"} {
		t.Run(when, func(t *testing.T) {
			b := newSpace(t)
			st := &watched{MemState: NewMemState()}
			l := must[*Log](t)(open(t.Context(), Config{Backend: b, Space: testSpace, State: st}, func(l *Log) { l.retry = fastRetry }))
			defer l.Close(t.Context())
			ctx, cancel := context.WithCancel(t.Context())
			cancel()
			ticket := make(chan *Ticket, 1)
			var err error
			var once sync.Once
			hook := func() { once.Do(func() { _, err = (<-ticket).Wait(ctx) }) }
			var op Op = newFile(RootIno, "f", "x")
			if when == "before its turn" {
				st.hook.Store(&hook)
			} else {
				op = hookedOp{op, hook}
			}
			stream := NewID()
			ticket <- l.Submit(Request{ID: TxnID{stream, 1}, Ops: []Op{op}})
			must[Result](t)(l.Commit(t.Context(), Request{ID: TxnID{NewID(), 1}, Ops: []Op{newFile(RootIno, "g", "x")}}))
			wantErr(t, err, context.Canceled)
			if _, landed := txnSeqs(t, b)[TxnID{stream, 1}]; landed && !errors.Is(err, ErrOutcomeUnknown) {
				t.Errorf("landed, although the caller got: %v", err)
			}
		})
	}
}

func TestClose(t *testing.T) {
	f := &faulty{Backend: newSpace(t), putDelay: func() time.Duration { return time.Millisecond }}
	m := newMachine(t, f, "A")
	x := m.l.Submit(Request{ID: m.id(), Ops: []Op{newFile(RootIno, "f", "x")}})
	check(t, m.l.Close(t.Context()))
	must[Result](t)(x.Wait(t.Context()))
	_, err := m.try(newFile(RootIno, "g", "x"))
	wantErr(t, err, ErrClosed)
}

// truncate does what a checkpoint and the truncation after it will do.
func truncate(t testing.TB, b store.Backend, st *MemState, floor uint64, del bool) {
	t.Helper()
	ctx := context.Background()
	root := must[*StoredRoot](t)(LoadRoot(ctx, b, testSpace))
	pos, _ := st.l.Position()
	must[*StoredRoot](t)(UpdateRoot(ctx, b, testSpace, root, func(r *Root) error {
		r.Checkpoint = &Checkpoint{Seq: pos.Seq, Nonce: pos.Nonce, Root: testRef(fill16(7), "page", 100)}
		r.LogFloor, r.LogFloorAt = floor, root.At.UnixMilli()
		return nil
	}))
	if del {
		for seq := uint64(1); seq < floor; seq++ {
			check(t, b.Delete(ctx, SegmentKey(testSpace, seq)))
		}
	}
}

type testClock struct{ off atomic.Int64 }

func (c *testClock) now() stamp {
	d := time.Duration(c.off.Load())
	return stamp{wall: time.Now().Add(d)}
}

// TestSleeperCannotFork is the log truncation hazard: a writer sleeps, the
// segment it would write next is deleted meanwhile, and its PUT succeeds.
func TestSleeperCannotFork(t *testing.T) {
	setup := func(t *testing.T) (*faulty, *machine, *machine, *testClock) {
		f := &faulty{Backend: newSpace(t)}
		clock := &testClock{}
		sleeper := newMachine(t, f, "sleeper", func(l *Log) { l.clock = clock.now })
		awake := newMachine(t, f.Backend, "awake")
		sleeper.do(newFile(RootIno, "f", "x"))
		awake.sync()
		for i := range 5 {
			awake.do(newFile(RootIno, fmt.Sprint("a", i), "x"))
		}
		return f, sleeper, awake, clock
	}
	refused := func(t *testing.T, m *machine, err error) {
		t.Helper()
		wantErr(t, err, ErrNeedCheckpoint)
		if p := m.pos(); p.Seq != 1 {
			t.Errorf("the sleeper moved on to %d", p.Seq)
		}
	}
	t.Run("slept before the commit", func(t *testing.T) {
		f, m, awake, clock := setup(t)
		truncate(t, f.Backend, awake.st, 5, true)
		clock.off.Store(int64(72 * time.Hour))
		f.puts.Store(0)
		_, err := m.try(newFile(RootIno, "g", "x"))
		refused(t, m, err)
		if f.puts.Load() != 0 || errors.Is(err, ErrOutcomeUnknown) {
			t.Errorf("%d PUTs, %v", f.puts.Load(), err)
		}
		_, err = m.l.HasNew(t.Context())
		refused(t, m, err)
		refused(t, m, m.l.CatchUp(t.Context()))
	})
	t.Run("slept during the PUT", func(t *testing.T) {
		f, m, awake, clock := setup(t)
		f.onPut(func(string, []byte) error {
			truncate(t, f.Backend, awake.st, 5, true)
			clock.off.Store(int64(72 * time.Hour))
			f.onPut(nil)
			return nil
		})
		req := Request{ID: m.id(), Ops: []Op{newFile(RootIno, "g", "x")}}
		_, err := m.l.Commit(t.Context(), req)
		refused(t, m, err)
		wantErr(t, err, ErrOutcomeUnknown) // the PUT did succeed
		_, err = m.l.Commit(t.Context(), req)
		refused(t, m, err)

		// With the checkpoint loaded, the same request gets a real place.
		m2 := openMachine(t, f, "sleeper", awake.st.Clone())
		req.Resubmit = true
		r := must[Result](t)(m2.l.Commit(t.Context(), req))
		if r.Duplicate || r.Seq != 7 {
			t.Errorf("%+v", r)
		}
	})
	t.Run("own commit was real and is truncated by now", func(t *testing.T) {
		f, _, awake, clock := setup(t)
		m := openMachine(t, f, "sleeper", awake.st.Clone(), func(l *Log) { l.clock = clock.now })
		req := Request{ID: m.id(), Ops: []Op{newFile(RootIno, "g", "x")}}
		f.lostAfter = 100
		n := 0
		f.onPut(func(string, []byte) error {
			if n++; n == 2 { // landed at 7 and went to sleep before the answer
				f.lostAfter = 0
				awake.sync()
				for i := range 5 {
					awake.do(newFile(RootIno, fmt.Sprint("b", i), "x"))
				}
				truncate(t, f.Backend, awake.st, 11, true)
				clock.off.Store(int64(72 * time.Hour))
			}
			return nil
		})
		_, err := m.l.Commit(t.Context(), req)
		wantErr(t, err, ErrNeedCheckpoint)
		wantErr(t, err, ErrOutcomeUnknown)
		m2 := openMachine(t, f, "sleeper", awake.st.Clone())
		if r := must[Result](t)(m2.l.Commit(t.Context(), req)); !r.Duplicate || r.Seq != 7 {
			t.Errorf("%+v", r)
		}
	})
	t.Run("wall clock set back", func(t *testing.T) {
		f, m, awake, clock := setup(t)
		truncate(t, f.Backend, awake.st, 5, true)
		clock.off.Store(int64(-time.Hour))
		_, err := m.try(newFile(RootIno, "g", "x"))
		refused(t, m, err)
	})
}

func TestStamp(t *testing.T) {
	a := now()
	if d, ok := now().since(a); !ok || d < 0 || d > time.Minute {
		t.Errorf("%v %v", d, ok)
	}
	back := stamp{wall: a.wall.Add(-2 * time.Hour)} // set back: nothing is certain
	if _, ok := back.since(a); ok {
		t.Error("a clock that went back is trusted")
	}
	// Only the wall clock noticed: there is no boot clock, and the monotonic one
	// stood still. No exported call makes such a time.
	type raw struct {
		_    uint64
		mono int64
		_    *time.Location
	}
	noticed := stamp{wall: a.wall.Add(3 * time.Hour)}
	(*raw)(unsafe.Pointer(&noticed.wall)).mono = (*raw)(unsafe.Pointer(&a.wall)).mono
	if noticed.wall.Sub(a.wall) != 0 {
		t.Fatal("time.Time looks different in this Go version")
	}
	if d, ok := noticed.since(stamp{wall: a.wall}); !ok || d < 3*time.Hour {
		t.Errorf("%v %v", d, ok)
	}
	asleep := stamp{wall: a.wall, boot: a.boot + 3*time.Hour} // only the boot clock noticed
	if d, ok := asleep.since(a); !ok || d < 3*time.Hour {
		t.Errorf("%v %v", d, ok)
	}
}

func TestBehindTruncatedLog(t *testing.T) {
	b := newSpace(t)
	w := newMachine(t, b, "A")
	reader := newMachine(t, b, "B")
	for i := range 6 {
		w.do(newFile(RootIno, fmt.Sprint(i), "x"))
	}
	truncate(t, b, w.st, 5, true)
	// Its ROOT is minutes old and does not show the floor. The gap does.
	err := reader.l.CatchUp(t.Context())
	wantErr(t, err, ErrNeedCheckpoint)
	if reader.pos().Seq != 0 {
		t.Error("the reader applied something")
	}
	_, err = Open(t.Context(), Config{Backend: b, Space: testSpace, State: NewMemState()})
	wantErr(t, err, ErrNeedCheckpoint)
	m := openMachine(t, b, "C", w.st.Clone())
	m.do(newFile(RootIno, "more", "x"))
}

func TestGap(t *testing.T) {
	b := newSpace(t)
	w, r := newMachine(t, b, "A"), newMachine(t, b, "B")
	for i := range 6 {
		w.do(newFile(RootIno, fmt.Sprint(i), "x"))
	}
	check(t, b.Delete(t.Context(), SegmentKey(testSpace, 3)))
	wantErr(t, r.l.CatchUp(t.Context()), ErrGap)
	if r.pos().Seq != 2 {
		t.Errorf("at %d", r.pos().Seq)
	}
	must[string](t)(b.PutIfAbsent(t.Context(), LogPrefix(testSpace)+"0000000000000003x", nil))
	if err := r.l.CatchUp(t.Context()); err == nil {
		t.Error("a strange object was ignored")
	}
}

// holey hides one segment from listings, as a listing may that runs while two
// segments appear.
type holey struct {
	*store.Memory
	hide string
}

func (h *holey) ListAfter(ctx context.Context, prefix, after string, limit int) ([]store.ObjectInfo, error) {
	objs, err := h.Memory.ListAfter(ctx, prefix, after, limit)
	return slices.DeleteFunc(objs, func(o store.ObjectInfo) bool { return o.Key == h.hide }), err
}

func TestListingRace(t *testing.T) {
	b := &holey{newSpace(t), SegmentKey(testSpace, 3)}
	w, r := newMachine(t, b, "A"), newMachine(t, b, "B")
	for i := range 6 {
		w.do(newFile(RootIno, fmt.Sprint(i), "x"))
	}
	r.sync()
	if r.st.Digest() != w.st.Digest() {
		t.Error("states differ")
	}
}

func TestOtherLog(t *testing.T) {
	b := newSpace(t)
	clock := &testClock{}
	m := newMachine(t, b, "A", func(l *Log) { l.clock = clock.now })
	m.do(newFile(RootIno, "f", "x"))
	st := m.st.Clone()
	check(t, b.Delete(t.Context(), RootKey(testSpace)))
	check(t, b.Delete(t.Context(), SegmentKey(testSpace, 1)))
	_, err := Open(t.Context(), Config{Backend: b, Space: testSpace, State: st})
	wantErr(t, err, ErrNoLog)
	must[*StoredRoot](t)(CreateRoot(t.Context(), b, testSpace))
	_, err = Open(t.Context(), Config{Backend: b, Space: testSpace, State: st})
	wantErr(t, err, ErrForked)

	// While the new log is empty, a commit to it would even succeed.
	clock.off.Store(int64(2 * time.Hour))
	_, err = m.try(newFile(RootIno, "g", "x"))
	wantErr(t, err, ErrForked)
	if n := len(readLog(t, b)); n != 0 {
		t.Fatalf("%d segments", n)
	}
	clock.off.Store(0)

	// The running client also sees it by the chain of nonces.
	n := newMachine(t, b, "B")
	n.do(newFile(RootIno, "1", "x"))
	n.do(newFile(RootIno, "2", "x"))
	wantErr(t, m.l.CatchUp(t.Context()), ErrForked)
}

func TestWriterReused(t *testing.T) {
	b := newSpace(t)
	a := newMachine(t, b, "A")
	twin := newMachine(t, b, "A", func(l *Log) { l.writer = a.l.writer })
	twin.stream = a.stream // as after a virtual machine was copied
	a.do(newFile(RootIno, "a", "x"))
	_, err := twin.try(newFile(RootIno, "b", "x")) // same TxnID, other content
	wantErr(t, err, ErrWriterReused)
}

func TestUnreadableWinner(t *testing.T) {
	b := newSpace(t)
	other, m := newMachine(t, b, "A"), newMachine(t, b, "B")
	other.do(newFile(RootIno, "a", "x"))
	key := SegmentKey(testSpace, 1)
	good, _, err := readObject(t.Context(), b, key, maxObject)
	check(t, err)
	newer := bytes.Clone(good)
	newer[8] = 2
	reseal(newer)
	check(t, b.Put(t.Context(), key, bytes.NewReader(newer), -1))
	_, err = m.try(newFile(RootIno, "b", "x"))
	wantErr(t, err, ErrUnsupported)
	if errors.Is(err, ErrOutcomeUnknown) {
		t.Errorf("the place is taken by another writer, so the outcome is known: %v", err)
	}
	wantErr(t, m.l.CatchUp(t.Context()), ErrUnsupported)

	newer[100] ^= 1
	check(t, b.Put(t.Context(), key, bytes.NewReader(newer), -1))
	_, err = m.try(newFile(RootIno, "b", "x"))
	wantErr(t, err, ErrCorrupt)
	wantErr(t, err, ErrOutcomeUnknown) // could be ours
	check(t, b.Put(t.Context(), key, bytes.NewReader(good), -1))
	m.do(newFile(RootIno, "b", "x"))
}

// TestRefusalNeedsFreshState: a refusal must be right at the end of the log,
// not just in an old state.
func TestRefusalNeedsFreshState(t *testing.T) {
	b := newSpace(t)
	A, B := newMachine(t, b, "A"), newMachine(t, b, "B")
	d := newDir(RootIno, "d")
	f := newFile(d.Inode.Ino, "f", "x")
	A.do(d, f)
	B.sync()
	A.do(&Remove{Ino: f.Inode.Ino, Seen: f.Inode.Ver})
	B.do(&Remove{Ino: d.Inode.Ino})
	wantTree(t, B.st)
}

func TestSettled(t *testing.T) {
	b := newSpace(t)
	m := newMachine(t, b, "A")
	first := Request{ID: m.id(), Ops: []Op{newFile(RootIno, "f", "x")}}
	must[Result](t)(m.l.Commit(t.Context(), first))
	m.do(newFile(RootIno, "g", "x"))
	m.l.Settled(m.stream, 3)
	m.do(newFile(RootIno, "h", "x"))
	if n := len(m.st.l.txns[m.stream]); n != 1 {
		t.Errorf("the state remembers %d transactions", n)
	}
	_, err := m.l.Commit(t.Context(), first)
	wantErr(t, err, ErrTxnSettled)
	var rej *RejectError
	if errors.As(err, &rej) || errors.Is(err, ErrOutcomeUnknown) {
		t.Errorf("it did land, but: %v", err)
	}
	if len(m.l.settled) != 0 {
		m.do(newFile(RootIno, "i", "x"))
	}
	segs := readLog(t, b)
	if len(segs[2].Floors) != 1 || len(segs[len(segs)-1].Floors) != 0 && len(segs) > 3 {
		t.Error("the floor was not written exactly once")
	}
	if replay(t, b).Digest() != m.st.Digest() {
		t.Error("replay differs")
	}
}

// failing is a State whose Apply can fail.
type failing struct {
	*MemState
	fail atomic.Bool
}

func (f *failing) Apply(ctx context.Context, s *Segment) error {
	if f.fail.Load() {
		return errors.New("disk full")
	}
	return f.MemState.Apply(ctx, s)
}

func TestApplyFailsAfterLanding(t *testing.T) {
	b := newSpace(t)
	st := &failing{MemState: NewMemState()}
	l := must[*Log](t)(open(t.Context(), Config{Backend: b, Space: testSpace, State: st}, func(l *Log) { l.retry = fastRetry }))
	defer l.Close(t.Context())
	req := Request{ID: TxnID{NewID(), 1}, Ops: []Op{newFile(RootIno, "f", "x")}}
	st.fail.Store(true)
	_, err := l.Commit(t.Context(), req)
	wantErr(t, err, ErrOutcomeUnknown)
	st.fail.Store(false)
	if r := must[Result](t)(l.Commit(t.Context(), req)); !r.Duplicate || r.Seq != 1 {
		t.Errorf("%+v", r)
	}
	wantTree(t, st.MemState, "f=x")
}

func TestApplyIsAtomicAndIdempotent(t *testing.T) {
	b := newSpace(t)
	m := newMachine(t, b, "A")
	m.do(newFile(RootIno, "f", "x"))
	m.do(newFile(RootIno, "g", "x"))
	segs, before := readLog(t, b), m.st.Digest()
	for _, s := range segs {
		check(t, m.st.Apply(t.Context(), s))
	}
	if m.st.Digest() != before {
		t.Error("applying old segments changed the state")
	}
	other := *segs[1]
	other.Nonce = NewID()
	wantErr(t, m.st.Apply(t.Context(), &other), ErrForked)
	next := &Segment{Header: Header{Seq: 3, Writer: NewID(), Nonce: NewID(), Prev: segs[1].Nonce}, Txns: []Txn{
		{TxnID{NewID(), 1}, []Record{&CreateRecord{newFile(RootIno, "h", "x").Inode}, &RemoveRecord{Ino: 55, At: Place{1, "f"}}}},
	}}
	wantErr(t, m.st.Apply(t.Context(), next), ErrDiverged)
	if m.st.Digest() != before {
		t.Error("half a segment was applied")
	}
	next.Seq = 4
	wantErr(t, m.st.Apply(t.Context(), next), ErrGap)
	next.Seq, next.Prev = 3, NewID()
	wantErr(t, m.st.Apply(t.Context(), next), ErrForked)
}

// TestApplyChecks: a reader refuses every record that does not fit, whatever
// the writer was thinking.
func TestApplyChecks(t *testing.T) {
	st := NewMemState()
	logID, stream := NewID(), NewID()
	check(t, st.Init(t.Context(), logID))
	file := func(ino, parent uint64, name string, chunks ...Chunk) *CreateRecord {
		return &CreateRecord{Inode{Ino: ino, Parent: parent, Name: name, Type: TypeFile, Ver: 7, Content: NewContent(chunks...)}}
	}
	dir := func(ino, parent uint64, name string) *CreateRecord {
		return &CreateRecord{Inode{Ino: ino, Parent: parent, Name: name, Type: TypeDir}}
	}
	copied := func(ino, origin, ver uint64) *CreateRecord {
		return &CreateRecord{Inode{Ino: ino, Parent: 1, Name: fmt.Sprint("copy", ino), Type: TypeFile, Ver: ver, Origin: origin}}
	}
	p, retiring := NewID(), NewID()
	seg := &Segment{Header: Header{Seq: 1, Writer: NewID(), Nonce: NewID(), Prev: logID}, Txns: []Txn{{TxnID{stream, 5}, []Record{
		dir(10, 1, "d"), dir(11, 10, "sub"), file(12, 1, "f"), file(13, 1, "g", InlineChunk([]byte("a"))),
		&PackAddRecord{pack.ID(p), 100, pack.KindData}, &PackAddRecord{pack.ID(retiring), 100, pack.KindData},
		&PackStateRecord{pack.ID(retiring), PackRetiring}, copied(14, 60, 7), copied(15, 60, 8),
	}}}, Floors: []Floor{{stream, 4}}}
	check(t, st.Apply(t.Context(), seg))
	before := st.Digest()
	next := func(floors []Floor, id TxnID, recs ...Record) error {
		return st.Apply(t.Context(), &Segment{
			Header: Header{Seq: 2, Writer: NewID(), Nonce: NewID(), Prev: seg.Nonce},
			Floors: floors, Txns: []Txn{{id, recs}},
		})
	}
	for name, r := range map[string]Record{
		"inode exists":           file(12, 1, "x"),
		"name taken":             file(20, 1, "f"),
		"no parent":              file(20, 99, "x"),
		"parent is a file":       file(20, 12, "x"),
		"unknown pack":           file(20, 1, "x", PackedChunk(testRef(fill16(9), "a", 5))),
		"retiring pack":          file(20, 1, "x", PackedChunk(testRef(pack.ID(retiring), "a", 5))),
		"wrong base":             &WriteRecord{Ino: 12, At: Place{1, "f"}, Base: 6, Ver: 8},
		"write to a directory":   &WriteRecord{Ino: 10, At: Place{1, "d"}, Base: 6, Ver: 8},
		"write elsewhere":        &WriteRecord{Ino: 12, At: Place{1, "x"}, Base: 7, Ver: 8},
		"attr elsewhere":         &AttrRecord{Ino: 12, At: Place{10, "f"}, Mode: ptr(uint32(1))},
		"rename elsewhere":       &RenameRecord{Ino: 12, At: Place{1, "x"}, Parent: 1, Name: "y"},
		"remove elsewhere":       &RemoveRecord{Ino: 12, At: Place{1, "x"}},
		"cycle":                  &RenameRecord{Ino: 10, At: Place{1, "d"}, Parent: 11, Name: "x"},
		"rename onto another":    &RenameRecord{Ino: 12, At: Place{1, "f"}, Parent: 1, Name: "g"},
		"replaces elsewhere":     &RenameRecord{Ino: 12, At: Place{1, "f"}, Parent: 1, Name: "x", Replaced: 13},
		"file over directory":    &RenameRecord{Ino: 12, At: Place{1, "f"}, Parent: 10, Name: "sub", Replaced: 11},
		"directory not empty":    &RemoveRecord{Ino: 10, At: Place{1, "d"}},
		"alias of a live one":    &AliasRecord{Ino: 12, To: 10},
		"alias to a file":        &AliasRecord{Ino: 50, To: 12},
		"pack twice":             &PackAddRecord{pack.ID(p), 100, pack.KindData},
		"pack skips a state":     &PackStateRecord{pack.ID(p), PackDeleted},
		"second copy":            copied(20, 60, 7),
		"copy becomes another":   &WriteRecord{Ino: 14, At: Place{1, "copy14"}, Base: 7, Ver: 8},
		"relocate other bytes":   &RelocateRecord{Ino: 12, At: Place{1, "f"}, Ver: 7, Content: NewContent(InlineChunk([]byte("x")))},
		"relocate, unknown pack": &RelocateRecord{Ino: 13, At: Place{1, "g"}, Ver: 7, Content: NewContent(PackedChunk(testRef(fill16(9), "a", 1)))},
		"relocate old version":   &RelocateRecord{Ino: 12, At: Place{1, "f"}, Ver: 6},
		"relocate a directory":   &RelocateRecord{Ino: 10, At: Place{1, "d"}, Ver: 7},
		"forget a live pack":     &ForgetPackRecord{pack.ID(p)},
		"forget an unknown":      &ForgetPackRecord{fill16(9)},
		"no such alias":          &DropAliasRecord{Ino: 12},
		"stream in use":          &DropStreamRecord{stream},
		"unknown stream":         &DropStreamRecord{fill16(9)},
		"remap of a live pack":   &RemapRecord{pack.ID(p), testRef(fill16(9), "a", 5)},
	} {
		if err := next(nil, TxnID{stream, 6}, r); !errors.Is(err, ErrDiverged) {
			t.Errorf("%s: %v", name, err)
		}
	}
	wantErr(t, next(nil, TxnID{stream, 5}), ErrDiverged)
	wantErr(t, next(nil, TxnID{stream, 3}), ErrDiverged)
	wantErr(t, next([]Floor{{stream, 4}}, TxnID{stream, 6}), ErrDiverged)
	if st.Digest() != before {
		t.Error("the state changed")
	}
}

// gauge counts parallel reads.
type gauge struct {
	*store.Memory
	now, most atomic.Int64
}

func (g *gauge) GetWithInfo(ctx context.Context, key string, off, n int64) (io.ReadCloser, store.ObjectInfo, error) {
	v := g.now.Add(1)
	defer g.now.Add(-1)
	for m := g.most.Load(); v > m && !g.most.CompareAndSwap(m, v); m = g.most.Load() {
	}
	time.Sleep(time.Millisecond)
	return g.Memory.GetWithInfo(ctx, key, off, n)
}

func TestCatchUpInParallel(t *testing.T) {
	b := newSpace(t)
	w := newMachine(t, b, "A")
	for i := range 1100 { // more than one page of the listing
		w.do(newFile(RootIno, fmt.Sprint(i), "x"))
	}
	g := &gauge{Memory: b}
	r := newMachine(t, g, "B")
	r.sync()
	if r.st.Digest() != w.st.Digest() {
		t.Error("states differ")
	}
	if n := g.most.Load(); n < fetchParallel/2 || n > fetchParallel {
		t.Errorf("%d reads at once", n)
	}
}

func TestTurns(t *testing.T) {
	me, now := NewID(), time.Now()
	tr := turns{putTime: time.Second, getTime: 500 * time.Millisecond}
	if tr.pause(now) != 0 {
		t.Error("pause before any commit")
	}
	tr.landed(1, me, true, now)
	if tr.pause(now) != 0 {
		t.Error("pause without competition")
	}
	other := NewID()
	tr.landed(2, other, false, now)
	if tr.pause(now) != 0 {
		t.Error("a loser waits")
	}
	tr.landed(3, me, true, now)
	if d := tr.pause(now); d != 750*time.Millisecond {
		t.Errorf("a winner waits %v", d)
	}
	if d := tr.pause(now.Add(time.Second)); d != 0 {
		t.Errorf("a late winner waits %v", d)
	}
	tr.landed(31, me, true, now)
	tr.landed(32, other, false, now)
	if d := tr.pause(now); d != slotRounds*1500*time.Millisecond {
		t.Errorf("before a free slot: %v", d)
	}
	tr.landed(33, other, false, now)
	if tr.pause(now) != 0 {
		t.Error("the slot was used, but the wait goes on")
	}
}
