package metalog

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"
)

func blocked(t testing.TB, err error) {
	t.Helper()
	wantErr(t, err, ErrOutOfOrder)
	var rej *RejectError
	if errors.As(err, &rej) || errors.Is(err, ErrOutcomeUnknown) {
		t.Fatalf("not sent and not refused for good, but: %v", err)
	}
}

// chained returns two edits of one file, the second on top of the first.
func chained(n *Inode) (first, second *Write) {
	first = edit(n, "v1")
	mid := *n
	mid.Ver = first.Ver
	return first, edit(&mid, "v2")
}

// TestWithdrawTakesFollowers: what builds on a withdrawn transaction must not
// land without it, or a machine gets a conflict with itself.
func TestWithdrawTakesFollowers(t *testing.T) {
	m := newMachine(t, newSpace(t), "A")
	f := newFile(RootIno, "f", "v0")
	m.do(f)
	w1, w2 := chained(&f.Inode)
	check(t, m.l.enter(t.Context())) // a commit is running
	id1, id2 := m.id(), m.id()
	t1 := m.l.Submit(Request{ID: id1, Ops: []Op{w1}})
	t2 := m.l.Submit(Request{ID: id2, Ops: []Op{w2}})
	other := m.l.Submit(Request{ID: TxnID{NewID(), 9}, Ops: []Op{newFile(RootIno, "g", "x")}})
	gone, cancel := context.WithCancel(t.Context())
	cancel()
	_, err := t1.Wait(gone)
	wantErr(t, err, context.Canceled)
	m.l.leave()
	_, err = t2.Wait(t.Context())
	blocked(t, err)
	must[Result](t)(other.Wait(t.Context())) // streams do not hold up each other
	_, err = m.l.Commit(t.Context(), Request{ID: id2, Ops: []Op{w2}})
	blocked(t, err)
	must[Result](t)(m.l.Commit(t.Context(), Request{ID: id1, Ops: []Op{w1}}))
	must[Result](t)(m.l.Commit(t.Context(), Request{ID: id2, Ops: []Op{w2}}))
	wantTree(t, m.st, "f=v2", "g=x")
	if len(m.l.streams) != 0 {
		t.Errorf("%d streams are still remembered", len(m.l.streams))
	}
}

// TestNoOvertakingAfterFailure: a transaction submitted right after a failure,
// before its caller has seen that, must wait for the failed ones.
func TestNoOvertakingAfterFailure(t *testing.T) {
	f := &faulty{Backend: newSpace(t)}
	m := newMachine(t, f, "A")
	c := newFile(RootIno, "f", "v0")
	m.do(c)
	w1, w2 := chained(&c.Inode)
	down := errors.New("down")
	entered, release := make(chan struct{}), make(chan struct{})
	var once sync.Once
	f.onPut(func(string, []byte) error { once.Do(func() { close(entered); <-release }); return down })
	r1 := Request{ID: m.id(), Ops: []Op{w1}}
	r2 := Request{ID: m.id(), Ops: []Op{w2}}
	r3 := Request{ID: m.id(), Ops: []Op{newFile(RootIno, "g", "x")}}
	r4 := Request{ID: m.id(), Ops: []Op{newFile(RootIno, "h", "x")}}
	t1 := m.l.Submit(r1)
	<-entered
	t2 := m.l.Submit(r2)
	close(release)
	<-t1.done
	<-t2.done
	wantErr(t, t1.err, down)
	wantErr(t, t2.err, down)
	f.onPut(nil)
	commit := func(r Request) error { _, err := m.l.Commit(t.Context(), r); return err }
	blocked(t, commit(r3))
	check(t, commit(r1))
	blocked(t, commit(r3)) // number 2 is still missing
	blocked(t, commit(r4))
	check(t, commit(r2))
	blocked(t, commit(r4))
	check(t, commit(r3))
	check(t, commit(r4))
	wantTree(t, m.st, "f=v2", "g=x", "h=x")

	// A caller that will not submit a failed one again says so.
	f.onPut(func(string, []byte) error { return down })
	lost := Request{ID: m.id(), Ops: []Op{newFile(RootIno, "lost", "x")}}
	wantErr(t, commit(lost), down)
	f.onPut(nil)
	next := Request{ID: m.id(), Ops: []Op{newFile(RootIno, "next", "x")}}
	blocked(t, commit(next))
	m.l.Settled(m.stream, lost.ID.N) // covers only what is below
	blocked(t, commit(next))
	m.l.Settled(m.stream, lost.ID.N+1)
	check(t, commit(next))
	// The outcome of a resubmitted one stays open also if it is held up.
	f.onPut(func(string, []byte) error { return down })
	wantErr(t, commit(Request{ID: m.id(), Ops: []Op{newFile(RootIno, "i", "x")}}), down)
	err := commit(Request{ID: m.id(), Ops: []Op{newFile(RootIno, "j", "x")}, Resubmit: true})
	wantErr(t, err, ErrOutOfOrder)
	wantErr(t, err, ErrOutcomeUnknown)
}

// TestRefusalHoldsUpNothing: a refusal is an outcome.
func TestRefusalHoldsUpNothing(t *testing.T) {
	m := newMachine(t, newSpace(t), "A")
	_, err := m.l.Commit(t.Context(), Request{ID: m.id(), Ops: []Op{&SetAttr{Ino: 77, Mode: ptr(uint32(1))}}})
	wantErr(t, err, ErrNotFound)
	m.do(newFile(RootIno, "f", "x"))
}

// TestCloseFinishesAll: Close with a ctx that has ended races with Submit, and
// still no ticket may stay open.
func TestCloseFinishesAll(t *testing.T) {
	b := newSpace(t)
	gone, cancel := context.WithCancel(t.Context())
	cancel()
	var wg sync.WaitGroup
	for range 64 {
		wg.Go(func() {
			for range 100 {
				l, err := open(context.Background(), Config{Backend: b, Space: testSpace, State: NewMemState()}, nil)
				if err != nil {
					t.Error(err)
					return
				}
				x := l.Submit(Request{ID: TxnID{NewID(), 1}, Ops: []Op{&Remove{Ino: 5}}})
				_ = l.Close(gone)
				select {
				case <-x.done:
				default:
					t.Error("a ticket was never finished")
					return
				}
			}
		})
	}
	wg.Wait()
}

// TestCloseLooksAgain is the same race, forced: the Log sees an empty queue and
// then finds both a wake-up and the end of its ctx.
func TestCloseLooksAgain(t *testing.T) {
	for range 200 { // select picks at random
		l := &Log{state: NewMemState(), wake: make(chan struct{}, 1), lane: make(chan struct{}, 1), done: make(chan struct{}), streams: map[ID]*stream{}, settled: map[ID]uint64{}}
		l.ctx, l.cancel = context.WithCancel(t.Context())
		l.mu.Lock() // run stops before it looks at the queue
		go l.run()
		x := &Ticket{l: l, req: Request{ID: TxnID{NewID(), 1}}, done: make(chan struct{})}
		l.mu.Unlock()
		time.Sleep(20 * time.Microsecond) // now it probably waits in select
		l.mu.Lock()
		s := &stream{}
		l.streams[x.req.ID.Stream] = s
		x.inQueue, x.inStream = l.queue.PushBack(x), s.queued.PushBack(x)
		l.closed = true
		l.cancel()
		l.kick()
		l.mu.Unlock()
		<-l.done
		select {
		case <-x.done:
		default:
			t.Fatal("the ticket was never finished")
		}
	}
}

// TestUnknownForResubmit: whatever ends a resubmitted transaction early, an
// earlier attempt may have landed.
func TestUnknownForResubmit(t *testing.T) {
	m := newMachine(t, newSpace(t), "A")
	check(t, m.l.enter(t.Context()))
	gone, cancel := context.WithCancel(t.Context())
	cancel()
	req := Request{ID: m.id(), Ops: []Op{newFile(RootIno, "f", "x")}, Resubmit: true}
	_, err := m.l.Submit(req).Wait(gone)
	wantErr(t, err, ErrOutcomeUnknown)
	m.l.leave()
	m.kill()
	_, err = m.l.Commit(t.Context(), req)
	wantErr(t, err, ErrClosed)
	wantErr(t, err, ErrOutcomeUnknown)
	req.Resubmit = false
	if _, err = m.l.Commit(t.Context(), req); errors.Is(err, ErrOutcomeUnknown) {
		t.Errorf("never sent, but: %v", err)
	}
}

// TestLongQueue: giving up and failing must not take quadratic time.
func TestLongQueue(t *testing.T) {
	f := &faulty{Backend: newSpace(t)}
	m := newMachine(t, f, "A")
	const n = 50_000
	gone, cancel := context.WithCancel(t.Context())
	cancel()
	for name, stream := range map[string]func() ID{"one stream": func() ID { return m.stream }, "many streams": NewID} {
		check(t, m.l.enter(t.Context()))
		tickets := make([]*Ticket, n)
		for i := range tickets {
			tickets[i] = m.l.Submit(Request{ID: TxnID{stream(), uint64(i + 1)}, Ops: []Op{&Remove{Ino: 5}}})
		}
		start := time.Now()
		for i := range tickets { // the last one first is the worst case
			_, err := tickets[n-1-i].Wait(gone)
			wantErr(t, err, context.Canceled)
		}
		if d := time.Since(start); d > 5*time.Second { // it was 18 s for 100k
			t.Errorf("%s: withdrawing %d transactions took %v", name, n, d)
		}
		m.l.leave()
		if m.l.queue.Len() != 0 {
			t.Errorf("%s: %d are still queued", name, m.l.queue.Len())
		}
	}
	// A whole segment fails, with its fate open.
	m.fresh()
	m.l.retry.attempts = 1
	f.onPut(func(string, []byte) error { return lostErr() })
	check(t, m.l.enter(t.Context()))
	var last *Ticket
	for i := range 30_000 {
		last = m.l.Submit(Request{ID: m.id(), Ops: []Op{newFile(RootIno, fmt.Sprint(i), "")}})
	}
	m.l.leave()
	start := time.Now()
	_, err := last.Wait(t.Context())
	wantErr(t, err, ErrOutcomeUnknown)
	if d := time.Since(start); d > 10*time.Second {
		t.Errorf("failing took %v", d)
	}
}
