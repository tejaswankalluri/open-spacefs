package metalog

import (
	"context"
	"fmt"
	"io"
	"testing"
	"time"

	"github.com/tejaswankalluri/open-spacefs/internal/store"
)

// around calls hooks before and after each read of a segment.
type around struct {
	store.Backend
	before, after func(seq uint64)
}

func (a *around) GetWithInfo(ctx context.Context, key string, off, n int64) (io.ReadCloser, store.ObjectInfo, error) {
	var seq uint64
	_, _ = fmt.Sscanf(key, LogPrefix(testSpace)+"%x", &seq)
	if seq > 0 && a.before != nil {
		a.before(seq)
	}
	rc, info, err := a.Backend.GetWithInfo(ctx, key, off, n)
	if seq > 0 && a.after != nil {
		a.after(seq)
	}
	return rc, info, err
}

// TestCatchUpCosts pins the requests of each case, which the free tier of the
// storage limits. LIST is the scarce kind.
func TestCatchUpCosts(t *testing.T) {
	f := &faulty{Backend: newSpace(t)}
	clock := &testClock{}
	w := newMachine(t, f.Backend, "A")
	m := newMachine(t, f, "B", func(l *Log) { l.clock = clock.now })
	n := 0
	for _, c := range []struct {
		name        string
		news        int
		later       time.Duration
		gets, lists int64
	}{
		{"first time", 3, 0, 3, 1},
		{"no news", 0, 0, 1, 0},
		{"one", 1, 0, 3, 0},
		{"two", 2, 0, 3, 0},
		{"three", 3, 0, 7, 0},
		{"six", 6, 0, 7, 0},
		{"seven", 7, 0, 8, 1}, // the last one twice
		{"many", 40, 0, 41, 1},
		{"after 9 minutes", 0, 9 * time.Minute, 1, 0},
		{"after 10 minutes", 0, time.Minute, 2, 0}, // one GET is for ROOT
		{"after 59 minutes", 0, 49 * time.Minute, 2, 0},
		{"after an hour", 0, time.Minute, 0, 1},
		{"and again", 0, 0, 1, 0},
		{"one after an hour", 1, time.Hour, 2, 1},
	} {
		for range c.news {
			n++
			w.do(newFile(RootIno, fmt.Sprint(n), "x"))
		}
		clock.off.Add(int64(c.later))
		f.gets.Store(0)
		f.lists.Store(0)
		check(t, m.l.CatchUp(t.Context()))
		if g, l := f.gets.Load(), f.lists.Load(); g != c.gets || l != c.lists || f.stats.Load()+f.puts.Load() != 0 {
			t.Errorf("%s: %d GET, %d LIST, %d HEAD, want %d GET, %d LIST", c.name, g, l, f.stats.Load(), c.gets, c.lists)
		}
		if m.pos().Seq != uint64(n) {
			t.Fatalf("%s: at segment %d of %d", c.name, m.pos().Seq, n)
		}
	}
	if m.st.Digest() != w.st.Digest() {
		t.Error("states differ")
	}
}

// TestGapIsNoticed: the cheap check cannot see that a segment was lost. The
// listing after an hour does, and then the error stays.
func TestGapIsNoticed(t *testing.T) {
	b := newSpace(t)
	clock := &testClock{}
	w := newMachine(t, b, "A")
	m := newMachine(t, b, "B", func(l *Log) { l.clock = clock.now })
	w.do(newFile(RootIno, "a", "x"))
	m.sync()
	w.do(newFile(RootIno, "b", "x"))
	w.do(newFile(RootIno, "c", "x"))
	lost := SegmentKey(testSpace, 2)
	rc := must[io.ReadCloser](t)(b.Get(t.Context(), lost, 0, 0))
	body := must[[]byte](t)(io.ReadAll(rc))
	check(t, b.Delete(t.Context(), lost))
	m.sync()
	if m.pos().Seq != 1 {
		t.Fatalf("at %d", m.pos().Seq)
	}
	clock.off.Add(int64(listMaxAge))
	for range 3 {
		wantErr(t, m.l.CatchUp(t.Context()), ErrGap)
	}
	must[string](t)(b.PutIfAbsent(t.Context(), lost, body)) // restored
	m.sync()
	if m.st.Digest() != w.st.Digest() {
		t.Error("states differ")
	}

	// Found while reading a longer part: the next catch-up must not say all is well.
	for i := range 12 {
		w.do(newFile(RootIno, fmt.Sprint(i), "x"))
	}
	check(t, b.Delete(t.Context(), SegmentKey(testSpace, 11))) // after 4 to 10, which are read without a LIST
	for range 3 {
		wantErr(t, m.l.CatchUp(t.Context()), ErrGap)
	}
}

// TestCatchUpAndFloor: ROOT changes while the cheap check is under way.
func TestCatchUpAndFloor(t *testing.T) {
	type world struct {
		a    *around
		w, m *machine
		days *calendar
	}
	// m knows segment 1, the log ends at 6. Only the server's time moves on.
	setup := func(t *testing.T) *world {
		b := newSpace(t)
		x := &world{a: &around{Backend: b}, days: newCalendar(b), w: newMachine(t, b, "A")}
		still := now()
		x.m = newMachine(t, x.a, "B", func(l *Log) { l.clock = func() stamp { return still } })
		x.w.do(newFile(RootIno, "f", "x"))
		x.m.sync()
		for i := range 5 {
			x.w.do(newFile(RootIno, fmt.Sprint(i), "x"))
		}
		return x
	}
	raise := func(t *testing.T, x *world, del bool) { truncate(t, x.a.Backend, x.w.st, 5, del) }
	once := func(at uint64, do func()) func(uint64) {
		done := false
		return func(seq uint64) {
			if seq == at && !done {
				done = true
				do()
			}
		}
	}
	t.Run("raised before, nothing deleted yet", func(t *testing.T) {
		x := setup(t)
		raise(t, x, false)
		x.m.sync()
		if x.m.st.Digest() != x.w.st.Digest() {
			t.Error("states differ")
		}
	})
	t.Run("raised before, ROOT is old", func(t *testing.T) {
		x := setup(t)
		raise(t, x, false)
		x.days.pass(RootMaxAge)
		wantErr(t, x.m.l.CatchUp(t.Context()), ErrNeedCheckpoint)
		x.a.before = func(uint64) { t.Error("asked for a segment that is known to be below the floor") }
		wantErr(t, x.m.l.CatchUp(t.Context()), ErrNeedCheckpoint)
	})
	t.Run("deleted while the request is under way", func(t *testing.T) {
		x := setup(t)
		x.a.before = once(2, func() { raise(t, x, true); x.days.pass(TruncateGrace) })
		wantErr(t, x.m.l.CatchUp(t.Context()), ErrNeedCheckpoint)
		if x.m.pos().Seq != 1 {
			t.Errorf("at %d", x.m.pos().Seq)
		}
	})
	t.Run("deleted after the first answer", func(t *testing.T) {
		x := setup(t)
		x.a.after = once(2, func() { raise(t, x, true); x.days.pass(TruncateGrace) })
		wantErr(t, x.m.l.CatchUp(t.Context()), ErrNeedCheckpoint)
		if x.m.pos().Seq != 2 { // that one was real
			t.Errorf("at %d", x.m.pos().Seq)
		}
	})
	t.Run("a sleeper wrote in the place of a deleted one", func(t *testing.T) {
		x := setup(t)
		raise(t, x, true)
		x.days.pass(TruncateGrace)
		h := Header{Seq: 2, Created: 1, Writer: NewID(), Nonce: NewID(), Prev: x.m.pos().Nonce}
		enc := newEncoder()
		check(t, enc.floors(nil))
		body := must[[]byte](t)(enc.seal(h))
		must[string](t)(x.a.PutIfAbsent(t.Context(), SegmentKey(testSpace, 2), body))
		wantErr(t, x.m.l.CatchUp(t.Context()), ErrNeedCheckpoint)
		if x.m.pos().Seq != 1 {
			t.Errorf("at %d", x.m.pos().Seq)
		}
	})
	t.Run("commit after others had their turn", func(t *testing.T) {
		x := setup(t)
		raise(t, x, true)
		x.days.pass(TruncateGrace)
		check(t, x.m.l.enter(t.Context()))
		defer x.m.l.leave()
		wantErr(t, x.m.l.chase(t.Context()), ErrNeedCheckpoint)
	})
	t.Run("two segments appear between the answers", func(t *testing.T) {
		x := setup(t)
		x.m.sync()
		x.w.do(newFile(RootIno, "g", "x")) // 7, then the Log asks for 8 and 9
		missed := make(chan struct{})
		x.a.after = once(8, func() { close(missed) })
		x.a.before = once(9, func() {
			<-missed
			x.w.do(newFile(RootIno, "h", "x"))
			x.w.do(newFile(RootIno, "i", "x"))
		})
		x.m.sync() // looks again, as 8 could have been lost
		if x.m.st.Digest() != x.w.st.Digest() {
			t.Error("states differ")
		}
	})
}

// TestCatchUpWithoutNetwork: no answer is not the end of the log.
func TestCatchUpWithoutNetwork(t *testing.T) {
	b := newSpace(t)
	m := newMachine(t, b, "A")
	m.sync()
	m.l.b = &noReads{Backend: b}
	if err := m.l.CatchUp(t.Context()); err == nil {
		t.Error("no error")
	}
}

// TestRefusalCosts: a refusal rests on the newest state, for one GET.
func TestRefusalCosts(t *testing.T) {
	f := &faulty{Backend: newSpace(t)}
	w, m := newMachine(t, f.Backend, "A"), newMachine(t, f, "B")
	m.sync()
	f.gets.Store(0)
	f.lists.Store(0)
	_, err := m.try(&Rename{Ino: 12345, Parent: RootIno, Name: "x"})
	wantErr(t, err, ErrNotFound)
	if g, l, s := f.gets.Load(), f.lists.Load(), f.stats.Load(); g != 1 || l+s != 0 {
		t.Errorf("%d GET, %d LIST, %d HEAD", g, l, s)
	}
	dir := newDir(RootIno, "d")
	w.do(dir)
	m.do(&Rename{Ino: dir.Inode.Ino, Parent: RootIno, Name: "e"}) // unknown here at first
	wantTree(t, m.st, "e/")
}
