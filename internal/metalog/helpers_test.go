package metalog

import (
	"context"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/tejaswankalluri/open-spacefs/internal/pack"
	"github.com/tejaswankalluri/open-spacefs/internal/store"
)

const testSpace = "sp"

func must[T any](t testing.TB) func(T, error) T {
	return func(v T, err error) T {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
		return v
	}
}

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

// fastRetry keeps the number of attempts but not the waiting.
var fastRetry = retry{attempts: 12, first: 100 * time.Microsecond, most: 2 * time.Millisecond, timeout: 5 * time.Second}

// machine is one participant: a log client, its state and its stream.
type machine struct {
	t      testing.TB
	l      *Log
	st     *MemState
	stream ID
	n      uint64
}

func newSpace(t testing.TB) *store.Memory {
	t.Helper()
	b := store.NewMemory()
	must[*StoredRoot](t)(CreateRoot(context.Background(), b, testSpace))
	return b
}

func newMachine(t testing.TB, b store.Backend, host string, tune ...func(*Log)) *machine {
	t.Helper()
	return openMachine(t, b, host, NewMemState(), tune...)
}

func openMachine(t testing.TB, b store.Backend, host string, st *MemState, tune ...func(*Log)) *machine {
	t.Helper()
	l, err := open(context.Background(), Config{Backend: b, Space: testSpace, Host: host, State: st}, func(l *Log) {
		l.retry = fastRetry
		for _, f := range tune {
			f(l)
		}
	})
	check(t, err)
	m := &machine{t: t, l: l, st: st, stream: NewID()}
	t.Cleanup(m.kill)
	return m
}

// kill stops the client without waiting for anything, like a crash.
func (m *machine) kill() {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	_ = m.l.Close(ctx)
}

func (m *machine) id() TxnID {
	m.n++
	return TxnID{m.stream, m.n}
}

// try commits ops. If that fails without an outcome it gives the transaction
// up, and with it the stream.
func (m *machine) try(ops ...Op) (Result, error) {
	r, err := m.l.Commit(context.Background(), Request{ID: m.id(), Ops: ops})
	var rej *RejectError
	if err != nil && !errors.As(err, &rej) {
		m.fresh()
	}
	return r, err
}

func (m *machine) fresh() { m.stream, m.n = NewID(), 0 }

func (m *machine) do(ops ...Op) Result {
	m.t.Helper()
	return must[Result](m.t)(m.try(ops...))
}

func (m *machine) sync() {
	m.t.Helper()
	check(m.t, m.l.CatchUp(context.Background()))
}

func (m *machine) inode(ino uint64) *Inode {
	m.st.mu.RLock()
	defer m.st.mu.RUnlock()
	return m.st.l.full(ino)
}

// full returns an inode of a whole state with its content.
func (l *layer) full(ino uint64) *Inode {
	n := l.inodes[ino]
	if n == nil {
		return nil
	}
	c := *n
	if x := l.contents[ino]; x != nil {
		c.Content = *x
	}
	return &c
}

func (m *machine) child(dir uint64, name string) uint64 {
	var ino uint64
	check(m.t, m.st.View(context.Background(), func(v View) (err error) {
		ino, err = v.Child(dir, name)
		return err
	}))
	return ino
}

func (m *machine) pos() Position {
	return must[Position](m.t)(m.l.Position(context.Background()))
}

func newFile(parent uint64, name, content string) *Create {
	n := Inode{Ino: NewIno(), Parent: parent, Name: name, Type: TypeFile, Mode: 0o644, Mtime: 1, Ver: NewVersion()}
	if content != "" {
		n.Content = NewContent(InlineChunk([]byte(content)))
	}
	return &Create{Inode: n, ParentName: "parent"}
}

func newDir(parent uint64, name string) *Create {
	return &Create{Inode: Inode{Ino: NewIno(), Parent: parent, Name: name, Type: TypeDir, Mode: 0o755, Mtime: 1}, ParentName: "parent"}
}

// edit returns a Write by someone who sees n.
func edit(n *Inode, content string) *Write {
	return &Write{
		Ino: n.Ino, Base: n.Ver, Ver: NewVersion(), Mtime: 2, Content: NewContent(InlineChunk([]byte(content))),
		Parent: n.Parent, Name: n.Name, ParentName: "parent", Mode: n.Mode,
	}
}

func text(n *Inode) string {
	if n == nil {
		return "<gone>"
	}
	var s []byte
	for _, c := range n.Content.Chunks {
		s = append(s, c.Data...)
	}
	return string(s)
}

func testRef(p pack.ID, seed string, length int64) pack.Ref {
	return pack.Ref{Hash: pack.Sum([]byte(seed)), Pack: p, Off: pack.HeaderSize, StoredLen: length, Len: length}
}

// faulty is a Backend whose conditional PUTs go wrong in every way the store
// contract allows.
type faulty struct {
	store.Backend
	putDelay, getDelay func() time.Duration

	// Chances in percent, for each conditional PUT.
	conflict, lostBefore, lostAfter, late, repeated int
	// lateBy is how long a late write takes to land at most.
	lateBy time.Duration

	late_ sync.WaitGroup
	puts  atomic.Int64
	gets  atomic.Int64
	lists atomic.Int64
	stats atomic.Int64
	hook  atomic.Pointer[func(key string, body []byte) error] // before a PUT
}

func lag(f func() time.Duration) {
	if f != nil {
		time.Sleep(f())
	}
}

func (f *faulty) cond(ctx context.Context, key string, body []byte, put func(context.Context) (string, error)) (string, error) {
	f.puts.Add(1)
	if h := f.hook.Load(); h != nil {
		if err := (*h)(key, body); err != nil {
			return "", err
		}
	}
	lost := fmt.Errorf("%w: injected", store.ErrAmbiguousWrite)
	lag(f.putDelay)
	defer lag(f.putDelay)
	if ctx.Err() != nil {
		return "", fmt.Errorf("%w: %w", store.ErrAmbiguousWrite, ctx.Err())
	}
	p := rand.IntN(100)
	hit := func(chance int) bool { p -= chance; return p < 0 }
	switch {
	case hit(f.conflict):
		return "", store.ErrConditionalConflict
	case hit(f.lostBefore):
		return "", lost
	case hit(f.lostAfter):
		_, _ = put(context.Background())
		return "", lost
	case hit(f.late):
		f.late_.Go(func() {
			time.Sleep(rand.N(f.lateBy))
			_, _ = put(context.Background())
		})
		return "", lost
	case hit(f.repeated): // a proxy sent the request twice
		_, _ = put(context.Background())
	}
	return put(ctx)
}

func (f *faulty) PutIfAbsent(ctx context.Context, key string, body []byte) (string, error) {
	return f.cond(ctx, key, body, func(ctx context.Context) (string, error) { return f.Backend.PutIfAbsent(ctx, key, body) })
}

func (f *faulty) PutIfMatch(ctx context.Context, key string, body []byte, etag string) (string, error) {
	return f.cond(ctx, key, body, func(ctx context.Context) (string, error) { return f.Backend.PutIfMatch(ctx, key, body, etag) })
}

func (f *faulty) GetWithInfo(ctx context.Context, key string, off, n int64) (io.ReadCloser, store.ObjectInfo, error) {
	f.gets.Add(1)
	lag(f.getDelay)
	return f.Backend.GetWithInfo(ctx, key, off, n)
}

func (f *faulty) Stat(ctx context.Context, key string) (store.ObjectInfo, error) {
	f.stats.Add(1)
	lag(f.getDelay)
	return f.Backend.Stat(ctx, key)
}

func (f *faulty) ListAfter(ctx context.Context, prefix, after string, limit int) ([]store.ObjectInfo, error) {
	f.lists.Add(1)
	lag(f.getDelay)
	return f.Backend.ListAfter(ctx, prefix, after, limit)
}

// readLog returns all segments of the test space and checks that they have no
// gaps.
func readLog(t testing.TB, b store.Backend) []*Segment {
	t.Helper()
	ctx := context.Background()
	objs := must[[]store.ObjectInfo](t)(b.List(ctx, LogPrefix(testSpace)))
	var segs []*Segment
	for i, o := range objs {
		seq := uint64(i + 1)
		if o.Key != SegmentKey(testSpace, seq) {
			t.Fatalf("gap: object %d is %s", i, o.Key)
		}
		data, _, err := readObject(ctx, b, o.Key, maxObject)
		check(t, err)
		segs = append(segs, must[*Segment](t)(DecodeSegment(data, seq)))
	}
	return segs
}

// replay applies the whole log to an empty state, one segment after another.
func replay(t testing.TB, b store.Backend) *MemState {
	t.Helper()
	ctx := context.Background()
	st := NewMemState()
	root := must[*StoredRoot](t)(LoadRoot(ctx, b, testSpace))
	check(t, st.Init(ctx, root.LogID))
	for _, s := range readLog(t, b) {
		check(t, st.Apply(ctx, s))
	}
	return st
}

// txnSeqs maps every transaction in the log to its segment and fails if one is
// there twice.
func txnSeqs(t testing.TB, b store.Backend) map[TxnID]uint64 {
	t.Helper()
	seqs := map[TxnID]uint64{}
	for _, s := range readLog(t, b) {
		for _, x := range s.Txns {
			if old, ok := seqs[x.ID]; ok {
				t.Fatalf("transaction %s is in segments %d and %d", x.ID, old, s.Seq)
			}
			seqs[x.ID] = s.Seq
		}
	}
	return seqs
}
