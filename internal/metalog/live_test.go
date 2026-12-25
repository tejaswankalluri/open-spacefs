//go:build integration

package metalog

// Live test of the log against a real S3-compatible endpoint. Skipped unless
// SPACEFS_ENDPOINT and SPACEFS_BUCKET are set. It takes one to two minutes.
//
// Everything is stored under a random itest/ prefix, which is set in the store
// adapter itself, so no request can reach a key outside it.

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"io"
	"os"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"golang.org/x/sync/errgroup"

	"github.com/tejaswankalluri/open-spacefs/internal/config"
	"github.com/tejaswankalluri/open-spacefs/internal/store"
)

func TestLiveLog(t *testing.T) {
	cfg := config.Defaults().Storage
	for _, p := range []string{".env", "../../.env"} {
		if _, err := config.LoadDotEnv(p); err != nil {
			t.Fatalf("load %s: %v", p, err)
		}
	}
	cfg.ApplyEnv(os.LookupEnv)
	if cfg.Endpoint == "" || cfg.Bucket == "" {
		t.Skip("SPACEFS_ENDPOINT / SPACEFS_BUCKET not set; skipping integration test")
	}
	prefix := "itest/metalog-" + strings.ToLower(rand.Text())
	cfg.Prefix = strings.TrimPrefix(strings.TrimSuffix(cfg.Prefix, "/")+"/"+prefix, "/")
	_, host, _ := strings.Cut(cfg.Endpoint, "://")
	hide := strings.NewReplacer(secrets(cfg.Endpoint, strings.Trim(host, "/"), cfg.Bucket, cfg.AccessKeyID, cfg.SecretAccessKey)...)
	b, err := store.OpenS3(cfg)
	if err != nil {
		t.Fatal(hide.Replace(err.Error()))
	}
	defer b.Close()
	liveLog(t, &discreet{b, hide})
}

// secrets returns replacer arguments, longest first because the values can
// contain each other.
func secrets(values ...string) (pairs []string) {
	slices.SortFunc(values, func(a, b string) int { return len(b) - len(a) })
	for _, v := range values {
		if v != "" {
			pairs = append(pairs, v, "***")
		}
	}
	return pairs
}

// discreet is a Backend whose errors do not show where the bucket is.
type discreet struct {
	store.Backend
	hide *strings.Replacer
}

type discreetError struct {
	text string
	err  error
}

func (e *discreetError) Error() string { return e.text }
func (e *discreetError) Unwrap() error { return e.err }

func (d *discreet) clean(err error) error {
	if err == nil {
		return nil
	}
	return &discreetError{d.hide.Replace(err.Error()), err}
}

func (d *discreet) GetWithInfo(ctx context.Context, key string, off, n int64) (io.ReadCloser, store.ObjectInfo, error) {
	rc, info, err := d.Backend.GetWithInfo(ctx, key, off, n)
	return rc, info, d.clean(err)
}

func (d *discreet) Stat(ctx context.Context, key string) (store.ObjectInfo, error) {
	info, err := d.Backend.Stat(ctx, key)
	return info, d.clean(err)
}

func (d *discreet) PutIfAbsent(ctx context.Context, key string, body []byte) (string, error) {
	etag, err := d.Backend.PutIfAbsent(ctx, key, body)
	return etag, d.clean(err)
}

func (d *discreet) PutIfMatch(ctx context.Context, key string, body []byte, etag string) (string, error) {
	next, err := d.Backend.PutIfMatch(ctx, key, body, etag)
	return next, d.clean(err)
}

func (d *discreet) Delete(ctx context.Context, key string) error {
	return d.clean(d.Backend.Delete(ctx, key))
}

func (d *discreet) List(ctx context.Context, prefix string) ([]store.ObjectInfo, error) {
	objs, err := d.Backend.List(ctx, prefix)
	return objs, d.clean(err)
}

func (d *discreet) ListAfter(ctx context.Context, prefix, after string, limit int) ([]store.ObjectInfo, error) {
	objs, err := d.Backend.ListAfter(ctx, prefix, after, limit)
	return objs, d.clean(err)
}

// deleteAll removes what the test stored. b reaches only the test's prefix.
func deleteAll(t *testing.T, b store.Backend) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	deleted := 0
	for range 5 { // again, in case a late PUT landed meanwhile
		objs, err := b.List(ctx, "spaces/")
		if err != nil {
			t.Errorf("clean up: %v", err)
			continue
		}
		if len(objs) == 0 {
			t.Logf("cleaned up %d objects", deleted)
			return
		}
		var g errgroup.Group
		g.SetLimit(32)
		for _, o := range objs {
			g.Go(func() error { return b.Delete(ctx, o.Key) })
		}
		if err := g.Wait(); err != nil {
			t.Errorf("clean up: %v", err)
		}
		deleted += len(objs)
	}
	t.Error("clean up: objects are left under the itest/ prefix of this run")
}

// liveLog runs the whole scenario in one empty space of b.
func liveLog(t *testing.T, b store.Backend) {
	t.Cleanup(func() { deleteAll(t, b) }) // runs last
	fast := rootRetry
	rootRetry = defaultRetry
	t.Cleanup(func() { rootRetry = fast })
	// End early enough to clean up before go test's own time limit.
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Minute)
	defer cancel()
	begin := time.Now()

	liveRoot(ctx, t, b)
	t.Logf("ROOT done after %.1fs", time.Since(begin).Seconds())

	machines := make([]*machine, 3)
	counts := make([]*faulty, 3)
	open := func(b store.Backend, host string) *machine {
		m := newMachine(t, b, host, func(l *Log) { l.retry = defaultRetry })
		t.Cleanup(func() { // before newMachine's kill, so that no PUT is cut off
			ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cancel()
			_ = m.l.Close(ctx)
		})
		return m
	}
	for i := range machines {
		counts[i] = &faulty{Backend: b}
		machines[i] = open(counts[i], fmt.Sprintf("live%d", i))
	}
	commit := func(m *machine, req Request) (Result, error) { return m.l.Commit(ctx, req) }
	acked := map[TxnID]uint64{}
	var mu sync.Mutex
	note := func(id TxnID, r Result) {
		mu.Lock()
		defer mu.Unlock()
		acked[id] = r.Seq
	}

	// One writer: 100 callers with 10 files each.
	const callers, each = 100, 10
	m := machines[0]
	dir := newDir(RootIno, "bulk")
	if _, err := commit(m, Request{ID: m.id(), Ops: []Op{dir}}); err != nil {
		t.Fatal(err)
	}
	first, puts, start := m.pos().Seq, counts[0].puts.Load(), time.Now()
	var g errgroup.Group
	for c := range callers {
		stream := NewID()
		g.Go(func() error {
			for i := range each {
				id := TxnID{stream, uint64(i)}
				r, err := commit(m, Request{ID: id, Ops: []Op{newFile(dir.Inode.Ino, fmt.Sprintf("%d-%d", c, i), "x")}})
				if err != nil {
					return err
				}
				note(id, r)
			}
			return nil
		})
	}
	if err := g.Wait(); err != nil {
		t.Fatal(err)
	}
	d, n := time.Since(start).Seconds(), m.pos().Seq-first
	t.Logf("1 writer: %d creates in %.1fs with %d segments and %d PUTs: %.2f commits/s, %.0f ops/s",
		callers*each, d, n, counts[0].puts.Load()-puts, float64(n)/d, callers*each/d)

	liveLostAnswer(ctx, t, m, counts[0])

	// HasNew before and after another machine commits.
	start = time.Now()
	if isNew, err := m.l.HasNew(ctx); isNew || err != nil {
		t.Fatalf("HasNew at the end of the log: %v, %v", isNew, err)
	}
	t.Logf("HasNew took %dms", time.Since(start).Milliseconds())
	for _, o := range machines[1:] {
		if err := o.l.CatchUp(ctx); err != nil {
			t.Fatal(err)
		}
	}
	var shared []uint64
	var ops []Op
	for i := range 5 {
		f := newFile(RootIno, fmt.Sprintf("shared%d", i), "start")
		shared, ops = append(shared, f.Inode.Ino), append(ops, f)
	}
	if _, err := commit(machines[1], Request{ID: machines[1].id(), Ops: ops}); err != nil {
		t.Fatal(err)
	}
	if isNew, err := m.l.HasNew(ctx); !isNew || err != nil {
		t.Fatalf("HasNew behind the log: %v, %v", isNew, err)
	}
	for _, o := range machines {
		if err := o.l.CatchUp(ctx); err != nil {
			t.Fatal(err)
		}
	}

	// Looking for news costs one GET.
	gets, lists, start := counts[0].gets.Load(), counts[0].lists.Load(), time.Now()
	if err := m.l.CatchUp(ctx); err != nil {
		t.Fatal(err)
	}
	t.Logf("CatchUp without news took %dms", time.Since(start).Milliseconds())
	if g, l := counts[0].gets.Load()-gets, counts[0].lists.Load()-lists; g != 1 || l != 0 {
		t.Errorf("CatchUp without news cost %d GET and %d LIST", g, l)
	}

	liveRace(ctx, t, machines, counts, shared, note)

	// All machines, and one that starts from nothing, end in the same state.
	for _, o := range machines {
		if err := o.l.CatchUp(ctx); err != nil {
			t.Fatal(err)
		}
	}
	fresh := open(b, "fresh")
	start = time.Now()
	if err := fresh.l.CatchUp(ctx); err != nil {
		t.Fatal(err)
	}
	t.Logf("a fresh client read %d segments in %.1fs", fresh.pos().Seq, time.Since(start).Seconds())
	want := fresh.st.Digest()
	for i, o := range machines {
		if o.st.Digest() != want {
			t.Errorf("machine %d has another state than a replay of the log", i)
		}
	}
	checkTree(t, fresh.st)
	// Applying refuses a transaction that comes twice, so there is one of each.
	if err := fresh.st.View(ctx, func(v View) error {
		for id, seq := range acked {
			if got, err := v.TxnSeq(id); err != nil || got != seq {
				t.Errorf("transaction %s was acknowledged in segment %d, is in %d (%v)", id, seq, got, err)
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	t.Logf("all done after %.1fs", time.Since(begin).Seconds())
}

// loseOneAnswer makes the next PUT of f succeed without its writer learning so.
func loseOneAnswer(f *faulty, put func(key string, body []byte) error) *error {
	var once sync.Once
	result := errors.New("no PUT was sent")
	f.onPut(func(key string, body []byte) (err error) {
		once.Do(func() {
			result = put(key, body)
			err = lostErr()
		})
		return err
	})
	return &result
}

func liveRoot(ctx context.Context, t *testing.T, b store.Backend) {
	t.Helper()
	if _, err := LoadRoot(ctx, b, testSpace); !errors.Is(err, ErrNoLog) {
		t.Fatalf("root of an empty space: %v", err)
	}
	r1, err := CreateRoot(ctx, b, testSpace)
	if err != nil {
		t.Fatal(err)
	}
	if again, err := CreateRoot(ctx, b, testSpace); err != nil || again.LogID != r1.LogID || again.ETag != r1.ETag {
		t.Fatalf("second create: %+v, %v", again, err)
	}
	lease := func(epoch uint64) func(*Root) error {
		return func(r *Root) error { r.GC = &Lease{Owner: fill16(1), Epoch: epoch}; return nil }
	}
	r2, err := UpdateRoot(ctx, b, testSpace, r1, lease(1))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := UpdateRoot(ctx, b, testSpace, r1, lease(7)); !errors.Is(err, ErrRootChanged) {
		t.Fatalf("losing update: %v", err)
	}
	// The update lands, its answer is lost, and the repeated PUT gets a 412.
	f := &faulty{Backend: b}
	stored := loseOneAnswer(f, func(key string, body []byte) error {
		_, err := b.PutIfMatch(ctx, key, body, r2.ETag)
		return err
	})
	r3, err := UpdateRoot(ctx, f, testSpace, r2, lease(2))
	if err != nil || *stored != nil {
		t.Fatalf("update with a lost answer: %v, %v", err, *stored)
	}
	now, err := LoadRoot(ctx, b, testSpace)
	if err != nil {
		t.Fatal(err)
	}
	// The log can only be truncated if the server tells its time in both.
	for what, r := range map[string]*StoredRoot{"PUT": r2, "GET": now} {
		at, err := r.ServerTime(time.Now())
		if err != nil || r.Written.IsZero() {
			t.Errorf("server time after a %s: %v, root written at %v", what, err, r.Written)
		}
		t.Logf("server time after a %s: %v, root written at %v", what, at, r.Written)
	}
	if now.ETag != r3.ETag || now.Rev != 3 || now.GC == nil || now.GC.Epoch != 2 {
		t.Fatalf("root is %+v", now)
	}
}

// liveLostAnswer checks that a writer recognises its own segment behind a 412.
func liveLostAnswer(ctx context.Context, t *testing.T, m *machine, f *faulty) {
	t.Helper()
	stored := loseOneAnswer(f, func(key string, body []byte) error {
		_, err := f.Backend.PutIfAbsent(ctx, key, body)
		return err
	})
	defer f.onPut(nil)
	before, puts, gets := m.pos().Seq, f.puts.Load(), f.gets.Load()
	r, err := m.l.Commit(ctx, Request{ID: m.id(), Ops: []Op{newFile(RootIno, "lost answer", "x")}})
	if err != nil || *stored != nil {
		t.Fatalf("commit with a lost answer: %v, %v", err, *stored)
	}
	if r.Duplicate || r.Seq != before+1 || r.Effects[0].Diverted {
		t.Errorf("the writer took its own segment for another's: %+v", r)
	}
	if p, g := f.puts.Load()-puts, f.gets.Load()-gets; p != 2 || g == 0 {
		t.Errorf("%d PUTs and %d GETs; the 412 and the read back did not happen", p, g)
	}
}

// liveRace lets all machines commit for 30 s, each file they make themselves
// and edits of files they share. No content may be lost.
func liveRace(ctx context.Context, t *testing.T, machines []*machine, counts []*faulty, shared []uint64, note func(TxnID, Result)) {
	t.Helper()
	const callers = 6 // per machine, every other one edits shared files
	from := machines[0].pos().Seq
	var puts, gets int64
	for _, f := range counts {
		puts, gets = puts-f.puts.Load(), gets-f.gets.Load()
	}
	var mu sync.Mutex
	written, replaced := map[uint64]bool{}, map[uint64]bool{}
	wins := map[ID]int{}
	seen := map[uint64]bool{}
	ops, diverted, longest := 0, 0, time.Duration(0)

	start := time.Now()
	var g errgroup.Group
	for w, m := range machines {
		for c := range callers {
			stream := NewID()
			g.Go(func() error {
				for i := 0; time.Since(start) < 30*time.Second; i++ {
					body := fmt.Sprintf("%d-%d-%d", w, c, i)
					var op Op
					var ver, base uint64
					if c%2 == 0 {
						f := newFile(RootIno, "race"+body, body)
						op, ver = f, f.Inode.Ver
					} else {
						n := m.inode(shared[(c+i)%len(shared)])
						e := edit(n, body)
						op, ver, base = e, e.Ver, e.Base
					}
					id, began := TxnID{stream, uint64(i)}, time.Now()
					r, err := m.l.Commit(ctx, Request{ID: id, Ops: []Op{op}})
					if err != nil {
						return fmt.Errorf("machine %d: %w", w, err)
					}
					note(id, r)
					mu.Lock()
					ops++
					written[ver], replaced[base] = true, true
					longest = max(longest, time.Since(began))
					if r.Effects[0].Diverted {
						diverted++
					}
					if !seen[r.Seq] {
						seen[r.Seq] = true
						wins[m.l.writer]++
					}
					mu.Unlock()
				}
				return nil
			})
		}
	}
	if err := g.Wait(); err != nil {
		t.Fatal(err)
	}
	d := time.Since(start).Seconds()
	for _, f := range counts {
		puts, gets = puts+f.puts.Load(), gets+f.gets.Load()
	}
	if err := machines[0].l.CatchUp(ctx); err != nil {
		t.Fatal(err)
	}
	n := machines[0].pos().Seq - from
	var perWriter []int
	for _, m := range machines {
		perWriter = append(perWriter, wins[m.l.writer])
	}
	t.Logf("3 writers: %.1fs, %d segments (%v per writer), %d operations, %d diverted: %.2f commits/s, %.1f ops/s, longest wait %.1fs, %.1f PUTs and %.1f GETs per segment",
		d, n, perWriter, ops, diverted, float64(n)/d, float64(ops)/d, longest.Seconds(), float64(puts)/float64(n), float64(gets)/float64(n))
	if puts <= int64(n) {
		t.Error("no race was lost, so nothing was tested")
	}

	st := machines[0].st.Clone()
	for _, n := range st.l.inodes {
		delete(written, n.Ver)
	}
	for v := range written {
		if !replaced[v] {
			t.Errorf("content version %d was acknowledged and is gone", v)
		}
	}
}
