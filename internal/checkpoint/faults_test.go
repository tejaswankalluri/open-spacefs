package checkpoint

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"maps"
	"math/rand/v2"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/tejaswankalluri/open-spacefs/internal/metalog"
	"github.com/tejaswankalluri/open-spacefs/internal/pack"
	"github.com/tejaswankalluri/open-spacefs/internal/store"
)

var errNet = errors.New("test: connection reset")

// flaky is the network between a machine and the store.
type flaky struct {
	store.Backend
	n atomic.Int64 // requests so far

	// before is called with the number of each request, from 1. With an error the
	// request does not reach the store.
	before func(n int64, op, key string) error
	// after can take away the response of one that did.
	after func(n int64, op, key string) error
}

func (f *flaky) do(op, key string, fn func() error) error {
	n := f.n.Add(1)
	if f.before != nil {
		if err := f.before(n, op, key); err != nil {
			return err
		}
	}
	err := fn()
	if f.after != nil {
		if lost := f.after(n, op, key); lost != nil {
			return lost
		}
	}
	return err
}

func (f *flaky) Put(ctx context.Context, key string, r io.Reader, size int64) error {
	return f.do("put", key, func() error { return f.Backend.Put(ctx, key, r, size) })
}

func (f *flaky) PutIfMatch(ctx context.Context, key string, body []byte, etag string) (tag string, err error) {
	err = f.do("cas", key, func() error {
		tag, err = f.Backend.PutIfMatch(ctx, key, body, etag)
		return err
	})
	if errors.Is(err, errNet) {
		err = fmt.Errorf("%w: %w", store.ErrAmbiguousWrite, err)
	}
	return tag, err
}

func (f *flaky) Delete(ctx context.Context, key string) error {
	return f.do("delete", key, func() error { return f.Backend.Delete(ctx, key) })
}

func (f *flaky) GetWithInfo(ctx context.Context, key string, off, n int64) (rc io.ReadCloser, info store.ObjectInfo, err error) {
	err = f.do("get", key, func() error {
		rc, info, err = f.Backend.GetWithInfo(ctx, key, off, n)
		return err
	})
	return rc, info, err
}

func (f *flaky) ListAfter(ctx context.Context, prefix, after string, limit int) (out []store.ObjectInfo, err error) {
	err = f.do("list", prefix, func() error {
		out, err = f.Backend.ListAfter(ctx, prefix, after, limit)
		return err
	})
	return out, err
}

// memWorld is a space with one writer and a checkpoint, and changes after it.
func memWorld(t testing.TB, seed uint64) *world {
	t.Helper()
	w := newWorld(t, seed, metalog.NewMemState())
	w.run(size(150, 70))
	_, _, err := Write(ctx, Store{w.b, testSpace}, WriteOptions{})
	check(t, err)
	w.run(size(60, 30))
	return w
}

func rootBytes(t testing.TB, b store.Backend) string {
	t.Helper()
	rc := must[io.ReadCloser](t)(b.Get(ctx, metalog.RootKey(testSpace), 0, 0))
	defer rc.Close()
	return string(must[[]byte](t)(io.ReadAll(rc)))
}

// TestCrashAtEveryRequest stops a writer before and after each of its requests.
// The space always has a good checkpoint, the old one or the new one, and the next
// writer succeeds.
func TestCrashAtEveryRequest(t *testing.T) {
	tiny(t)
	w := memWorld(t, 3)
	old := rootBytes(t, w.b)
	oldRoot := loadRoot(t, w.b)
	st := func(f *flaky) Store { f.Backend = w.b; return Store{f, testSpace} }
	restore := func() { check(t, w.b.Put(ctx, metalog.RootKey(testSpace), strings.NewReader(old), int64(len(old)))) }

	count := &flaky{}
	_, _, err := Write(ctx, st(count), WriteOptions{})
	check(t, err)
	total := count.n.Load()
	restore()
	published, kept := 0, 0
	step := int64(size(9, 37))
	for _, lost := range []bool{false, true} {
		for n := int64(1); n <= total+3; n++ {
			if n%step != 0 && n < total-4 { // the last ones are about ROOT
				continue
			}
			ctx, cancel := context.WithCancel(ctx)
			f := &flaky{}
			die := func(at int64, op, key string) error {
				if at < n {
					return nil
				}
				cancel() // the machine is off
				return fmt.Errorf("%w: %w", errNet, context.Canceled)
			}
			if lost { // this request still arrives
				f.after = die
				f.before = func(at int64, op, key string) error { return errIf(at > n) }
			} else {
				f.before = die
			}
			_, _, err := Write(ctx, st(f), WriteOptions{})
			cancel()
			if err == nil && f.n.Load() >= n {
				t.Fatalf("request %d of %d: no error", n, total)
			}
			if at := *loadRoot(t, w.b).Checkpoint; at == *oldRoot.Checkpoint {
				kept++
			} else {
				published++
			}
			if n%(2*step) == 0 || n >= total-4 {
				checkCheckpoint(t, w)
				restore()
				_, _, err = Write(ctxAll, st(&flaky{}), WriteOptions{})
				check(t, err)
				checkCheckpoint(t, w)
			}
			restore()
		}
	}
	t.Logf("%d requests; %d crashes left the old checkpoint, %d the new one", total, kept, published)
	if published == 0 || kept == 0 {
		t.Error("both should happen")
	}
}

var ctxAll = context.Background()

func errIf(b bool) error {
	if b {
		return errNet
	}
	return nil
}

// TestBadNetwork: every request can fail before or after it took effect. Write
// repeats what can be repeated.
func TestBadNetwork(t *testing.T) {
	tiny(t)
	var failed, done, unknown int
	for seed := range uint64(size(3, 1)) {
		w := memWorld(t, seed)
		r := rand.New(rand.NewPCG(seed, 5))
		var mu sync.Mutex
		roll := func(op string) error {
			mu.Lock()
			defer mu.Unlock()
			if r.IntN(12) == 0 || op == "cas" && r.IntN(4) == 0 {
				failed++
				return errNet
			}
			return nil
		}
		f := &flaky{Backend: w.b}
		f.before = func(_ int64, op, _ string) error { return roll(op) }
		f.after = f.before
		for {
			_, _, err := Write(ctx, Store{f, testSpace}, WriteOptions{})
			checkCheckpoint(t, w)
			if err == nil || errors.Is(err, ErrNothingNew) {
				done++
				break
			}
			if errors.Is(err, metalog.ErrOutcomeUnknown) {
				unknown++
			} else if !errors.Is(err, errNet) {
				t.Fatal(err)
			}
		}
	}
	t.Logf("%d of the requests failed, %d outcomes unknown", failed, unknown)
}

// TestLatePuts: a Put that failed for the writer arrives much later, when the
// checkpoint was published, and even when the next one was.
func TestLatePuts(t *testing.T) {
	tiny(t)
	w := memWorld(t, 4)
	var mu sync.Mutex
	late := map[string][]byte{}
	f := &latePut{Backend: w.b, late: late, mu: &mu}
	for range 2 {
		_, _, err := Write(ctx, Store{f, testSpace}, WriteOptions{})
		check(t, err)
		w.run(30)
	}
	want := readerDigest(t, checkCheckpoint(t, w))
	if len(late) < 2 {
		t.Fatalf("%d late puts", len(late))
	}
	for k, b := range late {
		check(t, w.b.Put(ctx, k, bytes.NewReader(b), int64(len(b))))
	}
	if readerDigest(t, checkCheckpoint(t, w)) != want {
		t.Error("late puts changed the checkpoint")
	}
}

type latePut struct {
	store.Backend
	mu   *sync.Mutex
	late map[string][]byte
}

func (f *latePut) Put(ctx context.Context, key string, r io.Reader, size int64) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.late[key] == nil {
		f.late[key], _ = io.ReadAll(r)
		return errNet
	}
	return f.Backend.Put(ctx, key, r, size)
}

// TestTwoWriters: they start from the same ROOT. One wins, the other one gives up,
// and the pages that both have used again are still there.
func TestTwoWriters(t *testing.T) {
	tiny(t)
	won := 0
	for seed := range uint64(size(5, 3)) {
		w := memWorld(t, seed)
		var wg sync.WaitGroup
		var ready sync.WaitGroup
		errs := make([]error, 3)
		ready.Add(len(errs))
		for i := range errs {
			wg.Go(func() {
				var once sync.Once
				_, _, errs[i] = Write(ctx, Store{w.b, testSpace}, WriteOptions{step: func(s string) error {
					if s == "publish" {
						once.Do(func() { ready.Done(); ready.Wait() })
					}
					return nil
				}})
			})
		}
		wg.Wait()
		n := 0
		for _, err := range errs {
			if err == nil {
				n++
			} else if !errors.Is(err, ErrSuperseded) {
				t.Fatal(err)
			}
		}
		if n != 1 {
			t.Fatalf("%d of the writers published", n)
		}
		won++
		checkCheckpoint(t, w)
		w.run(20)
		_, _, err := Write(ctx, Store{w.b, testSpace}, WriteOptions{})
		check(t, err)
		checkCheckpoint(t, w)
	}
}

// TestRootChangesMeanwhile: a new lease or floor does not cost the writer its
// work, and what the other one wrote stays.
func TestRootChangesMeanwhile(t *testing.T) {
	w := memWorld(t, 6)
	n := 0
	root, _, err := Write(ctx, Store{w.b, testSpace}, WriteOptions{step: func(s string) error {
		if s != "publish" || n == 3 {
			return nil
		}
		n++
		pass(t, w.b, maxWriteTime/4)
		root := loadRoot(t, w.b)
		_, err := metalog.UpdateRoot(ctx, w.b, testSpace, root, func(r *metalog.Root) error {
			if n == 1 {
				r.LogFloor, r.LogFloorAt = 2, root.At.UnixMilli()
			}
			r.GC = &metalog.Lease{Owner: metalog.NewID(), Epoch: uint64(n), Expires: root.At.Add(time.Hour).UnixMilli()}
			return nil
		})
		return err
	}})
	check(t, err)
	if root.LogFloor != 2 || root.GC == nil || root.GC.Epoch != 3 || root.Checkpoint == nil {
		t.Errorf("ROOT is %+v", root)
	}
}

// TestStopsWhenTooSlow: the packs of a writer are on no list, so they may be
// deleted after a while.
func TestStopsWhenTooSlow(t *testing.T) {
	w := memWorld(t, 6)
	old := rootBytes(t, w.b)
	wr := &writer{c: newClient(w.b, testSpace, 0), start: time.Now().Add(-maxWriteTime - time.Second), stats: &Stats{}}
	if _, err := wr.run(ctx); err == nil || rootBytes(t, w.b) != old {
		t.Errorf("published after too long: %v", err)
	}
}

// TestPausedWriter: a virtual machine is paused just before the swap, and its clocks
// with it. Meanwhile the collector deletes the new packs, by the rules in the package
// doc. The writer must not publish them.
func TestPausedWriter(t *testing.T) {
	for _, tt := range []struct {
		name  string
		pause time.Duration // of the machine, by the server's clock
		blind bool          // the server does not say its time
	}{
		{"days", 72 * time.Hour, false},
		{"just too long", maxWriteTime + 2*time.Second, false},
		{"the server's clock is set back", -time.Hour, false},
		{"no server time", 0, true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			w := memWorld(t, 6)
			var b store.Backend = w.b
			if tt.blind {
				b = &noTime{w.b}
			}
			packs := func() []store.ObjectInfo {
				return must[[]store.ObjectInfo](t)(w.b.ListAfter(ctx, pack.KeyPrefix(testSpace), "", 1000))
			}
			before, old := packs(), loadRoot(t, w.b)
			paused := false
			_, _, err := Write(ctx, Store{b, testSpace}, WriteOptions{step: func(s string) error {
				if s != "publish" || paused {
					return nil
				}
				paused = true
				pass(t, w.b, tt.pause)
				_, err := metalog.UpdateRoot(ctx, w.b, testSpace, loadRoot(t, w.b), func(r *metalog.Root) error {
					r.GC = &metalog.Lease{Owner: metalog.NewID(), Epoch: 1, Expires: 1}
					return nil
				})
				check(t, err)
				n := 0
				for _, o := range packs() {
					if !slices.ContainsFunc(before, func(x store.ObjectInfo) bool { return x.Key == o.Key }) {
						check(t, w.b.Delete(ctx, o.Key))
						n++
					}
				}
				if n == 0 {
					t.Error("no pack was written")
				}
				return nil
			}})
			if !errors.Is(err, errTooSlow) || !paused {
				t.Errorf("Write: %v", err)
			}
			if now := loadRoot(t, w.b); !sameCheckpoint(now, old) {
				t.Errorf("published %+v", now.Checkpoint)
			}
			// It can simply be called again.
			_, _, err = Write(ctx, Store{w.b, testSpace}, WriteOptions{})
			check(t, err)
			checkCheckpoint(t, w)
		})
	}
}

// packsOf returns the keys of all packs that a checkpoint needs.
func packsOf(r *Reader) (keys []string) {
	keys = append(keys, pack.Key(testSpace, r.at.Root.Pack))
	for _, p := range r.top.packs {
		keys = append(keys, pack.Key(testSpace, p.ID))
	}
	slices.Sort(keys)
	return keys
}

// readAll reads a checkpoint as a mount that opens everything does. It does not
// use Verify.
func readAll(b store.Backend, logID metalog.ID, at metalog.Checkpoint) (*metalog.Digest, error) {
	r, err := newClient(b, testSpace, 0).open(ctx, logID, at)
	if err != nil {
		return nil, err
	}
	if _, err := r.loadGlobals(ctx); err != nil {
		return nil, err
	}
	var d metalog.Digest
	top, err := r.inodes(ctx, map[uint64]metalog.Place{1: {}})
	if err != nil {
		return nil, err
	}
	where := map[uint64]metalog.Place{}
	var add func(*metalog.Inode) error
	add = func(n *metalog.Inode) error {
		where[n.Ino] = metalog.Place{Parent: n.Parent, Name: n.Name}
		if n.Type == metalog.TypeFile {
			return d.Inode(n, &n.Content)
		}
		if err := d.Inode(n, nil); err != nil || n.Type != metalog.TypeDir {
			return err
		}
		var dirs []*metalog.Inode
		if err := r.folder(ctx, n.Ino, func(ns []*metalog.Inode) error { dirs = append(dirs, ns...); return nil }); err != nil {
			return err
		}
		for _, x := range dirs {
			if err := add(x); err != nil {
				return err
			}
		}
		return nil
	}
	if err := add(top[0]); err != nil {
		return nil, err
	}
	places, err := r.places(ctx, slices.Collect(maps.Keys(where)))
	if err == nil && !maps.Equal(places, where) {
		err = errors.New("the index says something else")
	}
	return &d, err
}

// TestDamage: whatever happens to the packs, a reader gets either what was
// written or an error, and never less.
func TestDamage(t *testing.T) {
	tiny(t)
	slackBytes = 1 << 20
	w := memWorld(t, 7)
	for range 4 { // so that several packs are in use
		w.run(15)
		_, _, err := Write(ctx, Store{w.b, testSpace}, WriteOptions{})
		check(t, err)
	}
	root, r := loadRoot(t, w.b), checkCheckpoint(t, w)
	x := must[*metalog.Digest](t)(readAll(w.b, root.LogID, *root.Checkpoint))
	want := x.Sum()
	keys := packsOf(r)
	if len(keys) < 3 {
		t.Fatalf("only %d packs", len(keys))
	}
	bodies := map[string][]byte{}
	for _, k := range keys {
		rc := must[io.ReadCloser](t)(w.b.Get(ctx, k, 0, 0))
		bodies[k] = must[[]byte](t)(io.ReadAll(rc))
	}
	inUse := map[string][]pack.Ref{}
	add := func(r pack.Ref) { k := pack.Key(testSpace, r.Pack); inUse[k] = append(inUse[k], r) }
	eachRef(r.top, r.tables, add)
	add(r.at.Root)
	refused, harmless := 0, 0
	try := func(what, key string, body []byte, must error) {
		t.Helper()
		if body == nil {
			check(t, w.b.Delete(ctx, key))
		} else {
			check(t, w.b.Put(ctx, key, bytes.NewReader(body), int64(len(body))))
		}
		d, err := readAll(w.b, root.LogID, *root.Checkpoint)
		switch {
		case err != nil:
			refused++
			if !errors.Is(err, ErrCorrupt) && !errors.Is(err, ErrGone) {
				t.Errorf("%s: error of another kind: %v", what, err)
			}
			if must != nil && !errors.Is(err, must) {
				t.Errorf("%s: got %v, want %v", what, err, must)
			}
		case must != nil:
			t.Errorf("%s of %s was not noticed", what, key)
		case d.Sum() != want:
			t.Fatalf("%s: other data and no error", what)
		default:
			harmless++
		}
		check(t, w.b.Put(ctx, key, bytes.NewReader(bodies[key]), int64(len(bodies[key]))))
	}
	rnd := rand.New(rand.NewPCG(1, 1))
	for i, k := range keys {
		body := bodies[k]
		try("deleting", k, nil, ErrGone)
		try("emptying", k, []byte{}, ErrCorrupt)
		try("swapping", k, bodies[keys[(i+1)%len(keys)]], ErrCorrupt)
		refs := inUse[k]
		if raceOn {
			refs = refs[:min(5, len(refs))]
		}
		for _, r := range refs { // a flipped bit in each page
			b := bytes.Clone(body)
			b[r.Off+rnd.Int64N(r.Len)] ^= 1 << rnd.IntN(8)
			try("a flipped bit", k, b, ErrCorrupt)
		}
		last := slices.MaxFunc(refs, func(a, b pack.Ref) int { return int(a.Off - b.Off) })
		try("cutting", k, body[:last.Off+last.Len-1], ErrCorrupt)
		for range size(20, 3) { // anywhere
			b := bytes.Clone(body)
			b[rnd.IntN(len(b))] ^= 1 << rnd.IntN(8)
			try("a flipped bit", k, b, nil)
		}
	}
	// An older checkpoint of the same space, and one of another space.
	wrong := *root.Checkpoint
	wrong.Seq--
	_, err := readAll(w.b, root.LogID, wrong)
	wantErr(t, err, ErrCorrupt)
	_, err = readAll(w.b, metalog.NewID(), *root.Checkpoint)
	wantErr(t, err, ErrCorrupt)
	t.Logf("%d packs; %d damages refused, %d harmless", len(keys), refused, harmless)
}

// TestDamageOnTheWay: damage on the way is repaired by reading again.
func TestDamageOnTheWay(t *testing.T) {
	tiny(t)
	w := memWorld(t, 8)
	root := loadRoot(t, w.b)
	want := must[*metalog.Digest](t)(readAll(w.b, root.LogID, *root.Checkpoint)).Sum()
	f := &flipOnce{Backend: w.b, seen: map[string]bool{}}
	d := must[*metalog.Digest](t)(readAll(f, root.LogID, *root.Checkpoint))
	if d.Sum() != want || len(f.seen) == 0 {
		t.Error("other data")
	}
}

// flipOnce damages the first read of each pack.
type flipOnce struct {
	store.Backend
	mu   sync.Mutex
	seen map[string]bool
}

func (f *flipOnce) GetWithInfo(ctx context.Context, key string, off, n int64) (io.ReadCloser, store.ObjectInfo, error) {
	rc, info, err := f.Backend.GetWithInfo(ctx, key, off, n)
	if err != nil {
		return rc, info, err
	}
	b, err := io.ReadAll(rc)
	k := key
	f.mu.Lock()
	defer f.mu.Unlock()
	if !f.seen[k] && strings.Contains(key, "/packs/") {
		f.seen[k] = true
		b = bytes.Clone(b)
		b[len(b)-1] ^= 1
	}
	return io.NopCloser(bytes.NewReader(b)), info, err
}

// TestMismatch: a local state that is not what the log says stops the checkpoint,
// whether an inode or a global part is wrong.
func TestMismatch(t *testing.T) {
	w := newWorld(t, 2, metalog.NewMemState())
	w.run(100)
	m := replayTo(t, w.b, loadEnd(t, w.b))
	a := w.actors[0]
	file := *a.pick(metalog.TypeFile)
	compare := func(lie lyingView) error {
		wr := &writer{c: newClient(w.b, testSpace, 0), root: loadRoot(t, w.b), stats: &Stats{}}
		var err error
		wr.f, err = newFold(ctx, wr.c, nil, wr.root.LogID)
		check(t, err)
		return m.View(ctx, func(v metalog.View) error {
			lie.View = v
			return wr.compare(ctx, lie)
		})
	}
	check(t, compare(lyingView{}))
	other := metalog.NewContent(metalog.InlineChunk([]byte("x")))
	mode := file
	mode.Mode ^= 1
	for name, lie := range map[string]lyingView{
		"position":  {nonce: true},
		"mode":      {ino: file.Ino, inode: &mode},
		"content":   {ino: file.Ino, inode: &file, content: &other},
		"lost file": {ino: file.Ino},
		"floor":     {floor: 1 << 60},
		"pack":      {packs: true},
		"txn":       {txns: 1},
	} {
		if err := compare(lie); !errors.Is(err, ErrMismatch) {
			t.Errorf("%s: got %v", name, err)
		}
	}
}

// lyingView is a View of a database that is wrong in one way.
type lyingView struct {
	metalog.View
	nonce, packs bool
	ino          uint64
	inode        *metalog.Inode
	content      *metalog.Content
	floor, txns  uint64
}

func (v lyingView) Position() (metalog.Position, error) {
	p, err := v.View.Position()
	if v.nonce {
		p.Nonce[0]++
	}
	return p, err
}

func (v lyingView) Inode(ino uint64) (*metalog.Inode, error) {
	if ino == v.ino && ino != 0 {
		return v.inode, nil
	}
	return v.View.Inode(ino)
}

func (v lyingView) Content(ino uint64) (*metalog.Content, error) {
	if ino == v.ino && v.content != nil {
		return v.content, nil
	}
	return v.View.Content(ino)
}

func (v lyingView) Floor(s metalog.ID) (uint64, error) {
	n, err := v.View.Floor(s)
	return n + v.floor, err
}

func (v lyingView) Pack(id pack.ID) (*metalog.PackInfo, error) {
	if v.packs {
		return nil, nil
	}
	return v.View.Pack(id)
}

func (v lyingView) TxnSeq(id metalog.TxnID) (uint64, error) {
	n, err := v.View.TxnSeq(id)
	return n + v.txns, err
}

func loadEnd(t testing.TB, b *store.Memory) uint64 {
	t.Helper()
	return uint64(len(must[[]store.ObjectInfo](t)(b.List(ctx, metalog.LogPrefix(testSpace)))))
}
