package checkpoint

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"testing"

	"github.com/tejaswankalluri/open-spacefs/internal/metalog"
	"github.com/tejaswankalluri/open-spacefs/internal/pack"
	"github.com/tejaswankalluri/open-spacefs/internal/store"
)

// payloads puts n small files into the log and returns their numbers and content.
func (a *actor) payloads(n, size int) (inos []uint64, data [][]byte) {
	a.w.t.Helper()
	var ops []metalog.Op
	for i := range n {
		b := make([]byte, size)
		for i := range b {
			b[i] = byte(a.w.r.Uint32())
		}
		x := metalog.Inode{Ino: metalog.NewIno(), Parent: metalog.RootIno, Name: fmt.Sprintf("small %d %d", a.n, i), Type: metalog.TypeFile, Mode: 0o644, Mtime: 1}
		x.Ver, x.Content = metalog.NewVersion(), metalog.NewContent(metalog.InlineChunk(b))
		ops, inos, data = append(ops, &metalog.Create{Inode: x}), append(inos, x.Ino), append(data, b)
		if len(ops)*size >= 400<<10 || i+1 == n {
			must[metalog.Result](a.w.t)(a.commit(ops...))
			ops = nil
		}
	}
	return inos, data
}

// packStart is how each pack of a kind begins.
func packStart(t testing.TB, kind pack.Kind) []byte {
	b := must[*pack.Builder](t)(pack.NewBuilder(kind))
	must[pack.Ref](t)(b.Add([]byte("x")))
	return must[[]byte](t)(b.Seal())[:pack.HeaderSize]
}

// holding returns how many of these contents packs of a kind have.
func holding(t testing.TB, b store.Backend, kind pack.Kind, data [][]byte) (n int) {
	t.Helper()
	for _, x := range must[[]store.ObjectInfo](t)(b.List(ctx, pack.KeyPrefix(testSpace))) {
		rc := must[io.ReadCloser](t)(b.Get(ctx, x.Key, 0, 0))
		body := must[[]byte](t)(io.ReadAll(rc))
		rc.Close()
		if !bytes.HasPrefix(body, packStart(t, kind)) {
			continue
		}
		for _, d := range data {
			if bytes.Contains(body, d) {
				n++
			}
		}
	}
	return n
}

// leavesOf describes all that a Reader knows of its pages. None of them has content
// that is not stored.
func leavesOf(r *Reader) (out []string) {
	for id := tEntries; id <= lastTable; id++ {
		for run, leaves := range r.tables[id].runs {
			for _, l := range leaves {
				out = append(out, fmt.Sprintf("%d %d %p %q %d %+v %t", id, run, l, l.first, l.rows, l.ref, l.data == nil))
			}
		}
	}
	return out
}

// TestPayloadStaysOut: Write moves small files out of the log into packs. Their content
// is in those then, and not in the pages of the checkpoint as well.
func TestPayloadStaysOut(t *testing.T) {
	w := newWorld(t, 41, metalog.NewMemState())
	o := WriteOptions{Commit: wrapCommit(w.actors[0].relocateOps)}
	for round := range 3 { // the first checkpoint, and later ones
		_, data := w.actors[0].payloads(100, 20<<10)
		_, stats, err := Write(ctx, Store{w.b, testSpace}, o)
		check(t, err)
		checkCheckpoint(t, w)
		if n := holding(t, w.b, pack.KindMeta, data); n > 0 || stats.Folded != 100 || stats.Bytes > 200<<10 {
			t.Errorf("round %d: %d contents in the checkpoint of %d bytes, %d files moved", round, n, stats.Bytes, stats.Folded)
		}
		if n := holding(t, w.b, pack.KindData, data); n != 100 {
			t.Errorf("round %d: %d contents in packs", round, n)
		}
	}
}

// TestHiddenPayload: the checkpoint has the content of small files, because it could not be
// moved out at that time, or because v0.1.0 made it. The next one gets rid of it.
func TestHiddenPayload(t *testing.T) {
	w := newWorld(t, 43, metalog.NewMemState())
	o := WriteOptions{Commit: wrapCommit(w.actors[0].relocateOps)}
	_, data := w.actors[0].payloads(200, 20<<10)
	first, _, err := Write(ctx, Store{w.b, testSpace}, WriteOptions{})
	check(t, err)
	if n := holding(t, w.b, pack.KindMeta, data); n != 200 {
		t.Fatalf("%d contents in the checkpoint: this tests nothing", n)
	}
	w.actors[0].payloads(1, 100)
	_, stats, err := Write(ctx, Store{w.b, testSpace}, o)
	check(t, err)
	r := checkCheckpoint(t, w)
	if n := len(r.tables[tContents].runs[runChanges]); n > 0 {
		t.Errorf("%d pages of markers are left", n)
	}
	if lists := must[*Lists](t)(r.Lists(ctx)); stats.Bytes > 200<<10 || len(lists.Dropped) != 1 || lists.Dropped[0].ID != first.Checkpoint.Root.Pack {
		t.Errorf("%d bytes written, dropped %+v", stats.Bytes, lists.Dropped)
	}

	// It does not go on like that: from now on the pages are as small as they can be.
	for range 5 {
		w.actors[0].payloads(20, 20<<10)
		_, stats, err := Write(ctx, Store{w.b, testSpace}, o)
		check(t, err)
		if checkCheckpoint(t, w); stats.Bytes > 200<<10 {
			t.Errorf("%d bytes written", stats.Bytes)
		}
	}
}

// TestCrashWithPayload stops a writer before and after each request and each commit, also
// between the moves and the pages. The next writer makes a checkpoint that is what the
// log says, and has no content that was moved out.
func TestCrashWithPayload(t *testing.T) {
	tiny(t)
	crashes, moved := 0, 0
	for n, done := int64(1), false; !done; n += int64(size(3, 11)) {
		for _, lost := range []bool{false, true} {
			w := memWorld(t, 42)
			_, data := w.actors[0].payloads(20, 700)
			ctx, cancel := context.WithCancel(ctx)
			f := &flaky{Backend: w.b}
			die := func(at int64, op, key string) error {
				if at < n || lost && at == n && op != "" {
					return nil
				}
				cancel() // the machine is off
				return fmt.Errorf("%w: %w", errNet, context.Canceled)
			}
			f.before = die
			if lost { // request n still arrives
				f.after = func(at int64, op, key string) error { return errIf(at >= n) }
			}
			_, _, err := Write(ctx, Store{f, testSpace}, WriteOptions{Commit: func(_ context.Context, ops []metalog.Op) error {
				return f.do("commit", "", func() error { return w.actors[0].relocateOps(ops) })
			}})
			cancel()
			done = done || f.n.Load() < n
			if err != nil {
				crashes++
			}
			if holding(t, w.b, pack.KindData, data) > 0 {
				moved++
			}
			w.run(5)
			_, _, err = Write(ctxAll, Store{w.b, testSpace}, WriteOptions{Commit: wrapCommit(w.actors[0].relocateOps)})
			check(t, err)
			r := checkCheckpoint(t, w)
			if len(r.tables[tInline].runs[runBase]) > 0 {
				t.Fatalf("request %d: %d files still carry their content", n, r.tables[tInline].rows)
			}
		}
	}
	t.Logf("%d crashes, %d of them after contents were stored in packs", crashes, moved)
	if crashes == 0 || moved == 0 {
		t.Error("both should happen")
	}
}

// TestReadersDuringWrite: a machine that has the old checkpoint reads all of it again
// at each request of the writer, without a cache.
func TestReadersDuringWrite(t *testing.T) {
	tiny(t)
	for seed := range uint64(size(6, 2)) {
		w := memWorld(t, 50+seed)
		w.actors[0].payloads(20, 700)
		o := WriteOptions{Commit: wrapCommit(w.actors[0].relocateOps)}
		_, _, err := Write(ctx, Store{w.b, testSpace}, o)
		check(t, err)
		w.actors[0].payloads(20, 700)
		w.run(40)
		root := loadRoot(t, w.b)
		old := must[*Reader](t)(OpenReader(ctx, Store{w.b, testSpace}, root, 1))
		want := readerDigest(t, old)
		reads := 0
		f := &flaky{Backend: w.b}
		f.before = func(at int64, op, key string) error {
			if at%int64(size(7, 40)) == 0 || op != "get" {
				reads++
				check(t, old.Verify(ctxAll))
				if readerDigest(t, old) != want {
					t.Fatalf("request %d: the old checkpoint has changed", at)
				}
			}
			return nil
		}
		_, _, err = Write(ctx, Store{f, testSpace}, o)
		check(t, err)
		checkCheckpoint(t, w)
		if readerDigest(t, old) != want || reads < 3 {
			t.Errorf("seed %d: the old checkpoint has changed, or was read only %d times", seed, reads)
		}
	}
}
