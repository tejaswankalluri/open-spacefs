package nfs

import (
	"bytes"
	"context"
	"flag"
	"fmt"
	"math/rand/v2"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/tejaswankalluri/open-spacefs/internal/fscore"
	"github.com/tejaswankalluri/open-spacefs/internal/meta"
	"github.com/tejaswankalluri/open-spacefs/internal/pipeline"
	"github.com/tejaswankalluri/open-spacefs/internal/scaletest"
	"github.com/tejaswankalluri/open-spacefs/internal/store"
	"github.com/tejaswankalluri/open-spacefs/internal/vfs/writes"
	"github.com/tejaswankalluri/open-spacefs/proto"
)

// manifests returns those in the bucket by path.
func manifests(t *testing.T, st store.Backend) map[string]*proto.Manifest {
	t.Helper()
	objs, err := st.List(context.Background(), "spaces/s/files/")
	if err != nil {
		t.Fatal(err)
	}
	out := map[string]*proto.Manifest{}
	for _, o := range objs {
		rc, err := st.Get(context.Background(), o.Key, 0, -1)
		if err != nil {
			t.Fatal(err)
		}
		man, err := proto.Decode(rc)
		rc.Close()
		if err != nil {
			t.Fatal(err)
		}
		if out[man.Path] != nil {
			t.Errorf("two manifests of %s", man.Path)
		}
		out[man.Path] = man
	}
	return out
}

// lostBlocks returns the files whose blocks are not all in the bucket.
func lostBlocks(t *testing.T, st store.Backend) (lost []string) {
	t.Helper()
	for path, man := range manifests(t, st) {
		for i, bl := range man.Blocks {
			if _, err := st.Stat(context.Background(), proto.BlockKey("s", bl.Key)); err != nil {
				lost = append(lost, fmt.Sprintf("%s, block %d of version %d", path, i, man.Version))
			}
		}
	}
	return lost
}

// afterList calls then once, after the next listing of the manifests and before they are
// read.
type afterList struct {
	store.Backend
	mu   sync.Mutex
	then func()
}

func (b *afterList) List(ctx context.Context, prefix string) ([]store.ObjectInfo, error) {
	objs, err := b.Backend.List(ctx, prefix)
	b.mu.Lock()
	then := b.then
	if strings.HasSuffix(prefix, "/files/") {
		b.then = nil
	} else {
		then = nil
	}
	b.mu.Unlock()
	if then != nil {
		then()
	}
	return objs, err
}

// A file gets another name, and replaces one, while the GC reads what is in use. Both have
// the same block, which is on the GC's list.
func TestRenameDuringTheList(t *testing.T) {
	for _, dirty := range []bool{false, true} {
		block := strings.Repeat("x", int(testBS))
		b := &afterList{Backend: store.NewMemory()}
		fx := seedWithStore(t, map[string][]byte{"a": []byte(block), "b": []byte(block), "c": []byte(block)}, b)
		if dirty {
			change(t, fx, "/a", testBS, "end")
		}
		renamed := make(chan error, 1)
		b.mu.Lock()
		b.then = func() { renamed <- fx.b.Rename("/a", "/b") }
		b.mu.Unlock()
		if err := fx.b.Remove("/c"); err != nil {
			t.Fatal(err)
		}
		if err := <-renamed; err != nil {
			t.Fatal(err)
		}
		fx.gc.Close()
		want := block
		if dirty {
			want += "end"
		}
		wantStored(t, b, "b", want)
	}
}

// What deleting many files costs: for each a look into its manifest, and the deletion of
// that and of the block. Which blocks are in use is read once per interval, however many
// files are deleted.
func TestRequestsOfManyDeletes(t *testing.T) {
	const n, stay, every = 1000, 200, 500 * time.Millisecond
	st := scaletest.Wrap(store.NewMemory())
	files := map[string][]byte{}
	for i := range n + stay {
		files[fmt.Sprintf("f%04d", i)] = fmt.Appendf(nil, "content %d", i)
	}
	seedWithStore(t, files, st)
	mdb, err := meta.Open(filepath.Join(t.TempDir(), "meta.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer mdb.Close()
	tree, err := fscore.LoadSpace(t.Context(), st, mdb, "s")
	if err != nil {
		t.Fatal(err)
	}
	fx := mountTree(t, st, tree, mdb, 5*time.Millisecond, every)
	before, started := st.Snapshot(), time.Now()
	for i := range n {
		if err := fx.b.Remove(fmt.Sprintf("/f%04d", i)); err != nil {
			t.Fatal(err)
		}
		time.Sleep(500 * time.Microsecond)
	}
	fx.gc.Close()
	took, used := time.Since(started), st.Snapshot().Diff(before)
	t.Logf("%v: %v", took, used)
	lists := int64(took/every) + 2                            // one at the beginning, and one at the end
	if got := used.Ops[scaletest.OpList].Count; got > lists { // a call is a request per 1000 files
		t.Errorf("listed %d times, want at most %d", got, lists)
	}
	if got, most := used.Of(scaletest.OpGet), n+lists*(n+stay); got > most {
		t.Errorf("%d GET, want at most %d", got, most)
	}
	if got := used.Of(scaletest.OpDelete); got != 2*n {
		t.Errorf("%d DELETE, want %d", got, 2*n)
	}
	if lost := lostBlocks(t, st); len(lost) > 0 {
		t.Error(lost)
	}
}

var gcRuns = flag.Int("gcruns", 2, "random histories for TestGCHistories")

// Three programs at once delete, copy, change, change back and rename files that have
// blocks in common, on a slow bucket that fails at times. Now and then the daemon ends, and
// a new one begins. At each end every manifest has all its blocks, and at the last one the
// files have what the programs have written.
func TestGCHistories(t *testing.T) {
	for seed := range uint64(*gcRuns) {
		t.Run(fmt.Sprint(seed), func(t *testing.T) {
			t.Parallel()
			gcHistory(t, seed)
		})
	}
}

func gcHistory(t *testing.T, seed uint64) {
	const programs, names = 3, 3
	rng := rand.New(rand.NewPCG(seed, 26))
	st := scaletest.Wrap(store.NewMemory())
	pool := make([][]byte, 3)
	for i := range pool {
		pool[i] = bytes.Repeat([]byte{byte('a' + i)}, int(testBS))
	}
	dir := t.TempDir()
	mdb, err := meta.Open(filepath.Join(dir, "meta.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer mdb.Close()
	model := make([]map[string][]byte, programs)
	logs := make([][]string, programs)
	for i := range model {
		model[i] = map[string][]byte{}
	}
	mounts := 2 + rng.IntN(2)
	for mount := range mounts {
		if _, err := pipeline.Recover(t.Context(), st, mdb, "s", filepath.Join(dir, "staging"), pipeline.RecoverOpts{MinAge: -1}); err != nil {
			t.Fatal(err)
		}
		tree, err := fscore.LoadSpace(t.Context(), st, mdb, "s")
		if err != nil {
			t.Fatal(err)
		}
		fx := mountTree(t, st, tree, mdb, time.Duration(rng.IntN(30))*time.Millisecond, time.Duration(5+rng.IntN(40))*time.Millisecond)
		st.SetLatency(scaletest.OpPut, time.Duration(rng.IntN(8))*time.Millisecond)
		st.SetLatency(scaletest.OpGet, time.Duration(rng.IntN(4))*time.Millisecond)
		st.SetLatency(scaletest.OpDelete, time.Duration(rng.IntN(8))*time.Millisecond)

		var moving atomic.Int32 // programs that rename
		done := make(chan struct{})
		var faults sync.WaitGroup
		faults.Go(func() {
			rng := rand.New(rand.NewPCG(seed, 100+uint64(mount)))
			for {
				select {
				case <-done:
					return
				case <-time.After(time.Duration(rng.IntN(60)) * time.Millisecond):
				}
				op := []scaletest.Op{scaletest.OpPut, scaletest.OpGet, scaletest.OpDelete, scaletest.OpList}[rng.IntN(4)]
				f := &scaletest.Fault{Op: op, Nth: 1 + rng.Int64N(3), When: scaletest.Before}
				switch {
				case op == scaletest.OpPut && rng.IntN(2) == 0:
					f.When, f.Match = scaletest.After, func(key string) bool { return !isManifest(key) }
				case op == scaletest.OpDelete:
					// A daemon that ends forgets a replaced file that it could not delete (T6-D27).
					f.Match = func(key string) bool { return !isManifest(key) || moving.Load() == 0 }
				}
				st.Inject(f)
			}
		})
		var wg sync.WaitGroup
		for p := range programs {
			wg.Go(func() {
				rng := rand.New(rand.NewPCG(seed, uint64(1000*(mount+1)+p)))
				gcProgram(t, fx, rng, &moving, p, names, pool, model[p], &logs[p])
			})
		}
		wg.Wait()
		close(done)
		faults.Wait()
		down := rng.IntN(3) == 0 && mount < mounts-1
		st.ClearFaults()
		patience := 10 * time.Second
		if down {
			patience = 50 * time.Millisecond
			st.Inject(&scaletest.Fault{Op: scaletest.OpPut, Match: isManifest})
		}
		fx.b.w.Stop(writes.StopOptions{Dir: filepath.Join(dir, "unsaved"), Patience: patience, MaxWait: 20 * time.Millisecond})
		fx.gc.Close()
		st.ClearFaults()
		if lost := lostBlocks(t, st); len(lost) > 0 {
			t.Fatalf("mount %d: blocks are missing: %v\n%s", mount, lost, history(logs))
		}
		for p := range programs { // what the bucket has is what the next daemon begins with
			for i := range names {
				name := fmt.Sprintf("p%d-%d", p, i)
				got, ok := stored(t, st, name)
				want, there := model[p][name]
				if !down && (ok != there || !bytes.Equal(got, want)) {
					t.Fatalf("mount %d: %s in the bucket: %v, %d bytes %s; want %v, %d bytes %s\n%s",
						mount, name, ok, len(got), letters(got), there, len(want), letters(want), history(logs))
				}
				if delete(model[p], name); ok {
					model[p][name] = got
				}
			}
		}
		for p := range logs {
			logs[p] = append(logs[p], fmt.Sprintf("--- end of the daemon, bucket down: %v", down))
		}
	}
	// Whatever has failed, the next mount finds little to do.
	stats, err := pipeline.Recover(t.Context(), st, mdb, "s", filepath.Join(dir, "staging"), pipeline.RecoverOpts{MinAge: -1})
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("%d mounts, %d blocks left for the sweep", mounts, stats.OrphansDeleted)
}

// letters names the blocks of a file.
func letters(data []byte) (out string) {
	for i := 0; i < len(data); i += int(testBS) {
		out += string(data[i : i+1])
	}
	return out
}

func history(logs [][]string) string {
	var out strings.Builder
	for p, log := range logs {
		fmt.Fprintf(&out, "program %d:\n   %s\n", p, strings.Join(log, "\n   "))
	}
	return out.String()
}

// gcProgram does random things with the files of one program. model has what they are.
func gcProgram(t *testing.T, fx *fixture, rng *rand.Rand, moving *atomic.Int32, p, names int, pool [][]byte, model map[string][]byte, log *[]string) {
	w := fx.b.w
	note := func(format string, args ...any) { *log = append(*log, fmt.Sprintf(format, args...)) }
	write := func(name string, data []byte, off int64) bool {
		ent, err := w.OpenWrite("/"+name, os.O_RDWR)
		if err == nil {
			_, err = w.WriteAt(ent, data, off)
		}
		if err != nil { // what is around a change could not be read
			note("write %s: %v", name, err)
			return false
		}
		return true
	}
	for range 40 {
		name := fmt.Sprintf("p%d-%d", p, rng.IntN(names))
		data, there := model[name]
		switch op := rng.IntN(10); {
		case op < 4: // copy
			if there {
				if err := fx.b.Remove("/" + name); err != nil {
					note("rm %s: %v", name, err)
					continue
				}
				delete(model, name)
			}
			var next []byte
			for range 1 + rng.IntN(3) {
				next = append(next, pool[rng.IntN(len(pool))]...)
			}
			next = next[:len(next)-rng.IntN(2)*1000]
			if _, err := fx.b.Create("/" + name); err != nil {
				t.Error(err)
				return
			}
			model[name] = nil
			if !write(name, next, 0) {
				t.Error("a new file cannot be written")
				return
			}
			model[name] = next
			note("copy %s, %d bytes %s", name, len(next), letters(next))
		case op < 6 && len(data) >= int(testBS): // change a block
			i := rng.IntN(len(data) / int(testBS))
			block := pool[rng.IntN(len(pool))]
			if write(name, block, int64(i)*testBS) {
				next := slices.Clone(data)
				copy(next[i*int(testBS):], block)
				model[name] = next
				note("change block %d of %s to %s", i, name, letters(block))
			}
		case op == 6 && there:
			if err := fx.b.Remove("/" + name); err != nil {
				note("rm %s: %v", name, err)
				continue
			}
			delete(model, name)
			note("rm %s", name)
		case op == 7 && there:
			to := fmt.Sprintf("p%d-%d", p, rng.IntN(names))
			moving.Add(1)
			err := fx.b.Rename("/"+name, "/"+to)
			note("mv %s %s: %v", name, to, err)
			for err != nil { // the bucket can have the new name already, so do not leave it at that
				time.Sleep(time.Millisecond)
				err = fx.b.Rename("/"+name, "/"+to)
			}
			moving.Add(-1)
			if err == nil && to != name {
				model[to] = data
				delete(model, name)
			}
		case op == 8 && there:
			if ent := w.EntryFor("/" + name); ent != nil {
				note("fsync %s: %v", name, w.Flush(context.Background(), ent))
			}
		default:
			time.Sleep(time.Duration(rng.IntN(30)) * time.Millisecond)
		}
	}
}
