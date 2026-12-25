package importer

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"flag"
	"fmt"
	"runtime"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/tejaswankalluri/open-spacefs/internal/chunkcache"
	"github.com/tejaswankalluri/open-spacefs/internal/metalog"
	"github.com/tejaswankalluri/open-spacefs/internal/pack"
	"github.com/tejaswankalluri/open-spacefs/internal/readpath"
	"github.com/tejaswankalluri/open-spacefs/internal/scaletest"
	"github.com/tejaswankalluri/open-spacefs/internal/store"
	"github.com/tejaswankalluri/open-spacefs/proto"
)

var full = flag.Bool("importer.full", false, "run the scale tests at full size")

// indexed answers listings of the old drive from a sorted index, since
// store.Memory sorts all keys for each page. blocks need not be stored.
type indexed struct {
	store.Backend
	files, blocks []store.ObjectInfo
}

func index(t testing.TB, b store.Backend, more ...store.ObjectInfo) *indexed {
	x := &indexed{Backend: b}
	x.files = must[[]store.ObjectInfo](t)(b.List(context.Background(), filesPrefix(space)))
	x.blocks = append(must[[]store.ObjectInfo](t)(b.List(context.Background(), blocksPrefix(space))), more...)
	slices.SortFunc(x.blocks, func(a, b store.ObjectInfo) int { return strings.Compare(a.Key, b.Key) })
	return x
}

func (x *indexed) ListAfter(ctx context.Context, prefix, after string, limit int) ([]store.ObjectInfo, error) {
	objs := x.files
	switch prefix {
	case filesPrefix(space):
	case blocksPrefix(space):
		objs = x.blocks
	default:
		return x.Backend.ListAfter(ctx, prefix, after, limit)
	}
	i, found := slices.BinarySearchFunc(objs, after, func(o store.ObjectInfo, k string) int { return strings.Compare(o.Key, k) })
	if found {
		i++
	}
	return slices.Clone(objs[i:min(i+limit, len(objs))]), nil
}

// heap runs fn and returns by how much the heap grew at most.
func heap(fn func()) uint64 {
	var m runtime.MemStats
	runtime.GC()
	runtime.ReadMemStats(&m)
	base, peak := m.HeapAlloc, uint64(0)
	stop, done := make(chan struct{}), make(chan struct{})
	go func() {
		defer close(done)
		for {
			runtime.ReadMemStats(&m)
			peak = max(peak, m.HeapAlloc)
			select {
			case <-stop:
				return
			case <-time.After(20 * time.Millisecond):
			}
		}
	}()
	fn()
	close(stop)
	<-done
	return peak - min(base, peak)
}

func TestManySmallFiles(t *testing.T) {
	n := some(5000, 2)
	if *full {
		n = 100_000
	}
	mem := store.NewMemory()
	for i := range n {
		data := binary.LittleEndian.AppendUint64(nil, uint64(i))
		putFile(t, mem, fmt.Sprintf("%036d", i), fmt.Sprintf("folder %03d/sub %d/document number %d.txt", i%500, i%7, i), data, int64(i))
	}
	x := index(t, mem)
	b := scaletest.Wrap(x)
	o := options(t, b)

	var dry, rep *Report
	dryHeap := heap(func() { dry = must[*Report](t)(DryRun(context.Background(), o)) })
	b.Reset()
	impHeap := heap(func() { rep = must[*Report](t)(Import(context.Background(), o)) })
	s := b.Snapshot()
	t.Logf("%d files, %d folders: import %v, %d MiB; dry run %v, %d MiB", rep.Files, rep.Folders,
		rep.Elapsed.Round(time.Millisecond), impHeap>>20, dry.Elapsed.Round(time.Millisecond), dryHeap>>20)
	t.Logf("class A %d, class B %d; estimate %+v; %s", rep.Used.A, rep.Used.B, dry.Estimate, s)

	if a, r := s.Of(scaletest.OpPut)+s.Of(scaletest.OpList), s.Of(scaletest.OpGet)+s.Of(scaletest.OpStat); a != rep.Used.A || r != rep.Used.B {
		t.Errorf("the store counted %d and %d requests", a, r)
	}
	pages := int64(n/1000 + 1)
	if most := 4*pages + 20; rep.Used.A > most {
		t.Errorf("%d class A requests, want at most %d", rep.Used.A, most)
	}
	if rep.Used.B > int64(n)+13+int64(n/5000) {
		t.Errorf("%d class B requests", rep.Used.B)
	}
	if e := dry.Estimate; e.A < rep.Used.A-5 || e.A > rep.Used.A+5 || e.B < rep.Used.B || e.B > rep.Used.B+1 {
		t.Errorf("estimate %+v", e)
	}
	if v := must[*VerifyReport](t)(Verify(context.Background(), o, VerifyOptions{SampleFiles: 100})); !v.OK() || v.Files != n || v.SampledFiles != 100 {
		t.Errorf("verify: %+v", v.Report)
	}
}

func TestReadsInParallel(t *testing.T) {
	mem := store.NewMemory()
	for i := range 200 {
		putFile(t, mem, fmt.Sprint(i), fmt.Sprint(i), nil, 1)
	}
	b := scaletest.Wrap(mem)
	b.SetLatency(scaletest.OpGet, 20*time.Millisecond)
	o := options(t, b)
	o.Parallel = 50
	start := time.Now()
	must[*Report](t)(DryRun(context.Background(), o))
	if d := time.Since(start); d > 2*time.Second { // 4 s one after the other
		t.Errorf("took %v", d)
	}
}

// longFile stores a manifest of n blocks. It uses two blocks in turn, in the order
// of the bits of i*i, so that every page differs.
func longFile(t testing.TB, b store.Backend, n int) (content func(i int) byte, size int64) {
	var keys [2]string
	for v := range keys {
		data := bytes.Repeat([]byte{byte(v)}, blockSize)
		keys[v] = pack.Sum(data).String()
		put(t, b, proto.BlockKey(space, keys[v]), data)
	}
	content = func(i int) byte { return byte(i * i >> 3 & 1) }
	m := &proto.Manifest{Version: 1, FileUUID: "long", Space: space, Path: "dir/long", Size: int64(n) * blockSize, BlockSize: blockSize, MtimeUnix: 5}
	for i := range n {
		m.Blocks = append(m.Blocks, proto.Block{Idx: int64(i), Off: int64(i) * blockSize, Key: keys[content(i)], Len: blockSize})
	}
	putManifest(t, b, "long", m)
	return content, m.Size
}

// smallPages makes block lists of more than 64 blocks long ones.
func smallPages(t *testing.T) {
	pageChunks = 64
	t.Cleanup(func() { pageChunks = metalog.MaxChunks })
}

func TestLongFile(t *testing.T) {
	t.Parallel()
	if testing.Short() || raceEnabled { // TestManyBlocks and TestLongFileCrash are enough
		t.Skip()
	}
	mem := store.NewMemory()
	const n = metalog.MaxChunks + 5000
	content, size := longFile(t, mem, n)
	o := options(t, mem)
	rep := must[*Report](t)(Import(context.Background(), o))
	if !rep.Finished || rep.Bytes != size {
		t.Fatalf("report %+v", rep)
	}
	r := replicaOf(t, mem)
	_, c := r.lookup("dir/long")
	if len(c.Pages) != 2 || c.Size != size {
		t.Fatalf("content of %d bytes in %d pages", c.Size, len(c.Pages))
	}
	cache := must[*chunkcache.Cache](t)(chunkcache.Open(chunkcache.Options{RAMBytes: 8 << 20}))
	defer cache.Close()
	fetch := must[*readpath.Fetcher](t)(readpath.New(readpath.Options{Space: space, Backend: mem, Cache: cache}))
	defer fetch.Close()
	f := must[*readpath.File](t)(fetch.Open(*c))
	defer f.Close()
	for _, i := range []int{0, 1, 77, metalog.MaxChunks - 1, metalog.MaxChunks, metalog.MaxChunks + 3, n - 1} {
		var p [1]byte
		must[int](t)(f.ReadAt(context.Background(), p[:], int64(i)*blockSize+99))
		if p[0] != content(i) {
			t.Errorf("block %d has %d", i, p[0])
		}
	}
	v := must[*VerifyReport](t)(Verify(context.Background(), o, VerifyOptions{SampleFiles: 1, SampleBytes: 3 << 20}))
	if !v.OK() || v.SampledBytes != 3<<20 {
		t.Errorf("verify: %+v", v)
	}

	// Verify notices a lost and a damaged list.
	key := pack.Key(space, c.Pages[0].Ref.Pack)
	obj := get(t, mem, key)
	broken := bytes.Clone(obj)
	broken[c.Pages[1].Ref.Off+50] ^= 1
	put(t, mem, key, broken)
	if v := must[*VerifyReport](t)(Verify(context.Background(), o, VerifyOptions{})); v.OK() {
		t.Error("damaged block list not found")
	}
	check(t, mem.Delete(context.Background(), key))
	if v := must[*VerifyReport](t)(Verify(context.Background(), o, VerifyOptions{})); v.OK() {
		t.Error("lost block list not found")
	}
}

// The longest list that is still in the file record.
func TestLongestInlineList(t *testing.T) {
	t.Parallel()
	if testing.Short() || raceEnabled {
		t.Skip()
	}
	mem := store.NewMemory()
	longFile(t, mem, metalog.MaxChunks)
	o := options(t, mem)
	must[*Report](t)(Import(context.Background(), o))
	if v := must[*VerifyReport](t)(Verify(context.Background(), o, VerifyOptions{SampleFiles: 1, SampleBytes: 1 << 20})); !v.OK() {
		t.Errorf("verify: %+v", v)
	}
}

// A crash around the pack with the block list, and changes of the list.
func TestLongFileCrash(t *testing.T) {
	smallPages(t)
	const n = 10*64 + 1
	for _, fate := range []fate{lost, stored} {
		for nth := 3; ; nth++ {
			mem := store.NewMemory()
			longFile(t, mem, n)
			_, err := Import(context.Background(), serial(t, &dying{Backend: mem, nth: nth, fate: fate}))
			if err == nil {
				break
			}
			wantErr(t, err, errDead)
			if nth == 4 && fate == stored {
				// It is in the drive already and must not be stored again.
				rep := must[*Report](t)(Import(context.Background(), serial(t, mem)))
				if rep.Created+rep.Updated > 0 {
					t.Errorf("done again: %+v", rep)
				}
			} else if fate == lost {
				longFile(t, mem, n+1)
				must[*Report](t)(Import(context.Background(), serial(t, mem)))
				if _, c := replicaOf(t, mem).lookup("dir/long"); c.Size != (n+1)*blockSize {
					t.Errorf("%d bytes", c.Size)
				}
			} else if _, err := Import(context.Background(), serial(t, mem)); err != nil && !errors.Is(err, ErrFinished) {
				t.Fatal(err)
			}
			if v := must[*VerifyReport](t)(Verify(context.Background(), options(t, mem), VerifyOptions{})); !v.OK() {
				t.Fatalf("write %d: %+v", nth, v)
			}
		}
	}
}

// A long file that was changed without a change of its length.
func TestLongFileEdited(t *testing.T) {
	smallPages(t)
	mem := store.NewMemory()
	longFile(t, mem, 200)
	o := serial(t, mem)
	first := true
	o.step = func(what string) {
		if what == "written" && first {
			first = false
			edit(t, mem, "long", func(m map[string]any) {
				b := m["blocks"].([]any)
				x, y := b[150].(map[string]any), b[151].(map[string]any)
				for i := 152; x["key"] == y["key"]; i++ {
					y = b[i].(map[string]any)
				}
				x["key"], y["key"] = y["key"], x["key"]
			})
		}
	}
	rep := must[*Report](t)(Import(context.Background(), o))
	if rep.Rounds != 2 || rep.Updated != 2 { // the time of the top folder, and the file
		t.Errorf("report %+v", rep)
	}
	files, folders := oldDriveOf(t, mem)
	replicaOf(t, mem).want(files, folders)
}

// One file of 100,000 different blocks.
func TestManyBlocks(t *testing.T) {
	n := some(40_000, 8)
	if *full {
		n = 100_000
	}
	mem := store.NewMemory()
	m := &proto.Manifest{Version: 1, FileUUID: "big", Space: space, Path: "big", Size: int64(n) * blockSize, BlockSize: blockSize, MtimeUnix: 5}
	var blocks []store.ObjectInfo
	for i := range n {
		h := pack.Sum(binary.LittleEndian.AppendUint64(nil, uint64(i))).String()
		m.Blocks = append(m.Blocks, proto.Block{Idx: int64(i), Off: int64(i) * blockSize, Key: h, Len: blockSize})
		blocks = append(blocks, store.ObjectInfo{Key: proto.BlockKey(space, h), Size: blockSize, ETag: "x"})
	}
	putManifest(t, mem, "big", m)
	o := options(t, index(t, mem, blocks...))
	dry := must[*Report](t)(DryRun(context.Background(), o))
	var rep *Report
	grown := heap(func() { rep = must[*Report](t)(Import(context.Background(), o)) })
	t.Logf("%d blocks: %v, %d MiB, %+v, estimate %+v", rep.Blocks, rep.Elapsed.Round(time.Millisecond), grown>>20, rep.Used, dry.Estimate)
	if !rep.Finished || rep.Used.A > int64(2*(n/1000+1)+11) || rep.Used.B > 13 {
		t.Errorf("report %+v", rep)
	}
	if e := dry.Estimate; e.A < rep.Used.A || e.A > rep.Used.A+2 {
		t.Errorf("estimate %+v", e)
	}
	if v := must[*VerifyReport](t)(Verify(context.Background(), o, VerifyOptions{})); !v.OK() {
		t.Errorf("verify: %+v", v)
	}
}
