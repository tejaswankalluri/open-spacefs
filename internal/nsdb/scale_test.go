package nsdb

import (
	"context"
	"flag"
	"fmt"
	"math/rand/v2"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/tejaswankalluri/open-spacefs/internal/metalog"
	"github.com/tejaswankalluri/open-spacefs/internal/pack"
)

var (
	scaleFiles = flag.Int("scale", 0, "files for TestScale, such as 1000000")
	scaleOnly  = flag.String("scaleonly", "", "after filling the database: reads, misses, writes, reindex, check or nothing; empty for all")
	scaleDir   = flag.String("scaledir", "", "where TestScale puts its database")
)

// maker makes segments directly, as a large log would hold them.
type maker struct {
	r       *rand.Rand
	pos     metalog.Position
	stream  metalog.ID
	n       uint64
	dirs    []uint64
	dir     uint64 // that files go to now
	left    int    // files it still gets
	flat    uint64 // the folder with very many files
	pack    pack.ID
	off     int64
	files   int
	inos    []uint64
	parents []uint64
	hashes  []pack.Hash
	places  map[uint64]metalog.Place // of inodes in segments made with segment
}

func fileName(i int) string { return fmt.Sprintf("IMG_20261225_%07d.jpg", i) }

func newMaker(pos metalog.Position) *maker {
	return &maker{r: rand.New(rand.NewPCG(1, 2)), pos: pos, stream: metalog.NewID(), dirs: []uint64{metalog.RootIno}, places: map[uint64]metalog.Place{}}
}

func (m *maker) mkdir(parent uint64, name string) (uint64, metalog.Record) {
	ino := m.r.Uint64()>>1 | 2
	return ino, &metalog.CreateRecord{Inode: metalog.Inode{Ino: ino, Parent: parent, Name: name, Type: metalog.TypeDir, Mode: 0o755, Mtime: 1766620800123456789}}
}

// file returns the records that add a file of one chunk. One in five goes to the
// flat folder until that has flatMax; the others are in folders of 1 to 60.
func (m *maker) file(flatMax int) []metalog.Record {
	var recs []metalog.Record
	if m.flat == 0 {
		var rec metalog.Record
		m.flat, rec = m.mkdir(metalog.RootIno, "flat")
		recs = append(recs, rec)
	}
	i := m.files
	m.files++
	dir := m.flat
	if i%5 != 0 || i/5 >= flatMax {
		if m.left == 0 {
			parent := m.dirs[len(m.dirs)-1-m.r.IntN(min(len(m.dirs), 200))]
			var rec metalog.Record
			m.dir, rec = m.mkdir(parent, fmt.Sprintf("folder-%06d", len(m.dirs)))
			m.dirs, m.left = append(m.dirs, m.dir), 1+m.r.IntN(60)
			recs = append(recs, rec)
		}
		dir = m.dir
		m.left--
	}
	if i%170 == 0 {
		m.pack, m.off = pack.NewID(), pack.HeaderSize
		recs = append(recs, &metalog.PackAddRecord{Pack: m.pack, Size: 16 << 20, Kind: pack.KindData})
	}
	l := int64(60_000 + i%5000)
	h := pack.Sum(fmt.Append(nil, i))
	n := metalog.Inode{
		Ino: m.r.Uint64()>>1 | 2, Parent: dir, Name: fileName(i), Type: metalog.TypeFile, Mode: 0o644,
		Mtime: 1766620800123456789 + int64(i)*7919123, Ver: m.r.Uint64()>>1 | 1,
		Content: metalog.NewContent(metalog.PackedChunk(pack.Ref{Hash: h, Pack: m.pack, Off: m.off, StoredLen: l, Len: l})),
	}
	m.off += l
	m.inos, m.parents, m.hashes = append(m.inos, n.Ino), append(m.parents, dir), append(m.hashes, h)
	return append(recs, &metalog.CreateRecord{Inode: n})
}

// segment is wrap, but first adds to the records where their inode is.
func (m *maker) segment(txns [][]metalog.Record) *metalog.Segment {
	for _, recs := range txns {
		for _, r := range recs {
			switch r := r.(type) {
			case *metalog.CreateRecord:
				m.places[r.Inode.Ino] = metalog.Place{Parent: r.Inode.Parent, Name: r.Inode.Name}
			case *metalog.WriteRecord:
				r.At = m.places[r.Ino]
			case *metalog.AttrRecord:
				r.At = m.places[r.Ino]
			case *metalog.RelocateRecord:
				r.At = m.places[r.Ino]
			case *metalog.RemoveRecord:
				r.At = m.places[r.Ino]
			case *metalog.RenameRecord:
				r.At = m.places[r.Ino]
				m.places[r.Ino] = metalog.Place{Parent: r.Parent, Name: r.Name}
			}
		}
	}
	return m.wrap(txns)
}

// wrap makes a segment. The floor forgets the transactions of earlier ones.
func (m *maker) wrap(txns [][]metalog.Record) *metalog.Segment {
	s := &metalog.Segment{Header: metalog.Header{Seq: m.pos.Seq + 1, Nonce: metalog.NewID(), Prev: m.pos.Nonce}}
	if m.n > 0 {
		s.Floors = []metalog.Floor{{Stream: m.stream, N: m.n + 1}}
	}
	for _, recs := range txns {
		m.n++
		s.Txns = append(s.Txns, metalog.Txn{ID: metalog.TxnID{Stream: m.stream, N: m.n}, Records: recs})
	}
	m.pos.Seq, m.pos.Nonce = s.Seq, s.Nonce
	return s
}

func (m *maker) segmentOf(files, flatMax int) *metalog.Segment {
	var txns [][]metalog.Record
	for range files {
		txns = append(txns, m.file(flatMax))
	}
	return m.wrap(txns)
}

func newMadeDB(t testing.TB, dir string) (*DB, *maker) {
	t.Helper()
	d := openDB(t, dir)
	check(t, d.Init(ctx, metalog.NewID()))
	return d, newMaker(must[metalog.Position](t)(d.Position(ctx)))
}

func dirSize(t testing.TB, dir string) (n int64) {
	t.Helper()
	for _, e := range must[[]os.DirEntry](t)(os.ReadDir(dir)) {
		n += must[os.FileInfo](t)(e.Info()).Size()
	}
	return n
}

// rss returns the resident memory in MiB; SQLite's is not on the Go heap.
func rss() string {
	b, _ := os.ReadFile("/proc/self/status")
	for line := range strings.Lines(string(b)) {
		if strings.HasPrefix(line, "VmRSS:") {
			return strings.Join(strings.Fields(line)[1:], " ")
		}
	}
	return "?"
}

// measure calls fn n times and logs percentiles.
func measure(t testing.TB, what string, n int, fn func(i int)) {
	t.Helper()
	runtime.GC()
	times := make([]time.Duration, n)
	for i := range times {
		start := time.Now()
		fn(i)
		times[i] = time.Since(start)
	}
	slices.Sort(times)
	t.Logf("%-42s p50 %8v  p99 %8v  max %8v", what, times[n/2], times[n*99/100], times[n-1])
}

// TestScale reports sizes and times with many files. It only runs with -scale.
func TestScale(t *testing.T) {
	if *scaleFiles == 0 {
		t.Skip("set -scale to run")
	}
	dir := *scaleDir
	if dir == "" {
		dir = t.TempDir()
	}
	d, m := newMadeDB(t, dir)
	const per = 10_000
	flatMax := *scaleFiles / 5
	var spent, slowest time.Duration
	for m.files < *scaleFiles {
		s := m.segmentOf(per, flatMax)
		start := time.Now()
		check(t, d.Apply(ctx, s))
		took := time.Since(start)
		spent, slowest = spent+took, max(slowest, took)
		if m.files%(*scaleFiles/5) == 0 {
			t.Logf("%8d files: this segment at %.0f files/s, all at %.0f files/s, RSS %s", m.files,
				per/took.Seconds(), float64(m.files)/spent.Seconds(), rss())
		}
	}
	t.Logf("apply: %.0f files/s in segments of %d, slowest %v; CPU %v per file, with making them", float64(m.files)/spent.Seconds(), per, slowest, cpuTime()/time.Duration(m.files))

	start := time.Now()
	check(t, d.Close())
	t.Logf("close %v; database %d MiB; %d folders", time.Since(start), dirSize(t, filepath.Join(dir, "live"))>>20, len(m.dirs))
	want := func(part string) bool { return *scaleOnly == "" || *scaleOnly == part }
	for _, cold := range []string{"warm OS cache", "cold OS cache"} {
		if cold == "cold OS cache" {
			check(t, d.Close())
			if err := dropCache(filepath.Join(dir, "live", dbFile)); err != nil {
				t.Logf("cannot drop the OS cache: %v", err)
				break
			}
		}
		runtime.GC()
		start = time.Now()
		d = openDB(t, dir)
		t.Logf("open, %s: %v", cold, time.Since(start))
		if a := d.MovedAside(); a != nil {
			t.Fatal(a.Reason)
		}
		if want("reads") {
			scaleReads(t, d, m, cold)
		}
		if want("misses") && cold == "warm OS cache" {
			scaleMisses(t, d, m, cold)
		}
		t.Logf("RSS %s", rss())
	}

	if want("writes") {
		measure(t, "apply, segments of 10 files", 500, func(int) { check(t, d.Apply(ctx, m.segmentOf(10, flatMax))) })
		measure(t, "apply, one attribute change", 500, func(int) {
			mode := uint32(m.r.IntN(0o777))
			i := m.r.IntN(len(m.inos))
			at := metalog.Place{Parent: m.parents[i], Name: fileName(i)}
			check(t, d.Apply(ctx, m.wrap([][]metalog.Record{{&metalog.AttrRecord{Ino: m.inos[i], At: at, Mode: &mode}}})))
		})
		during(t, d, m, flatMax, 0)
		during(t, d, m, flatMax, time.Millisecond)
		killed(t, d, m, flatMax)
	}
	if want("reindex") {
		start = time.Now()
		check(t, d.Reindex(ctx))
		t.Logf("reindex %v", time.Since(start))
	}
	if want("check") {
		start, before := time.Now(), cpuTime()
		check(t, d.Check(ctx))
		t.Logf("check %v, CPU %v, RSS %s", time.Since(start), cpuTime()-before, rss())
		besideCheck(t, d, m, flatMax)
	}
	for _, table := range query(t, must[*conn](t)(d.reader(ctx)), `SELECT name, sum(pgsize), sum(unused) FROM dbstat GROUP BY name ORDER BY 2 DESC LIMIT 6`) {
		t.Logf("table %-20s %5d MiB, %d MiB unused", table[0], table[1].(int64)>>20, table[2].(int64)>>20)
	}
}

// besideCheck measures what segments take while a Check runs that nobody waits for.
func besideCheck(t *testing.T, d *DB, m *maker, flatMax int) {
	write := func(what string, until func() bool) {
		var times []time.Duration
		for start := time.Now(); !until() && time.Since(start) < 3*time.Minute; time.Sleep(5 * time.Millisecond) {
			s, start := m.segmentOf(10, flatMax), time.Now()
			check(t, d.Apply(ctx, s))
			times = append(times, time.Since(start))
		}
		if n := len(times); n > 0 {
			slices.Sort(times)
			t.Logf("%d segments of 10 files, %s: p50 %v  p99 %v  max %v, WAL %d MiB", n, what, times[n/2], times[n*99/100], times[n-1], d.Stats().WALBytes>>20)
		}
	}
	alone := func() func() bool {
		start := time.Now()
		return func() bool { return time.Since(start) > 15*time.Second }
	}
	write("alone", alone())
	for _, paced := range []bool{true, false} {
		p, done := pacer{d, time.Now()}, make(chan error, 1)
		rest := p.rest
		if !paced {
			rest = nil
		}
		start := time.Now()
		go func() { done <- d.check(ctx, d.checked.Load(), rest) }()
		write(fmt.Sprintf("beside a check, with rests %v", paced), func() bool { return len(done) > 0 })
		check(t, <-done)
		t.Logf("that check took %v", time.Since(start))
		write("alone", alone())
	}
}

// killed measures Open after a kill at the worst moment, with nearly all of the
// WAL copied but the WAL not started anew.
func killed(t *testing.T, d *DB, m *maker, flatMax int) {
	setWAL(d, 1<<40, 1<<40)
	// Stats is about the last segment, and the next may start the WAL anew. So look
	// only after one.
	for first := true; first || d.Stats().WALBytes < 60<<20; first = false {
		check(t, d.Apply(ctx, m.segmentOf(1000, flatMax)))
	}
	setWAL(d, 1, 1<<40)
	check(t, d.Apply(ctx, m.segmentOf(1, flatMax)))
	defer setWAL(d, checkpointEvery, maxFrames)
	dir := t.TempDir()
	check(t, os.CopyFS(filepath.Join(dir, "live"), os.DirFS(d.live())))
	mark := must[walMark](t)(readMark(d.live()))
	if size := must[os.FileInfo](t)(os.Stat(filepath.Join(dir, "live", dbFile+"-wal"))).Size(); mark.frames*walFrameSize < 56<<20 || size < 56<<20 {
		t.Errorf("the WAL has %d bytes, of which %d frames are marked: nothing was measured", size, mark.frames)
	}
	start := time.Now()
	must[bool](t)(checkWAL(filepath.Join(dir, "live")))
	own := time.Since(start)
	start = time.Now()
	x := openDB(t, dir)
	t.Logf("open after a kill, WAL %d MiB, %d of them marked: %v, and %v of that for the mark", d.Stats().WALBytes>>20, mark.frames*walFrameSize>>20, time.Since(start), own)
	if x.MovedAside() != nil {
		t.Error(x.MovedAside().Reason)
	}
	check(t, x.Close())
}

// scaleMisses measures what a create asks before it is published, with and
// without the look at the neighbours and their pages.
func scaleMisses(t *testing.T, d *DB, m *maker, state string) {
	check(t, d.read(ctx, func(v *view) error {
		for _, v.confirm = range []bool{false, true, false, true} {
			before, count := cpuTime(), 20_000
			measure(t, fmt.Sprintf("%s, name and inode are free, confirm %v", state, v.confirm), count, func(int) {
				name, err := v.Child(m.dirs[m.r.IntN(len(m.dirs))], fmt.Sprint(m.r.Uint64()))
				n, ierr := v.Inode(m.r.Uint64() >> 1)
				if name != 0 || n != nil || err != nil || ierr != nil {
					t.Fatal(name, n, err, ierr)
				}
			})
			t.Logf("    CPU %v each", (cpuTime()-before)/time.Duration(count))
		}
		return nil
	}))
}

func scaleReads(t *testing.T, d *DB, m *maker, state string) {
	pick := func() int { return m.r.IntN(len(m.inos)) }
	for _, run := range []string{"first 2000", "after"} {
		n := 2000
		if run == "after" {
			n = 50_000
		}
		measure(t, state+", lookup, "+run, n, func(int) {
			i := pick()
			if e, err := d.Lookup(ctx, m.parents[i], fileName(i)); err != nil || e.Ino != m.inos[i] {
				t.Fatal(e, err)
			}
		})
	}
	measure(t, state+", lookup of a missing name", 20_000, func(int) {
		if _, err := d.Lookup(ctx, m.parents[pick()], "x"); err == nil {
			t.Fatal("found")
		}
	})
	measure(t, state+", stat", 20_000, func(int) { must[Entry](t)(d.Stat(ctx, m.inos[pick()])) })
	measure(t, state+", inode with content", 20_000, func(int) { must[*metalog.Inode](t)(d.Inode(ctx, m.inos[pick()])) })
	measure(t, state+", readdir of a small folder", 5000, func(int) {
		must[[]Entry](t)(d.ReadDir(ctx, m.dirs[m.r.IntN(len(m.dirs))], "", 1000))
	})
	after, total := "", 0
	start := time.Now()
	measure(t, state+", readdir, pages of 1000 in the flat one", 200, func(int) {
		es := must[[]Entry](t)(d.ReadDir(ctx, m.flat, after, 1000))
		total += len(es)
		if after = ""; len(es) == 1000 {
			after = es[999].Name
		}
	})
	t.Logf("%d entries in %v", total, time.Since(start))
	measure(t, state+", find 300 chunks", 300, func(int) {
		hs := make([]pack.Hash, 300)
		for i := range hs {
			hs[i] = m.hashes[pick()]
		}
		if f := must[map[pack.Hash]pack.Ref](t)(d.FindChunks(ctx, hs)); len(f) < 290 {
			t.Fatalf("%d found", len(f))
		}
	})
}

// during measures lookups while segments are applied, from eight goroutines that
// pause between lookups.
func during(t *testing.T, d *DB, m *maker, flatMax int, pause time.Duration) {
	segs := []*metalog.Segment{}
	known := len(m.inos)
	for range 5 {
		segs = append(segs, m.segmentOf(10_000, flatMax))
	}
	stop, cancel := context.WithCancel(ctx)
	var wg sync.WaitGroup
	var mu sync.Mutex
	var all []time.Duration
	for g := range 8 {
		wg.Go(func() {
			r := rand.New(rand.NewPCG(3, uint64(g)))
			var times []time.Duration
			for stop.Err() == nil {
				i := r.IntN(known)
				start := time.Now()
				if _, err := d.Lookup(ctx, m.parents[i], fileName(i)); err != nil {
					t.Error(err)
				}
				times = append(times, time.Since(start))
				if pause > 0 {
					time.Sleep(pause)
				}
			}
			mu.Lock()
			all = append(all, times...)
			mu.Unlock()
		})
	}
	start := time.Now()
	for _, s := range segs {
		check(t, d.Apply(ctx, s))
	}
	took := time.Since(start)
	cancel()
	wg.Wait()
	slices.Sort(all)
	t.Logf("8 readers, pause %v, during apply: %.0f lookups/s, p50 %v, p99 %v, max %v; apply at %.0f files/s", pause, float64(len(all))/took.Seconds(),
		all[len(all)/2], all[len(all)*99/100], all[len(all)-1], 50_000/took.Seconds())
}
