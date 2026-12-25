package checkpoint

import (
	"bytes"
	"flag"
	"fmt"
	"io/fs"
	"math/rand/v2"
	"runtime"
	"runtime/metrics"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/tejaswankalluri/open-spacefs/internal/metalog"
	"github.com/tejaswankalluri/open-spacefs/internal/nsdb"
	"github.com/tejaswankalluri/open-spacefs/internal/pack"
	"github.com/tejaswankalluri/open-spacefs/internal/scaletest"
	"github.com/tejaswankalluri/open-spacefs/internal/store"
)

var (
	scaleFiles  = flag.Int("scale", 0, "files for TestScale, such as 1000000")
	scalePerDir = flag.Int("scaleperdir", 60, "most files in most of its folders; 14 makes 100000 folders of a million files")
	scaleDB     = flag.Bool("scaledb", false, "also fill a full nsdb and compare each checkpoint with it")
)

// maker makes segments directly, as a large log would hold them.
type maker struct {
	t      testing.TB
	b      store.Backend
	r      *rand.Rand
	pos    metalog.Position
	stream metalog.ID
	n      uint64
	txns   []metalog.Txn

	perDir int
	dirs   []uint64
	dir    uint64 // that files go to now
	left   int
	flat   uint64 // a folder with one file in five
	mid    uint64 // a folder with 1000 files
	pack   pack.ID
	off    int64
	files  []metalog.Inode // without content
}

func newMaker(t testing.TB, b store.Backend, perDir int) *maker {
	t.Helper()
	root := must[*metalog.StoredRoot](t)(metalog.CreateRoot(ctx, b, testSpace))
	m := &maker{t: t, b: b, r: rand.New(rand.NewPCG(1, 2)), stream: metalog.NewID(), dirs: []uint64{metalog.RootIno}, perDir: perDir}
	m.pos.LogID, m.pos.Nonce = root.LogID, root.LogID // which the first segment follows
	return m
}

func (m *maker) ino() uint64 { return m.r.Uint64()>>1 | 2 }

func (m *maker) add(recs ...metalog.Record) {
	m.n++
	m.txns = append(m.txns, metalog.Txn{ID: metalog.TxnID{Stream: m.stream, N: m.n}, Records: recs})
}

func (m *maker) mkdir(parent uint64, name string) uint64 {
	ino := m.ino()
	m.add(&metalog.CreateRecord{Inode: metalog.Inode{Ino: ino, Parent: parent, Name: name, Type: metalog.TypeDir, Mode: 0o755, Mtime: 1766620800123456789}})
	return ino
}

// file adds a file of one chunk. One in five goes to the flat folder, 1000 to
// another one, and the others to folders that are many levels deep.
func (m *maker) file() {
	i := len(m.files)
	if i == 0 {
		m.flat, m.mid = m.mkdir(metalog.RootIno, "flat"), m.mkdir(metalog.RootIno, "mid")
	}
	var dir uint64
	switch {
	case i%5 == 0:
		dir = m.flat
	case i%5 == 1 && i < 5000:
		dir = m.mid
	default:
		if m.left == 0 {
			parent := m.dirs[len(m.dirs)-1-m.r.IntN(min(len(m.dirs), 200))]
			m.dir = m.mkdir(parent, fmt.Sprintf("folder-%06d", len(m.dirs)))
			m.dirs, m.left = append(m.dirs, m.dir), 1+m.r.IntN(m.perDir)
		}
		dir = m.dir
		m.left--
	}
	m.fileIn(dir, fmt.Sprintf("IMG_20261225_%07d.jpg", i))
}

func (m *maker) fileIn(dir uint64, name string) {
	i := len(m.files)
	n := metalog.Inode{Ino: m.ino(), Parent: dir, Name: name, Type: metalog.TypeFile, Mode: 0o644, Mtime: 1766620800123456789 + int64(i)*7919123}
	n.Ver, n.Content = m.version()
	m.add(&metalog.CreateRecord{Inode: n})
	n.Content = metalog.Content{}
	m.files = append(m.files, n)
}

func (m *maker) version() (uint64, metalog.Content) {
	if m.off == 0 || m.off > 16<<20 {
		m.pack, m.off = pack.NewID(), pack.HeaderSize
		m.add(&metalog.PackAddRecord{Pack: m.pack, Size: 17 << 20, Kind: pack.KindData})
	}
	l := int64(60_000 + m.r.IntN(5000))
	h := pack.Sum(fmt.Append(nil, m.r.Uint64()))
	c := metalog.NewContent(metalog.PackedChunk(pack.Ref{Hash: h, Pack: m.pack, Off: m.off, StoredLen: l, Len: l}))
	m.off += l
	return m.r.Uint64()>>1 | 1, c
}

func (m *maker) write(n *metalog.Inode) {
	r := &metalog.WriteRecord{Ino: n.Ino, At: metalog.Place{Parent: n.Parent, Name: n.Name}, Base: n.Ver, Mtime: n.Mtime}
	r.Ver, r.Content = m.version()
	n.Ver = r.Ver
	m.add(r)
}

// commit stores what was added as one segment. The floor forgets the
// transactions of the one before.
func (m *maker) commit() {
	s := &metalog.Segment{Header: metalog.Header{Seq: m.pos.Seq + 1, Nonce: metalog.NewID(), Prev: m.pos.Nonce, Writer: m.stream}, Txns: m.txns}
	if first := m.txns[0].ID.N; first > 1 {
		s.Floors = []metalog.Floor{{Stream: m.stream, N: first}}
	}
	body := must[[]byte](m.t)(s.Encode())
	check(m.t, m.b.Put(ctx, metalog.SegmentKey(testSpace, s.Seq), bytes.NewReader(body), int64(len(body))))
	m.pos.Seq, m.pos.Nonce, m.txns = s.Seq, s.Nonce, nil
}

// peakHeap runs fn and returns how much the heap grew at most.
func peakHeap(fn func()) uint64 {
	runtime.GC()
	s := []metrics.Sample{{Name: "/memory/classes/heap/objects:bytes"}}
	metrics.Read(s)
	from, most := s[0].Value.Uint64(), uint64(0)
	stop := make(chan struct{})
	var wg sync.WaitGroup
	wg.Go(func() {
		x := []metrics.Sample{{Name: s[0].Name}}
		for {
			metrics.Read(x)
			most = max(most, x[0].Value.Uint64())
			select {
			case <-stop:
				return
			case <-time.After(5 * time.Millisecond):
			}
		}
	})
	fn()
	close(stop)
	wg.Wait()
	return most - min(most, from)
}

const mib = 1 << 20

// TestScale measures checkpoints of a large namespace, and checks the goals: a
// cold mount takes fewer than 50 requests, and a folder of 1000 files one round
// trip. See -scale for the full size.
func TestScale(t *testing.T) {
	files := *scaleFiles
	if files == 0 {
		files = size(20_000, 6_000)
	}
	b := scaletest.Wrap(store.NewMemory())
	m := newMaker(t, b, *scalePerDir)
	for i := 1; i <= files; i++ {
		if m.file(); i%2000 == 0 || i == files {
			m.commit()
		}
	}
	dir := t.TempDir()
	o := WriteOptions{}
	var full *State
	catchUp := func() {
		if full == nil {
			return
		}
		pos := must[metalog.Position](t)(full.Position(ctx))
		for n := pos.Seq + 1; n <= m.pos.Seq; n++ {
			check(t, full.Apply(ctx, readSegment(t, b, n)))
		}
	}
	if *scaleDB {
		full = openState(t, b, dir)
		check(t, full.Init(ctx, m.pos.LogID))
		o.DB = full.DB
		catchUp()
	}
	st := Store{b, testSpace}
	write := func(what string) *Stats {
		t.Helper()
		catchUp()
		b.Reset()
		var stats *Stats
		start := time.Now()
		heap := peakHeap(func() {
			var err error
			_, stats, err = Write(ctx, st, o)
			check(t, err)
		})
		s := b.Snapshot()
		t.Logf("%-28s %6.2fs, heap +%d MiB, %d leaves, %.2f MiB in %d packs, %.2f MiB moved; %s", what+":",
			time.Since(start).Seconds(), heap/mib, stats.Leaves, float64(stats.Bytes)/mib, stats.Packs, float64(stats.Moved)/mib, s)
		return stats
	}
	first := write("first checkpoint")
	t.Logf("%d files, %d folders, %.0f bytes a file; %s", files, len(m.dirs)+1, float64(first.Bytes)/float64(files), openReader(t, b))

	for i := range 1000 { // new photos in one folder
		m.fileIn(m.mid, fmt.Sprintf("new-%04d.jpg", i))
	}
	m.commit()
	write("1000 new files in a folder")
	for range 1000 {
		m.write(&m.files[m.r.IntN(len(m.files))])
	}
	m.commit()
	scattered := write("1000 changes everywhere")
	if files >= 500_000 && scattered.Bytes > first.Bytes/3 {
		t.Errorf("1000 changes took %d bytes, all takes %d", scattered.Bytes, first.Bytes)
	}
	for range size(6, 2) { // until second runs are full, and packs mostly garbage
		for range 1000 {
			m.write(&m.files[m.r.IntN(len(m.files))])
		}
		for i := range 200 {
			m.fileIn(m.dirs[m.r.IntN(len(m.dirs))], fmt.Sprintf("more-%d-%d", m.n, i))
		}
		m.commit()
		write("1000 more changes and files")
	}
	var used, live int64
	r := openReader(t, b)
	for _, p := range r.top.packs {
		used, live = used+p.Size, live+p.Live
	}
	t.Logf("packs in use: %d with %.1f MiB, %.1f MiB of that live; %d dropped", len(r.top.packs), float64(used)/mib, float64(live)/mib, len(r.top.dropped))
	start := time.Now()
	check(t, r.Verify(ctx))
	t.Logf("verify: %.2fs", time.Since(start).Seconds())

	for range 40 { // what a quiet drive has after its checkpoint
		m.write(&m.files[m.r.IntN(len(m.files))])
		m.commit()
	}
	latency := 450 * time.Millisecond
	if *scaleFiles == 0 {
		latency = 100 * time.Millisecond
	}
	// What a checkpoint pays to see that new inode numbers are new.
	r = openReader(t, b)
	if *scaleFiles > 0 {
		b.SetAllLatency(latency)
	}
	for _, n := range []int{10, 256, 1000, 10_000} {
		keys := make([]string, n)
		for i := range keys {
			keys[i] = inoKey(m.ino())
		}
		slices.Sort(keys)
		c := newClient(b, testSpace, 0)
		b.Reset()
		start = time.Now()
		if k := must[row](t)(c.first(ctx, r.tables[tInos], keys)).key; k != "" {
			t.Errorf("%x is there", k)
		}
		t.Logf("looking up %d new numbers: %.2fs; %s", n, time.Since(start).Seconds(), b.Snapshot())
	}
	b.SetAllLatency(latency)
	b.Reset()
	start = time.Now()
	s, l, err := Mount(ctx, Config{Store: st, Dir: t.TempDir(), Host: "h"})
	check(t, err)
	defer s.Close()
	defer l.Close(ctx)
	took := time.Since(start)
	es := must[[]nsdb.Entry](t)(s.ReadDir(ctx, metalog.RootIno, "", 100))
	t.Logf("cold mount with 40 segments after the checkpoint: %.2fs = %.1f round trips; %s", took.Seconds(), took.Seconds()/latency.Seconds(), b.Snapshot())
	if n := b.Snapshot().Requests(); n >= 50 || len(es) < 2 {
		t.Errorf("%d requests, %d entries", n, len(es))
	}
	s.bg.Wait() // what was read ahead
	s.c = newClient(b, testSpace, 0)
	s.source().c = s.c
	open := func(what string, dir uint64, want int) {
		t.Helper()
		b.Reset()
		var n int
		start := time.Now()
		var err error
		heap := peakHeap(func() {
			for after := ""; ; {
				var es []nsdb.Entry
				if es, err = s.ReadDir(ctx, dir, after, 10_000); err != nil || len(es) == 0 {
					return
				}
				n, after = n+len(es), es[len(es)-1].Name
			}
		})
		check(t, err)
		took := time.Since(start)
		t.Logf("%-28s %d entries, %.2fs = %.1f round trips, heap +%d MiB; %s", what+":", n, took.Seconds(), took.Seconds()/latency.Seconds(), heap/mib, b.Snapshot())
		if n < want || what == "folder of 2000 files" && b.Snapshot().Requests() > 8 {
			t.Errorf("%s: %d entries in %v", what, n, took)
		}
	}
	open("folder of 2000 files", m.mid, 2000)
	open("small folder", m.dirs[1], 1)
	open("folder of a fifth of all", m.flat, files/5)

	// After a restart, creations are submitted again, whose inodes do not exist.
	var need []*metalog.NotLoadedError
	for range 500 {
		need = append(need, &metalog.NotLoadedError{Ino: m.ino()})
	}
	b.Reset()
	start = time.Now()
	check(t, s.Load(ctx, need))
	t.Logf("500 inodes that do not exist: %.2fs; %s", time.Since(start).Seconds(), b.Snapshot())
	for _, n := range need[:5] {
		_, err := s.DB.Inode(ctx, n.Ino)
		wantErr(t, err, fs.ErrNotExist)
	}
	b.SetAllLatency(0)
	if full != nil {
		catchUp()
		for _, dir := range slices.Concat([]uint64{1, m.mid, m.flat}, m.dirs[1:20]) {
			x := must[[]nsdb.Entry](t)(full.ReadDir(ctx, dir, "", 1e6))
			y := must[[]nsdb.Entry](t)(s.ReadDir(ctx, dir, "", 1e6))
			if fmt.Sprint(x) != fmt.Sprint(y) {
				t.Fatalf("folder %d differs", dir)
			}
		}
	}
}
