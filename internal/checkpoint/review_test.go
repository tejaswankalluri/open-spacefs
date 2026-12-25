package checkpoint

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/tejaswankalluri/open-spacefs/internal/metalog"
	"github.com/tejaswankalluri/open-spacefs/internal/nsdb"
	"github.com/tejaswankalluri/open-spacefs/internal/pack"
	"github.com/tejaswankalluri/open-spacefs/internal/scaletest"
	"github.com/tejaswankalluri/open-spacefs/internal/store"
)

// These began as the reproductions of a review.

// TestDuplicateInode: a number that is used twice does not get into a checkpoint,
// though a machine that has not loaded the first inode takes the segment.
func TestDuplicateInode(t *testing.T) {
	tiny(t)
	b := store.NewMemory()
	m := newMaker(t, b, 20)
	for range 1000 {
		m.file()
	}
	m.commit()
	st := Store{b, testSpace}
	_, _, err := Write(ctx, st, WriteOptions{})
	check(t, err)
	dir := t.TempDir()
	part := openState(t, b, dir)
	x := m.files[500]
	x.Name, x.Parent = "second-file", metalog.RootIno
	x.Ver, x.Content = m.version()
	m.add(&metalog.CreateRecord{Inode: x})
	for i := range 40 {
		m.fileIn(metalog.RootIno, fmt.Sprintf("other-%d", i))
	}
	m.commit()
	wantErr(t, replayTo(t, b, 1).Apply(ctx, readSegment(t, b, 2)), metalog.ErrDiverged)
	check(t, part.Apply(ctx, readSegment(t, b, 2)))
	old := rootBytes(t, b)
	for _, o := range []WriteOptions{{}, {DB: part.DB}} {
		_, _, err = Write(ctx, st, o)
		wantErr(t, err, metalog.ErrDiverged)
	}
	if rootBytes(t, b) != old {
		t.Error("ROOT was changed")
	}

	// The local database is not at fault. It stays, and the drive stays in use.
	_, err = part.Checkpoint(ctx, nil)
	a, err := part.Examine(ctx, err)
	wantErr(t, err, ErrBadLog)
	if a != NoCheckpoints {
		t.Errorf("action %v", a)
	}
	first := m.files[500]
	for _, place := range []string{
		fmt.Sprintf("%q in folder %d", first.Name, first.Parent), fmt.Sprintf("%q in folder %d", x.Name, x.Parent),
	} {
		if !strings.Contains(err.Error(), place) {
			t.Errorf("%v: does not name %s", err, place)
		}
	}
	must[nsdb.Entry](t)(part.Lookup(ctx, x.Parent, x.Name))
	check(t, part.Close())
	part = openState(t, b, dir)
	if part.MovedAside() != nil {
		t.Error("the database was given up")
	}
}

// TestBothPlaces: the same if the first inode is named before the second one is
// created, or if both are new.
func TestBothPlaces(t *testing.T) {
	for _, both := range []bool{false, true} {
		b := store.NewMemory()
		m := newMaker(t, b, 20)
		m.file()
		m.commit()
		_, _, err := Write(ctx, Store{b, testSpace}, WriteOptions{})
		check(t, err)
		first := metalog.Place{Parent: 1, Name: "first"}
		x := metalog.Inode{Ino: metalog.NewIno(), Parent: 1, Name: "first", Type: metalog.TypeDir}
		if both {
			m.add(&metalog.CreateRecord{Inode: x})
		} else {
			f := m.files[0]
			x.Ino = f.Ino
			m.add(&metalog.RenameRecord{Ino: f.Ino, At: metalog.Place{Parent: f.Parent, Name: f.Name}, Parent: first.Parent, Name: first.Name})
			m.commit()
		}
		x.Name = "second"
		m.add(&metalog.CreateRecord{Inode: x})
		m.commit()
		_, _, err = Write(ctx, Store{b, testSpace}, WriteOptions{})
		wantErr(t, err, ErrBadLog)
		if !strings.Contains(err.Error(), `"first" in folder 1 `) || !strings.Contains(err.Error(), `"second" in folder 1`) {
			t.Errorf("both new %v: %v", both, err)
		}
	}

	// A number that comes back is not the one to blame for another record.
	b := store.NewMemory()
	m := newMaker(t, b, 20)
	d := m.mkdir(1, "d")
	m.commit()
	_, _, err := Write(ctx, Store{b, testSpace}, WriteOptions{})
	check(t, err)
	at := metalog.Place{Parent: 1, Name: "d"}
	m.add(&metalog.RemoveRecord{Ino: d, At: at},
		&metalog.CreateRecord{Inode: metalog.Inode{Ino: d, Parent: 1, Name: "d", Type: metalog.TypeDir}},
		&metalog.RemoveRecord{Ino: metalog.NewIno(), At: metalog.Place{Parent: 1, Name: "none"}})
	m.commit()
	_, _, err = Write(ctx, Store{b, testSpace}, WriteOptions{})
	wantErr(t, err, ErrBadLog)
	if strings.Contains(err.Error(), "created again") {
		t.Error(err)
	}
}

// TestNumberComesBack: a number may be used again once its inode is gone, also in
// the segments of one checkpoint.
func TestNumberComesBack(t *testing.T) {
	for _, together := range []bool{false, true} {
		b := store.NewMemory()
		m := newMaker(t, b, 20)
		for range 30 {
			m.file()
		}
		m.commit()
		st := Store{b, testSpace}
		_, _, err := Write(ctx, st, WriteOptions{})
		check(t, err)
		x := m.files[10]
		m.add(&metalog.RemoveRecord{Ino: x.Ino, At: metalog.Place{Parent: x.Parent, Name: x.Name}})
		m.commit()
		if !together {
			_, _, err := Write(ctx, st, WriteOptions{})
			check(t, err)
		}
		x.Ver, x.Content = m.version()
		m.add(&metalog.CreateRecord{Inode: x})
		m.commit()
		_, _, err = Write(ctx, st, WriteOptions{})
		check(t, err)
		r := openReader(t, b)
		check(t, r.Verify(ctx))
		if readerDigest(t, r) != replayTo(t, b, 3).Digest() {
			t.Error("the checkpoint differs from the log")
		}
	}
}

// TestFolderComesBack: the same with a folder that had entries, which is made, used
// and removed again.
func TestFolderComesBack(t *testing.T) {
	b := store.NewMemory()
	m := newMaker(t, b, 20)
	d := m.mkdir(1, "d")
	m.fileIn(d, "f")
	m.commit()
	_, _, err := Write(ctx, Store{b, testSpace}, WriteOptions{})
	check(t, err)
	at := metalog.Place{Parent: 1, Name: "d"}
	mk := &metalog.CreateRecord{Inode: metalog.Inode{Ino: d, Parent: 1, Name: "d", Type: metalog.TypeDir}}
	rm := &metalog.RemoveRecord{Ino: d, At: at}
	m.add(&metalog.RemoveRecord{Ino: m.files[0].Ino, At: metalog.Place{Parent: d, Name: "f"}}, rm, mk)
	m.add(rm, mk)
	m.fileIn(d, "g")
	m.commit()
	_, _, err = Write(ctx, Store{b, testSpace}, WriteOptions{})
	check(t, err)
	// Not with a MemState, which counts the entries of such a folder wrong if all of
	// this is in one segment.
	dir := t.TempDir()
	db := must[*nsdb.DB](t)(nsdb.Open(dir))
	defer db.Close()
	check(t, db.Init(ctx, m.pos.LogID))
	for n := range m.pos.Seq {
		check(t, db.Apply(ctx, readSegment(t, b, n+1)))
	}
	if readerDigest(t, openReader(t, b)) != dbDigest(t, db, dir) {
		t.Error("the checkpoint differs from the log")
	}
}

// TestOldListing: a listing that ran beside the request for ROOT is not used later.
func TestOldListing(t *testing.T) {
	w := memWorld(t, 13)
	after := metalog.SegmentKey(testSpace, 1)
	for _, ago := range []time.Duration{0, time.Hour} {
		h := &heat{ctx: ctx, after: after}
		l := &listing{start: time.Now().Add(-ago), done: make(chan struct{})}
		close(l.done)
		h.listing.Store(l)
		x := &warm{Backend: w.b, space: testSpace}
		x.heat.Store(h)
		objs := must[[]store.ObjectInfo](t)(x.ListAfter(ctx, metalog.LogPrefix(testSpace), after, 1000))
		if fresh := len(objs) > 0; fresh != (ago > 0) {
			t.Errorf("%v ago: %d segments", ago, len(objs))
		}
	}
}

// sleeper stops the machine just before one of its requests, when no other is on
// the way, and calls fn meanwhile.
type sleeper struct {
	flaky
	mu    sync.RWMutex
	at    int64
	segs  int // with at 0: right after this many segments were read
	fn    func()
	slept bool
}

func (s *sleeper) install() {
	s.before = func(n int64, op, key string) error {
		if n == s.at {
			s.mu.Lock()
			s.slept = true
			s.fn()
			s.mu.Unlock()
		}
		s.mu.RLock()
		return nil
	}
	s.after = func(_ int64, op, key string) error {
		s.mu.RUnlock()
		if op == "get" && strings.Contains(key, "/log/") {
			s.mu.Lock()
			defer s.mu.Unlock()
			if s.segs--; s.segs == 0 {
				s.slept = true
				s.fn()
			}
		}
		return nil
	}
}

func copyStore(t testing.TB, b store.Backend) *store.Memory {
	t.Helper()
	out := store.NewMemory()
	for _, o := range must[[]store.ObjectInfo](t)(b.List(ctx, "")) {
		body, _, err := newClient(b, testSpace, 0).read(ctx, o.Key, 0, 0)
		check(t, err)
		check(t, out.Put(ctx, o.Key, bytes.NewReader(body), int64(len(body))))
	}
	return out
}

// become makes b a copy of now.
func become(t testing.TB, b *store.Memory, now store.Backend) {
	t.Helper()
	for _, o := range must[[]store.ObjectInfo](t)(b.List(ctx, "")) {
		check(t, b.Delete(ctx, o.Key))
	}
	for _, o := range must[[]store.ObjectInfo](t)(now.List(ctx, "")) {
		body, _, err := newClient(now, testSpace, 0).read(ctx, o.Key, 0, 0)
		check(t, err)
		check(t, b.Put(ctx, o.Key, bytes.NewReader(body), int64(len(body))))
	}
}

// TestSleepDuringMount: a laptop sleeps for days in the middle of a mount, before
// any of its requests. Meanwhile others write a checkpoint, and the segments that
// it was about to read, or has just read, are deleted. What it commits after that
// must be there for all others. Its own clocks stand still, only that of the server
// goes on.
func TestSleepDuringMount(t *testing.T) {
	defer func(n int64) { hotBytes = n }(hotBytes)
	hotBytes = 100 // so that pages are read after the segments
	w := newWorld(t, 1, metalog.NewMemState())
	w.run(20)
	early := copyStore(t, w.b) // for a local state that is a bit older than the checkpoint
	w.run(10)
	writeCheckpoint(t, w)
	w.run(3)
	awake := copyStore(t, w.b)
	w.run(30)
	writeCheckpoint(t, w)
	truncate(t, w.b)
	w.run(5)
	asleep := copyStore(t, w.b)
	ck := loadRoot(t, awake).Checkpoint.Seq
	segs := len(must[[]store.ObjectInfo](t)(awake.ListAfter(ctx, metalog.LogPrefix(testSpace), metalog.SegmentKey(testSpace, ck), 1000)))
	tried := 0
	for i, old := range []bool{false, true} {
		// The first time it sleeps when all segments are there and only ROOT is left.
		// What was read before must not count as new then.
		for n := int64(0); ; n += int64(size(4, 13)) {
			if n == int64(size(4, 13)) {
				n = int64(1 + i)
			}
			b := copyStore(t, awake)
			dir := t.TempDir()
			if old {
				s := openState(t, early, dir)
				catchUp(t, s, early)
				check(t, s.Close())
			}
			sl := &sleeper{at: n, fn: func() {
				b.SetClock(func() time.Time { return time.Now().Add(10 * 24 * time.Hour) })
				become(t, b, asleep)
			}}
			sl.Backend = b
			if n == 0 {
				sl.segs = segs
			}
			sl.install()
			s, l, err := Mount(ctx, Config{Store: Store{sl, testSpace}, Dir: dir, Host: "laptop"})
			sl.mu.Lock()
			slept := sl.slept
			sl.mu.Unlock()
			if err != nil {
				t.Fatalf("asleep at request %d: %v", n, err)
			}
			if slept {
				_, err = l.Commit(ctx, metalog.Request{ID: metalog.TxnID{Stream: metalog.NewID(), N: 1}, Ops: []metalog.Op{
					&metalog.Create{Inode: metalog.Inode{Ino: metalog.NewIno(), Parent: 1, Name: "precious", Type: metalog.TypeDir}},
				}})
				check(t, err)
				o := openState(t, b, t.TempDir())
				catchUp(t, o, b)
				if _, err := o.Lookup(ctx, 1, "precious"); err != nil {
					t.Errorf("asleep at request %d: the commit was acknowledged, but others say %v", n, err)
				}
				check(t, o.Close())
			}
			check(t, l.Close(ctx))
			check(t, s.Close())
			if !slept {
				break
			}
			tried++
		}
	}
	if t.Logf("asleep at %d requests", tried); tried < 3 {
		t.Error("too few")
	}
}

// TestSleepDuringWrite: the same for a writer. Another one was faster, that is all.
func TestSleepDuringWrite(t *testing.T) {
	tiny(t)
	w := memWorld(t, 12)
	var once sync.Once
	_, _, err := Write(ctx, Store{&flaky{Backend: w.b, before: func(_ int64, op, key string) error {
		if strings.Contains(key, "/log/") && op == "get" {
			once.Do(func() {
				writeCheckpoint(t, w)
				truncate(t, w.b)
			})
		}
		return nil
	}}, testSpace}, WriteOptions{})
	wantErr(t, err, ErrSuperseded)
	if Recovery(err) != Retry {
		t.Error("nothing is wrong")
	}
}

// TestFloorOnly: the machine sleeps while Open brings a state that is a bit older
// than the checkpoint up to it, and only the floor of ROOT changes.
func TestFloorOnly(t *testing.T) {
	w := newWorld(t, 1, metalog.NewMemState())
	w.run(20)
	early := copyStore(t, w.b)
	w.run(10)
	writeCheckpoint(t, w)
	awake := copyStore(t, w.b)
	truncate(t, w.b)
	for n := int64(1); ; n += int64(size(2, 5)) {
		b := copyStore(t, awake)
		dir := t.TempDir()
		s := openState(t, early, dir)
		catchUp(t, s, early)
		check(t, s.Close())
		sl := &sleeper{at: n, fn: func() {
			b.SetClock(func() time.Time { return time.Now().Add(10 * 24 * time.Hour) })
			become(t, b, w.b)
		}}
		sl.Backend = b
		sl.install()
		s, err := Open(ctx, Config{Store: Store{sl, testSpace}, Dir: dir})
		if err != nil {
			t.Fatalf("asleep at request %d: %v", n, err)
		}
		check(t, s.Close())
		if !sl.slept {
			if n < 4 {
				t.Error("too few requests")
			}
			return
		}
	}
}

// TestNewSpaceWhileWriting: the space is deleted and made again before the first
// checkpoint is published. Neither has one then, but the logs differ.
func TestNewSpaceWhileWriting(t *testing.T) {
	w := newWorld(t, 5, metalog.NewMemState())
	w.run(20)
	other := newWorld(t, 6, metalog.NewMemState())
	other.run(5)
	s := openState(t, w.b, t.TempDir())
	catchUp(t, s, w.b)
	s.st.Backend = &flaky{Backend: w.b, before: func(_ int64, op, _ string) error {
		if op == "cas" && loadRoot(t, w.b).LogID != loadRoot(t, other.b).LogID {
			become(t, w.b, other.b)
		}
		return nil
	}}
	_, err := s.Checkpoint(ctx, nil)
	wantErr(t, err, ErrSuperseded)
	if loadRoot(t, w.b).Checkpoint != nil {
		t.Error("the new space has a checkpoint of the old one")
	}
	if Recovery(err) != Rebuild { // for the new log
		t.Errorf("action %v: %v", Recovery(err), err)
	}
}

// flipSegments damages the first times reads of each segment.
type flipSegments struct {
	store.Backend
	times int
	mu    sync.Mutex
	seen  map[string]int
}

func (f *flipSegments) GetWithInfo(ctx context.Context, key string, off, n int64) (io.ReadCloser, store.ObjectInfo, error) {
	rc, info, err := f.Backend.GetWithInfo(ctx, key, off, n)
	f.mu.Lock()
	defer f.mu.Unlock()
	if err != nil || !strings.Contains(key, "/log/") || f.seen[key] == f.times {
		return rc, info, err
	}
	f.seen[key]++
	d, err := io.ReadAll(rc)
	d = bytes.Clone(d)
	d[len(d)/2] ^= 1
	return io.NopCloser(bytes.NewReader(d)), info, err
}

// TestBadSegmentRead: a segment that was damaged on the way is read again before
// anybody says Stop.
func TestBadSegmentRead(t *testing.T) {
	w := memWorld(t, 3)
	dir := t.TempDir()
	for _, times := range []int{1, 100} {
		flip := func() Store {
			return Store{&flipSegments{Backend: w.b, times: times, seen: map[string]int{}}, testSpace}
		}
		s, l, err := Mount(ctx, Config{Store: flip(), Dir: dir, Host: "h"})
		if err == nil {
			check(t, l.Close(ctx))
			check(t, s.Close())
		}
		at := rootBytes(t, w.b)
		_, _, werr := Write(ctx, flip(), WriteOptions{})
		check(t, w.b.Put(ctx, metalog.RootKey(testSpace), strings.NewReader(at), int64(len(at))))
		if times == 1 {
			check(t, err)
			check(t, werr)
			dir = t.TempDir()
			continue
		}
		wantErr(t, err, metalog.ErrCorrupt)
		wantErr(t, werr, metalog.ErrCorrupt)
		if Recovery(err) != Stop || Recovery(werr) != NoCheckpoints {
			t.Error("the log is damaged")
		}
	}
}

// unknownCAS takes away the answer to the swap of ROOT, which has landed, or not,
// or does so later.
type unknownCAS struct {
	store.Backend
	mode   string
	cancel context.CancelFunc
	late   func() error
}

func (u *unknownCAS) PutIfMatch(_ context.Context, key string, body []byte, etag string) (string, error) {
	switch u.mode {
	case "landed":
		if _, err := u.Backend.PutIfMatch(ctx, key, body, etag); err != nil {
			return "", err
		}
	case "late":
		body := bytes.Clone(body)
		u.late = func() error { _, err := u.Backend.PutIfMatch(ctx, key, body, etag); return err }
	}
	u.cancel()
	return "", fmt.Errorf("%w: %w", store.ErrAmbiguousWrite, errNet)
}

func TestOutcomeUnknown(t *testing.T) {
	tiny(t)
	w := memWorld(t, 1)
	for range *worlds {
		for _, mode := range []string{"landed", "lost", "late", "late after another"} {
			w.run(10)
			c, cancel := context.WithCancel(ctx)
			u := &unknownCAS{Backend: w.b, mode: strings.Split(mode, " ")[0], cancel: cancel}
			before := *loadRoot(t, w.b).Checkpoint
			_, _, err := Write(c, Store{u, testSpace}, WriteOptions{})
			wantErr(t, err, metalog.ErrOutcomeUnknown)
			switch mode {
			case "late after another":
				w.run(10)
				writeCheckpoint(t, w)
				if err := u.late(); !store.IsPreconditionFailed(err) {
					t.Fatalf("late swap: %v", err)
				}
			case "late":
				check(t, u.late())
			}
			if now := *loadRoot(t, w.b).Checkpoint; (now == before) != (mode == "lost") {
				t.Fatalf("%s: wrong checkpoint", mode)
			}
			checkCheckpoint(t, w)
			w.run(10)
			writeCheckpoint(t, w)
			checkCheckpoint(t, w)
		}
	}
}

// TestDroppedPacks: a pack leaves the list of dropped ones when it is gone, and
// not before, however old it is.
func TestDroppedPacks(t *testing.T) {
	b := scaletest.Wrap(store.NewMemory())
	m := newMaker(t, b, 20)
	for range 200 {
		m.file()
	}
	m.commit()
	st := Store{b, testSpace}
	step := func() *Reader {
		t.Helper()
		_, _, err := Write(ctx, st, WriteOptions{})
		check(t, err)
		m.write(&m.files[m.r.IntN(len(m.files))])
		m.commit()
		return openReader(t, b)
	}
	var r *Reader
	for range 41 {
		r = step()
	}
	list := r.top.dropped
	if len(list) < 30 {
		t.Fatalf("%d dropped", len(list))
	}
	stay := list[3].ID
	for i, p := range list[:20] {
		if i != 3 {
			check(t, b.Delete(ctx, pack.Key(testSpace, p.ID)))
		}
	}
	r = step() // finds the first 8, and stops as one of them is there
	if got := r.top.dropped; got[0].ID != stay || got[1].ID != list[8].ID {
		t.Errorf("list starts with %v", got[:2])
	}
	check(t, b.Delete(ctx, pack.Key(testSpace, stay)))
	r = step()
	if got := r.top.dropped; got[0].ID != list[20].ID {
		t.Errorf("list starts with %v, want %v", got[0], list[20])
	}
	// The store does not answer: nothing is forgotten.
	b.Inject(&scaletest.Fault{Op: scaletest.OpStat})
	n := len(r.top.dropped)
	check(t, b.Delete(ctx, pack.Key(testSpace, r.top.dropped[0].ID)))
	if r = step(); len(r.top.dropped) < n {
		t.Error("the list got shorter")
	}
	b.ClearFaults()
	// All are gone.
	for _, p := range r.top.dropped {
		check(t, b.Delete(ctx, pack.Key(testSpace, p.ID)))
	}
	if r = step(); len(r.top.dropped) > 4 {
		t.Errorf("%d are left", len(r.top.dropped))
	}
	check(t, r.Verify(ctx))
}

// TestShortSessions: the age of a checkpoint counts, not that of the process.
func TestShortSessions(t *testing.T) {
	w := memWorld(t, 5)
	made := time.UnixMilli(openReader(t, w.b).top.created)
	time.Sleep(5 * time.Millisecond)
	s := openState(t, w.b, t.TempDir())
	if got := s.Status(); !got.CheckpointAt.Equal(made) || got.Files != openReader(t, w.b).Files() {
		t.Errorf("status is %+v, the checkpoint was made at %v", got, made)
	}
	now := made
	for n := uint64(1); ; n++ { // sessions of eight minutes with 96 commits
		now = now.Add(5 * time.Second)
		if due, _ := DefaultPolicy.Due(Status{Position: 10 + n, Checkpoint: 10, CheckpointAt: made, LastCommit: now}, now, true); due {
			break
		}
		if n > 400 {
			t.Fatal("never due")
		}
	}
}

// TestForgedStates: machines that have loaded a part take a log that a full state
// takes, whatever they load meanwhile, and all end with the same state. So does a
// chain of checkpoints.
func TestForgedStates(t *testing.T) {
	tiny(t)
	defer func(n int64) { lookAhead, directFactor = true, n }(directFactor)
	var good, cks, advanced, reopened int
	for seed := range uint64(*worlds * size(2, 1)) {
		lookAhead = seed%2 == 0
		if directBytes, directFactor = 1500, 8; seed%4 < 2 {
			directBytes, directFactor = 0, 0
		}
		r := rand.New(rand.NewPCG(seed, 99))
		f := &forger{t: t, r: r, inos: []uint64{1}, next: metalog.NewIno(), packs: []pack.ID{pack.NewID()}}
		for range 3 {
			f.streams, f.n = append(f.streams, metalog.NewID()), append(f.n, r.Uint64N(3)*100)
		}
		b := store.NewMemory()
		root := must[*metalog.StoredRoot](t)(metalog.CreateRoot(ctx, b, testSpace))
		m := metalog.NewMemState()
		check(t, m.Init(ctx, root.LogID))
		step := func(n int) {
			for n > 0 {
				body, err := f.segment(m).Encode()
				if err != nil {
					continue
				}
				s := must[*metalog.Segment](t)(metalog.DecodeSegment(body, segmentSeq(t, m)))
				next := m.Clone()
				if next.Apply(ctx, s) != nil {
					continue
				}
				check(t, b.Put(ctx, metalog.SegmentKey(testSpace, s.Seq), bytes.NewReader(body), int64(len(body))))
				m = next
				good++
				n--
			}
		}
		step(40)
		_, _, err := Write(ctx, Store{b, testSpace}, WriteOptions{})
		check(t, err)
		type mach struct {
			s   *State
			dir string
		}
		var ms []*mach
		for range 3 {
			d := t.TempDir()
			ms = append(ms, &mach{openState(t, b, d), d})
		}
		apply := func(x *mach) {
			pos := must[metalog.Position](t)(x.s.Position(ctx))
			for n := pos.Seq + 1; n < segmentSeq(t, m); n++ {
				if err := x.s.Apply(ctx, readSegment(t, b, n)); err != nil {
					t.Fatalf("seed %d: segment %d refused: %v", seed, n, err)
				}
			}
		}
		for range 12 {
			step(1 + r.IntN(25))
			for _, x := range ms {
				if r.IntN(3) == 0 {
					continue // stays behind
				}
				var wg sync.WaitGroup
				for range 2 {
					q := rand.New(rand.NewPCG(r.Uint64(), 1))
					wg.Go(func() {
						for range 1 + q.IntN(12) {
							ino := f.inos[q.IntN(len(f.inos))]
							var err error
							switch q.IntN(4) {
							case 0:
								_, err = x.s.ReadDir(ctx, ino, "", 1000)
							case 1:
								_, err = x.s.Stat(ctx, ino)
							case 2:
								_, err = x.s.Lookup(ctx, ino, string(rune('a'+q.IntN(12))))
							default:
								_, err = x.s.Inode(ctx, ino)
							}
							if errors.Is(err, nsdb.ErrDamaged) || errors.Is(err, metalog.ErrDiverged) || errors.Is(err, ErrCorrupt) {
								t.Errorf("seed %d: load: %v", seed, err)
							}
						}
					})
				}
				apply(x)
				wg.Wait()
				if r.IntN(3) == 0 && must[bool](t)(x.s.Advance(ctx)) {
					advanced++
				}
				if r.IntN(5) == 0 {
					check(t, x.s.Close())
					x.s = openState(t, b, x.dir)
					reopened++
				}
			}
			if r.IntN(2) == 0 {
				o := WriteOptions{}
				if x := ms[r.IntN(len(ms))]; r.IntN(2) == 0 {
					o.DB = x.s.DB
				}
				if _, _, err := Write(ctx, Store{b, testSpace}, o); err == nil {
					cks++
					x := openReader(t, b)
					check(t, x.Verify(ctx))
					if readerDigest(t, x) != replayTo(t, b, x.at.Seq).Digest() {
						t.Fatalf("seed %d: checkpoint differs", seed)
					}
				} else if !errors.Is(err, ErrNothingNew) {
					t.Fatalf("seed %d: %v", seed, err)
				}
			}
		}
		for i, x := range ms {
			apply(x)
			loadSome(t, r, x.s, -1)
			check(t, x.s.Check(ctx))
			if dbDigest(t, x.s.DB, x.dir) != m.Digest() {
				t.Fatalf("seed %d machine %d differs", seed, i)
			}
			check(t, x.s.Close())
		}
	}
	t.Logf("%d segments, %d checkpoints, %d advanced, %d reopened", good, cks, advanced, reopened)
}

// TestCycleUnloaded: a folder is moved into itself. A machine that has not loaded
// it takes the segment, but no checkpoint does.
func TestCycleUnloaded(t *testing.T) {
	b := store.NewMemory()
	m := newMaker(t, b, 20)
	a := m.mkdir(1, "a")
	c := m.mkdir(a, "c")
	m.fileIn(c, "f")
	m.commit()
	_, _, err := Write(ctx, Store{b, testSpace}, WriteOptions{})
	check(t, err)
	s := openState(t, b, t.TempDir())
	m.add(&metalog.RenameRecord{Ino: a, At: metalog.Place{Parent: 1, Name: "a"}, Parent: c, Name: "x"})
	m.commit()
	check(t, s.Apply(ctx, readSegment(t, b, 2)))
	_, err = s.Checkpoint(ctx, nil)
	wantErr(t, err, metalog.ErrDiverged)
	if loadRoot(t, b).Checkpoint.Seq != 1 {
		t.Error("published")
	}
}

// TestDamagedRows: Write does not run the full Check. Whatever rows of the local
// database are damaged, it publishes what the log says or nothing.
func TestDamagedRows(t *testing.T) {
	tiny(t)
	w := memWorld(t, 1)
	good := t.TempDir()
	s := openState(t, w.b, good)
	catchUp(t, s, w.b)
	loadSome(t, w.r, s, -1)
	check(t, s.Close())
	old := rootBytes(t, w.b)
	var refused, published int
	for i := range size(15, 5) * *worlds {
		dir := t.TempDir()
		check(t, os.CopyFS(dir, os.DirFS(good)))
		q := must[*sql.DB](t)(sql.Open("sqlite", "file:"+filepath.Join(dir, "live", "ns.db")))
		_, err := q.Exec([]string{
			"DELETE FROM entries WHERE ino IN (SELECT ino FROM entries WHERE ino > 1 ORDER BY random() LIMIT 3)",
			"UPDATE entries SET v = zeroblob(length(v)) WHERE ino IN (SELECT ino FROM entries WHERE ino > 1 ORDER BY random() LIMIT 2)",
			"DELETE FROM packs WHERE n IN (SELECT n FROM packs ORDER BY random() LIMIT 1)",
			"UPDATE dirs SET state = 1 - state WHERE ino IN (SELECT ino FROM dirs ORDER BY random() LIMIT 1)",
			"DELETE FROM contents WHERE ino IN (SELECT ino FROM contents ORDER BY random() LIMIT 1)",
		}[i%5])
		check(t, err)
		check(t, q.Close())
		s := openState(t, w.b, dir)
		if _, _, err := Write(ctx, Store{w.b, testSpace}, WriteOptions{DB: s.DB}); err != nil {
			refused++
			if Recovery(err) != Rebuild || rootBytes(t, w.b) != old {
				t.Errorf("damage %d: %v", i%5, err)
			}
		} else {
			published++
			checkCheckpoint(t, w)
			check(t, w.b.Put(ctx, metalog.RootKey(testSpace), strings.NewReader(old), int64(len(old))))
		}
		check(t, s.Close())
	}
	t.Logf("%d refused, %d published, all of them right", refused, published)
}

// TestStaleAdvance: two calls overlap, and the one with the older ROOT comes last,
// or while the other one is reading.
func TestStaleAdvance(t *testing.T) {
	w := memWorld(t, 3)
	f := &flaky{Backend: w.b}
	s := openState(t, f, t.TempDir())
	first := loadRoot(t, w.b)
	w.run(20)
	writeCheckpoint(t, w)
	second := loadRoot(t, w.b)
	w.run(20)
	writeCheckpoint(t, w)
	third := loadRoot(t, w.b)
	catchUp(t, s, w.b)
	var done atomic.Bool
	f.before = func(_ int64, _, key string) error {
		if strings.Contains(key, "/packs/") && !done.Swap(true) { // the call for the second is about to read it
			if !must[bool](t)(s.advance(ctx, third)) {
				t.Error("not advanced")
			}
		}
		return nil
	}
	for _, root := range []*metalog.StoredRoot{second, first, second, third} {
		if ok, err := s.advance(ctx, root); err != nil || !ok {
			t.Errorf("%v, %v", ok, err)
		}
		if got := s.source().at; got != *third.Checkpoint {
			t.Errorf("at checkpoint %d", got.Seq)
		}
	}
}

// TestReloadBack: Reload does not take a local state back to an older checkpoint.
func TestReloadBack(t *testing.T) {
	w := memWorld(t, 4)
	s := openState(t, w.b, t.TempDir())
	catchUp(t, s, w.b)
	pos := must[metalog.Position](t)(s.Position(ctx))
	if err := s.Reload(ctx); err == nil {
		t.Error("reloaded")
	}
	if got := must[metalog.Position](t)(s.Position(ctx)); got != pos {
		t.Errorf("at %+v, was at %+v", got, pos)
	}
}

// TestKeysOfAPage: a small page cannot take up much memory.
func TestKeysOfAPage(t *testing.T) {
	page := func(n int) []byte {
		b := binary.AppendUvarint(appendHeader(nil, kindLeaf, tEntries, 0), uint64(n))
		before := ""
		for i := range n {
			k := string(make([]byte, 509)) + string([]byte{byte(i >> 16), byte(i >> 8), byte(i)})
			b = append(appendKey(b, before, k), 1, 'x')
			before = k
		}
		return b
	}
	rows, err := decodeLeaf(page(MaxKeys/512), tEntries, 0)
	check(t, err)
	if len(rows) != MaxKeys/512 {
		t.Errorf("%d rows", len(rows))
	}
	_, err = decodeLeaf(page(MaxKeys/512+1), tEntries, 0)
	wantErr(t, err, ErrCorrupt)
	// What a writer makes is far from that.
	if mapLeaves*MaxKey > MaxKeys/2 || leafTarget > MaxKeys/8 {
		t.Error("a writer comes close to the limit")
	}
}

func TestTooLong(t *testing.T) {
	const max = 6 * time.Hour
	for _, c := range []struct {
		name       string
		mono, wall time.Duration
		want       bool
	}{
		{"soon", time.Minute, time.Minute, false},
		{"just in time", max, max, false},
		{"too long", max + 1, max + 1, true},
		{"asleep", time.Minute, max + 1, true},
		{"the clock was set back while it took long", max + 1, time.Minute, true},
		{"the clock was corrected a little", time.Minute, -time.Second, false},
		{"the clock was set back", time.Minute, -time.Hour, true},
	} {
		if got := tooLong(c.mono, c.wall, max); got != c.want {
			t.Errorf("%s: %v", c.name, got)
		}
	}
	if longerThan(time.Now().Add(-time.Second), time.Minute) || !longerThan(time.Now().Add(-time.Hour), time.Minute) {
		t.Error("longerThan")
	}
}

// slowPut takes its time for each Put.
type slowPut struct {
	store.Backend
	takes time.Duration
	tries int
}

func (s *slowPut) Put(ctx context.Context, key string, r io.Reader, size int64) error {
	s.tries++
	select {
	case <-time.After(s.takes):
		return s.Backend.Put(ctx, key, r, size)
	case <-ctx.Done():
		return ctx.Err()
	}
}

// TestSlowUplink: a pack gets as much time as it needs, but not all time.
func TestSlowUplink(t *testing.T) {
	defer func(a time.Duration, b int64) { tryTime, slowest = a, b }(tryTime, slowest)
	b := must[*pack.Builder](t)(pack.NewBuilder(pack.KindMeta))
	must[pack.Ref](t)(b.Add(make([]byte, 10_000)))
	body := must[[]byte](t)(b.Seal())
	tryTime, slowest = 20*time.Millisecond, 10_000 // a bit more than a second for this one
	s := &slowPut{Backend: store.NewMemory(), takes: 200 * time.Millisecond}
	check(t, newClient(s, testSpace, 0).put(ctx, b.ID(), body))
	if s.tries != 1 {
		t.Errorf("%d attempts", s.tries)
	}
	slowest = 1 << 30
	s.tries = 0
	wantErr(t, newClient(s, testSpace, 0).put(ctx, b.ID(), body), context.DeadlineExceeded)
	if s.tries != attempts {
		t.Errorf("%d attempts", s.tries)
	}
}

// TestNoViewOnTheNetwork: no request is made while a View of the DB is open, also
// if segments arrive while the writer is at it, unless they never stop.
func TestNoViewOnTheNetwork(t *testing.T) {
	tiny(t)
	for _, busy := range []int{0, 3, 1000}[size(0, 1):] {
		w := memWorld(t, 9)
		s := openState(t, w.b, t.TempDir())
		catchUp(t, s, w.b)
		w.run(40)
		var next uint64
		inView, compared := 0, 0
		var mu sync.Mutex
		f := &flaky{Backend: w.b, before: func(int64, string, string) error {
			mu.Lock()
			defer mu.Unlock()
			if s.DB.Stats().LongestRead > 0 {
				inView++
			}
			return nil
		}}
		_, _, err := Write(ctx, Store{f, testSpace}, WriteOptions{DB: s.DB, step: func(at string) error {
			if at != "compare" {
				return nil
			}
			if compared++; compared <= busy && compared < 20 {
				next = must[metalog.Position](t)(s.Position(ctx)).Seq + 1
				check(t, s.Apply(ctx, readSegment(t, w.b, next)))
			}
			return nil
		}})
		check(t, err)
		if (inView > 0) != (busy == 1000) || compared != min(busy+1, agreeAttempts) {
			t.Errorf("busy %d: %d requests in a View, compared %d times", busy, inView, compared)
		}
		if at := loadRoot(t, w.b).Checkpoint.Seq; at != must[metalog.Position](t)(s.Position(ctx)).Seq {
			t.Errorf("checkpoint %d", at)
		}
		checkCheckpoint(t, w)
	}
}

// viewBlock answers no request while a View is open.
type viewBlock struct {
	store.Backend
	db *nsdb.DB
}

func (v *viewBlock) GetWithInfo(ctx context.Context, key string, off, n int64) (io.ReadCloser, store.ObjectInfo, error) {
	if v.db.Stats().LongestRead > 0 {
		<-ctx.Done()
		return nil, store.ObjectInfo{}, ctx.Err()
	}
	return v.Backend.GetWithInfo(ctx, key, off, n)
}

// TestViewTime: if the network hangs while a View is open, Write gives up.
func TestViewTime(t *testing.T) {
	defer func(d time.Duration) { viewTime = d }(viewTime)
	viewTime = 50 * time.Millisecond
	w := memWorld(t, 9)
	s := openState(t, w.b, t.TempDir())
	catchUp(t, s, w.b)
	w.run(40)
	long, cancel := context.WithTimeout(ctx, 20*time.Second)
	defer cancel()
	_, _, err := Write(long, Store{&viewBlock{w.b, s.DB}, testSpace}, WriteOptions{DB: s.DB, step: func(at string) error {
		if at == "compare" { // it is never fast enough
			check(t, s.Apply(ctx, readSegment(t, w.b, must[metalog.Position](t)(s.Position(ctx)).Seq+1)))
		}
		return nil
	}})
	wantErr(t, err, context.DeadlineExceeded)
	if long.Err() != nil || Recovery(err) != Retry {
		t.Errorf("%v, action %v", long.Err(), Recovery(err))
	}
}

// TestFullCheck: a State runs the Check of its database before the first
// checkpoint and then once a day, and before it is given up.
func TestFullCheck(t *testing.T) {
	w := memWorld(t, 10)
	dir := t.TempDir()
	s := openState(t, w.b, dir)
	catchUp(t, s, w.b)
	_, err := s.Checkpoint(ctx, nil)
	check(t, err)
	first := s.checked
	if first.IsZero() {
		t.Fatal("not checked")
	}
	for _, ago := range []time.Duration{0, checkEvery + time.Hour} {
		w.run(10)
		catchUp(t, s, w.b)
		s.checked = first.Add(-ago)
		was := s.checked
		_, err = s.Checkpoint(ctx, nil)
		check(t, err)
		if again := s.checked != was; again != (ago > 0) {
			t.Errorf("checked %v after the last time: %v", ago, again)
		}
	}

	for _, e := range []error{errNet, metalog.ErrNeedCheckpoint, metalog.ErrCorrupt, metalog.ErrForked} {
		was := s.checked
		if a, err := s.Examine(ctx, e); a != Recovery(e) || !errors.Is(err, e) || s.checked != was {
			t.Errorf("%v: %v, %v", e, a, err)
		}
	}
	off, cancel := context.WithCancel(ctx)
	cancel()
	if a, _ := s.Examine(off, ErrMismatch); a != Retry {
		t.Errorf("%v without a check", a)
	}
	must[nsdb.Entry](t)(s.Stat(ctx, 1)) // it was not condemned
	if a, err := s.Examine(ctx, ErrMismatch); a != Rebuild || !errors.Is(err, ErrMismatch) || errors.Is(err, nsdb.ErrDamaged) {
		t.Errorf("%v, %v", a, err)
	}
	check(t, s.Close())
	s = openState(t, w.b, dir)
	if s.MovedAside() == nil {
		t.Error("it was not condemned")
	}
}

// TestSecondLines: checks behind other checks, which no test can reach from the
// outside.
func TestSecondLines(t *testing.T) {
	tiny(t)
	w := memWorld(t, 11)
	r := openReader(t, w.b)
	root := loadRoot(t, w.b)

	// The index names the place of another inode.
	var es []*entry
	check(t, r.c.each(ctx, r.tables[tEntries], "", "", window, func(rows []row) (err error) {
		es, err = decodeEntries(rows)
		return err
	}))
	_, err := r.inodes(ctx, map[uint64]metalog.Place{es[0].Ino: es[1].place()})
	wantErr(t, err, ErrCorrupt)

	// A leaf has a key of the next one.
	tab := &table{id: tInos}
	page := encodeLeaf(tInos, runBase, []row{{"a", []byte("1")}, {"c", []byte("1")}})
	tab.runs[runBase] = []*leaf{{first: "a", rows: 2, data: page}, {first: "b", rows: 1}}
	_, err = tab.decode(runBase, tab.runs[runBase][0], page)
	wantErr(t, err, ErrCorrupt)

	// The number of rows is wrong after a change.
	tab = &table{id: tInos, rows: 2}
	wantErr(t, r.c.apply(ctx, tab, []row{{"a", []byte("1")}}), ErrMismatch)

	// Two inodes have one name.
	f := must[*fold](t)(newFold(ctx, r.c, r, root.LogID))
	for _, ino := range []uint64{5, 6} {
		f.nodes[ino] = &node{now: &entry{Inode: metalog.Inode{Ino: ino, Parent: 1, Name: "same", Type: metalog.TypeDir}}}
	}
	if err := f.flush(ctx); !errors.Is(err, ErrMismatch) || !strings.Contains(err.Error(), "two inodes") {
		t.Errorf("two inodes with one name: %v", err)
	}

	// An object is shorter than it should be.
	_, _, err = r.c.read(ctx, pack.Key(testSpace, r.at.Root.Pack), 0, r.packSize+1)
	wantErr(t, err, ErrCorrupt)

	// What was stored is not what the writer has in mind.
	old := rootBytes(t, w.b)
	for name, change := range map[string]func(*table){
		"rows":   func(t *table) { t.rows++ },
		"digest": func(t *table) { t.sum.add(sum{1}) },
		"leaf":   func(t *table) { c := *t.runs[0][0]; c.rows++; t.runs[0][0] = &c },
	} {
		wr := &writer{c: newClient(w.b, testSpace, 0), start: time.Now(), stats: &Stats{}}
		wr.o.step = func(at string) error {
			if at == "pages stored" {
				change(wr.f.tables[tInos])
			}
			return nil
		}
		if _, err := wr.run(ctx); !errors.Is(err, ErrCorrupt) || rootBytes(t, w.b) != old {
			t.Errorf("%s: %v", name, err)
		}
	}
}
