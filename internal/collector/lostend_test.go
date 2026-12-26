package collector

import (
	"bytes"
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/tejaswankalluri/open-spacefs/internal/checkpoint"
	"github.com/tejaswankalluri/open-spacefs/internal/metalog"
	"github.com/tejaswankalluri/open-spacefs/internal/pack"
)

// lostEnd is a world whose log ends with a pack that is retiring. lose takes that end
// away.
type lostEnd struct {
	*world
	m    *machine
	o    Options
	file metalog.Inode // that has used the pack
	id   pack.ID
	told []News
}

func newLostEnd(t *testing.T, seed uint64) *lostEnd {
	w := newWorld(t, seed, 1)
	x := &lostEnd{world: w, m: w.machines[0]}
	i, ids := x.m.file("a", 1)
	x.m.file("keep", 1)
	x.m.remove(i)
	w.write()
	must[metalog.Result](t)(x.m.commit(&metalog.SetPackState{Pack: ids[0], State: metalog.PackRetiring}))
	x.file, x.id = i, ids[0]
	x.o = x.m.options(w.b)
	x.o.News = func(n News) { x.told = append(x.told, n) }
	return x
}

func (x *lostEnd) lose() {
	x.t.Helper()
	check(x.t, x.b.Delete(ctx, metalog.SegmentKey(testSpace, uint64(len(x.h.segs)))))
	x.h = newHistory()
	x.m.open()
	x.o.Log = x.m.log
}

// again uses the pack once more, and removes the file again.
func (x *lostEnd) again(between func()) {
	x.t.Helper()
	i := x.file
	i.Ino, i.Name, i.Ver = metalog.NewIno(), "again", metalog.NewVersion()
	x.m.create(i)
	between()
	x.m.remove(i)
	must[metalog.Result](x.t)(x.m.commit(&metalog.SetPackState{Pack: x.id, State: metalog.PackRetiring}))
}

// TestPastTheLostEnd: the checkpoint is after the end that got lost, and the drive has
// made its state again in the same folder. The waits must not go on.
func TestPastTheLostEnd(t *testing.T) {
	// The checkpoint is right after the end that got lost.
	x := newLostEnd(t, 59)
	run(t, open(t, x.o), Order{})
	x.lose()
	must[metalog.Result](t)(x.m.commit(&metalog.SetPackState{Pack: x.id, State: metalog.PackRetiring}))
	dir := metalog.Inode{Ino: metalog.NewIno(), Parent: metalog.RootIno, Name: "d", Type: metalog.TypeDir}
	x.m.create(dir)
	x.write()
	run(t, open(t, x.o), Order{})
	if len(x.told) != 1 {
		t.Errorf("right after the end: told %v", x.told)
	}

	for _, lose := range []bool{false, true} {
		x := newLostEnd(t, 60)
		run(t, open(t, x.o), Order{})
		if lose {
			x.lose()
			x.ahead += 14 * day
			must[metalog.Result](t)(x.m.commit(&metalog.SetPackState{Pack: x.id, State: metalog.PackRetiring}))
		} else {
			x.ahead += 14 * day
		}
		x.m.file("more", 2)
		x.write()
		x.ahead += day
		p := run(t, open(t, x.o), Order{}).Plan.of(x.id)
		if lose != (p.next == Keep) || lose != (len(x.told) == 1) {
			t.Errorf("lost %v: %+v, told %v", lose, p, x.told)
		}
	}
}

// TestTruncatedPastTheEnd is the same with a real checkpoint.State, and the segments
// before the checkpoint are deleted by then. So nobody can say whether the end is
// still the same.
func TestTruncatedPastTheEnd(t *testing.T) {
	x := newLostEnd(t, 61)
	dir := t.TempDir()
	mount := func() (log *metalog.Log, stop func()) {
		s := must[*checkpoint.State](t)(checkpoint.Open(ctx, checkpoint.Config{Store: x.store(), Dir: dir, Host: "h"}))
		l := must[*metalog.Log](t)(metalog.Open(ctx, metalog.Config{Backend: x.b, Space: testSpace, Host: "h", State: s}))
		check(t, l.CatchUp(ctx))
		return l, func() { check(t, errors.Join(l.Close(ctx), s.Close())) }
	}
	log, stop := mount()
	x.o.Log = log
	expect(t, "day 0", run(t, open(t, x.o), Order{}).Plan.of(x.id), Dead, Keep)
	stop()

	x.lose()
	x.again(func() { x.ahead += 13 * day })
	x.write()
	root := x.storedRoot()
	must[*metalog.StoredRoot](t)(metalog.UpdateRoot(ctx, x.b, testSpace, root, func(r *metalog.Root) error {
		r.LogFloor, r.LogFloorAt = root.Checkpoint.Seq, root.At.UnixMilli()
		return nil
	}))
	for n := uint64(1); n < root.Checkpoint.Seq; n++ {
		check(t, x.b.Delete(ctx, metalog.SegmentKey(testSpace, n)))
	}
	x.ahead += 2 * day
	x.o.Log, stop = mount()
	defer stop()
	expect(t, "dead for two days", run(t, open(t, x.o), Order{}).Plan.of(x.id), Dead, Keep)
}

// TestNoFalseAlarm: a pack was dead in the end that got lost, and in use after that.
func TestNoFalseAlarm(t *testing.T) {
	x := newLostEnd(t, 62)
	run(t, open(t, x.o), Order{})
	x.lose()
	x.again(func() { x.m.file("more", 1); x.write() })
	x.ahead += 2 * day
	run(t, open(t, x.o), Order{})
	if _, up := alarmIn(x.storedRoot().GC); up || len(x.told) != 1 || x.told[0].Kind != LogEndLost {
		t.Errorf("alarm %v, told %v", up, x.told)
	}
}

// TestLostEndAfterRebuild: the drive has noticed it first and built its namespace anew.
func TestLostEndAfterRebuild(t *testing.T) {
	x := newLostEnd(t, 63)
	run(t, open(t, x.o), Order{})
	x.lose()
	x.m.file("b", 1)
	x.m.file("c", 1)
	x.o.Generation = "two"
	run(t, open(t, x.o), Order{})
	if len(x.told) != 1 || x.told[0].Kind != LogEndLost {
		t.Errorf("told %v", x.told)
	}
}

// TestNotSaved: if the news can't be saved, the waits stay too, and it is told when they
// can. A run that can't save does not lead to the next one at once.
func TestNotSaved(t *testing.T) {
	x := newLostEnd(t, 64)
	c := open(t, x.o)
	run(t, c, Order{})
	x.lose()
	c.o.Log = x.m.log
	c.o.File = filepath.Join(x.m.dir, "missing", "x")
	x.ahead += 2 * day
	if _, err := c.Run(ctx, Order{}); !errors.Is(err, os.ErrNotExist) {
		t.Fatal(err)
	}
	if len(x.told) != 0 || c.known().Memory.Packs[x.id].Reason != Dead || c.Due() {
		t.Errorf("told %v, memory %+v, due %v", x.told, c.known().Memory.Packs, c.Due())
	}
	c.o.File = x.o.File
	if run(t, c, Order{}); len(x.told) != 1 {
		t.Errorf("told %v", x.told)
	}
}

// TestUnreadable: a file that can't be read for a moment is not replaced.
func TestUnreadable(t *testing.T) {
	x := newLostEnd(t, 65)
	run(t, open(t, x.o), Order{})
	check(t, os.Rename(x.o.File, x.o.File+"2"))
	check(t, os.Mkdir(x.o.File, 0o700)) // reading it is an error, also for root
	if _, err := Open(x.o); err == nil {
		t.Error("no error")
	}
	if _, err := Load(x.o.File, testSpace); err == nil {
		t.Error("no error from Load")
	}
}

// TestNews: there is a limit, and what came after a person has looked stays.
func TestNews(t *testing.T) {
	x := newLostEnd(t, 66)
	c := open(t, x.o)
	for n := range maxNews + 3 {
		x.ahead += time.Second
		check(t, c.tell(LogEndLost, string(rune('A'+n)), func(*file) {}))
	}
	n := c.Status().News
	if len(n) != maxNews || n[0].Text != "D" {
		t.Fatalf("%d news, from %q", len(n), n[0].Text)
	}
	check(t, c.Acknowledge(n[maxNews-2].Time))
	if got := c.Status().News; len(got) != 1 || got[0].Text != n[maxNews-1].Text {
		t.Errorf("left: %v", got)
	}
}

// lateLog does not catch up for the first n times.
type lateLog struct {
	*metalog.Log
	n int
}

func (l *lateLog) CatchUp(ctx context.Context) error {
	if l.n--; l.n >= 0 {
		return nil
	}
	return l.Log.CatchUp(ctx)
}

// TestLogIsBehind: another machine writes during the sweep, so it begins again.
func TestLogIsBehind(t *testing.T) {
	x := newLostEnd(t, 68)
	x.join("other").file("b", 1)
	x.o.Log = &lateLog{Log: x.m.log, n: 2}
	run(t, open(t, x.o), Order{})
	x.join("third").file("c", 1)
	x.o.Log = &lateLog{Log: x.m.log, n: 99}
	if _, err := open(t, x.o).Run(ctx, Order{}); !errors.Is(err, ErrBehind) {
		t.Errorf("a log that never catches up: %v", err)
	}
}

// TestAtTheSameTime: only one Run at once, and everything else may be called meanwhile.
func TestAtTheSameTime(t *testing.T) {
	x := newLostEnd(t, 67)
	inside := 0
	var c *Collector
	b := &deletes{Backend: x.o.Store.Backend}
	x.o.Store.Backend = b
	x.o.planned = func(*Plan) {
		if inside++; inside != 1 {
			t.Error("two at once")
		}
		c.Due()
		_ = c.Status()
		check(t, c.Acknowledge(x.now()))
		time.Sleep(5 * time.Millisecond)
		inside--
	}
	c = open(t, x.o)
	done := make(chan error)
	for range 4 {
		go func() {
			_, err := c.Run(ctx, Order{})
			done <- err
		}()
	}
	for range 4 {
		check(t, <-done)
	}
	if b.roots < 4 {
		t.Errorf("b.roots ROOT %d times", b.roots)
	}
}

// TestLostName: a pack gets its name in the log 13 days after the upload, and then the
// end of the log is lost with the name and the file. No sweep has seen it, so the pack
// has had no name since the upload, and goes 14 days after that. The world knows this
// limit, see world.delete, as it can happen in TestRandomWorlds too.
func TestLostName(t *testing.T) {
	w := newWorld(t, 95, 2)
	m, other := w.machines[0], w.machines[1]
	m.file("a", 1)
	w.write()
	b := w.builder[pack.KindData]
	data := []byte("some content")
	ref := must[pack.Ref](t)(b.Add(data))
	w.data[ref.Hash] = data
	p := &upload{b.ID(), pack.KindData, bytes.Clone(must[[]byte](t)(b.Seal()))}
	b.Reset()
	m.upload(p)
	begun := w.now()
	sweep := func() {
		o := m.options(&actor{reader: &reader{w: w}, stop: func() {}})
		o.Checkpoint = m.options(w.b).Checkpoint
		run(t, open(t, o), Order{Act: true})
	}
	for range 13 {
		w.ahead += day
		sweep()
	}
	other.catchUp()
	must[metalog.Result](t)(other.commit(&metalog.AddPack{Pack: p.id, Size: int64(len(p.body)), Kind: p.kind},
		&metalog.Create{ParentName: "p", Inode: metalog.Inode{
			Ino: metalog.NewIno(), Parent: metalog.RootIno, Name: "x", Type: metalog.TypeFile, Ver: metalog.NewVersion(), Content: metalog.NewContent(metalog.PackedChunk(ref)),
		}}))
	w.lose(1)
	for w.exists(p.id) {
		w.ahead += day
		other.create(metalog.Inode{Ino: metalog.NewIno(), Parent: metalog.RootIno, Name: "n", Type: metalog.TypeDir})
		sweep()
		if w.now().Sub(begun) > 20*day {
			t.Fatal("it stays")
		}
	}
	if d := w.now().Sub(begun); d < unnamedWait || w.n.lostNames != 1 {
		t.Errorf("deleted after %v, counted %d times", d, w.n.lostNames)
	}
}
