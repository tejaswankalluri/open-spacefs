package collector

import (
	"bytes"
	"context"
	"errors"
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"runtime"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/tejaswankalluri/open-spacefs/internal/checkpoint"
	"github.com/tejaswankalluri/open-spacefs/internal/metalog"
	"github.com/tejaswankalluri/open-spacefs/internal/pack"
	"github.com/tejaswankalluri/open-spacefs/internal/store"
)

// file saves a file with n packs of one chunk each and returns its inode and packs.
func (m *machine) file(name string, n int) (metalog.Inode, []pack.ID) {
	w := m.w
	w.t.Helper()
	j := &job{m: m}
	for range 2 * n {
		j.parts = append(j.parts, part{hash: w.bytes()})
	}
	j.prepare(false)
	var ids []pack.ID
	for _, p := range j.packs {
		m.upload(p)
		must[metalog.Result](w.t)(m.commit(&metalog.AddPack{Pack: p.id, Size: int64(len(p.body)), Kind: p.kind}))
		ids = append(ids, p.id)
	}
	i := metalog.Inode{Ino: metalog.NewIno(), Parent: metalog.RootIno, Name: name, Type: metalog.TypeFile, Ver: metalog.NewVersion(), Content: metalog.NewContent(j.chunks...)}
	m.create(i)
	return i, ids
}

func (m *machine) create(i metalog.Inode) {
	m.w.t.Helper()
	must[metalog.Result](m.w.t)(m.commit(&metalog.Create{Inode: i, ParentName: "p"}))
}

func (m *machine) upload(p *upload) {
	check(m.w.t, m.w.b.Put(ctx, pack.Key(testSpace, p.id), bytes.NewReader(p.body), int64(len(p.body))))
}

func (m *machine) remove(i metalog.Inode) {
	m.w.t.Helper()
	must[metalog.Result](m.w.t)(m.commit(&metalog.Remove{Ino: i.Ino, Seen: i.Ver}))
}

func (w *world) write() {
	w.t.Helper()
	_, _, err := checkpoint.Write(ctx, w.store(), checkpoint.WriteOptions{})
	check(w.t, err)
}

func (w *world) config() Config {
	return Config{Store: checkpoint.Store{Backend: &reader{w: w}, Space: testSpace}, Rules: w.rules, clock: w.now}
}

func (w *world) plan(old *Memory) (*Plan, *Memory) {
	w.t.Helper()
	p, m, err := Sweep(ctx, w.config(), old)
	check(w.t, err)
	return p, m
}

func (p *Plan) of(id pack.ID) Pack {
	for _, x := range p.Packs {
		if x.ID == id {
			return x
		}
	}
	return Pack{}
}

func expect(t testing.TB, what string, x Pack, r Reason, next Action) {
	t.Helper()
	if x.Reason != r || x.Next != next {
		t.Errorf("%s: pack is %q, next %q, want %q, %q", what, x.Reason, x.Next, r, next)
	}
}

// TestLifeOfAPack goes through all steps of a dead pack, and looks at both sides of
// each wait.
func TestLifeOfAPack(t *testing.T) {
	w := newWorld(t, 1, 1)
	m := w.machines[0]
	keep, kept := m.file("keep", 1)
	i, ids := m.file("gone", 1)
	id := ids[0]
	w.write()

	p, mem := w.plan(nil)
	expect(t, "in use", p.of(id), Used, Keep)
	if x := p.of(id); x.Files != 1 || x.Live != i.Content.Size || !x.Object || x.State != metalog.PackLive || x.Kind != pack.KindData {
		t.Errorf("%+v", x)
	}
	m.remove(i)
	p, mem = w.plan(mem)
	expect(t, "removed after the checkpoint", p.of(id), Used, Keep)
	if p.WantCheckpoint {
		t.Error("the checkpoint is new")
	}
	w.ahead += apart
	if p, mem = w.plan(mem); !p.WantCheckpoint {
		t.Error("the checkpoint is a day old")
	}
	w.write()

	p, mem = w.plan(mem)
	expect(t, "unused", p.of(id), Unused, Keep)
	w.ahead += apart - time.Minute
	p, mem = w.plan(mem)
	expect(t, "unused for less than a day", p.of(id), Unused, Keep)
	w.ahead += time.Minute
	p, mem = w.plan(mem)
	expect(t, "unused for a day", p.of(id), Unused, Retire)
	expect(t, "the other one", p.of(kept[0]), Used, Keep)

	must[metalog.Result](t)(m.commit(&metalog.SetPackState{Pack: id, State: metalog.PackRetiring}))
	p, mem = w.plan(mem)
	expect(t, "retiring", p.of(id), Dead, Keep)
	w.ahead += 14*day - time.Minute
	p, mem = w.plan(mem)
	expect(t, "just before the end", p.of(id), Dead, Keep)
	if x := p.of(id); x.Due.Sub(x.Since) != 14*day {
		t.Errorf("due %v after %v", x.Due, x.Since)
	}
	if q, _ := w.plan(nil); q.of(id).Next != Keep {
		t.Error("without memory the wait has to begin again")
	}
	w.ahead += time.Minute
	p, mem = w.plan(mem)
	expect(t, "at the end", p.of(id), Dead, GiveUp)

	must[metalog.Result](t)(m.commit(&metalog.SetPackState{Pack: id, State: metalog.PackDeleted}))
	w.ahead += 100 * day
	p, mem = w.plan(mem)
	expect(t, "deleted in the log only", p.of(id), GivenUp, Keep)
	w.write()
	p, mem = w.plan(mem)
	expect(t, "deleted in the checkpoint", p.of(id), GivenUp, Delete)
	check(t, w.b.Delete(ctx, pack.Key(testSpace, id)))
	if p, _ = w.plan(mem); p.of(id).Reason != "" {
		t.Errorf("%+v is still in the plan", p.of(id))
	}
	if len(p.Packs) != 1+w.count(p, Own)+w.count(p, Dropped) || p.of(kept[0]).Live != keep.Content.Size {
		t.Errorf("%+v", p.Packs)
	}
}

func (w *world) count(p *Plan, r Reason) int { return p.Sums()[r].Packs }

// TestOtherGarbage: packs that nobody names, and those of earlier checkpoints.
func TestOtherGarbage(t *testing.T) {
	w := newWorld(t, 2, 1)
	m := w.machines[0]
	m.file("a", 1)
	w.write()
	id := pack.NewID()
	m.upload(&upload{id: id, body: []byte("no pack")})
	check(t, w.b.Put(ctx, pack.KeyPrefix(testSpace)+"README", strings.NewReader("x"), 1))

	w.rules = Rules{Full: 1, Wait: MinWait} // makes no difference to an unnamed one
	p, mem := w.plan(nil)
	expect(t, "new", p.of(id), Unnamed, Keep)
	if len(p.Foreign) != 1 || !strings.HasSuffix(p.Foreign[0], "README") {
		t.Errorf("foreign keys %q", p.Foreign)
	}
	top := p.Packs[slices.IndexFunc(p.Packs, func(x Pack) bool { return x.Reason == Own })].ID
	w.ahead += 14*day - time.Minute
	p, mem = w.plan(mem)
	expect(t, "just before the end", p.of(id), Unnamed, Keep)
	w.ahead += time.Minute
	p, _ = w.plan(mem)
	expect(t, "at the end", p.of(id), Unnamed, Bar)

	m.file("b", 1)
	w.write()
	_, mem = w.plan(nil)
	w.ahead += droppedWait - time.Minute
	p, mem = w.plan(mem)
	expect(t, "just dropped", p.of(top), Dropped, Keep)
	w.ahead += time.Minute
	p, _ = w.plan(mem)
	expect(t, "dropped for two days", p.of(top), Dropped, Delete)
	w.ahead += time.Second // the server says its time in whole seconds
	p, _ = w.plan(nil)
	expect(t, "ROOT itself is that old", p.of(top), Dropped, Delete)
	root := must[*metalog.StoredRoot](t)(metalog.LoadRoot(ctx, w.b, testSpace))
	must[*metalog.StoredRoot](t)(metalog.UpdateRoot(ctx, w.b, testSpace, root, func(*metalog.Root) error { return nil }))
	p, _ = w.plan(nil)
	expect(t, "ROOT is new and nobody remembers", p.of(top), Dropped, Keep)
	p, _ = w.plan(mem)
	expect(t, "ROOT is new", p.of(top), Dropped, Delete)

	// Something names it after all: the wait starts from the beginning.
	must[metalog.Result](t)(m.commit(&metalog.AddPack{Pack: id, Size: 7, Kind: pack.KindData}))
	p, _ = w.plan(mem)
	expect(t, "announced late", p.of(id), Unused, Keep)
}

// TestFullDrive: above the limit the oldest go after a week, until it is below.
func TestFullDrive(t *testing.T) {
	w := newWorld(t, 3, 1)
	m := w.machines[0]
	m.file("keep", 2)
	var ids []pack.ID
	var mem *Memory
	for n := range 4 {
		i, x := m.file(fmt.Sprint(n), 1)
		m.remove(i)
		must[metalog.Result](t)(m.commit(&metalog.SetPackState{Pack: x[0], State: metalog.PackRetiring}))
		w.write()
		ids = append(ids, x...)
		_, mem = w.plan(mem)
		w.ahead += day
	}
	next := func(p *Plan) (s string) {
		for _, id := range ids {
			if p.of(id).Reason != Dead {
				t.Fatalf("%+v", p.of(id))
			}
			s += map[Action]string{Keep: "-", GiveUp: "x"}[p.of(id).Next]
		}
		return s
	}
	w.ahead += 3*day - time.Minute // the oldest is a minute from its week
	p, _ := w.plan(mem)
	for _, tt := range []struct {
		later time.Duration
		over  int64 // bytes above the limit, without what goes anyway
		want  string
	}{
		{0, 1e6, "----"},
		{time.Minute, 1, "x---"},
		{time.Minute, 0, "----"},
		{time.Minute, 1e6, "x---"},
		{3*day + time.Minute, 1e6, "xxxx"},
		{3*day + time.Minute, 1, "x---"},
		{3*day + time.Minute, p.of(ids[0]).Size, "x---"},
		{3*day + time.Minute, p.of(ids[0]).Size + 1, "xx--"},
		{7*day + time.Minute, 0, "x---"}, // its full wait is over
		{7*day + time.Minute, 1, "xx--"},
		{8*day + time.Minute, 0, "xx--"},
		{8*day + time.Minute, 1, "xxx-"},
	} {
		w.ahead += tt.later
		w.rules = Rules{Full: 1e15}
		all, _ := w.plan(mem)
		w.rules.Full = all.Total - tt.over
		for _, x := range all.Packs {
			if x.Next != Keep {
				w.rules.Full -= x.Size
			}
		}
		w.rules.Full = max(1, w.rules.Full)
		if got, _ := w.plan(mem); next(got) != tt.want {
			t.Errorf("%v later, %d bytes too much: %s, want %s", tt.later, tt.over, next(got), tt.want)
		}
		w.ahead -= tt.later
	}
	w.rules = Rules{Wait: MinWait}
	if p, _ := w.plan(mem); next(p) != "xxxx" {
		t.Errorf("by command: %s", next(p))
	}
	for _, bad := range []Rules{{Wait: MinWait - 1}, {FullWait: MinWait - 1}, {Wait: -1}, {Full: -1}} {
		cfg := w.config()
		cfg.Rules = bad
		if _, _, err := Sweep(ctx, cfg, mem); err == nil {
			t.Errorf("rules %+v are accepted", bad)
		}
	}
}

// TestAlarm: a dead pack is in use, which cannot be. Nothing is done from then on.
func TestAlarm(t *testing.T) {
	w := newWorld(t, 4, 1)
	m := w.machines[0]
	i, ids := m.file("a", 1)
	other, gone := m.file("b", 1)
	m.remove(other)
	w.write()
	must[metalog.Result](t)(m.commit(&metalog.SetPackState{Pack: ids[0], State: metalog.PackRetiring}))
	must[metalog.Result](t)(m.commit(&metalog.SetPackState{Pack: gone[0], State: metalog.PackRetiring}))
	p, mem := w.plan(nil)
	expect(t, "retired too early", p.of(ids[0]), Stuck, Keep)
	if p.Alarm != nil {
		t.Error("an alarm for a pack that is only stuck")
	}
	mem.Packs[ids[0]] = Entry{Dead, w.now().UnixMilli()} // as if an earlier sweep had overlooked i
	w.ahead += 20 * day
	p, next := w.plan(mem)
	if !slices.Equal(p.Alarm, ids) || !strings.Contains(p.String(), "ALARM") {
		t.Errorf("alarm %v: %s", p.Alarm, p)
	}
	expect(t, "due, but there is an alarm", p.of(gone[0]), Dead, Keep)
	m.remove(i)
	w.write()
	w.ahead += 20 * day
	if p, _ = w.plan(next); !slices.Equal(p.Alarm, ids) || p.of(gone[0]).Next != Keep {
		t.Error("the alarm is over")
	}
}

// lists has a long file: its chunk list is in a pack of its own.
func (m *machine) long(name string, packs func([]pack.ID) []pack.ID) (metalog.Inode, []pack.ID, *upload) {
	w := m.w
	j := &job{m: m, paged: true}
	for range 7 {
		j.parts = append(j.parts, part{hash: w.bytes()})
	}
	j.prepare(false)
	var ids []pack.ID
	for _, p := range j.packs {
		m.upload(p)
		must[metalog.Result](w.t)(m.commit(&metalog.AddPack{Pack: p.id, Size: int64(len(p.body)), Kind: p.kind}))
		ids = append(ids, p.id)
	}
	if packs != nil {
		j.content.PagePacks = packs(slices.Clone(j.content.PagePacks))
	}
	i := metalog.Inode{Ino: metalog.NewIno(), Parent: metalog.RootIno, Name: name, Type: metalog.TypeFile, Ver: metalog.NewVersion(), Content: j.content}
	m.create(i)
	return i, ids, j.packs[len(j.packs)-1]
}

// TestLongFiles: their chunk lists are read once, and a wrong list of packs stops
// everything.
func TestLongFiles(t *testing.T) {
	w := newWorld(t, 5, 1)
	m := w.machines[0]
	_, ids, meta := m.long("long", nil)
	w.write()
	p, mem := w.plan(nil)
	live := int64(0)
	for _, id := range ids {
		expect(t, "of a long file", p.of(id), Used, Keep)
		live += p.of(id).Live
	}
	if x := p.of(meta.id); x.Kind != pack.KindMeta || x.Live != x.Size-(pack.HeaderSize+24+48)-48*int64(len(mem.Lists)) {
		t.Errorf("pack with the list: %+v", x)
	}
	if len(mem.Lists) != 3 {
		t.Errorf("%d lists in the memory", len(mem.Lists))
	}
	// The second time nobody asks for the list.
	key := pack.Key(testSpace, meta.id)
	asked := 0
	cfg := w.config()
	cfg.Store.Backend = &spy{&reader{w: w}, func(k string) {
		if k == key {
			asked++
		}
	}}
	again, _, err := Sweep(ctx, cfg, mem)
	check(t, err)
	if asked != 0 || !reflect.DeepEqual(again.Packs, p.Packs) {
		t.Errorf("%d requests for the list; %+v, not %+v", asked, again.Packs, p.Packs)
	}
	if _, _, err := Sweep(ctx, cfg, nil); err != nil || asked == 0 {
		t.Errorf("without memory: %v, %d requests", err, asked)
	}

	for name, change := range map[string]func([]pack.ID) []pack.ID{
		"lacks one": func(l []pack.ID) []pack.ID { return l[1:] },
		"has one too many": func(l []pack.ID) []pack.ID {
			l = append(l, ids[0])
			slices.SortFunc(l, comparePacks)
			return l
		},
		"has another one": func(l []pack.ID) []pack.ID {
			l[0] = ids[0]
			slices.SortFunc(l, comparePacks)
			return l
		},
	} {
		for _, inCheckpoint := range []bool{false, true} {
			w := newWorld(t, 6, 1)
			m := w.machines[0]
			_, first, _ := m.long("good", nil)
			ids = first
			m.long("bad", change)
			if inCheckpoint {
				w.write()
			}
			if _, _, err := Sweep(ctx, w.config(), nil); !errors.Is(err, ErrWrongList) {
				t.Errorf("a list that %s, in the checkpoint: %v: %v", name, inCheckpoint, err)
			}
		}
	}
}

// spy tells of each GET.
type spy struct {
	*reader
	get func(key string)
}

func (s *spy) GetWithInfo(ctx context.Context, key string, off, n int64) (rc readCloser, info store.ObjectInfo, err error) {
	s.get(key)
	return s.reader.GetWithInfo(ctx, key, off, n)
}

// TestDamage: a pack that files need is gone. They are named, and there is no plan.
func TestDamage(t *testing.T) {
	w := newWorld(t, 7, 1)
	m := w.machines[0]
	d := metalog.Inode{Ino: metalog.NewIno(), Parent: metalog.RootIno, Name: "dir", Type: metalog.TypeDir}
	m.create(d)
	i, ids := m.file("x", 2)
	must[metalog.Result](t)(m.commit(&metalog.Rename{Ino: i.Ino, Seen: i.Ver, SeenInLog: true, Parent: d.Ino, Name: "file", ParentName: "dir"}))
	_, long, _ := m.long("long", nil)
	m.file("fine", 1)
	w.write()
	late, latePacks := m.file("late", 1)
	p, mem := w.plan(nil)
	expect(t, "all is there", p.of(ids[0]), Used, Keep)

	// An unfinished listing is no damage.
	cfg := w.config()
	cfg.Store.Backend = &noList{&reader{w: w}}
	p, _, err := Sweep(ctx, cfg, mem)
	check(t, err)
	if x := p.of(ids[0]); x.Reason != Used || !x.Object {
		t.Errorf("not in the listing: %+v", x)
	}
	// Nor is one that was stored after it.
	if x := p.of(latePacks[0]); x.Reason != Used || x.Object {
		t.Errorf("stored after the listing: %+v", x)
	}
	_ = late

	check(t, w.b.Delete(ctx, pack.Key(testSpace, ids[1])))
	check(t, w.b.Delete(ctx, pack.Key(testSpace, long[0])))
	_, _, err = Sweep(ctx, w.config(), mem)
	var dam *DamageError
	if !errors.As(err, &dam) || len(dam.Packs) != 2 || !slices.Equal(dam.Files, []string{"dir/file", "long"}) || dam.More != 0 {
		t.Errorf("damage: %v, %+v", err, dam)
	}

	// Deleted in the log although it is needed.
	w = newWorld(t, 8, 1)
	m = w.machines[0]
	_, ids = m.file("y", 1)
	w.write()
	for s := metalog.PackRetiring; s <= metalog.PackDeleted; s++ {
		must[metalog.Result](t)(m.commit(&metalog.SetPackState{Pack: ids[0], State: s}))
	}
	if _, _, err := Sweep(ctx, w.config(), nil); !errors.As(err, &dam) || !slices.Equal(dam.Files, []string{"y"}) {
		t.Errorf("deleted in the log: %v", err)
	}
}

type noList struct{ *reader }

func (n *noList) ListAfter(ctx context.Context, prefix, after string, limit int) ([]store.ObjectInfo, error) {
	if prefix == pack.KeyPrefix(testSpace) {
		return nil, nil
	}
	return n.reader.ListAfter(ctx, prefix, after, limit)
}

// TestNoPlan: whatever is not certain or not complete ends the sweep.
func TestNoPlan(t *testing.T) {
	setup := func(t *testing.T) (*world, Config, *Memory) {
		w := newWorld(t, 9, 1)
		m := w.machines[0]
		m.file("a", 1)
		w.write()
		m.file("b", 1)
		_, mem := w.plan(nil)
		m.file("c", 1)
		return w, w.config(), mem
	}
	segment := func(n int) string { return metalog.SegmentKey(testSpace, uint64(n)) }
	put := func(w *world, key string, b []byte) {
		check(w.t, w.b.Put(ctx, key, bytes.NewReader(b), int64(len(b))))
	}
	for _, tt := range []struct {
		name string
		do   func(w *world, cfg *Config, mem *Memory)
		want error
	}{
		{"nothing wrong", func(*world, *Config, *Memory) {}, nil},
		{"the local clock is wrong", func(w *world, cfg *Config, _ *Memory) {
			cfg.clock = func() time.Time { return w.now().Add(16 * time.Minute) }
		}, metalog.ErrClock},
		{"no drive", func(w *world, _ *Config, _ *Memory) { check(w.t, w.b.Delete(ctx, metalog.RootKey(testSpace))) }, metalog.ErrNoLog},
		{"a lost segment", func(w *world, _ *Config, _ *Memory) {
			check(w.t, w.b.Delete(ctx, segment(len(w.h.segs)-1)))
		}, checkpoint.ErrBadLog},
		{"the end of the log is lost", func(w *world, _ *Config, mem *Memory) {
			for n := int(mem.End); n <= len(w.h.segs); n++ {
				check(w.t, w.b.Delete(ctx, segment(n)))
			}
		}, ErrHistory},
		{"the end of the log is another one", func(w *world, _ *Config, mem *Memory) { mem.EndNonce = metalog.NewID() }, ErrHistory},
		{"so is the segment of the checkpoint", func(w *world, _ *Config, mem *Memory) { mem.End, mem.EndNonce = mem.Checkpoint, metalog.NewID() }, ErrHistory},
		{"a pack was retiring once", func(w *world, _ *Config, mem *Memory) {
			for id := range w.h.states {
				mem.Packs[id] = Entry{Dead, 1}
			}
		}, ErrHistory},
		{"the log ends with a stopper", func(w *world, _ *Config, _ *Memory) {
			b := must[[]byte](w.t)(w.h.segs[len(w.h.segs)-1].Encode())
			b[8], b[9] = 0xff, 0xff
			seal(b)
			put(w, segment(len(w.h.segs)+1), b)
		}, metalog.ErrUnsupported},
		{"the local log has stopped", func(_ *world, cfg *Config, _ *Memory) {
			cfg.Local = func(context.Context) (metalog.Position, error) { return metalog.Position{}, metalog.ErrDiverged }
		}, metalog.ErrDiverged},
		{"the local log is behind", func(w *world, cfg *Config, mem *Memory) {
			cfg.Local = func(context.Context) (metalog.Position, error) {
				return metalog.Position{LogID: mem.LogID, Seq: mem.End, Nonce: mem.EndNonce}, nil
			}
		}, ErrBehind},
		{"the local log is another one", func(w *world, cfg *Config, mem *Memory) {
			cfg.Local = func(context.Context) (metalog.Position, error) {
				return metalog.Position{LogID: metalog.NewID(), Seq: 1000}, nil
			}
		}, ErrBehind},
		{"the local log has another end", func(w *world, cfg *Config, mem *Memory) {
			cfg.Local = func(context.Context) (metalog.Position, error) {
				return metalog.Position{LogID: mem.LogID, Seq: uint64(len(w.h.segs)), Nonce: metalog.NewID()}, nil
			}
		}, ErrBehind},
		{"a page of the checkpoint is gone", func(w *world, _ *Config, _ *Memory) {
			root := must[*metalog.StoredRoot](w.t)(metalog.LoadRoot(ctx, w.b, testSpace))
			check(w.t, w.b.Delete(ctx, pack.Key(testSpace, root.Checkpoint.Root.Pack)))
		}, checkpoint.ErrGone},
		{"the listing fails", func(w *world, cfg *Config, _ *Memory) { cfg.Store.Backend = &brokenList{&reader{w: w}} }, errWrite},
		{"the drive is made again during the sweep", func(w *world, cfg *Config, _ *Memory) {
			cfg.Store.Backend = &swapped{reader: &reader{w: w}}
		}, metalog.ErrRootChanged},
	} {
		t.Run(tt.name, func(t *testing.T) {
			w, cfg, mem := setup(t)
			w.t = t
			tt.do(w, &cfg, mem)
			p, next, err := Sweep(ctx, cfg, mem)
			if !errors.Is(err, tt.want) || (err != nil) != (p == nil) || (err != nil) != (next == nil) {
				t.Errorf("%v, plan %v, memory %v", err, p, next)
			}
			if err == nil && !p.ForShow {
				t.Error("nobody has checked the log, but the plan says it can be carried out")
			}
		})
	}
	w, cfg, mem := setup(t)
	cfg.Local = w.machines[0].log.Position
	if p, _, err := Sweep(ctx, cfg, mem); err != nil || p.ForShow {
		t.Errorf("with the local log: %v", err)
	}
}

type brokenList struct{ *reader }

func (b *brokenList) ListAfter(ctx context.Context, prefix, after string, limit int) ([]store.ObjectInfo, error) {
	return nil, errWrite
}

// swapped has the ROOT of another drive after the first look.
type swapped struct {
	*reader
	n int
}

func (s *swapped) GetWithInfo(ctx context.Context, key string, off, n int64) (readCloser, store.ObjectInfo, error) {
	if key == metalog.RootKey(testSpace) {
		if s.n++; s.n == 2 {
			check(s.w.t, s.w.b.Delete(ctx, key))
			must[*metalog.StoredRoot](s.w.t)(metalog.CreateRoot(ctx, s.w.b, testSpace))
		}
	}
	return s.reader.GetWithInfo(ctx, key, off, n)
}

// TestSums: a new drive without a checkpoint, blocks of v1/v2, and half-empty packs.
func TestSums(t *testing.T) {
	w := newWorld(t, 10, 1)
	m := w.machines[0]
	p, _ := w.plan(nil)
	if len(p.Packs) != 0 || p.Total != 0 || p.Checkpoint != 0 {
		t.Errorf("an empty drive: %+v", p)
	}
	i, ids := m.file("a", 1)
	block := metalog.LegacyChunk(pack.Sum([]byte("b")), 5000)
	for _, n := range []string{"b", "c"} { // the same block
		m.create(metalog.Inode{Ino: metalog.NewIno(), Parent: metalog.RootIno, Name: n, Type: metalog.TypeFile, Ver: metalog.NewVersion(), Content: metalog.NewContent(i.Content.Chunks[0], block)})
	}
	m.remove(i)
	for range 2 {
		p, _ = w.plan(nil)
		x, lost := p.of(ids[0]), int64(0)
		if p.Checkpoint > 0 { // now it counts that the second chunk is unused
			lost = i.Content.Chunks[1].Len
		}
		if p.Blocks != 5000 || x.Live != i.Content.Size-lost || p.HalfEmpty != x.Size-x.Live || x.Files != map[bool]int{false: 3, true: 2}[p.Checkpoint > 0] {
			t.Errorf("checkpoint %d: %d in blocks, %d half-empty, %+v", p.Checkpoint, p.Blocks, p.HalfEmpty, x)
		}
		total := int64(5000)
		for _, x := range p.Packs {
			total += x.Size
		}
		if p.Total != total || p.Sums()[Used].Bytes != x.Size {
			t.Errorf("total %d, not %d; %s", p.Total, total, p)
		}
		if p.Checkpoint == 0 {
			w.write()
		}
	}
}

func TestMemory(t *testing.T) {
	w := newWorld(t, 11, 1)
	m := w.machines[0]
	i, ids := m.file("a", 1)
	m.long("l", nil)
	m.remove(i)
	w.write()
	_, mem := w.plan(nil)
	path := filepath.Join(t.TempDir(), "gc")
	if got, err := Load(path, testSpace); got != nil || err != nil {
		t.Errorf("no file: %v, %v", got, err)
	}
	check(t, mem.Save(path))
	mem.Alarm = ids
	check(t, mem.Save(path)) // over the old one
	got, err := Load(path, testSpace)
	check(t, err)
	if !reflect.DeepEqual(got, mem) || len(got.Packs) == 0 || len(got.Lists) == 0 {
		t.Errorf("%+v, not %+v", got, mem)
	}
	if files := must[[]os.DirEntry](t)(os.ReadDir(filepath.Dir(path))); len(files) != 1 {
		t.Errorf("files left: %v", files)
	}
	if got, err := Load(path, "other"); got != nil || err == nil {
		t.Errorf("of another drive: %v, %v", got, err)
	}
	good := must[[]byte](t)(os.ReadFile(path))
	for n := range good {
		bad := slices.Clone(good)
		bad[n] ^= 4
		check(t, os.WriteFile(path, bad, 0o600))
		if got, err := Load(path, testSpace); got != nil || err == nil {
			t.Fatalf("byte %d is wrong: %v, %v", n, got, err)
		}
	}
	check(t, os.WriteFile(path, good[:len(good)/2], 0o600))
	if got, err := Load(path, testSpace); got != nil || err == nil {
		t.Errorf("half a file: %v, %v", got, err)
	}

	mem.Alarm = nil
	w.ahead += 2 * day
	since := func(m *Memory) bool { p, _ := w.plan(m); return p.of(ids[0]).Next == Retire }
	if !since(mem) {
		t.Error("with the right memory it is time")
	}
	for name, change := range map[string]func(*Memory){
		"another log":        func(m *Memory) { m.LogID = metalog.NewID() },
		"another space":      func(m *Memory) { m.Space = "x" },
		"another format":     func(m *Memory) { m.Format++ },
		"from the future":    func(m *Memory) { m.Time = w.now().Add(2 * time.Minute).UnixMilli() },
		"for another reason": func(m *Memory) { m.Packs = map[pack.ID]Entry{ids[0]: {Dropped, m.Packs[ids[0]].Since}} },
	} {
		m := *mem
		if change(&m); since(&m) {
			t.Errorf("memory %s is used", name)
		}
	}
	m2 := *mem
	m2.Time = w.now().Add(30 * time.Second).UnixMilli() // servers differ a little
	if !since(&m2) {
		t.Error("a small difference of the clocks counts")
	}
}

// move stores chunks again, in a new pack.
func (m *machine) move(chunks []metalog.Chunk) (metalog.Content, *upload) {
	m.w.t.Helper()
	j := &job{m: m}
	for _, ch := range chunks {
		j.parts = append(j.parts, part{hash: ch.Hash})
	}
	j.prepare(false)
	p := j.packs[0]
	m.upload(p)
	must[metalog.Result](m.w.t)(m.commit(&metalog.AddPack{Pack: p.id, Size: int64(len(p.body)), Kind: p.kind}))
	var packed []metalog.Chunk // without the block of v1/v2 that prepare may add
	for _, ch := range j.chunks {
		if ch.Kind == metalog.ChunkPacked {
			packed = append(packed, ch)
		}
	}
	return metalog.NewContent(packed...), p
}

// TestUsesAfterCheckpoint: what only a later record names is in use, in each kind of
// record, and so is what a chain of remaps leads to.
func TestUsesAfterCheckpoint(t *testing.T) {
	w := newWorld(t, 13, 1)
	m := w.machines[0]
	i, ids := m.file("a", 1)
	w.write()
	// Each content is replaced at once by the next, so that only its record names it.
	c, relocated := m.move(i.Content.Chunks)
	must[metalog.Result](t)(m.commit(&metalog.Relocate{Ino: i.Ino, Ver: i.Ver, Content: c}))
	c, written := m.move(i.Content.Chunks)
	ver := metalog.NewVersion()
	must[metalog.Result](t)(m.commit(&metalog.Write{Ino: i.Ino, Base: i.Ver, Ver: ver, Content: c, Parent: metalog.RootIno, Name: "a", ParentName: "p", Mode: 0o600}))
	c, last := m.move(i.Content.Chunks)
	must[metalog.Result](t)(m.commit(&metalog.Relocate{Ino: i.Ino, Ver: ver, Content: c}))
	p, _ := w.plan(nil)
	for name, id := range map[string]pack.ID{"in the checkpoint": ids[0], "relocated": relocated.id, "written": written.id, "last": last.id} {
		expect(t, name, p.of(id), Used, Keep)
	}

	w = newWorld(t, 14, 1)
	m = w.machines[0]
	i, ids = m.file("a", 1)
	w.write()
	at := i.Content.Chunks
	for range 2 {
		from := at[0].Pack
		c, p := m.move(at)
		must[metalog.Result](t)(m.commit(&metalog.SetPackState{Pack: from, State: metalog.PackRetiring}))
		ops := []metalog.Op{}
		for _, ch := range c.Chunks {
			ref, _ := ch.Ref()
			ops = append(ops, &metalog.RemapChunk{From: from, To: ref})
		}
		must[metalog.Result](t)(m.commit(ops...))
		at = c.Chunks
		ids = append(ids, p.id)
	}
	p, _ = w.plan(nil)
	expect(t, "first", p.of(ids[0]), Stuck, Keep)
	expect(t, "second", p.of(ids[1]), Stuck, Keep)
	expect(t, "third", p.of(ids[2]), Used, Keep)
}

// TestEmptyListing: many packs are in use, and the listing has none of them. With
// -race this also looks at how the requests for them share their results.
func TestEmptyListing(t *testing.T) {
	w := newWorld(t, 16, 1)
	_, ids := w.machines[0].file("a", 100)
	w.write()
	cfg := w.config()
	cfg.Store.Backend = &noList{&reader{w: w}}
	p, _, err := Sweep(ctx, cfg, nil)
	check(t, err)
	for _, id := range ids {
		if x := p.of(id); x.Reason != Used || !x.Object {
			t.Fatalf("%+v", x)
		}
	}
}

// TestLongListing: there are more packs than one LIST returns.
func TestLongListing(t *testing.T) {
	w := newWorld(t, 15, 1)
	const n = 2*listPage + 1
	for range n {
		w.machines[0].upload(&upload{id: pack.NewID(), body: []byte("x")})
	}
	p, _ := w.plan(nil)
	if got := w.count(p, Unnamed); got != n || p.Total != n {
		t.Errorf("%d packs with %d bytes, want %d", got, p.Total, n)
	}
}

var files = flag.Int("files", 0, "how many files TestCost makes")

// TestCost measures a sweep of a large drive. Run it with -files 100000.
func TestCost(t *testing.T) {
	if *files == 0 {
		t.Skip("needs -files")
	}
	w := newWorld(t, 12, 1)
	m := w.machines[0]
	const perPack, perTxn = 16, 4000
	var refs []pack.Ref
	for n := 0; n < *files; {
		var ops []metalog.Op
		for range perTxn {
			if len(refs) == 0 {
				id := pack.NewID()
				check(t, w.b.Put(ctx, pack.Key(testSpace, id), strings.NewReader(""), 0))
				ops = append(ops, &metalog.AddPack{Pack: id, Size: 1 << 24, Kind: pack.KindData})
				for i := range perPack {
					refs = append(refs, pack.Ref{Hash: pack.Sum(fmt.Append(nil, n, i)), Pack: id, Off: int64(16 + i<<20), Len: 1 << 20, StoredLen: 1 << 20})
				}
			}
			ops = append(ops, &metalog.Create{ParentName: "p", Inode: metalog.Inode{
				Ino: metalog.NewIno(), Parent: metalog.RootIno, Name: fmt.Sprintf("a file with a usual name %d.txt", n), Type: metalog.TypeFile, Ver: metalog.NewVersion(),
				Content: metalog.NewContent(metalog.PackedChunk(refs[0])),
			}})
			refs = refs[1:]
			n++
		}
		m.n++
		must[metalog.Result](t)(m.log.Commit(ctx, metalog.Request{ID: metalog.TxnID{Stream: m.stream, N: m.n}, Ops: ops}))
	}
	w.write()
	gets, heads, lists := 0, 0, 0
	b := &counter{reader: &reader{w: w}, gets: &gets, heads: &heads, lists: &lists}
	cfg := w.config()
	cfg.Store.Backend = b
	var before, after runtime.MemStats
	runtime.GC()
	runtime.ReadMemStats(&before)
	start := time.Now()
	p, mem, err := Sweep(ctx, cfg, nil)
	took := time.Since(start)
	check(t, err)
	runtime.GC()
	runtime.ReadMemStats(&after)
	runtime.KeepAlive(p)
	runtime.KeepAlive(mem)
	t.Logf("%d files in %d packs: %v, %d GET, %d HEAD, %d LIST, %d MB read; plan and memory keep %d MB, %d MB were allocated",
		*files, len(p.Packs), took.Round(time.Millisecond), gets, heads, lists, b.bytes>>20, (int64(after.HeapAlloc)-int64(before.HeapAlloc))>>20, (after.TotalAlloc-before.TotalAlloc)>>20)
}
