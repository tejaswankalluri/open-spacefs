package collector

import (
	"bytes"
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"io/fs"
	"path/filepath"
	"runtime"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/tejaswankalluri/open-spacefs/internal/checkpoint"
	"github.com/tejaswankalluri/open-spacefs/internal/metalog"
	"github.com/tejaswankalluri/open-spacefs/internal/nsdb"
	"github.com/tejaswankalluri/open-spacefs/internal/pack"
	"github.com/tejaswankalluri/open-spacefs/internal/store"
)

// together saves files of one chunk each that all share one pack.
func (m *machine) together(names []string, size int) (is []metalog.Inode, id pack.ID) {
	w := m.w
	w.t.Helper()
	b := w.builder[pack.KindData]
	var refs []pack.Ref
	for range names {
		data := make([]byte, size)
		for i := range data {
			data[i] = byte(w.r.Uint32())
		}
		ref := must[pack.Ref](w.t)(b.Add(data))
		w.data[ref.Hash] = data
		refs = append(refs, ref)
	}
	p := &upload{b.ID(), pack.KindData, slices.Clone(must[[]byte](w.t)(b.Seal()))}
	b.Reset()
	m.upload(p)
	must[metalog.Result](w.t)(m.commit(&metalog.AddPack{Pack: p.id, Size: int64(len(p.body)), Kind: p.kind}))
	for i, name := range names {
		is = append(is, metalog.Inode{
			Ino: metalog.NewIno(), Parent: metalog.RootIno, Name: name, Type: metalog.TypeFile, Ver: metalog.NewVersion(),
			Content: metalog.NewContent(metalog.PackedChunk(refs[i])),
		})
		m.create(is[i])
	}
	return is, p.id
}

func names(n int) (s []string) {
	for i := range n {
		s = append(s, fmt.Sprintf("f%02d", i))
	}
	return s
}

// halfEmpty has a pack with n small files, of which only the first keep are left.
func halfEmpty(t testing.TB, seed uint64, n, keep int) (*world, *machine, []metalog.Inode, pack.ID) {
	w := newWorld(t, seed, 2)
	w.rules.minGain = 1
	m := w.machines[0]
	is, id := m.together(names(n), 500)
	for _, i := range is[keep:] {
		m.remove(i)
	}
	w.write()
	return w, m, is[:keep], id
}

// finish lets the collector run for weeks. After that the pack is gone, and there is
// nothing left to do.
func (w *world) finish(o Options, ids ...pack.ID) {
	w.t.Helper()
	c := open(w.t, o)
	for range 80 {
		w.ahead += 12 * time.Hour
		run(w.t, c, Order{Act: true})
		w.verify()
	}
	for _, id := range ids {
		if w.exists(id) {
			w.t.Errorf("pack %s is still there: %+v", id, c.Status().Last)
		}
	}
	p, _ := w.plan(nil)
	for _, x := range p.Packs {
		if x.Reason != Used && x.Reason != Own {
			w.t.Errorf("pack %s is %s", x.ID, x.Reason)
		}
	}
}

// packs are those that the files are in now.
func (w *world) packs() map[pack.ID]int {
	w.h.catchUp(w.t, w.b, w.now())
	n := map[pack.ID]int{}
	for _, c := range w.h.files {
		for _, ref := range w.h.refs(c) {
			n[ref.Pack]++
		}
	}
	return n
}

// TestCompact: nine of ten photos that were uploaded together are deleted. That frees
// their space, by the default rules.
func TestCompact(t *testing.T) {
	w := newWorld(t, 60, 1)
	m := w.machines[0]
	is, id := m.together(names(10), 300<<10)
	for _, i := range is[1:] {
		m.remove(i)
	}
	w.write()
	c := open(t, m.options(w.b))
	rep := run(t, c, Order{})
	if len(rep.Plan.sources) != 1 || rep.Emptied+rep.Moved > 0 || w.packs()[id] != 1 {
		t.Fatalf("without the switch: %+v", rep)
	}
	rep = run(t, c, Order{Act: true})
	if rep.Emptied != 1 || rep.Moved != 1 || rep.Copied != 300<<10 {
		t.Fatalf("%+v", rep)
	}
	w.h.catchUp(t, w.b, w.now())
	if root := w.storedRoot(); root.Checkpoint.Seq != uint64(len(w.h.segs)) {
		t.Error("no checkpoint after it")
	}
	w.verify()
	if n := w.packs(); n[id] != 0 || len(n) != 1 {
		t.Fatalf("the file is in %v", n)
	}
	n, _ := m.see(is[0].Ino)
	if n.Ver != is[0].Ver || n.Mtime != is[0].Mtime {
		t.Errorf("the file has changed: %+v", n)
	}
	// It takes the whole wait, like any dead pack.
	at := w.now()
	for w.exists(id) {
		if w.now().Sub(at) > 20*day {
			t.Fatal("the old pack stays")
		}
		w.ahead += 12 * time.Hour
		run(t, c, Order{Act: true})
	}
	if d := w.now().Sub(at); d < 14*day {
		t.Errorf("deleted after %v", d)
	}
	w.finish(m.options(w.b), id)
	if p, _ := w.plan(nil); p.Total > 400<<10 {
		t.Errorf("the drive still has %d bytes", p.Total)
	}
}

// TestSmallFiles: checkpoints put small files into packs of far less than 1 MB, and all
// but one file in each are deleted. By the default rules the collector joins what is left.
func TestSmallFiles(t *testing.T) {
	w := newWorld(t, 79, 1)
	m := w.machines[0]
	write := func() {
		_, _, err := checkpoint.Write(ctx, w.store(), checkpoint.WriteOptions{Commit: func(_ context.Context, ops []metalog.Op) error {
			_, err := m.commit(ops...)
			return err
		}})
		check(t, err)
	}
	var old []pack.ID
	for range 6 {
		var is []metalog.Inode
		for i := range 60 {
			data := make([]byte, 5000)
			for i := range data {
				data[i] = byte(w.r.Uint32())
			}
			w.data[pack.Sum(data)] = data
			is = append(is, metalog.Inode{
				Ino: metalog.NewIno(), Parent: metalog.RootIno, Name: fmt.Sprint(len(old), "-", i), Type: metalog.TypeFile, Ver: metalog.NewVersion(),
				Content: metalog.NewContent(metalog.InlineChunk(data)),
			})
			m.create(is[i])
		}
		write()
		for id := range w.packs() {
			if !slices.Contains(old, id) {
				old = append(old, id)
			}
		}
		for _, i := range is[1:] {
			m.remove(i)
		}
	}
	write()
	p, _ := w.plan(nil)
	if len(old) != 6 || len(p.sources) != 6 || p.of(old[0]).Size > 400<<10 {
		t.Fatalf("%d packs, %d chosen: %v", len(old), len(p.sources), p)
	}
	rep := run(t, open(t, m.options(w.b)), Order{Act: true})
	if n := w.packs(); rep.Emptied != 6 || rep.Moved != 6 || rep.Copied != 6*5000 || len(n) != 1 {
		t.Fatalf("%+v, the files are in %v", rep, n)
	}
	w.verify()
	w.finish(m.options(w.b), old...)
}

// TestNotCompacted: what is left alone, and that nothing at all happens then.
func TestNotCompacted(t *testing.T) {
	for name, make := range map[string]func(w *world, m *machine, o *Options){
		"more than half is in use": func(w *world, m *machine, o *Options) {
			is, _ := m.together(names(10), 500)
			for _, i := range is[6:] {
				m.remove(i)
			}
		},
		"too little": func(w *world, m *machine, o *Options) {
			is, _ := m.together(names(10), 500)
			for _, i := range is[1:] {
				m.remove(i)
			}
			o.Rules.minGain = 0
		},
		"no state": func(w *world, m *machine, o *Options) {
			is, _ := m.together(names(10), 500)
			for _, i := range is[1:] {
				m.remove(i)
			}
			o.State = nil
		},
		"a long file": func(w *world, m *machine, o *Options) {
			is, id := m.together(names(10), 500)
			for _, i := range is[1:] {
				m.remove(i)
			}
			// It has a chunk of the same pack in its list.
			ref, _ := is[0].Content.Chunks[0].Ref()
			w.refs = []pack.Ref{ref}
			j := &job{m: m, paged: true, parts: []part{{hash: ref.Hash, ref: &ref}, {hash: w.bytes()}}}
			j.prepare(false)
			for _, p := range j.packs {
				m.upload(p)
				must[metalog.Result](w.t)(m.commit(&metalog.AddPack{Pack: p.id, Size: int64(len(p.body)), Kind: p.kind}))
			}
			if !slices.Contains(j.content.PagePacks, id) {
				w.t.Fatal("the list does not refer to the pack")
			}
			m.create(metalog.Inode{Ino: metalog.NewIno(), Parent: metalog.RootIno, Name: "long", Type: metalog.TypeFile, Ver: metalog.NewVersion(), Content: j.content})
		},
	} {
		t.Run(name, func(t *testing.T) {
			w := newWorld(t, 61, 1)
			w.rules.minGain = 1
			m := w.machines[0]
			o := m.options(w.b)
			make(w, m, &o)
			w.write()
			before := w.packs()
			for range 3 {
				rep := run(t, open(t, o), Order{Act: true})
				if n := len(rep.Plan.sources); n > 0 && o.State != nil || rep.Emptied+rep.Moved > 0 || rep.Copied > 0 {
					t.Fatalf("%d chosen, %+v", n, rep)
				}
				w.ahead += day
			}
			after := w.packs()
			if fmt.Sprint(before) != fmt.Sprint(after) {
				t.Errorf("packs were %v, are %v", before, after)
			}
			w.verify()
		})
	}
}

// TestChoose: the order and the limits.
func TestChoose(t *testing.T) {
	const mb = 1 << 20
	var p Plan
	u, remaps := newUses(), map[pack.ID][]pack.Ref{}
	add := func(size, live int64, change func(*Pack, *use)) pack.ID {
		x := Pack{ID: pack.NewID(), Size: size, Reason: Used, Object: true, Kind: pack.KindData, State: metalog.PackLive}
		y := &use{}
		y.add(pack.HeaderSize, live)
		if change != nil {
			change(&x, y)
		}
		p.Packs, u.packs[x.ID] = append(p.Packs, x), y
		p.Total += size
		return x.ID
	}
	want := func(what string, rules Rules, ids ...pack.ID) {
		t.Helper()
		var got []pack.ID
		for _, s := range choose(&p, u, remaps, must[Rules](t)(rules.withDefaults())) {
			got = append(got, s.id)
		}
		if !slices.Equal(got, ids) {
			t.Errorf("%s: %v, want %v", what, got, ids)
		}
	}
	a := add(16*mb, 7*mb, nil)
	b := add(16*mb, 1*mb, nil)
	add(16*mb, 8*mb, nil) // with the footer it is more than half
	add(16*mb, mb, func(_ *Pack, y *use) { y.paged = true })
	add(16*mb, mb, func(_ *Pack, y *use) { y.remap = true })
	add(16*mb, mb, func(x *Pack, _ *use) { x.Kind = pack.KindMeta })
	add(16*mb, mb, func(x *Pack, _ *use) { x.Reason = Dead })
	add(16*mb, mb, func(x *Pack, _ *use) { x.Object = false })
	add(16*mb, 9*mb, func(x *Pack, _ *use) { x.Reason = Stuck })
	c := add(16*mb, 3*mb, func(x *Pack, _ *use) { x.Reason = Stuck })
	want("all", Rules{}, b, c, a)
	d := add(16*mb, 16*mb-100, func(x *Pack, _ *use) { x.Reason = Stuck })
	remaps[d] = []pack.Ref{{}}
	want("one that was begun is first", Rules{}, d, b, c, a)
	want("bytes", Rules{maxCopy: 5 * mb}, d, b, c)
	want("gain", Rules{minGain: 40 * mb}, d) // it is 15 + 13 + 9
	want("gain", Rules{minGain: 36 * mb}, d, b, c, a)
	total := p.Total
	p.Total = 2000 * mb // a twentieth of that is more than all of it
	want("a large drive", Rules{}, d)
	p.Total = total
	for range 20 {
		add(16*mb, 7*mb, nil)
	}
	if n := len(choose(&p, u, remaps, must[Rules](t)(Rules{Full: 1}.withDefaults()))); n != 3+6 { // 1 + 3 + 6 * 7, as d still takes up 16
		t.Errorf("%d packs although the drive is full", n)
	}
	e := add(64*mb, mb, func(x *Pack, _ *use) { x.Reason = Dead })
	remaps[e] = []pack.Ref{{}}
	want("full, and the last ones are still there", Rules{Full: 1}, d)
	// Packs of small files, of which one sweep can't do enough to reach the 64 MB.
	p, u, remaps = Plan{}, newUses(), map[pack.ID][]pack.Ref{}
	for range 2 * maxSources {
		add(100<<10, 5000, nil)
	}
	p.Total = 5000 * mb
	if n := len(choose(&p, u, remaps, must[Rules](t)(Rules{}.withDefaults()))); n != maxSources {
		t.Errorf("%d packs in one sweep", n)
	}
}

// commits calls before and after for each transaction, with its operations.
type commits struct {
	Log
	before, after func(ops []metalog.Op) error
}

func (l *commits) Commit(ctx context.Context, req metalog.Request) (metalog.Result, error) {
	if l.before != nil {
		if err := l.before(req.Ops); err != nil {
			return metalog.Result{}, err
		}
	}
	res, err := l.Log.Commit(ctx, req)
	if err == nil && l.after != nil {
		err = l.after(req.Ops)
	}
	return res, err
}

func isMove(ops []metalog.Op) bool {
	_, ok := ops[0].(*metalog.Relocate)
	return ok
}

// TestChangedWhileCopying: files change at each moment. No change is lost, and the pack
// gets empty nevertheless.
func TestChangedWhileCopying(t *testing.T) {
	for _, when := range []string{"put", "files"} {
		t.Run(when, func(t *testing.T) {
			w, m, is, id := halfEmpty(t, 62, 20, 4)
			// A chunk that nothing uses is not copied, but it can be used until then.
			unused := must[*pack.Index](t)(pack.Open(ctx, object{w.b, pack.Key(testSpace, id)}, id, must[store.ObjectInfo](t)(w.b.Stat(ctx, pack.Key(testSpace, id))).Size, 0)).Refs()[10]
			other := w.machines[1]
			var changed metalog.Content
			change := func() {
				other.catchUp()
				changed, _ = other.move([]metalog.Chunk{{Hash: w.bytes()}})
				must[metalog.Result](t)(other.commit(&metalog.Write{Ino: is[0].Ino, Base: is[0].Ver, Ver: metalog.NewVersion(), Content: changed, Parent: metalog.RootIno, Name: "f00", ParentName: "p", Mode: 0o600}))
				other.remove(is[1])
				// It saves the content of a deleted file again.
				_, err := other.commit(&metalog.Create{ParentName: "p", Inode: metalog.Inode{
					Ino: metalog.NewIno(), Parent: metalog.RootIno, Name: "again", Type: metalog.TypeFile, Ver: metalog.NewVersion(),
					Content: metalog.NewContent(metalog.PackedChunk(unused)),
				}})
				if when == "put" {
					check(t, err)
				} else if !errors.Is(err, metalog.ErrPackNotLive) {
					t.Fatalf("a new use of an old pack: %v", err)
				}
			}
			b := &hooked{Backend: w.b, before: func(key string) error {
				if when == "put" && key != metalog.RootKey(testSpace) && change != nil {
					do := change
					change = nil
					do()
				}
				return nil
			}}
			o := m.options(b)
			o.Checkpoint = m.options(w.b).Checkpoint
			o.Log = &commits{Log: m.log, before: func(ops []metalog.Op) error {
				if when == "files" && isMove(ops) && change != nil {
					do := change
					change = nil
					do()
				}
				return nil
			}}
			rep := run(t, open(t, o), Order{Act: true})
			if rep.Emptied != 1 || rep.Moved != 2 {
				t.Fatalf("%+v", rep)
			}
			w.verify()
			w.h.catchUp(t, w.b, w.now())
			if c := w.h.files[is[0].Ino]; c.Chunks[0].Hash != changed.Chunks[0].Hash {
				t.Error("the change is lost")
			}
			n := w.packs()[id]
			if n != 0 && when == "files" || n != 1 && when == "put" {
				t.Errorf("%d files are in the old pack", n)
			}
			w.finish(m.options(w.b), id)
		})
	}
}

// TestSweepBetween: another machine sweeps after the packs were changed and before the
// files are. The new pack is not unused, and the old one is not dead.
func TestSweepBetween(t *testing.T) {
	w, m, _, id := halfEmpty(t, 63, 20, 4)
	o := m.options(w.b)
	seen := 0
	o.Log = &commits{Log: m.log, before: func(ops []metalog.Op) error {
		if isMove(ops) {
			seen++
			for _, base := range []bool{false, true} { // and once more with a checkpoint of that
				if base {
					w.write()
				}
				p, _ := w.plan(nil)
				expect(t, "the old pack", p.of(id), Stuck, Keep)
				for _, x := range p.Packs {
					if x.ID != id && x.Reason != Own && x.Reason != Used {
						t.Errorf("pack %s is %q", x.ID, x.Reason)
					}
				}
			}
			return errors.New("no answer")
		}
		return nil
	}}
	c := open(t, o)
	if _, err := c.Run(ctx, Order{Act: true}); err == nil || seen != 1 {
		t.Fatalf("%v, seen %d times", err, seen)
	}
	// The next one goes on, and copies nothing.
	rep := run(t, open(t, m.options(w.b)), Order{Act: true})
	if rep.Copied != 0 || rep.Emptied != 0 || rep.Moved != 4 {
		t.Errorf("%+v", rep)
	}
	w.finish(m.options(w.b), id)
}

// badPut stores something else than it gets.
type badPut struct {
	store.Backend
	change func(b []byte) []byte
	n      int
}

func (p *badPut) Put(ctx context.Context, key string, r io.Reader, _ int64) error {
	b, err := io.ReadAll(r)
	if err != nil {
		return err
	}
	p.n++
	b = p.change(b)
	return p.Backend.Put(ctx, key, bytes.NewReader(b), int64(len(b)))
}

// TestDamagedCopy: if a chunk can't be read, or the copy is not what it should be, the
// old pack stays live and nothing changes. Other packs are done.
func TestDamagedCopy(t *testing.T) {
	t.Run("source", func(t *testing.T) {
		w, m, is, id := halfEmpty(t, 64, 20, 4)
		more, good := m.together(names(20), 500)
		for _, i := range more[2:] {
			m.remove(i)
		}
		key := pack.Key(testSpace, id)
		p := object{w.b, key}
		ref, _ := is[2].Content.Chunks[0].Ref()
		body := make([]byte, must[store.ObjectInfo](t)(w.b.Stat(ctx, key)).Size)
		must[int](t)(p.ReadAt(ctx, body, 0))
		damage := func() {
			body[ref.Off+7] ^= 1
			check(t, w.b.Put(ctx, key, bytes.NewReader(body), int64(len(body))))
		}
		damage()
		// One file is in both, and leaves the good one.
		both := metalog.NewContent(more[0].Content.Chunks[0], is[0].Content.Chunks[0])
		must[metalog.Result](t)(m.commit(&metalog.Write{Ino: more[0].Ino, Base: more[0].Ver, Ver: metalog.NewVersion(), Content: both, Parent: metalog.RootIno, Name: "f00", ParentName: "p", Mode: 0o600}))
		w.write()
		rep := run(t, open(t, m.options(w.b)), Order{Act: true})
		if rep.Emptied != 1 || rep.Moved != 2 || w.packs()[id] != 5 || w.packs()[good] != 0 || !m.live(id) {
			t.Fatalf("%+v, %v", rep, w.packs())
		}
		damage() // and back
		w.finish(m.options(w.b), id, good)
	})
	for name, change := range map[string]func([]byte) []byte{
		"one bit": func(b []byte) []byte { b = bytes.Clone(b); b[pack.HeaderSize+100] ^= 1; return b },
		"short":   func(b []byte) []byte { return b[:len(b)-1] },
	} {
		t.Run(name, func(t *testing.T) {
			w, m, _, id := halfEmpty(t, 65, 20, 4)
			b := &badPut{Backend: w.b, change: change}
			rep, err := open(t, m.options(b)).Run(ctx, Order{Act: true})
			if err == nil || rep.Emptied+rep.Moved > 0 || b.n != 1 || w.packs()[id] != 4 || !m.live(id) {
				t.Fatalf("%v, %+v", err, rep)
			}
			w.verify()
			w.finish(m.options(w.b), id)
		})
	}
}

// TestDamagedLater: a file is in a pack that is emptied with the first group, and in a
// damaged one that comes later. It leaves the first one nevertheless.
func TestDamagedLater(t *testing.T) {
	w := newWorld(t, 80, 1)
	w.rules.minGain = 1
	m := w.machines[0]
	some := func(keep int) ([]metalog.Inode, pack.ID) {
		is, id := m.together(names(15), 1<<20)
		for _, x := range is[keep:] {
			m.remove(x)
		}
		return is[:keep], id
	}
	a, first := some(3)
	d, bad := some(7)
	for range 3 {
		some(6) // these come in between, by how empty they are, and fill the first group
	}
	both := metalog.NewContent(a[0].Content.Chunks[0], d[0].Content.Chunks[0])
	must[metalog.Result](t)(m.commit(&metalog.Write{Ino: a[0].Ino, Base: a[0].Ver, Ver: metalog.NewVersion(), Content: both, Parent: metalog.RootIno, Name: "f00", ParentName: "p", Mode: 0o600}))
	key := pack.Key(testSpace, bad)
	body := make([]byte, must[store.ObjectInfo](t)(w.b.Stat(ctx, key)).Size)
	must[int](t)(object{w.b, key}.ReadAt(ctx, body, 0))
	ref, _ := d[2].Content.Chunks[0].Ref()
	body[ref.Off+7] ^= 1
	check(t, w.b.Put(ctx, key, bytes.NewReader(body), int64(len(body))))
	w.write()
	rep := run(t, open(t, m.options(w.b)), Order{Act: true})
	if n := w.packs(); rep.Emptied != 4 || rep.Moved != 3+3*6 || n[first] != 0 || n[bad] != 8 {
		t.Errorf("%+v, %v", rep, n)
	}
}

// TestTwoCompact: while one machine copies, another one takes the lease and does the
// same. What the first one has is refused as a whole, or not even sent.
func TestTwoCompact(t *testing.T) {
	for _, stuck := range []bool{false, true} {
		t.Run(fmt.Sprint(stuck), func(t *testing.T) {
			w, m, _, id := halfEmpty(t, 66, 20, 4)
			if stuck {
				must[metalog.Result](t)(m.commit(&metalog.SetPackState{Pack: id, State: metalog.PackRetiring}))
			}
			other := w.machines[1]
			done := false
			o := m.options(&hooked{Backend: w.b, before: func(key string) error {
				if key != metalog.RootKey(testSpace) && !done {
					done = true
					w.ahead += 20 * day // the lease has ended
					rep := run(t, open(t, other.options(w.b)), Order{Act: true, TakeLease: true})
					if rep.Copied == 0 || rep.Moved != 4 {
						t.Fatalf("the other one: %+v", rep)
					}
				}
				return nil
			}})
			rep := run(t, open(t, o), Order{Act: true})
			if rep.Emptied+rep.Moved > 0 || rep.Copied > 0 {
				t.Fatalf("%+v", rep)
			}
			w.verify()
			w.finish(other.options(w.b), id)
		})
	}
	// One that has only lost the lease does not enter its copy.
	w, m, _, id := halfEmpty(t, 72, 20, 4)
	o := m.options(&hooked{Backend: w.b, before: func(key string) error {
		if key != metalog.RootKey(testSpace) {
			w.ahead += 20 * day
			oo := w.machines[1].options(w.b)
			oo.State = nil
			run(t, open(t, oo), Order{Act: true, TakeLease: true})
		}
		return nil
	}})
	if rep, err := open(t, o).Run(ctx, Order{Act: true}); err == nil || rep.Emptied+rep.Moved > 0 || !m.live(id) {
		t.Errorf("without the lease: %v, %+v", err, rep)
	}
	// If a pack becomes retiring in the last moment, all is refused.
	w, m, _, id = halfEmpty(t, 78, 20, 4)
	o = m.options(w.b)
	o.Log = &commits{Log: m.log, before: func([]metalog.Op) error {
		if w.machines[1].catchUp(); w.machines[1].live(id) {
			must[metalog.Result](t)(w.machines[1].commit(&metalog.SetPackState{Pack: id, State: metalog.PackRetiring}))
		}
		return nil
	}}
	if rep := run(t, open(t, o), Order{Act: true}); rep.Emptied+rep.Moved > 0 || rep.Copied > 0 || len(w.h.remaps) > 0 {
		t.Errorf("in the last moment: %+v", rep)
	}
	w.finish(m.options(w.b), id)
	// Even if both have it, the log and what is looked at again still hold.
	for _, stuck := range []bool{false, true} {
		w, m, is, id := halfEmpty(t, 67, 20, 4)
		if stuck {
			must[metalog.Result](t)(m.commit(&metalog.SetPackState{Pack: id, State: metalog.PackRetiring}))
		}
		other := w.machines[1]
		done := false
		o := m.options(&hooked{Backend: w.b, before: func(key string) error {
			if key != metalog.RootKey(testSpace) && !done {
				done = true
				other.catchUp()
				b := w.builder[pack.KindData]
				for _, i := range is {
					must[pack.Ref](t)(b.Add(w.data[i.Content.Chunks[0].Hash]))
				}
				refs := b.Refs()
				p := &upload{b.ID(), pack.KindData, slices.Clone(must[[]byte](t)(b.Seal()))}
				b.Reset()
				other.upload(p)
				ops := []metalog.Op{&metalog.AddPack{Pack: p.id, Size: int64(len(p.body)), Kind: p.kind}}
				if !stuck {
					ops = append(ops, &metalog.SetPackState{Pack: id, State: metalog.PackRetiring})
				}
				for _, ref := range refs {
					ops = append(ops, &metalog.RemapChunk{From: id, To: ref})
				}
				must[metalog.Result](t)(other.commit(ops...))
			}
			return nil
		}})
		rep := run(t, open(t, o), Order{Act: true})
		if rep.Emptied > 0 || rep.Copied > 0 || rep.Moved != 4 || w.packs()[id] != 0 || len(w.packs()) != 1 {
			t.Errorf("stuck %v: %+v, %v", stuck, rep, w.packs())
		}
		w.verify()
		w.finish(m.options(w.b), id)
	}
}

// TestAlarmWhileCopying: nothing is entered in the log after an alarm.
func TestAlarmWhileCopying(t *testing.T) {
	w, m, _, id := halfEmpty(t, 68, 20, 4)
	other := open(t, w.machines[1].options(w.b))
	o := m.options(&hooked{Backend: w.b, before: func(key string) error {
		if key != metalog.RootKey(testSpace) {
			w.ahead += time.Hour
			root := must[*metalog.StoredRoot](t)(metalog.LoadRoot(ctx, w.b, testSpace))
			if err := other.raise(ctx, root.LogID, []pack.ID{id}, true); err == nil {
				t.Error("no alarm")
			}
		}
		return nil
	}})
	rep, err := open(t, o).Run(ctx, Order{Act: true})
	wantAlarm(t, err, 0) // whose pack only the other machine knows
	if rep.Emptied+rep.Moved > 0 || !m.live(id) {
		t.Errorf("%+v", rep)
	}
}

// TestSinceTheSweep: what happens between the sweep and the compaction counts too.
func TestSinceTheSweep(t *testing.T) {
	for name, test := range map[string]struct {
		do    func(w *world, m *machine, is []metalog.Inode, id pack.ID, o *Options)
		moved int
		fails bool
	}{
		"a new file": {moved: 5, do: func(w *world, m *machine, is []metalog.Inode, _ pack.ID, _ *Options) {
			m.create(metalog.Inode{
				Ino: metalog.NewIno(), Parent: metalog.RootIno, Name: "new", Type: metalog.TypeFile, Ver: metalog.NewVersion(), Content: is[0].Content,
			})
		}},
		"a new long file": {do: func(w *world, m *machine, is []metalog.Inode, _ pack.ID, _ *Options) {
			ref, _ := is[0].Content.Chunks[0].Ref()
			j := &job{m: m, paged: true, parts: []part{{hash: ref.Hash, ref: &ref}, {hash: w.bytes()}}}
			j.prepare(false)
			for _, p := range j.packs {
				m.upload(p)
				must[metalog.Result](w.t)(m.commit(&metalog.AddPack{Pack: p.id, Size: int64(len(p.body)), Kind: p.kind}))
			}
			m.create(metalog.Inode{Ino: metalog.NewIno(), Parent: metalog.RootIno, Name: "long", Type: metalog.TypeFile, Ver: metalog.NewVersion(), Content: j.content})
		}},
		"a remap that leads there": {do: func(w *world, m *machine, is []metalog.Inode, _ pack.ID, _ *Options) {
			// Only this file has the chunk, and it still names the other pack.
			ref, _ := is[3].Content.Chunks[0].Ref()
			b := w.builder[pack.KindData]
			old := must[pack.Ref](w.t)(b.Add(w.data[ref.Hash]))
			p := &upload{b.ID(), pack.KindData, slices.Clone(must[[]byte](w.t)(b.Seal()))}
			b.Reset()
			m.upload(p)
			must[metalog.Result](w.t)(m.commit(&metalog.AddPack{Pack: p.id, Size: int64(len(p.body)), Kind: p.kind},
				&metalog.Create{ParentName: "p", Inode: metalog.Inode{
					Ino: metalog.NewIno(), Parent: metalog.RootIno, Name: "old", Type: metalog.TypeFile, Ver: metalog.NewVersion(), Content: metalog.NewContent(metalog.PackedChunk(old)),
				}}))
			m.remove(is[3])
			must[metalog.Result](w.t)(m.commit(&metalog.SetPackState{Pack: p.id, State: metalog.PackRetiring}, &metalog.RemapChunk{From: p.id, To: ref}))
		}},
		"it is retiring": {do: func(w *world, m *machine, _ []metalog.Inode, id pack.ID, _ *Options) {
			must[metalog.Result](w.t)(m.commit(&metalog.SetPackState{Pack: id, State: metalog.PackRetiring}))
		}},
		"the state is behind": {fails: true, do: func(_ *world, _ *machine, _ []metalog.Inode, _ pack.ID, o *Options) {
			o.Log.(*behindLog).behind = true
		}},
	} {
		t.Run(name, func(t *testing.T) {
			w, m, is, id := halfEmpty(t, 74, 20, 4)
			puts := 0
			o := m.options(&hooked{Backend: w.b, before: func(key string) error {
				if key != metalog.RootKey(testSpace) {
					puts++
				}
				return nil
			}})
			o.Checkpoint = m.options(w.b).Checkpoint
			o.Log = &behindLog{Log: m.log}
			o.planned = func(*Plan) { test.do(w, w.machines[1], is, id, &o) }
			w.machines[1].catchUp()
			rep, err := open(t, o).Run(ctx, Order{Act: true})
			if errors.Is(err, ErrBehind) != test.fails || err != nil && !test.fails {
				t.Fatal(err)
			}
			if rep.Moved != test.moved || test.moved == 0 && puts+rep.Emptied > 0 {
				t.Errorf("%d PUTs, %+v", puts, rep)
			}
			w.verify()
			w.days2(3, m.options(w.b))
		})
	}
}

// behindLog says that nothing is known yet.
type behindLog struct {
	Log
	behind bool
}

func (l *behindLog) Position(ctx context.Context) (metalog.Position, error) {
	p, err := l.Log.Position(ctx)
	if l.behind {
		p.Seq = 1
	}
	return p, err
}

// TestMoreThanBegun: a pack that an earlier sweep has begun with stays as it is if more
// than half of it would have to be copied after all.
func TestMoreThanBegun(t *testing.T) {
	w := newWorld(t, 75, 1)
	w.rules.minGain = 1
	m := w.machines[0]
	is, id := m.together(names(10), 500)
	ref, _ := is[0].Content.Chunks[0].Ref()
	b := w.builder[pack.KindData]
	to := must[pack.Ref](t)(b.Add(w.data[ref.Hash]))
	p := &upload{b.ID(), pack.KindData, slices.Clone(must[[]byte](t)(b.Seal()))}
	b.Reset()
	m.upload(p)
	must[metalog.Result](t)(m.commit(&metalog.AddPack{Pack: p.id, Size: int64(len(p.body)), Kind: p.kind},
		&metalog.SetPackState{Pack: id, State: metalog.PackRetiring}, &metalog.RemapChunk{From: id, To: to}))
	w.write()
	rep := run(t, open(t, m.options(w.b)), Order{Act: true})
	if rep.Copied+int64(rep.Moved) > 0 || w.packs()[id] != 10 {
		t.Errorf("%+v", rep)
	}
	for _, i := range is[5:] {
		m.remove(i)
	}
	w.finish(m.options(w.b), id)
}

// readHook calls do before something is read from the pack id.
type readHook struct {
	store.Backend
	key string
	do  func()
}

func (r *readHook) GetWithInfo(ctx context.Context, key string, off, n int64) (io.ReadCloser, store.ObjectInfo, error) {
	if do := r.do; key == r.key && do != nil {
		r.do = nil
		do()
	}
	return r.Backend.GetWithInfo(ctx, key, off, n)
}

// TestLeaseBeforePut: who has lost the lease while it read does not upload anything.
func TestLeaseBeforePut(t *testing.T) {
	w, m, _, id := halfEmpty(t, 76, 20, 4)
	puts := 0
	o := m.options(&hooked{Backend: &readHook{Backend: w.b, key: pack.Key(testSpace, id), do: func() {
		w.ahead += 20 * day
		oo := w.machines[1].options(w.b)
		oo.State = nil
		run(t, open(t, oo), Order{Act: true, TakeLease: true})
	}}, before: func(key string) error {
		if key != metalog.RootKey(testSpace) {
			puts++
		}
		return nil
	}})
	if rep, err := open(t, o).Run(ctx, Order{Act: true}); err == nil || puts > 0 || rep.Emptied > 0 {
		t.Errorf("%v, %d PUTs, %+v", err, puts, rep)
	}
}

// TestLostEndOfCompaction: the server loses the transactions of a compaction, all of them
// or only those that move the files. The old pack is still there, whatever is left.
func TestLostEndOfCompaction(t *testing.T) {
	for n := range uint64(3) {
		w, m, _, id := halfEmpty(t, 77, 20, 4)
		o := m.options(w.b)
		o.Checkpoint = func(context.Context) error { return errWrite }
		if rep := run(t, open(t, o), Order{Act: true}); rep.Moved != 4 {
			t.Fatalf("%+v", rep)
		}
		w.h.catchUp(t, w.b, w.now())
		end := uint64(len(w.h.segs))
		for seq := end; seq > end-n; seq-- {
			check(t, w.b.Delete(ctx, metalog.SegmentKey(testSpace, seq)))
		}
		w.h = newHistory()
		for _, m := range w.machines {
			m.open()
			m.state++
		}
		w.verify()
		if k := w.packs()[id]; n == 0 && k != 0 || n > 0 && k != 4 || m.live(id) != (n == 2) {
			t.Errorf("%d segments are lost, and %d files are in the old pack", n, k)
		}
		w.finish(m.options(w.b), id)
	}
}

// killer stops everything at the nth request or transaction, before or after it.
type killer struct {
	store.Backend
	mu    sync.Mutex // a checkpoint reads several segments at once
	n, at int
	after bool
	stop  context.CancelFunc
}

func (k *killer) do(f func() error) error {
	k.mu.Lock()
	k.n++
	n := k.n
	k.mu.Unlock()
	if k.at > 0 && (n > k.at || n == k.at && !k.after) {
		k.stop()
		return errCrash
	}
	err := f()
	if n == k.at {
		k.stop()
		return errCrash
	}
	return err
}

func (k *killer) Put(ctx context.Context, key string, r io.Reader, n int64) error {
	return k.do(func() error { return k.Backend.Put(ctx, key, r, n) })
}

func (k *killer) PutIfMatch(ctx context.Context, key string, b []byte, tag string) (tag2 string, err error) {
	err = k.do(func() error { tag2, err = k.Backend.PutIfMatch(ctx, key, b, tag); return err })
	return tag2, err
}

func (k *killer) Delete(ctx context.Context, key string) error {
	return k.do(func() error { return k.Backend.Delete(ctx, key) })
}

func (k *killer) GetWithInfo(ctx context.Context, key string, off, n int64) (rc io.ReadCloser, i store.ObjectInfo, err error) {
	err = k.do(func() error { rc, i, err = k.Backend.GetWithInfo(ctx, key, off, n); return err })
	return rc, i, err
}

func (k *killer) ListAfter(ctx context.Context, prefix, after string, limit int) (l []store.ObjectInfo, err error) {
	err = k.do(func() error { l, err = k.Backend.ListAfter(ctx, prefix, after, limit); return err })
	return l, err
}

// TestKilled stops a compaction at each request and each transaction. All files are
// readable then, and the next sweeps do the rest.
func TestKilled(t *testing.T) {
	for at, last := 0, 0; at <= last; at++ {
		for _, after := range []bool{false, true} {
			w, m, is, id := halfEmpty(t, 69, 20, 4)
			more, second := m.together(names(20), 500)
			for _, i := range more[2:] {
				m.remove(i)
			}
			// One file is in both.
			both := metalog.NewContent(is[0].Content.Chunks[0], more[0].Content.Chunks[0])
			must[metalog.Result](t)(m.commit(&metalog.Write{Ino: is[0].Ino, Base: is[0].Ver, Ver: metalog.NewVersion(), Content: both, Parent: metalog.RootIno, Name: "f00", ParentName: "p", Mode: 0o600}))
			w.write()
			c, stop := context.WithCancel(ctx)
			k := &killer{Backend: w.b, at: at, after: after, stop: stop}
			o := m.options(k)
			o.Log = &commits{Log: m.log, before: func([]metalog.Op) error { return k.do(func() error { return nil }) }, after: func([]metalog.Op) error {
				return k.do(func() error { return nil })
			}}
			col := open(t, o)
			_, err := col.Run(c, Order{Act: true})
			if at == 0 {
				check(t, err)
				if last = k.n; last < 15 {
					t.Fatalf("only %d requests", last)
				}
			}
			stop()
			w.verify()
			w.days2(3, m.options(w.b))
			if n := w.packs(); n[id]+n[second] > 0 {
				t.Fatalf("killed at %d of %d, after it %v: files are in %v", at, last, after, n)
			}
			if at%5 == 0 {
				w.finish(m.options(w.b), id, second)
			}
			if t.Failed() {
				t.Fatalf("killed at %d of %d, after it %v", at, last, after)
			}
		}
	}
}

// days2 runs a new Collector on each of n days.
func (w *world) days2(n int, o Options) {
	w.t.Helper()
	for range n {
		w.ahead += day
		run(w.t, open(w.t, o), Order{Act: true})
		w.verify()
	}
}

// slowPut keeps the bodies, like an attempt that still goes on when the next one is
// done.
type slowPut struct {
	store.Backend
	bodies []io.ReadSeeker
	sums   []pack.Hash
}

func (s *slowPut) Put(ctx context.Context, key string, r io.Reader, n int64) error {
	b, err := io.ReadAll(r)
	if err != nil {
		return err
	}
	if x, ok := r.(io.ReadSeeker); ok {
		s.bodies, s.sums = append(s.bodies, x), append(s.sums, pack.Sum(b))
	}
	return s.Backend.Put(ctx, key, bytes.NewReader(b), n)
}

// TestManyFiles: one that has chunks in all packs, in several groups, and more files
// than one transaction has.
func TestManyFiles(t *testing.T) {
	w := newWorld(t, 70, 1)
	w.rules.minGain = 1
	m := w.machines[0]
	var old []pack.ID
	var all []metalog.Chunk
	for i := range 3 { // each keeps 6 of 15 MB, so two fit in a new one
		is, id := m.together(names(15), 1<<20)
		old = append(old, id)
		for _, x := range is[:6] {
			all = append(all, x.Content.Chunks...)
		}
		for _, x := range is[i:] {
			m.remove(x)
		}
	}
	const small = 2*moveOps + 50
	for i := range small {
		m.create(metalog.Inode{
			Ino: metalog.NewIno(), Parent: metalog.RootIno, Name: fmt.Sprint("small", i), Type: metalog.TypeFile, Ver: metalog.NewVersion(),
			Content: metalog.NewContent(all[i%len(all)]),
		})
	}
	m.create(metalog.Inode{
		Ino: metalog.NewIno(), Parent: metalog.RootIno, Name: "large", Type: metalog.TypeFile, Ver: metalog.NewVersion(), Content: metalog.NewContent(all...),
	})
	w.write()
	slow := &slowPut{Backend: w.b}
	o := m.options(slow)
	most := 0
	o.Log = &commits{Log: m.log, before: func(ops []metalog.Op) error {
		if isMove(ops) {
			most = max(most, len(ops))
		}
		return nil
	}}
	rep := run(t, open(t, o), Order{Act: true})
	for _, r := range slow.bodies {
		_, err := r.Seek(0, io.SeekStart)
		check(t, err)
		body := must[[]byte](t)(io.ReadAll(r))
		if !slices.Contains(slow.sums, pack.Sum(body)) {
			t.Error("a slow upload would store something else now")
		}
	}
	if most != moveOps {
		t.Errorf("%d files in one transaction", most)
	}
	if rep.Emptied != 3 || rep.Copied != 18<<20 || rep.Moved != small+1+0+1+2 {
		t.Errorf("%+v", rep)
	}
	n := w.packs()
	for _, id := range old {
		if n[id] > 0 {
			t.Errorf("%d chunks are still in %s", n[id], id)
		}
	}
	if len(n) != 2 {
		t.Errorf("the files are in %d packs", len(n))
	}
	w.verify()
}

// TestMovedOften: a chunk moves again and again, as what is beside it is deleted. Who has
// the first place still finds it, and what was copied is less than what got free.
func TestMovedOften(t *testing.T) {
	w := newWorld(t, 71, 2)
	w.rules.minGain = 1
	m := w.machines[0]
	is, first := m.together(names(128), 2000)
	place, _ := is[0].Content.Chunks[0].Ref()
	c := open(t, m.options(w.b))
	copied, freed, moves := int64(0), int64(0), 0
	for _, n := range []int{56, 24, 10, 4, 1} {
		for _, i := range is[n:] {
			m.remove(i)
		}
		is = is[:n]
		for range 40 {
			w.ahead += 12 * time.Hour
			rep := run(t, c, Order{Act: true})
			copied, freed, moves = copied+rep.Copied, freed+rep.Freed, moves+rep.Emptied
			w.verify()
			if !w.readable(place) {
				t.Fatalf("after %d moves the first place leads nowhere", moves)
			}
		}
	}
	if moves != 5 || copied > freed || w.exists(first) {
		t.Errorf("%d moves, %d bytes copied, %d free", moves, copied, freed)
	}
	for _, m := range w.machines {
		m.catchUp()
		check(t, m.st.View(ctx, func(v metalog.View) error {
			to, err := metalog.ResolveRef(v, place)
			if err != nil || w.packs()[to.Pack] == 0 {
				t.Errorf("%s: the first place leads to %+v, %v", m.name, to, err)
			}
			return nil
		}))
	}
}

var moved = flag.Int("moved", 0, "how many chunks TestRemapCost moves")

// TestRemapCost measures what remaps cost that nobody removes. Run it with -moved 100000.
func TestRemapCost(t *testing.T) {
	if *moved == 0 {
		t.Skip("needs -moved")
	}
	heap := func() int64 {
		var s runtime.MemStats
		for range 3 { // pools need more than one
			runtime.GC()
		}
		runtime.ReadMemStats(&s)
		return int64(s.HeapAlloc)
	}
	const perPack = 130 // of the usual size
	for _, n := range []int{0, *moved} {
		w := newWorld(t, 73, 0)
		dir := memDir(t)
		db := must[*nsdb.DB](t)(nsdb.Open(dir))
		l := must[*metalog.Log](t)(metalog.Open(ctx, metalog.Config{Backend: w.b, Space: testSpace, Host: "m", State: db}))
		stream := metalog.NewID()
		var ops []metalog.Op
		txn := uint64(0)
		for i := range *moved / perPack {
			from, to := pack.NewID(), pack.NewID()
			ops = append(ops, &metalog.AddPack{Pack: from, Size: 1 << 24, Kind: pack.KindData}, &metalog.AddPack{Pack: to, Size: 1 << 24, Kind: pack.KindData},
				&metalog.SetPackState{Pack: from, State: metalog.PackRetiring})
			for j := range min(perPack, n) {
				ops = append(ops, &metalog.RemapChunk{From: from, To: pack.Ref{Hash: pack.Sum(fmt.Append(nil, i, j)), Pack: to, Off: int64(16 + j<<17), Len: 1 << 17, StoredLen: 1 << 17}})
			}
			if len(ops) > 10_000 || i == *moved/perPack-1 {
				txn++
				must[metalog.Result](t)(l.Commit(ctx, metalog.Request{ID: metalog.TxnID{Stream: stream, N: txn}, Ops: ops}))
				ops = nil
			}
		}
		check(t, l.Close(ctx))
		check(t, db.Close())
		size := int64(0)
		check(t, filepath.WalkDir(dir, func(_ string, e fs.DirEntry, err error) error {
			if err == nil && !e.IsDir() {
				size += must[fs.FileInfo](t)(e.Info()).Size()
			}
			return err
		}))
		before := map[string]bool{}
		for _, o := range must[[]store.ObjectInfo](t)(w.b.List(ctx, "")) {
			before[o.Key] = true
		}
		start := time.Now()
		w.write()
		wrote := time.Since(start)
		stored := int64(0)
		for _, o := range must[[]store.ObjectInfo](t)(w.b.List(ctx, "")) {
			if !before[o.Key] {
				stored += o.Size
			}
		}
		h := heap()
		start = time.Now()
		root := must[*metalog.StoredRoot](t)(metalog.LoadRoot(ctx, w.b, testSpace))
		r := must[*checkpoint.Reader](t)(checkpoint.OpenReader(ctx, w.store(), root, 1))
		lists := must[*checkpoint.Lists](t)(r.Lists(ctx))
		took := time.Since(start)
		t.Logf("%d chunks moved: local index %d kB, checkpoint %d kB, written in %v, read in %v, with %d kB of memory",
			n, size>>10, stored>>10, wrote.Round(time.Millisecond), took.Round(time.Millisecond), (heap()-h)>>10)
		runtime.KeepAlive(lists)
		runtime.KeepAlive(w)
	}
}
