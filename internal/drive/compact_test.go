package drive

import (
	"bytes"
	"context"
	"fmt"
	"path/filepath"
	"testing"

	"github.com/tejaswankalluri/open-spacefs/internal/checkpoint"
	"github.com/tejaswankalluri/open-spacefs/internal/collector"
	"github.com/tejaswankalluri/open-spacefs/internal/metalog"
	"github.com/tejaswankalluri/open-spacefs/internal/pack"
	"github.com/tejaswankalluri/open-spacefs/internal/store"
)

// TestCompacted: photos were uploaded together, and all but two of them are deleted. The
// collector moves these: that of a drive, or one on a machine that has loaded nothing but
// the top of the tree. A machine that has both of them open, and one of them changed,
// notices nothing.
func TestCompacted(t *testing.T) {
	t.Parallel()
	for _, own := range []bool{true, false} {
		t.Run(fmt.Sprint(own), func(t *testing.T) {
			t.Parallel()
			testCompacted(t, own)
		})
	}
}

func testCompacted(t *testing.T, own bool) {
	b := newStore()
	f := &flaky{Backend: b}
	o := boot(t, testConfig(b, t.TempDir()))
	c := newCleaner(t, b)
	want := map[string]string{}
	ok(t, o.mkdir("dir"))
	o.flush()
	dir, err := o.Resolve(bg, "dir")
	ok(t, err)
	// How the upload shares out files depends on the timing, so this does it by hand.
	pb, err := pack.NewBuilder(pack.KindData)
	ok(t, err)
	id := pb.ID()
	ops := []metalog.Op{nil}
	for i := range 10 {
		n := fmt.Sprint("f", i)
		want["dir/"+n] = noise(300 << 10)
		ref, err := pb.Add([]byte(want["dir/"+n]))
		ok(t, err)
		ops = append(ops, &metalog.Create{ParentName: "dir", Inode: metalog.Inode{
			Ino: metalog.NewIno(), Parent: dir.ID, Name: n, Type: metalog.TypeFile, Ver: metalog.NewVersion(), Mode: 0o644,
			Content: metalog.NewContent(metalog.PackedChunk(ref)),
		}})
	}
	obj, err := pb.Seal()
	ok(t, err)
	ok(t, b.Put(bg, pack.Key("s", id), bytes.NewReader(obj), int64(len(obj))))
	ops[0] = &metalog.AddPack{Pack: id, Size: int64(len(obj)), Kind: pack.KindData}
	ok(t, c.commit(ops...))
	c.checkpoint()
	ok(t, o.ask())
	const read, changed = "dir/f0", "dir/f1"
	m := boot(t, noCache(testConfig(f, t.TempDir())))
	m.others = true
	hs := map[string]*Handle{}
	for _, p := range []string{read, changed} {
		h, err := m.open(p, Flags{Write: p == changed})
		ok(t, err)
		hs[p] = h
	}
	f.down.Store(true)
	_, err = hs[changed].WriteAt(bg, []byte("changed"), 100<<10)
	ok(t, err)
	for p := range want {
		if p != read && p != changed {
			ok(t, o.remove(p, false))
			delete(want, p)
		}
	}
	o.flush()
	c.checkpoint()

	var rep *collector.Report
	if own {
		rep, err = o.Collect(bg, collector.Order{Act: true})
	} else {
		rep, err = collectFromTop(t, b, c)
	}
	ok(t, err)
	if rep.Moved != 2 || rep.Emptied != 1 {
		t.Fatalf("%+v", rep)
	}
	c.drop(c.packs(metalog.PackRetiring)...)

	f.down.Store(false)
	s := want[changed]
	want[changed] = s[:100<<10] + "changed" + s[100<<10+7:]
	for p, h := range hs {
		var s string
		eventually(t, p, func() (err error) { s, err = readAll(h); return err })
		eq(t, "open "+p, s == want[p], true)
		ok(t, h.Close())
	}
	m.flush()
	ok(t, o.ask())
	n := boot(t, noCache(testConfig(b, t.TempDir())))
	for p, s := range want {
		eq(t, p, m.mustGetSoon(p) == s, true)
		eq(t, p+" over there", o.mustGetSoon(p) == s, true)
		eq(t, p+" on a new machine", n.mustGet(p) == s, true)
	}
	eq(t, "events", len(m.events), 0)
}

// collectFromTop runs a collector whose state has only what a checkpoint loads at first.
func collectFromTop(t *testing.T, b store.Backend, c *cleaner) (*collector.Report, error) {
	st := checkpoint.Store{Backend: b, Space: "s"}
	ns, err := checkpoint.Open(bg, checkpoint.Config{Store: st, Dir: t.TempDir(), Host: "c"})
	ok(t, err)
	defer ns.Close()
	l, err := metalog.Open(bg, metalog.Config{Backend: b, Space: "s", State: ns})
	ok(t, err)
	defer l.Close(bg)
	col, err := collector.Open(collector.Options{
		Store: st, Log: l, State: ns, File: filepath.Join(t.TempDir(), "collector.json"), Generation: "1",
		Checkpoint: func(context.Context) error { c.checkpoint(); return nil },
	})
	ok(t, err)
	return col.Run(bg, collector.Order{Act: true})
}
