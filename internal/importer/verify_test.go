package importer

import (
	"bytes"
	"context"
	"strings"
	"testing"

	"github.com/tejaswankalluri/open-spacefs/internal/metalog"
	"github.com/tejaswankalluri/open-spacefs/internal/scaletest"
	"github.com/tejaswankalluri/open-spacefs/internal/store"
)

// Verify finds every way in which the new drive can differ, and names the file.
func TestVerifyFindsDifferences(t *testing.T) {
	const path = "d0/e/f0"
	mode, mtime := uint32(0o600), int64(12345)
	for name, c := range map[string]struct {
		op   func(n *metalog.Inode, dir uint64) metalog.Op
		want string
	}{
		"nothing":      {},
		"file missing": {func(n *metalog.Inode, _ uint64) metalog.Op { return &metalog.Remove{Ino: n.Ino, Seen: n.Ver} }, path},
		"file renamed": {func(n *metalog.Inode, _ uint64) metalog.Op {
			return &metalog.Rename{Ino: n.Ino, Seen: n.Ver, SeenInLog: true, Parent: n.Parent, Name: "F0"}
		}, path},
		"other content": {func(n *metalog.Inode, _ uint64) metalog.Op {
			return &metalog.Write{Ino: n.Ino, Base: n.Ver, Ver: metalog.NewVersion(), Mtime: n.Mtime, Mode: n.Mode, Parent: n.Parent, Name: n.Name,
				Content: metalog.NewContent(metalog.InlineChunk([]byte{99}))} // as long as before
		}, path},
		"file mode": {func(n *metalog.Inode, _ uint64) metalog.Op {
			return &metalog.SetAttr{Ino: n.Ino, Seen: n.Ver, SeenInLog: true, Mode: &mode}
		}, path},
		"file time": {func(n *metalog.Inode, _ uint64) metalog.Op {
			return &metalog.SetAttr{Ino: n.Ino, Seen: n.Ver, SeenInLog: true, Mtime: &mtime}
		}, path},
		"folder mode": {func(_ *metalog.Inode, dir uint64) metalog.Op { return &metalog.SetAttr{Ino: dir, Mode: &mode} }, "d0/e"},
		"folder time": {func(_ *metalog.Inode, dir uint64) metalog.Op { return &metalog.SetAttr{Ino: dir, Mtime: &mtime} }, "d0/e"},
		"extra folder": {func(_ *metalog.Inode, dir uint64) metalog.Op {
			return &metalog.Create{Inode: metalog.Inode{Ino: metalog.NewIno(), Parent: dir, Name: "extra", Type: metalog.TypeDir, Mode: 0o755}}
		}, "d0/e/extra"},
		"extra symlink": {func(_ *metalog.Inode, dir uint64) metalog.Op {
			return &metalog.Create{Inode: metalog.Inode{Ino: metalog.NewIno(), Parent: dir, Name: "link", Type: metalog.TypeSymlink, Mode: 0o777, Target: "x"}}
		}, "d0/e/link"},
	} {
		t.Run(name, func(t *testing.T) {
			mem := store.NewMemory()
			smallDrive(t, mem)
			must[*Report](t)(Import(context.Background(), options(t, mem)))
			if c.op != nil {
				l, r := userLog(t, mem)
				f, _ := r.lookup(path)
				must[metalog.Result](t)(l.Commit(context.Background(), metalog.Request{
					ID: metalog.TxnID{Stream: metalog.NewID()}, Ops: []metalog.Op{c.op(f, f.Parent)},
				}))
				check(t, l.Close(context.Background()))
			}
			before := len(must[[]store.ObjectInfo](t)(mem.List(context.Background(), "")))
			v := must[*VerifyReport](t)(Verify(context.Background(), options(t, mem), VerifyOptions{}))
			if v.OK() != (c.op == nil) || !strings.Contains(strings.Join(v.Differences, "\n"), c.want) {
				t.Errorf("differences %q", v.Differences)
			}
			if v.SampledBytes != 0 || len(must[[]store.ObjectInfo](t)(mem.List(context.Background(), ""))) != before {
				t.Error("Verify read data or wrote something")
			}
		})
	}
}

// Only the sample can find a block whose bytes are wrong but whose size is right.
func TestVerifySample(t *testing.T) {
	mem := store.NewMemory()
	putFile(t, mem, "1", "f", bytes.Repeat([]byte("data"), 100), 1)
	putFile(t, mem, "2", "empty", nil, 1)
	o := options(t, mem)
	must[*Report](t)(Import(context.Background(), o))
	put(t, mem, firstBlock(t, mem, "1"), bytes.Repeat([]byte("DATA"), 100))
	if v := must[*VerifyReport](t)(Verify(context.Background(), o, VerifyOptions{})); !v.OK() {
		t.Errorf("found without reading data: %q", v.Differences)
	}
	v := must[*VerifyReport](t)(Verify(context.Background(), o, VerifyOptions{SampleFiles: 5}))
	if v.OK() || len(v.Differences) != 1 || !strings.Contains(v.Differences[0], `"f"`) {
		t.Errorf("differences %q", v.Differences)
	}
}

// Without a sample Verify downloads no block.
func TestVerifyReadsNoData(t *testing.T) {
	mem := store.NewMemory()
	smallDrive(t, mem)
	must[*Report](t)(Import(context.Background(), options(t, mem)))
	b := scaletest.Wrap(mem)
	b.Inject(&scaletest.Fault{Op: scaletest.OpGet, Match: func(k string) bool { return strings.HasPrefix(k, blocksPrefix(space)) }})
	if v := must[*VerifyReport](t)(Verify(context.Background(), options(t, b), VerifyOptions{})); !v.OK() {
		t.Errorf("%+v", v)
	}
}

func TestVerifyUnfinished(t *testing.T) {
	mem := store.NewMemory()
	smallDrive(t, mem)
	_, err := Import(context.Background(), serial(t, &dying{Backend: mem, nth: 4}))
	wantErr(t, err, errDead)
	if v := must[*VerifyReport](t)(Verify(context.Background(), options(t, mem), VerifyOptions{SampleFiles: 100})); v.OK() || v.Finished || len(v.Differences) == 0 {
		t.Errorf("%+v", v)
	}
}

// Everything is written, but the import died before it said so.
func TestVerifyBeforeFinish(t *testing.T) {
	mem := store.NewMemory()
	smallDrive(t, mem)
	d := &dying{Backend: mem}
	o := options(t, d)
	o.step = func(what string) {
		if what == "finishing" {
			d.dead = true
		}
	}
	_, err := Import(context.Background(), o)
	wantErr(t, err, errDead)
	if v := must[*VerifyReport](t)(Verify(context.Background(), options(t, mem), VerifyOptions{})); v.OK() || v.Finished || len(v.Differences) > 0 {
		t.Errorf("%+v", v)
	}
}
