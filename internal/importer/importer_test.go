package importer

import (
	"context"
	"fmt"
	"strings"
	"testing"

	"github.com/tejaswankalluri/open-spacefs/internal/store"
	"github.com/tejaswankalluri/open-spacefs/proto"
)

// fill writes a drive with everything the old format can hold, in v1 or v2.
func fill(o *oldClient, seed uint64, cdc func() bool) {
	rng := newRand(seed)
	big := randomBytes(rng, 5<<20+12345)
	files := map[string][]byte{
		"empty":                       nil,
		"one byte":                    {7},
		"a/b/c/deep.txt":              []byte("deep"),
		"a/b/other.txt":               []byte("other"),
		"a/Name":                      []byte("upper"),
		"a/name":                      []byte("lower"),
		"caf\u00e9":                   []byte("composed"),
		"cafe\u0301":                  []byte("decomposed"),
		"block":                       randomBytes(rng, blockSize),
		"block+1":                     randomBytes(rng, blockSize+1),
		"zeros":                       make([]byte, 3*blockSize+5),
		"big.bin":                     big,
		"copy of big.bin":             big,
		strings.Repeat("n", 255):      []byte("longest name"),
		"odd \\ \"names\"\n\t<&>/..x": []byte("odd"),
	}
	for path, data := range files {
		o.write(path, data, cdc())
	}
	// Files that were changed later.
	edited := append(append([]byte("new start"), big[:2<<20]...), big[3<<20:]...)
	o.write("a/edited", big, cdc())
	o.write("a/edited", edited, cdc())
	o.write("a/shrunk", big, cdc())
	o.write("a/shrunk", big[:blockSize+100], cdc())
	o.write("old name", []byte("moved"), cdc())
	o.rename("old name", "new/name")
	o.write("removed", []byte("gone"), cdc())
	o.remove("removed")
	for i, id := range o.ids {
		o.change(id, func(m *proto.Manifest) { m.MtimeUnix = 1_600_000_000 + int64(len(i))*1000 - 1e9*int64(len(i)%3) })
	}
}

func TestImport(t *testing.T) {
	alternate := 0
	for name, cdc := range map[string]func() bool{
		"v1":    func() bool { return false },
		"v2":    func() bool { return true },
		"mixed": func() bool { alternate++; return alternate%2 == 0 },
	} {
		if raceEnabled && name != "mixed" { // it has both kinds
			continue
		}
		t.Run(name, func(t *testing.T) {
			mem := store.NewMemory()
			fill(newOldClient(t, mem), 1, cdc)
			files, folders := oldDriveOf(t, mem)
			before := snapshot(t, mem)

			o := options(t, mem)
			dry := must[*Report](t)(DryRun(context.Background(), o))
			if after := must[[]store.ObjectInfo](t)(mem.List(context.Background(), "")); len(after) != len(before) {
				t.Fatal("the dry run wrote something")
			}
			rep := must[*Report](t)(Import(context.Background(), o))
			if !rep.Finished || len(rep.Problems)+len(rep.Notices) > 0 || rep.Files != len(files) || rep.Manifests != len(files) {
				t.Fatalf("report %+v", rep)
			}
			if dry.Files != rep.Files || dry.Folders != rep.Folders || dry.Bytes != rep.Bytes || dry.Blocks != rep.Blocks ||
				dry.Created != rep.Created || dry.Finished || dry.Updated != rep.Updated {
				t.Errorf("dry run says\n%+v, the import\n%+v", dry, rep)
			}
			if e, u := dry.Estimate, rep.Used; e.A < u.A || e.A > u.A+1 || e.B < u.B || e.B > u.B+1 {
				t.Errorf("estimate %+v, used %+v", e, u)
			}
			r := replicaOf(t, mem)
			r.want(files, folders)
			if r.status() != Finished {
				t.Errorf("status %v", r.status())
			}
			wantSame(t, before, snapshot(t, mem))

			v := must[*VerifyReport](t)(Verify(context.Background(), o, VerifyOptions{SampleFiles: 1000}))
			if !v.OK() || v.SampledFiles != len(files) || v.SampledBytes != rep.Bytes {
				t.Errorf("verify: %+v", v)
			}

			// Once is enough.
			_, err := Import(context.Background(), o)
			wantErr(t, err, ErrFinished)
			if r2 := replicaOf(t, mem); r2.Digest() != r.Digest() {
				t.Error("the second import changed something")
			}
		})
	}
}

func TestNothingToImport(t *testing.T) {
	mem := store.NewMemory()
	_, err := Import(context.Background(), options(t, mem))
	wantErr(t, err, ErrNothing)
	if n := len(must[[]store.ObjectInfo](t)(mem.List(context.Background(), ""))); n > 0 {
		t.Errorf("%d objects written", n)
	}
	for _, s := range []string{"", ".", "..", "a/b", "a\\b"} {
		o := options(t, mem)
		o.Space = s
		if _, err := Import(context.Background(), o); err == nil {
			t.Errorf("space %q accepted", s)
		}
	}
	_, err = Verify(context.Background(), options(t, mem), VerifyOptions{})
	wantErr(t, err, ErrNotImported)
}

func TestCancel(t *testing.T) {
	mem := store.NewMemory()
	for i := range 40 {
		putFile(t, mem, fmt.Sprintf("id%d", i), fmt.Sprintf("d%d/f%d", i%3, i), []byte{byte(i)}, int64(i))
	}
	files, folders := oldDriveOf(t, mem)
	for stop := 1; ; stop++ {
		ctx, cancel := context.WithCancel(context.Background())
		o := options(t, mem)
		o.txnOps, o.queueBytes = 5, 1
		e := events{fn: func(n int, _ string) {
			if n == stop {
				cancel()
			}
		}}
		e.hook(&o)
		rep, err := Import(ctx, o)
		cancel()
		if err == nil {
			if e.n >= stop || !rep.Finished {
				t.Fatalf("finished although it was cancelled at event %d of %d", stop, e.n)
			}
			break
		}
		wantErr(t, err, context.Canceled)
		if stop > 300 {
			t.Fatal("no end")
		}
	}
	replicaOf(t, mem).want(files, folders)
}
