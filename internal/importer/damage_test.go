package importer

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"math"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/tejaswankalluri/open-spacefs/internal/scaletest"
	"github.com/tejaswankalluri/open-spacefs/internal/store"
	"github.com/tejaswankalluri/open-spacefs/proto"
)

// edit changes the JSON of a manifest in ways the old code would not.
func edit(t testing.TB, b store.Backend, id string, fn func(map[string]any)) {
	t.Helper()
	d := json.NewDecoder(bytes.NewReader(get(t, b, proto.ManifestKey(space, id))))
	d.UseNumber()
	m := map[string]any{}
	check(t, d.Decode(&m))
	fn(m)
	put(t, b, proto.ManifestKey(space, id), must[[]byte](t)(json.Marshal(m)))
}

func firstBlock(t testing.TB, b store.Backend, id string) string {
	t.Helper()
	m := must[*proto.Manifest](t)(proto.Decode(bytes.NewReader(get(t, b, proto.ManifestKey(space, id)))))
	return proto.BlockKey(space, m.Blocks[0].Key)
}

func set(k string, v any) func(testing.TB, store.Backend, string) {
	return func(t testing.TB, b store.Backend, id string) { edit(t, b, id, func(m map[string]any) { m[k] = v }) }
}

// damages are the ways to break one file, and what the report must call it.
var damages = []struct {
	name string
	kind Kind
	do   func(t testing.TB, b store.Backend, id string)
}{
	{"empty manifest", Damaged, func(t testing.TB, b store.Backend, id string) {
		put(t, b, proto.ManifestKey(space, id), nil)
	}},
	{"half a manifest", Damaged, func(t testing.TB, b store.Backend, id string) {
		data := get(t, b, proto.ManifestKey(space, id))
		put(t, b, proto.ManifestKey(space, id), data[:len(data)/2])
	}},
	{"no JSON", Damaged, func(t testing.TB, b store.Backend, id string) {
		put(t, b, proto.ManifestKey(space, id), []byte("hello"))
	}},
	{"data after the end", Damaged, func(t testing.TB, b store.Backend, id string) {
		put(t, b, proto.ManifestKey(space, id), append(get(t, b, proto.ManifestKey(space, id)), "{}"...))
	}},
	{"version 0", Damaged, set("version", 0)},
	{"wrong size", Damaged, set("size", 1<<40)},
	{"negative size", Damaged, set("size", -1)},
	{"no blocks", Damaged, set("blocks", []any{})},
	{"no block size", Damaged, set("block_size", 0)},
	{"missing hash", Damaged, func(t testing.TB, b store.Backend, id string) {
		edit(t, b, id, func(m map[string]any) { m["blocks"].([]any)[0].(map[string]any)["key"] = "" })
	}},
	{"unknown field", Newer, set("format", 3)},
	{"unknown chunk hash", Newer, set("chunk_hash", "blake3")},
	{"unknown file hash", Newer, set("file_hash", "md5-00")},
	{"other ID", WrongID, set("file_uuid", "another")},
	{"path with ..", BadPath, set("path", "a/../b")},
	{"path with .", BadPath, set("path", "./b")},
	{"empty part", BadPath, set("path", "a//b")},
	{"absolute path", BadPath, set("path", "/etc/passwd")},
	{"trailing slash", BadPath, set("path", "a/")},
	{"no path", BadPath, set("path", "")},
	{"long name", BadName, set("path", "x/"+strings.Repeat("n", 256))},
	{"zero byte", BadName, set("path", "a\x00b")},
	{"name of the guard", BadName, set("path", GuardName)},
	{"folder with the name of the guard", BadName, set("path", GuardName+"/x")},
	{"missing block", MissingBlock, func(t testing.TB, b store.Backend, id string) {
		check(t, b.Delete(context.Background(), firstBlock(t, b, id)))
	}},
	{"short block", WrongBlockSize, func(t testing.TB, b store.Backend, id string) {
		k := firstBlock(t, b, id)
		data := get(t, b, k)
		put(t, b, k, data[:len(data)-1])
	}},
	{"long block", WrongBlockSize, func(t testing.TB, b store.Backend, id string) {
		k := firstBlock(t, b, id)
		put(t, b, k, append(get(t, b, k), 0))
	}},
	{"empty block", WrongBlockSize, func(t testing.TB, b store.Backend, id string) {
		put(t, b, firstBlock(t, b, id), nil)
	}},
}

func TestEachDamage(t *testing.T) {
	for _, d := range damages {
		t.Run(d.name, func(t *testing.T) {
			mem := store.NewMemory()
			putFile(t, mem, "good", "dir/good", []byte("good"), 5)
			putFile(t, mem, "bad", "dir/bad", []byte("bad"), 6)
			d.do(t, mem, "bad")
			before := snapshot(t, mem)
			good := drive{"dir/good": {[]byte("good"), 5}}
			o := options(t, mem)

			dry := must[*Report](t)(DryRun(context.Background(), o))
			rep, err := Import(context.Background(), o)
			wantErr(t, err, ErrProblems)
			if len(rep.Problems) != 1 || rep.Problems[0].Kind != d.kind || rep.Finished || rep.Files != 1 {
				t.Fatalf("report %+v", rep)
			}
			if !strings.Contains(rep.Problems[0].String(), "bad") && rep.Problems[0].Kind != MissingBlock && rep.Problems[0].Kind != WrongBlockSize {
				t.Errorf("the problem does not name the file: %s", rep.Problems[0])
			}
			if !slices.Equal(dry.Problems, rep.Problems) || dry.ProblemsID() != rep.ProblemsID() {
				t.Errorf("dry run: %v, import: %v", dry.Problems, rep.Problems)
			}
			r := replicaOf(t, mem)
			if r.status() != Unfinished {
				t.Fatalf("status %v", r.status())
			}
			if n, _ := r.lookup(GuardName); n == nil {
				t.Error("no guard in the unfinished drive")
			}

			// Only exactly these problems can be accepted.
			o.Accept = "0123456789abcdef"
			_, err = Import(context.Background(), o)
			wantErr(t, err, ErrProblems)
			o.Accept = rep.ProblemsID()
			rep = must[*Report](t)(Import(context.Background(), o))
			if !rep.Finished || !rep.Resumed || len(rep.Problems) != 1 {
				t.Errorf("report %+v", rep)
			}
			r = replicaOf(t, mem)
			r.want(good, map[string]int64{"": 5, "dir": 5})
			if v := must[*VerifyReport](t)(Verify(context.Background(), o, VerifyOptions{})); !v.OK() || len(v.Problems) != 1 {
				t.Errorf("verify %+v", v)
			}
			wantSame(t, before, snapshot(t, mem))
		})
	}
}

// An accepted set of problems must not let a new one pass.
func TestAcceptIsExact(t *testing.T) {
	mem := store.NewMemory()
	for _, id := range []string{"a", "b", "c"} {
		putFile(t, mem, id, id, []byte(id), 1)
	}
	set("version", 0)(t, mem, "a")
	o := options(t, mem)
	rep, err := Import(context.Background(), o)
	wantErr(t, err, ErrProblems)
	o.Accept = rep.ProblemsID()
	set("version", 0)(t, mem, "b")
	_, err = Import(context.Background(), o)
	wantErr(t, err, ErrProblems)
	// The same file, broken in another way.
	putFile(t, mem, "b", "b", []byte("b"), 1)
	set("version", -1)(t, mem, "a")
	_, err = Import(context.Background(), o)
	wantErr(t, err, ErrProblems)
	if s := replicaOf(t, mem).status(); s != Unfinished {
		t.Fatalf("status %v", s)
	}
	putFile(t, mem, "a", "a", []byte("a"), 1)
	must[*Report](t)(Import(context.Background(), o))
}

func TestCollisions(t *testing.T) {
	mem := store.NewMemory()
	putFile(t, mem, "1", "x", []byte("file"), 1)
	putFile(t, mem, "2", "x/y", []byte("file and folder"), 2)
	putFile(t, mem, "3", "x/y/z", []byte("in a folder"), 3)
	putFile(t, mem, "4", "twice", []byte("old"), 4)
	time.Sleep(2 * time.Millisecond)
	putFile(t, mem, "5", "twice", []byte("new"), 5)
	putFile(t, mem, "6", "Twice", []byte("other case"), 6)
	rep, err := Import(context.Background(), options(t, mem))
	wantErr(t, err, ErrProblems)
	var got []string
	for _, p := range rep.Problems {
		got = append(got, fmt.Sprint(p.Kind, " ", p.Path, " ", p.Key))
	}
	want := []string{
		fmt.Sprint(SamePath, " twice ", proto.ManifestKey(space, "4")),
		fmt.Sprint(FileIsFolder, " x ", proto.ManifestKey(space, "1")),
		fmt.Sprint(FileIsFolder, " x/y ", proto.ManifestKey(space, "2")),
	}
	if !slices.Equal(got, want) {
		t.Errorf("problems %q", got)
	}
	o := options(t, mem)
	o.Accept = rep.ProblemsID()
	must[*Report](t)(Import(context.Background(), o))
	replicaOf(t, mem).want(drive{
		"x/y/z": {[]byte("in a folder"), 3}, "twice": {[]byte("new"), 5}, "Twice": {[]byte("other case"), 6},
	}, map[string]int64{"": 6, "x": 3, "x/y": 3})
}

func TestNotices(t *testing.T) {
	mem := store.NewMemory()
	putFile(t, mem, "1", "moved here", []byte("a"), 1)
	set("space", "elsewhere")(t, mem, "1")
	putFile(t, mem, "2", "late", []byte("b"), 2)
	set("mtime_unix", int64(math.MaxInt64))(t, mem, "2")
	put(t, mem, filesPrefix(space)+"notes.txt", []byte("?"))
	put(t, mem, filesPrefix(space)+"sub/x.manifest.json", []byte("?"))
	put(t, mem, blocksPrefix(space)+"not-a-block", []byte("?"))
	rep := must[*Report](t)(Import(context.Background(), options(t, mem)))
	var kinds []Kind
	for _, n := range rep.Notices {
		kinds = append(kinds, n.Kind)
	}
	slices.Sort(kinds)
	if !slices.Equal(kinds, []Kind{OtherSpace, OddTime, Stray, Stray}) || !rep.Finished {
		t.Errorf("notices %v", rep.Notices)
	}
	replicaOf(t, mem).want(drive{"moved here": {[]byte("a"), 1}, "late": {[]byte("b"), math.MaxInt64 / int64(time.Second)}}, nil)
}

// A file that an earlier run imported must not disappear because its manifest is
// damaged now: the new drive has the only good copy of it.
func TestLeftoverIsKept(t *testing.T) {
	mem := store.NewMemory()
	putFile(t, mem, "1", "d/precious", []byte("a"), 1)
	putFile(t, mem, "2", "bad", []byte("b"), 2)
	set("version", 0)(t, mem, "2")
	o := options(t, mem)
	_, err := Import(context.Background(), o)
	wantErr(t, err, ErrProblems)
	set("version", 0)(t, mem, "1")
	putFile(t, mem, "3", "d", []byte("wants its place"), 3)
	rep, err := Import(context.Background(), o)
	wantErr(t, err, ErrProblems)
	var kinds []Kind
	for _, p := range rep.Problems {
		kinds = append(kinds, p.Kind)
	}
	if !slices.Equal(kinds, []Kind{Damaged, InTheWay, Leftover, Damaged}) {
		t.Errorf("problems %v", rep.Problems)
	}
	if n, _ := replicaOf(t, mem).lookup("d/precious"); n == nil {
		t.Fatal("it is gone")
	}
	// With the manifests in order it is what the old drive says.
	set("version", 7)(t, mem, "1")
	set("version", 7)(t, mem, "2")
	check(t, mem.Delete(context.Background(), proto.ManifestKey(space, "3")))
	rep = must[*Report](t)(Import(context.Background(), o))
	files, folders := oldDriveOf(t, mem)
	replicaOf(t, mem).want(files, folders)
	if rep.Created != 1 || rep.Removed != 0 {
		t.Errorf("report %+v", rep)
	}
}

func TestFailedReads(t *testing.T) {
	mem := store.NewMemory()
	for i := range 30 {
		putFile(t, mem, fmt.Sprintf("id%02d", i), fmt.Sprintf("f%02d", i), []byte{1, byte(i)}, 1)
	}
	files, folders := oldDriveOf(t, mem)
	key := proto.ManifestKey(space, "id07")
	broken := func(fs ...*scaletest.Fault) Options {
		b := scaletest.Wrap(mem)
		for _, f := range fs {
			b.Inject(f)
		}
		return options(t, b)
	}
	only := func(k string) bool { return k == key }

	// One manifest cannot be read at all.
	rep, err := Import(context.Background(), broken(&scaletest.Fault{Op: scaletest.OpGet, Match: only}))
	wantErr(t, err, ErrProblems)
	if len(rep.Problems) != 1 || rep.Problems[0].Kind != Unreadable || rep.Problems[0].Key != key || rep.Files != 29 {
		t.Errorf("report %+v", rep)
	}
	// None can: that is no property of the files.
	rep, err = Import(context.Background(), broken(&scaletest.Fault{Op: scaletest.OpGet, Match: func(k string) bool {
		return strings.HasPrefix(k, filesPrefix(space))
	}}))
	if !errors.Is(err, scaletest.ErrInjected) || rep.Files > 0 {
		t.Errorf("err %v, report %+v", err, rep)
	}
	// Listings that fail must not look like empty ones.
	for _, prefix := range []string{filesPrefix(space), blocksPrefix(space)} {
		for pass := range 2 { // reading, and confirming
			seen := 0
			rep, err = Import(context.Background(), broken(&scaletest.Fault{Op: scaletest.OpList, Match: func(k string) bool {
				if !strings.HasPrefix(k, prefix) {
					return false
				}
				seen++
				return seen > pass && seen <= pass+readAttempts
			}}))
			if !errors.Is(err, scaletest.ErrInjected) || rep != nil && rep.Finished {
				t.Errorf("listing %d of %s failed: err %v, report %+v", pass, prefix, err, rep)
			}
		}
	}
	// Answers that break off, with and without saying so, are repeated.
	rep = must[*Report](t)(Import(context.Background(), broken(
		&scaletest.Fault{Op: scaletest.OpGet, Match: only, Nth: 1, When: scaletest.BodyTruncate, AfterBytes: 20},
		&scaletest.Fault{Op: scaletest.OpGet, Match: only, Nth: 1, When: scaletest.BodyError, AfterBytes: 50, Err: io.ErrUnexpectedEOF},
	)))
	if !rep.Finished {
		t.Errorf("report %+v", rep)
	}
	replicaOf(t, mem).want(files, folders)
}

// Random drives with random damage: every file is right or named in the report.
func TestRandomDamage(t *testing.T) {
	t.Parallel()
	rounds := some(100, 8)
	names := []string{"a", "b", "A", "c.txt", "\u00e9", "e\u0301", " ", "..x", "...", "-", "\\", "\xf0\x9f\x98\x80"}
	for seed := range uint64(rounds) {
		rng := newRand(seed)
		mem := store.NewMemory()
		truth := map[string]file{} // by ID
		paths := map[string]string{}
		hurt := map[string]string{}
		var ids []string
		for i := range 1 + rng.IntN(25) {
			var parts []string
			for range 1 + rng.IntN(3) {
				parts = append(parts, names[rng.IntN(len(names))])
			}
			id := fmt.Sprintf("id%d", i)
			// Few different contents, so that files share blocks.
			f := file{bytes.Repeat([]byte{byte(rng.IntN(6))}, rng.IntN(4)), rng.Int64N(1e9)}
			if rng.IntN(10) == 0 {
				f.data = randomBytes(rng, blockSize+rng.IntN(blockSize))
			}
			putFile(t, mem, id, strings.Join(parts, "/"), f.data, f.mtime)
			truth[id], paths[id] = f, strings.Join(parts, "/")
			ids = append(ids, id)
		}
		for _, id := range ids {
			d := damages[rng.IntN(len(damages))]
			if rng.IntN(4) > 0 || len(truth[id].data) == 0 {
				continue
			}
			if d.kind == MissingBlock || d.kind == WrongBlockSize {
				if _, err := mem.Stat(context.Background(), firstBlock(t, mem, id)); err != nil {
					continue // done already, for a file with the same block
				}
			}
			d.do(t, mem, id)
			hurt[id] = d.name
		}
		before := snapshot(t, mem)

		o := options(t, mem)
		rep, err := Import(context.Background(), o)
		if len(rep.Problems) > 0 {
			wantErr(t, err, ErrProblems)
			o.Accept = rep.ProblemsID()
			rep, err = Import(context.Background(), o)
		}
		check(t, err)
		listed := map[string]bool{}
		for _, p := range rep.Problems {
			listed[p.Key] = true
		}
		right := drive{}
		for _, id := range ids {
			if hurt[id] != "" && !listed[proto.ManifestKey(space, id)] {
				t.Errorf("seed %d: %q has %q and is not reported", seed, paths[id], hurt[id])
			}
			if !listed[proto.ManifestKey(space, id)] {
				if _, ok := right[paths[id]]; ok {
					t.Errorf("seed %d: two files of path %q", seed, paths[id])
				}
				right[paths[id]] = truth[id]
			}
		}
		replicaOf(t, mem).want(right, nil)
		wantSame(t, before, snapshot(t, mem))
		if len(rep.Problems) == 0 { // then the old client can tell, too
			files, folders := oldDriveOf(t, mem)
			if !maps.EqualFunc(files, right, func(a, b file) bool { return a.mtime == b.mtime && bytes.Equal(a.data, b.data) }) {
				t.Errorf("seed %d: the test disagrees with the old client", seed)
			}
			replicaOf(t, mem).want(files, folders)
		}
		if t.Failed() {
			t.FailNow()
		}
	}
}
