package importer

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/tejaswankalluri/open-spacefs/internal/meta"
	"github.com/tejaswankalluri/open-spacefs/internal/metalog"
	"github.com/tejaswankalluri/open-spacefs/internal/pack"
	"github.com/tejaswankalluri/open-spacefs/internal/pipeline"
	"github.com/tejaswankalluri/open-spacefs/internal/store"
	"github.com/tejaswankalluri/open-spacefs/proto"
)

func commitForeign(t testing.TB, b store.Backend, ops ...metalog.Op) {
	t.Helper()
	l, _ := userLog(t, b)
	must[metalog.Result](t)(l.Commit(context.Background(), metalog.Request{ID: metalog.TxnID{Stream: metalog.NewID()}, Ops: ops}))
	check(t, l.Close(context.Background()))
}

func userFile(name string) metalog.Op {
	return &metalog.Create{Inode: metalog.Inode{
		Ino: metalog.NewIno(), Parent: metalog.RootIno, Name: name, Type: metalog.TypeFile, Mode: 0o600,
		Ver: metalog.NewVersion(), Content: metalog.NewContent(metalog.InlineChunk([]byte("mine"))),
	}}
}

func kinds(ps []Problem) (out []Kind) {
	for _, p := range ps {
		out = append(out, p.Kind)
	}
	return out
}

func warned(r *Report, s string) bool {
	return slices.ContainsFunc(r.Warnings, func(w string) bool { return strings.Contains(w, s) })
}

// Something else writes to the unfinished drive at any moment, while the old drive
// changes and a damaged manifest is repaired. The file is never deleted, and the
// import does not finish with it, unless it came in the same moment as the finish.
func TestForeignWriteAtAnyMoment(t *testing.T) {
	refused := 0
	for stop := 1; ; stop++ {
		mem := store.NewMemory()
		smallDrive(t, mem)
		putFile(t, mem, "bad", "bad", []byte("b"), 2)
		set("version", 0)(t, mem, "bad")
		o := serial(t, mem)
		fired, begun, repaired := false, false, false
		e := events{fn: func(n int, what string) {
			begun = begun || what == "claimed"
			if n >= stop && begun && !fired {
				fired = true
				commitForeign(t, mem, userFile("user file"))
			}
			if what == "written" && !repaired {
				repaired = true
				putFile(t, mem, "bad", "bad", []byte("b"), 2)
				check(t, mem.Delete(context.Background(), proto.ManifestKey(space, "id3")))
			}
		}}
		e.hook(&o)
		rep, err := Import(context.Background(), o)
		if !fired {
			check(t, err)
			if refused < 10 {
				t.Errorf("refused %d times", refused)
			}
			return
		}
		if n, _ := replicaOf(t, mem).lookup("user file"); n == nil {
			t.Fatalf("event %d: the file was deleted; err %v", stop, err)
		}
		if err == nil || rep.Finished {
			t.Fatalf("event %d: finished", stop)
		}
		wantErr(t, err, ErrForeign)
		refused++
	}
}

// beforePut runs fn right before the nth PutIfAbsent.
type beforePut struct {
	store.Backend
	fn func(n int)
	n  int
}

func (b *beforePut) PutIfAbsent(ctx context.Context, key string, body []byte) (string, error) {
	b.n++
	b.fn(b.n)
	return b.Backend.PutIfAbsent(ctx, key, body)
}

// The same between the last check and any write itself, where only the log can
// decide.
func TestForeignWriteBeforePut(t *testing.T) {
	for nth := 2; ; nth++ {
		mem := store.NewMemory()
		smallDrive(t, mem)
		fired := false
		b := &beforePut{Backend: mem, fn: func(n int) {
			if n == nth {
				fired = true
				commitForeign(t, mem, userFile("user file"))
			}
		}}
		rep, err := Import(context.Background(), serial(t, b))
		if !fired {
			check(t, err)
			break
		}
		r := replicaOf(t, mem)
		if n, _ := r.lookup("user file"); n == nil {
			t.Fatalf("write %d: the file was deleted", nth)
		}
		if err == nil { // it came right before the finish: all is there, and the report says so
			if !warned(rep, WarnForeign) || r.status() != Finished {
				t.Errorf("write %d: %+v", nth, rep)
			}
			continue
		}
		if !errors.Is(err, ErrForeign) && !(nth == 2 && errors.Is(err, ErrInUse)) { // 1 is ROOT, 2 the start
			t.Fatalf("write %d: %v", nth, err)
		}
		wantErr(t, ready(t, mem), map[bool]error{true: ErrOldFiles, false: ErrUnfinished}[nth == 2])
		if n, _ := replicaOf(t, mem).lookup(GuardName); nth == 2 && n != nil {
			t.Error("the import leaves its guard in a drive in use")
		}
	}
}

// Only the import that made the guard counts as one, whatever else touches it.
func TestForeignTouchesGuard(t *testing.T) {
	now := int64(1)
	for name, ops := range map[string]func(g uint64) []metalog.Op{
		"first": func(g uint64) []metalog.Op {
			return []metalog.Op{&metalog.SetAttr{Ino: g, Mtime: &now}, userFile("user file")}
		},
		"last": func(g uint64) []metalog.Op {
			return []metalog.Op{userFile("user file"), &metalog.SetAttr{Ino: g, Mtime: &now}}
		},
		"replaced": func(g uint64) []metalog.Op {
			return []metalog.Op{&metalog.SetAttr{Ino: g, Mtime: &now}, &metalog.Remove{Ino: g}, userFile("user file"),
				&metalog.Create{Inode: metalog.Inode{Ino: metalog.NewIno(), Parent: metalog.RootIno, Name: GuardName,
					Type: metalog.TypeSymlink, Mode: 0o777, Target: "a copy"}}}
		},
	} {
		t.Run(name, func(t *testing.T) {
			mem := store.NewMemory()
			smallDrive(t, mem)
			_, err := Import(context.Background(), serial(t, &dying{Backend: mem, nth: 4}))
			wantErr(t, err, errDead)
			g, _ := replicaOf(t, mem).lookup(GuardName)
			commitForeign(t, mem, ops(g.Ino)...)
			_, err = Import(context.Background(), serial(t, mem))
			wantErr(t, err, ErrForeign)
			if n, _ := replicaOf(t, mem).lookup("user file"); n == nil {
				t.Error("deleted")
			}
		})
	}
}

// The import stops as soon as it can know of somebody else's write.
func TestForeignWriteStopsImport(t *testing.T) {
	for _, at := range []string{"check", "claimed", "submitted"} {
		mem := store.NewMemory()
		smallDrive(t, mem)
		o, fired := serial(t, mem), false
		hit := func(what string) {
			if what == at && !fired {
				fired = true
				commitForeign(t, mem, userFile("user file"))
			}
		}
		o.step = hit
		o.Progress = func(p Progress) { hit(p.Phase) }
		_, err := Import(context.Background(), o)
		wantErr(t, err, map[bool]error{true: ErrInUse, false: ErrForeign}[at == "check"])
		r, files, folders := replicaOf(t, mem), 0, 0
		for i := range 8 {
			if n, _ := r.lookup(fmt.Sprintf("d%d/e/f%d", i%3, i)); n != nil {
				files++
			}
		}
		if n, _ := r.lookup("d0"); n != nil {
			folders++
		}
		if files == 8 || at != "submitted" && folders > 0 {
			t.Errorf("%s: %d files and %d folders were written", at, files, folders)
		}
	}
}

// If what was written is not what it should be, the import does not finish.
func TestMismatchAfterWrite(t *testing.T) {
	mem := store.NewMemory()
	smallDrive(t, mem)
	o := options(t, mem)
	b := must[*counted](t)(o.prepare())
	im := &importer{o: o, b: b, old: o.old(b), state: newState()}
	im.o.Progress = func(p Progress) {
		if p.Phase == "write" && p.Done == p.Total {
			im.state.mu.Lock()
			for _, n := range im.state.nodes {
				if n.name == "f3" {
					n.sum[0]++
				}
			}
			im.state.mu.Unlock()
		}
	}
	rep, err := im.run(context.Background(), false)
	wantErr(t, err, ErrMismatch)
	if rep.Finished || replicaOf(t, mem).status() != Unfinished || !strings.Contains(err.Error(), "f3") {
		t.Errorf("err %v, report %+v", err, rep)
	}
}

// The last line of defence: even if all checks failed, an import does not remove
// what no import made.
func TestRemovesOnlyItsOwn(t *testing.T) {
	mem := store.NewMemory()
	smallDrive(t, mem)
	_, err := Import(context.Background(), serial(t, &dying{Backend: mem, nth: 4}))
	wantErr(t, err, errDead)
	commitForeign(t, mem, userFile("user file"))
	n, _ := replicaOf(t, mem).lookup("user file")

	o := options(t, mem)
	b := must[*counted](t)(o.prepare())
	im := &importer{o: o, b: b, old: o.old(b), state: newState(), stream: metalog.NewID()}
	check(t, im.open(context.Background(), false))
	defer im.log.Close(context.Background())
	err = im.write(context.Background(), &tree{}, &comparison{changes: []change{{act: actRemove, ino: n.Ino, ver: n.Ver}}})
	wantErr(t, err, ErrForeign)
	im.state.foreign = "" // as if nobody had noticed
	im.guard = im.state.guard
	err = im.write(context.Background(), &tree{}, &comparison{changes: []change{{act: actRemove, ino: n.Ino, ver: n.Ver}}})
	wantErr(t, err, ErrForeign)
	if n, _ := replicaOf(t, mem).lookup("user file"); n == nil {
		t.Error("deleted")
	}
}

// A block that gets another size while the import runs.
func TestBlockResizedDuringImport(t *testing.T) {
	mem := store.NewMemory()
	smallDrive(t, mem)
	o := serial(t, mem)
	once := false
	o.step = func(what string) {
		if what == "written" && !once {
			once = true
			put(t, mem, firstBlock(t, mem, "id3"), []byte("longer"))
		}
	}
	rep, err := Import(context.Background(), o)
	wantErr(t, err, ErrProblems)
	if rep.Rounds != 2 || !slices.Equal(kinds(rep.Problems), []Kind{WrongBlockSize}) {
		t.Errorf("report %+v", rep)
	}
}

func TestProblemsID(t *testing.T) {
	base := Problem{Kind: Damaged, Key: "k", Path: "p", etag: "e", Imported: "i", with: "w"}
	ids := map[string]bool{(&Report{}).ProblemsID(): true, (&Report{Problems: []Problem{base}}).ProblemsID(): true}
	for _, fn := range []func(*Problem){
		func(p *Problem) { p.Kind = Newer }, func(p *Problem) { p.Key = "x" }, func(p *Problem) { p.Path = "x" },
		func(p *Problem) { p.etag = "x" }, func(p *Problem) { p.Imported = "x" }, func(p *Problem) { p.with = "x" },
	} {
		p := base
		fn(&p)
		ids[(&Report{Problems: []Problem{p}}).ProblemsID()] = true
	}
	if len(ids) != 8 {
		t.Errorf("%d different IDs, want 8", len(ids))
	}
}

func TestUnclear(t *testing.T) {
	for k, want := range map[Kind]bool{
		Unreadable: true, Damaged: true, Newer: true, WrongID: true, BadPath: true, TooLarge: true, Emptied: true,
		BadName: false, MissingBlock: false, WrongBlockSize: false, FileIsFolder: false, SamePath: false,
	} {
		if unclear([]Problem{{Kind: SamePath}, {Kind: k, Path: "known"}}) != want {
			t.Errorf("%s: want %v", k, want)
		}
	}
}

// Accepting "name taken by a leftover" must not cover a later version of the file.
func TestAcceptInTheWay(t *testing.T) {
	mem := store.NewMemory()
	putFile(t, mem, "1", "d/precious", []byte("a"), 1)
	putFile(t, mem, "2", "bad", []byte("b"), 2)
	set("version", 0)(t, mem, "2")
	o := options(t, mem)
	_, err := Import(context.Background(), o)
	wantErr(t, err, ErrProblems)
	set("version", 0)(t, mem, "1")
	putFile(t, mem, "3", "d", []byte("draft"), 3)
	rep, err := Import(context.Background(), o)
	wantErr(t, err, ErrProblems)
	o.Accept = rep.ProblemsID()
	putFile(t, mem, "3", "d", []byte("final"), 3)
	rep, err = Import(context.Background(), o)
	wantErr(t, err, ErrProblems)

	// Accepted as it is now, it can be finished, and Verify agrees.
	o.Accept = rep.ProblemsID()
	must[*Report](t)(Import(context.Background(), o))
	if v := must[*VerifyReport](t)(Verify(context.Background(), o, VerifyOptions{})); !v.OK() {
		t.Errorf("verify: %q, %v", v.Differences, v.Problems)
	}
	o.Accept = ""
	if v := must[*VerifyReport](t)(Verify(context.Background(), o, VerifyOptions{})); v.OK() {
		t.Error("Verify says OK to problems that nobody accepted")
	}
}

// The path of a damaged manifest is in the report if it can be found at all.
func TestRecoverPath(t *testing.T) {
	mem := store.NewMemory()
	putFile(t, mem, "1", "dir/name", []byte("x"), 1)
	data := get(t, mem, proto.ManifestKey(space, "1"))
	end := bytes.Index(data, []byte("dir/name")) + len("dir/name\"")
	for n := range data {
		want := ""
		if n >= end {
			want = "dir/name"
		}
		if got := recoverPath(data[:n]); got != want {
			t.Fatalf("%d bytes: %q, want %q", n, got, want)
		}
	}
	for _, s := range []string{"", "null", "[]", "7", `{"path":5}`, `{"path":{"path":"no"}}`, `{"blocks":[{"path":"no"}]}`, "\x00{"} {
		if got := recoverPath([]byte(s)); got != "" {
			t.Errorf("%q: %q", s, got)
		}
	}
	if got := recoverPath([]byte(`{"blocks":[{"path":"no"}],"path":"yes"}`)); got != "yes" {
		t.Errorf("%q", got)
	}
}

// If the newest version of a file is unusable, an older one is imported. The report
// says so, and accepting it covers exactly this version.
func TestOlderVersion(t *testing.T) {
	for _, d := range damages {
		if d.kind != Damaged && d.kind != MissingBlock && d.kind != WrongBlockSize {
			continue
		}
		t.Run(d.name, func(t *testing.T) {
			mem := store.NewMemory()
			putFile(t, mem, "z-old", "doc", []byte("old"), 1)
			putFile(t, mem, "z-older", "other", []byte("x"), 1)
			time.Sleep(2 * time.Millisecond)
			putFile(t, mem, "new", "doc", []byte("new"), 2)
			d.do(t, mem, "new")
			known := d.name != "empty manifest" && d.name != "half a manifest" && d.name != "no JSON"
			o := options(t, mem)
			rep, err := Import(context.Background(), o)
			wantErr(t, err, ErrProblems)
			if len(rep.Problems) != 1 {
				t.Fatalf("problems %v", rep.Problems)
			}
			p := rep.Problems[0]
			if known && (p.Path != "doc" || p.Imported != proto.ManifestKey(space, "z-old") || !strings.Contains(p.String(), "OLDER")) {
				t.Errorf("%s", p)
			}
			if p.Kind != d.kind {
				t.Errorf("kind %s", p.Kind)
			}
			if known { // the older version changes: that is not what was accepted
				o.Accept = rep.ProblemsID()
				edit(t, mem, "z-old", func(m map[string]any) { m["mtime_unix"] = 7 })
				rep, err = Import(context.Background(), o)
				wantErr(t, err, ErrProblems)
			}
			o.Accept = rep.ProblemsID()
			must[*Report](t)(Import(context.Background(), o))
			m := must[*proto.Manifest](t)(proto.Decode(bytes.NewReader(get(t, mem, proto.ManifestKey(space, "z-old")))))
			replicaOf(t, mem).want(drive{"doc": {[]byte("old"), m.MtimeUnix}, "other": {[]byte("x"), 1}}, nil)
		})
	}
}

// oneTime is a store whose clock stands still.
type oneTime struct{ store.Backend }

func still(objs []store.ObjectInfo) []store.ObjectInfo {
	for i := range objs {
		objs[i].ModTime = time.Unix(1_700_000_000, 0)
	}
	return objs
}

func (s oneTime) List(ctx context.Context, p string) ([]store.ObjectInfo, error) {
	objs, err := s.Backend.List(ctx, p)
	return still(objs), err
}

func (s oneTime) ListAfter(ctx context.Context, p, after string, n int) ([]store.ObjectInfo, error) {
	objs, err := s.Backend.ListAfter(ctx, p, after, n)
	return still(objs), err
}

func TestSamePathSameTime(t *testing.T) {
	mem := oneTime{store.NewMemory()}
	putFile(t, mem, "bbb", "f", []byte("content of bbb"), 2)
	putFile(t, mem, "aaa", "f", []byte("content of aaa"), 1)
	files, folders := oldDriveOf(t, mem)
	o := options(t, mem)
	rep, err := Import(context.Background(), o)
	wantErr(t, err, ErrProblems)
	if len(rep.Problems) != 1 || !strings.Contains(rep.Problems[0].String(), "same time") {
		t.Errorf("problems %v", rep.Problems)
	}
	o.Accept = rep.ProblemsID()
	must[*Report](t)(Import(context.Background(), o))
	replicaOf(t, mem).want(files, folders)
}

// The machine sleeps between the last look and the finish.
func TestSleepBeforeFinish(t *testing.T) {
	mem := store.NewMemory()
	smallDrive(t, mem)
	o := serial(t, mem)
	now := time.Now()
	o.now = func() time.Time { return now }
	slept := false
	o.step = func(what string) {
		if what == "finishing" && !slept {
			slept = true
			now = now.Add(3 * time.Hour)
			putFile(t, mem, "new", "written meanwhile", []byte("x"), 9)
		}
	}
	rep := must[*Report](t)(Import(context.Background(), o))
	files, folders := oldDriveOf(t, mem)
	replicaOf(t, mem).want(files, folders)
	if rep.Rounds != 2 || warned(rep, WarnLate) {
		t.Errorf("report %+v", rep)
	}

	// During the last write itself.
	mem = store.NewMemory()
	smallDrive(t, mem)
	var finishing atomic.Bool
	b := &beforePut{Backend: mem, fn: func(int) {
		if finishing.Load() {
			now = now.Add(time.Hour)
		}
	}}
	o = serial(t, b)
	o.now = func() time.Time { return now }
	o.step = func(what string) { finishing.Store(what == "finishing") }
	if rep := must[*Report](t)(Import(context.Background(), o)); !rep.Finished || !warned(rep, WarnLate) {
		t.Errorf("report %+v", rep)
	}

	// Always.
	mem = store.NewMemory()
	smallDrive(t, mem)
	o = serial(t, mem)
	o.now = func() time.Time { return now }
	o.step = func(what string) { now = now.Add(time.Hour) }
	_, err := Import(context.Background(), o)
	wantErr(t, err, ErrChanging)
}

// empty deletes all files of the old drive, as the old client does.
func empty(t testing.TB, mem store.Backend) {
	for i := range 8 {
		check(t, mem.Delete(context.Background(), proto.ManifestKey(space, fmt.Sprintf("id%d", i))))
	}
}

// The old drive becomes empty after an import has begun, between two runs or
// during one.
func TestEmptied(t *testing.T) {

	finish := func(t *testing.T, mem store.Backend, files drive) {
		o := serial(t, mem)
		rep, err := Import(context.Background(), o)
		wantErr(t, err, ErrProblems)
		if !slices.Contains(kinds(rep.Problems), Emptied) || rep.Removed > 0 {
			t.Errorf("report %+v", rep)
		}
		o.Accept = rep.ProblemsID()
		must[*Report](t)(Import(context.Background(), o))
		check(t, ready(t, mem))
		if v := must[*VerifyReport](t)(Verify(context.Background(), o, VerifyOptions{})); !v.OK() {
			t.Errorf("verify: %+v", v)
		}
		replicaOf(t, mem).want(files, nil)
	}
	t.Run("between", func(t *testing.T) {
		mem := store.NewMemory()
		smallDrive(t, mem)
		files, _ := oldDriveOf(t, mem)
		o := serial(t, mem)
		ctx, cancel := context.WithCancel(context.Background())
		o.step = func(what string) {
			if what == "written" {
				cancel()
			}
		}
		_, err := Import(ctx, o)
		wantErr(t, err, context.Canceled)
		empty(t, mem)
		finish(t, mem, files)
	})
	t.Run("during", func(t *testing.T) {
		mem := store.NewMemory()
		smallDrive(t, mem)
		files, _ := oldDriveOf(t, mem)
		o, once := serial(t, mem), false
		o.step = func(what string) {
			if what == "written" && !once {
				once = true
				empty(t, mem)
			}
		}
		rep, err := Import(context.Background(), o)
		wantErr(t, err, ErrProblems)
		if rep.Rounds != 2 || !slices.Contains(kinds(rep.Problems), Emptied) {
			t.Errorf("report %+v", rep)
		}
		finish(t, mem, files)
	})
	t.Run("log without an import", func(t *testing.T) {
		mem := store.NewMemory()
		must[*metalog.StoredRoot](t)(metalog.CreateRoot(context.Background(), mem, space))
		_, err := Import(context.Background(), serial(t, mem))
		wantErr(t, err, ErrNothing)
	})
}

// An old client saves a file in a space that began with storage v3.
func TestOldFilesBesideNewDrive(t *testing.T) {
	mem := store.NewMemory()
	must[*metalog.StoredRoot](t)(metalog.CreateRoot(context.Background(), mem, space))
	commitForeign(t, mem, userFile("my work"))
	check(t, ready(t, mem))
	putFile(t, mem, "x", "from the old client", []byte("a"), 1)
	putFile(t, mem, "y", "another", []byte("a"), 1)
	err := ready(t, mem)
	if wantErr(t, err, ErrOldFiles); !strings.Contains(err.Error(), "2 files") {
		t.Error(err)
	}
	check(t, mem.Delete(context.Background(), proto.ManifestKey(space, "y")))
	_, err = Import(context.Background(), options(t, mem))
	wantErr(t, err, ErrInUse)
	check(t, mem.Delete(context.Background(), proto.ManifestKey(space, "x"))) // rescued, as in doc.go
	check(t, ready(t, mem))
}

// atGet runs fn before the first GETs of a key.
type atGet struct {
	store.Backend
	key  string
	fn   func(n int)
	n    int
	info func(*store.ObjectInfo)
}

func (a *atGet) GetWithInfo(ctx context.Context, key string, off, n int64) (io.ReadCloser, store.ObjectInfo, error) {
	if key == a.key && a.fn != nil {
		a.n++
		a.fn(a.n)
	}
	rc, i, err := a.Backend.GetWithInfo(ctx, key, off, n)
	if key == a.key && a.info != nil && err == nil {
		a.info(&i)
	}
	return rc, i, err
}

// A manifest is deleted between the listing and the GET, and comes back or not.
func TestManifestGoneAtRead(t *testing.T) {
	for _, back := range []bool{false, true} {
		mem := store.NewMemory()
		smallDrive(t, mem)
		key := proto.ManifestKey(space, "id3")
		o := serial(t, &atGet{Backend: mem, key: key, fn: func(n int) {
			if n == 1 {
				check(t, mem.Delete(context.Background(), key))
			}
		}})
		once := false
		o.step = func(what string) {
			if what == "written" && back && !once {
				once = true
				putFile(t, mem, "id3", "is back", []byte("again"), 3)
			}
		}
		rep := must[*Report](t)(Import(context.Background(), o))
		if want := map[bool]int{false: 1, true: 2}[back]; rep.Rounds != want || len(rep.Problems) > 0 {
			t.Errorf("back %v: report %+v", back, rep)
		}
		files, folders := oldDriveOf(t, mem)
		replicaOf(t, mem).want(files, folders)
	}
}

// bigList says that one object is huge.
type bigList struct {
	store.Backend
	key string
}

func (b bigList) ListAfter(ctx context.Context, p, after string, n int) ([]store.ObjectInfo, error) {
	objs, err := b.Backend.ListAfter(ctx, p, after, n)
	for i := range objs {
		if objs[i].Key == b.key {
			objs[i].Size = maxManifest + 1
		}
	}
	return objs, err
}

func TestSizeLimits(t *testing.T) {
	key := proto.ManifestKey(space, "id3")
	huge := func(i *store.ObjectInfo) { i.Size = maxManifest + 1 }
	for name, wrap := range map[string]func(store.Backend) store.Backend{
		"listed": func(b store.Backend) store.Backend { return bigList{b, key} },
		"read":   func(b store.Backend) store.Backend { return &atGet{Backend: b, key: key, info: huge} },
		"blocks": func(b store.Backend) store.Backend {
			pageChunks = 1
			longFile(t, b, metalog.MaxPages+1)
			check(t, b.Delete(context.Background(), key))
			return b
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Cleanup(func() { pageChunks = metalog.MaxChunks })
			mem := store.NewMemory()
			smallDrive(t, mem)
			rep, err := Import(context.Background(), options(t, wrap(mem)))
			wantErr(t, err, ErrProblems)
			if !slices.Equal(kinds(rep.Problems), []Kind{TooLarge}) || rep.Files != 7 {
				t.Errorf("report %+v", rep)
			}
		})
	}
}

// Manifests that would take many times their size in memory.
func TestHostileManifest(t *testing.T) {
	const n = 6 << 20
	for _, entry := range []string{"{},", "0,", "null,", `"",`} {
		mem := store.NewMemory()
		putFile(t, mem, "good", "good", []byte("g"), 1)
		put(t, mem, proto.ManifestKey(space, "bad"), []byte(
			`{"version":1,"file_uuid":"bad","space":"sp","path":"bad","size":1,"block_size":524288,"blocks":[`+
				strings.Repeat(entry, n/len(entry))+`{}]}`))
		var rep *Report
		grown := heap(func() { rep, _ = Import(context.Background(), options(t, mem)) })
		if len(rep.Problems) != 1 || rep.Problems[0].Kind != Damaged || rep.Problems[0].Path != "bad" || rep.Files != 1 {
			t.Errorf("report %+v", rep)
		}
		if !raceEnabled && grown > 6*n {
			t.Errorf("%q: %d MiB", entry, grown>>20)
		}
	}
	// The most compact manifest with a path full of commas is no such thing.
	id := strings.Repeat("a", 64)
	body := `{"version":1,"file_uuid":"x","space":"sp","path":"` + strings.Repeat(strings.Repeat(",", 200)+"/", 20) + `f","size":524289000,"block_size":524288,"blocks":[`
	for i := range 1000 {
		body += fmt.Sprintf(`{"idx":%d,"off":0,"key":"%s","len":524288},`, i, id)
	}
	body += fmt.Sprintf(`{"idx":1000,"off":0,"key":"%s","len":1000}]}`, id)
	if m := parseManifest(space, proto.ManifestKey(space, "x"), []byte(body)); m.problem != nil {
		t.Errorf("%s", m.problem)
	}
}

// Content and mode differ at once.
func TestContentAndMode(t *testing.T) {
	mem := store.NewMemory()
	smallDrive(t, mem)
	must[*Report](t)(Import(context.Background(), options(t, mem)))
	n, _ := replicaOf(t, mem).lookup("d0/e/f0")
	mode, ver := uint32(0o600), metalog.NewVersion()
	commitForeign(t, mem,
		&metalog.Write{Ino: n.Ino, Base: n.Ver, Ver: ver, Mtime: n.Mtime, Mode: n.Mode, Parent: n.Parent, Name: n.Name,
			Content: metalog.NewContent(metalog.InlineChunk([]byte{99}))},
		&metalog.SetAttr{Ino: n.Ino, Seen: ver, SeenInLog: true, Mode: &mode})
	v := must[*VerifyReport](t)(Verify(context.Background(), options(t, mem), VerifyOptions{}))
	if len(v.Differences) != 2 {
		t.Errorf("differences %q", v.Differences)
	}
}

func TestWarnings(t *testing.T) {
	const recent = "was last written to"
	mem := store.NewMemory()
	smallDrive(t, mem)
	o := options(t, mem)
	r := must[*Report](t)(DryRun(context.Background(), o))
	if !warned(r, WarnNotChecked) || !warned(r, WarnNoFence) || !warned(r, recent) {
		t.Errorf("warnings %q", r.Warnings)
	}
	put(t, mem, FenceKey(space), []byte(FenceBody))
	o.now = func() time.Time { return time.Now().Add(2 * time.Hour) }
	r = must[*Report](t)(DryRun(context.Background(), o))
	if !slices.Equal(r.Warnings, []string{WarnNotChecked, WarnNotInBucket}) {
		t.Errorf("warnings %q", r.Warnings)
	}
	must[*Report](t)(Import(context.Background(), o))
	v := must[*VerifyReport](t)(Verify(context.Background(), o, VerifyOptions{SampleFiles: 3}))
	if warned(&v.Report, WarnNotChecked) || !warned(&v.Report, "3 of 8 files") {
		t.Errorf("warnings %q", v.Warnings)
	}
	// An upload of an old client that has no manifest yet.
	put(t, mem, blocksPrefix(space)+pack.Sum(nil).String(), nil)
	o.now = func() time.Time { return time.Now().Add(59 * time.Minute) }
	if v := must[*VerifyReport](t)(Verify(context.Background(), o, VerifyOptions{})); !warned(&v.Report, recent) {
		t.Errorf("warnings %q", v.Warnings)
	}
}

func TestLostName(t *testing.T) {
	mem := store.NewMemory()
	old := newOldClient(t, mem)
	old.write("a\xff", []byte("one"), false)
	rep := must[*Report](t)(Import(context.Background(), options(t, mem)))
	if !slices.Equal(kinds(rep.Notices), []Kind{LostName}) {
		t.Errorf("notices %v", rep.Notices)
	}
	files, folders := oldDriveOf(t, mem)
	replicaOf(t, mem).want(files, folders)
}

// atList runs fn once after the first List of the manifests.
type atList struct {
	store.Backend
	fn func()
}

func (a *atList) List(ctx context.Context, p string) ([]store.ObjectInfo, error) {
	objs, err := a.Backend.List(ctx, p)
	if fn := a.fn; p == filesPrefix(space) && fn != nil {
		a.fn = nil
		fn()
	}
	return objs, err
}

// Why the fence is not enough, and every old client must be stopped: one that began
// to read the manifests before a whole import goes by what it read, and deletes a
// block that the new drive needs. If this test fails, the old client has become
// better, and the advice in doc.go can be milder.
func TestFenceDoesNotStopRunningClient(t *testing.T) {
	during := func(mem store.Backend) func() {
		return func() {
			putFile(t, mem, "fresh", "fresh", []byte("precious"), 7)
			must[string](t)(mem.PutIfAbsent(context.Background(), FenceKey(space), []byte(FenceBody)))
			rep := must[*Report](t)(Import(context.Background(), options(t, mem)))
			if !rep.Finished || !rep.Fenced || !warned(rep, "is stopped on every computer") {
				t.Errorf("report %+v", rep)
			}
		}
	}
	lostBlock := func(t *testing.T, mem store.Backend) {
		v := must[*VerifyReport](t)(Verify(context.Background(), options(t, mem), VerifyOptions{}))
		if v.OK() || !slices.Equal(kinds(v.Problems), []Kind{MissingBlock}) {
			t.Errorf("nothing was lost: %+v", v)
		}
	}
	t.Run("mounting", func(t *testing.T) {
		mem := store.NewMemory()
		smallDrive(t, mem)
		db := must[*meta.DB](t)(meta.Open(filepath.Join(t.TempDir(), "meta.db")))
		defer db.Close()
		must[*pipeline.RecoverStats](t)(pipeline.Recover(context.Background(), &atList{mem, during(mem)}, db, space, t.TempDir(), pipeline.RecoverOpts{}))
		lostBlock(t, mem)
	})
	t.Run("collecting garbage", func(t *testing.T) {
		mem := store.NewMemory()
		smallDrive(t, mem)
		h := pack.Sum([]byte("precious")).String()
		put(t, mem, proto.BlockKey(space, h), []byte("precious"))
		slow := &atList{mem, during(mem)}
		gc := pipeline.NewGC(slow, 0, pipeline.NewSpaceRefs(slow, space, 30*time.Second))
		gc.EnqueueUnlink(space, []string{h})
		for range 500 { // Close would drop what is still waiting
			if _, err := mem.Stat(context.Background(), proto.BlockKey(space, h)); err != nil {
				break
			}
			time.Sleep(10 * time.Millisecond)
		}
		gc.Close()
		lostBlock(t, mem)
	})
}

// The machine sleeps during the last look: the manifests are listed, the blocks not
// yet. The time that a long listing takes is no pause.
func TestSleepDuringLastLook(t *testing.T) {
	for _, c := range []struct {
		name       string
		wall, mono time.Duration
		rounds     int
	}{
		{"sleep", 3 * time.Hour, 0, 2},
		{"clock set back", -3 * time.Hour, 0, 2},
		{"long listing", 3 * time.Hour, 3 * time.Hour, 1},
	} {
		t.Run(c.name, func(t *testing.T) {
			mem := store.NewMemory()
			smallDrive(t, mem)
			var mu sync.Mutex
			now, mono, last, slept := time.Now(), time.Duration(0), false, false
			listed := make(chan struct{}, 1)
			b := &lastLook{Backend: mem, before: func(p string) {
				mu.Lock()
				hit := last && p == blocksPrefix(space)
				mu.Unlock()
				if !hit {
					return
				}
				<-listed
				mu.Lock()
				defer mu.Unlock()
				last = false
				now, mono = now.Add(c.wall), mono+c.mono
				if c.rounds == 2 {
					putFile(t, mem, "new", "saved hours later", []byte("x"), 9)
				}
			}, after: func(p string) {
				mu.Lock()
				hit := last && p == filesPrefix(space)
				mu.Unlock()
				if hit {
					listed <- struct{}{}
				}
			}}
			o := serial(t, b)
			o.now = func() time.Time { mu.Lock(); defer mu.Unlock(); return now }
			o.mono = func() time.Duration { mu.Lock(); defer mu.Unlock(); return mono }
			looks := 0
			o.step = func(what string) {
				if what == "finishing" {
					looks++
				}
				if what == "written" && !slept {
					mu.Lock()
					last, slept = true, true
					mu.Unlock()
				}
			}
			rep := must[*Report](t)(Import(context.Background(), o))
			files, folders := oldDriveOf(t, mem)
			replicaOf(t, mem).want(files, folders)
			if rep.Rounds != c.rounds || looks != c.rounds || warned(rep, WarnLate) {
				t.Errorf("%d looks, report %+v", looks, rep)
			}
		})
	}
}

type lastLook struct {
	store.Backend
	before, after func(prefix string)
}

func (l *lastLook) ListAfter(ctx context.Context, p, a string, n int) ([]store.ObjectInfo, error) {
	l.before(p)
	objs, err := l.Backend.ListAfter(ctx, p, a, n)
	l.after(p)
	return objs, err
}

// After the last look: the clock goes backwards, or both clocks go on because the
// machine is only slow. Both are too long.
func TestPauseBeforeFinish(t *testing.T) {
	for _, c := range []struct{ wall, mono time.Duration }{
		{-2 * time.Minute, 0}, {2 * time.Minute, 0}, {2 * time.Minute, 2 * time.Minute},
	} {
		mem := store.NewMemory()
		smallDrive(t, mem)
		o := serial(t, mem)
		now, mono, looks := time.Now(), time.Duration(0), 0
		o.now = func() time.Time { return now }
		o.mono = func() time.Duration { return mono }
		o.step = func(what string) {
			if what == "finishing" {
				if looks++; looks == 1 {
					now, mono = now.Add(c.wall), mono+c.mono
				}
			}
		}
		if must[*Report](t)(Import(context.Background(), o)); looks != 2 {
			t.Errorf("%+v: %d looks", c, looks)
		}
	}
}

// The default clocks: one stands still while the machine sleeps, the other must not.
func TestClocks(t *testing.T) {
	o := Options{Space: space, Backend: store.NewMemory()}
	must[*counted](t)(o.prepare())
	if s := o.now().String(); strings.Contains(s, "m=") {
		t.Errorf("the wall clock has a monotonic reading: %s", s)
	}
	a := o.mono()
	time.Sleep(time.Millisecond)
	if d := o.mono() - a; d < time.Millisecond || d > time.Minute {
		t.Errorf("the monotonic clock went on by %v", d)
	}
}

// Blocks are written before their manifest, so a recent block is a sign of an old
// client that is still running.
func TestRecentBlock(t *testing.T) {
	const recent = "was last written to"
	mem := store.NewMemory()
	smallDrive(t, mem)
	b := agedFiles{mem}
	o := options(t, b)
	if r := must[*Report](t)(DryRun(context.Background(), o)); !warned(r, recent) {
		t.Errorf("warnings %q", r.Warnings)
	}
	o.now = func() time.Time { return time.Now().Add(2 * time.Hour) }
	if r := must[*Report](t)(DryRun(context.Background(), o)); warned(r, recent) {
		t.Errorf("warnings %q", r.Warnings)
	}
}

// agedFiles says that the manifests are old, and the blocks new.
type agedFiles struct{ store.Backend }

func (a agedFiles) ListAfter(ctx context.Context, p, after string, n int) ([]store.ObjectInfo, error) {
	objs, err := a.Backend.ListAfter(ctx, p, after, n)
	if p == filesPrefix(space) {
		objs = still(objs)
	}
	return objs, err
}

// Another content of a kept file needs another confirmation.
func TestLeftoverVersionInID(t *testing.T) {
	mem := store.NewMemory()
	putFile(t, mem, "1", "photo", []byte("first"), 1)
	putFile(t, mem, "bad", "bad", []byte("b"), 2)
	set("version", 0)(t, mem, "bad")
	id := func(m store.Backend) string {
		_, err := Import(context.Background(), options(t, m))
		wantErr(t, err, ErrProblems)
		check(t, m.Delete(context.Background(), proto.ManifestKey(space, "1")))
		return must[*Report](t)(DryRun(context.Background(), options(t, m))).ProblemsID()
	}
	other := copyOf(t, mem)
	putFile(t, other, "1", "photo", []byte("other"), 1)
	a, b := id(mem), id(other)
	if a == b {
		t.Error("the same ID")
	}
}

// A takeover replaces the guard. The import that lost it must see that by itself.
func TestMine(t *testing.T) {
	im := &importer{state: newState(), guard: 5}
	im.state.started, im.state.guard = true, 5
	check(t, im.mine())
	im.state.guard = 6
	wantErr(t, im.mine(), ErrSuperseded)
}

// A refused transaction may be the result of somebody else's write. That is the more
// important reason.
func TestCommitError(t *testing.T) {
	im := &importer{state: newState(), o: Options{Space: space}, b: &counted{Backend: store.NewMemory()}}
	im.state.started, im.state.guard = true, 5
	refused := &metalog.RejectError{Op: 0, Err: metalog.ErrNotFound}
	wantErr(t, im.commitError(context.Background(), refused), ErrSuperseded)
	im.state.foreign = "a write"
	wantErr(t, im.commitError(context.Background(), refused), ErrForeign)
	im.state.foreign = ""
	cause := errors.New("cause")
	wantErr(t, im.commitError(context.Background(), cause), cause)
}

// "Imported" names only what really is in the new drive.
func TestImportedInTheWay(t *testing.T) {
	mem := store.NewMemory()
	putFile(t, mem, "1", "d/precious", []byte("a"), 1)
	putFile(t, mem, "2", "bad", []byte("b"), 2)
	set("version", 0)(t, mem, "2")
	o := options(t, mem)
	_, err := Import(context.Background(), o)
	wantErr(t, err, ErrProblems)
	set("version", 0)(t, mem, "1")
	putFile(t, mem, "3", "d", []byte("older"), 3)
	time.Sleep(2 * time.Millisecond)
	putFile(t, mem, "4", "d", []byte("newer"), 3)
	rep, err := Import(context.Background(), o)
	wantErr(t, err, ErrProblems)
	found := 0
	for _, p := range rep.Problems {
		switch p.Kind {
		case SamePath:
			found++
			if p.Imported != "" || !strings.HasSuffix(p.Detail, "no file is imported for this path") {
				t.Errorf("%s", p)
			}
		case Damaged:
			if p.Path == "d/precious" && !strings.HasSuffix(p.Detail, "keeps what an earlier import brought for this path") {
				t.Errorf("%s", p)
			}
		}
	}
	if found != 1 {
		t.Errorf("problems %v", rep.Problems)
	}
}

// The damaged manifest becomes the newer one, with the same bytes.
func TestOrderInID(t *testing.T) {
	mem := store.NewMemory()
	putFile(t, mem, "bad", "f", []byte("b"), 1)
	set("version", 0)(t, mem, "bad")
	time.Sleep(2 * time.Millisecond)
	putFile(t, mem, "good", "f", []byte("g"), 1)
	o := options(t, mem)
	a := must[*Report](t)(DryRun(context.Background(), o))
	time.Sleep(2 * time.Millisecond)
	put(t, mem, proto.ManifestKey(space, "bad"), get(t, mem, proto.ManifestKey(space, "bad")))
	b := must[*Report](t)(DryRun(context.Background(), o))
	if a.ProblemsID() == b.ProblemsID() || !strings.Contains(a.Problems[0].Detail, "newer") || !strings.Contains(b.Problems[0].Detail, "OLDER") {
		t.Errorf("%s: %s\n%s: %s", a.ProblemsID(), a.Problems[0], b.ProblemsID(), b.Problems[0])
	}
}

// The newest manifest does not even say which file it is about.
func TestUnknownPath(t *testing.T) {
	mem := store.NewMemory()
	putFile(t, mem, "good", "f", []byte("g"), 1)
	put(t, mem, proto.ManifestKey(space, "cut"), []byte(`{"version":3,"file_`))
	r := must[*Report](t)(DryRun(context.Background(), options(t, mem)))
	if len(r.Problems) != 1 || r.Problems[0].Path != "" || !strings.Contains(r.Problems[0].Detail, "OLDER version of it may have been imported") {
		t.Errorf("problems %v", r.Problems)
	}
}
