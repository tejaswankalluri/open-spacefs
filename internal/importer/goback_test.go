package importer

import (
	"context"
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/tejaswankalluri/open-spacefs/internal/metalog"
	"github.com/tejaswankalluri/open-spacefs/internal/pack"
	"github.com/tejaswankalluri/open-spacefs/internal/store"
	"github.com/tejaswankalluri/open-spacefs/proto"
)

// deleting lets GoBack delete the new drive, and as the very last write the fence.
type deleting struct {
	fenced
	mu   sync.Mutex
	last bool
	// others: more calls are going back, so a tombstone or a stopper may appear at any
	// moment. Neither makes a drive.
	others bool
}

func (d *deleting) Delete(ctx context.Context, key string) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	if key == FenceKey(space) {
		if objs := must[[]store.ObjectInfo](d.t)(d.fenced.Backend.List(ctx, metalog.Prefix(space))); len(objs) > 0 && !(d.others && d.remains(objs)) {
			d.t.Errorf("the fence is deleted before %s", objs[0].Key)
		}
		d.last = true
	} else {
		d.check("DELETE", key)
	}
	return d.fenced.Backend.Delete(ctx, key)
}

func (d *deleting) remains(objs []store.ObjectInfo) bool {
	for _, o := range objs {
		data, err := readAll(context.Background(), d.fenced.Backend, o.Key)
		if err == nil && decodeStone(data) == "" && !isStopper(data) {
			return false
		}
	}
	return true
}

func (d *deleting) check(what, key string) {
	d.fenced.check(what, key)
	if d.last {
		d.t.Errorf("%s of %s after the fence was deleted", what, key)
	}
}

func (d *deleting) PutIfAbsent(ctx context.Context, key string, body []byte) (string, error) {
	d.check("PUT", key)
	return d.fenced.Backend.PutIfAbsent(ctx, key, body)
}

func (d *deleting) PutIfMatch(ctx context.Context, key string, body []byte, etag string) (string, error) {
	d.check("PUT", key)
	return d.fenced.Backend.PutIfMatch(ctx, key, body, etag)
}

func backOptions(t testing.TB, b store.Backend) Options {
	o := options(t, b)
	o.Backend = &deleting{fenced: fenced{b, t}}
	return o
}

func goBackNow(t testing.TB, b store.Backend) *GoBackReport {
	t.Helper()
	rep := must[*GoBackReport](t)(GoBack(context.Background(), backOptions(t, b), GoBackOptions{}))
	if !rep.Done {
		t.Fatalf("not done: %+v", rep)
	}
	return rep
}

// all returns every object.
func all(t testing.TB, b store.Backend) map[string]string {
	t.Helper()
	out := map[string]string{}
	for _, o := range must[[]store.ObjectInfo](t)(b.List(context.Background(), "")) {
		out[o.Key] = o.ETag
	}
	return out
}

func lock(t testing.TB, b store.Backend) { put(t, b, FenceKey(space), []byte(FenceBody)) }

func deadImport(t testing.TB, mem store.Backend, nth int) {
	t.Helper()
	_, err := Import(context.Background(), serial(t, &dying{Backend: mem, nth: nth}))
	wantErr(t, err, errDead)
}

// Going back leaves exactly the old drive, and a later import starts from nothing.
func TestGoBack(t *testing.T) {
	smallPages(t)
	for name, prepare := range map[string]func(t *testing.T, mem *store.Memory){
		"finished":    func(t *testing.T, mem *store.Memory) { must[*Report](t)(Import(context.Background(), serial(t, mem))) },
		"unfinished":  func(t *testing.T, mem *store.Memory) { deadImport(t, mem, 5) },
		"only ROOT":   func(t *testing.T, mem *store.Memory) { deadImport(t, mem, 2) },
		"not started": func(t *testing.T, mem *store.Memory) {},
		"debris": func(t *testing.T, mem *store.Memory) {
			deadImport(t, mem, 6)
			check(t, mem.Delete(context.Background(), metalog.RootKey(space)))
			_, err := Import(context.Background(), options(t, mem))
			wantErr(t, err, ErrDebris)
		},
	} {
		t.Run(name, func(t *testing.T) {
			mem := store.NewMemory()
			old := newOldClient(t, mem)
			old.write("letter", []byte("first"), false)
			smallDrive(t, mem)
			if name == "finished" {
				longFile(t, mem, 70)
			}
			before := all(t, mem)
			lock(t, mem)
			prepare(t, mem)
			rep := must[*GoBackReport](t)(GoBack(context.Background(), options(t, mem), GoBackOptions{CheckOnly: true}))
			if rep.Done || rep.Deleted != 0 || rep.LostID != "" {
				t.Errorf("only checking: %+v", rep)
			}
			goBackNow(t, mem)
			wantSame(t, before, all(t, mem))
			// The old client goes on, also deletes blocks, and the owner moves again.
			old.write("letter", []byte("second, after weeks"), false)
			old.write("new", []byte("n"), false)
			old.gc.Close()
			wantErr(t, ready(t, mem), ErrNotImported)
			files, folders := oldDriveOf(t, mem)
			lock(t, mem)
			must[*Report](t)(Import(context.Background(), options(t, mem)))
			replicaOf(t, mem).want(files, folders)
			check(t, ready(t, mem))
		})
	}
}

// Whoever looks at the new drive while it is being removed sees all of it or an
// error. It returns false if there is no way in.
func allOrNothing(t testing.TB, mem store.Backend, files drive, folders map[string]int64) bool {
	t.Helper()
	r := &replica{metalog.NewMemState(), t, mem}
	l, err := metalog.Open(context.Background(), metalog.Config{Backend: mem, Space: space, State: r})
	if err != nil {
		return false
	}
	defer l.Close(context.Background())
	if l.CatchUp(context.Background()) != nil {
		return false
	}
	r.want(files, folders)
	return true
}

// The machine dies at any write of GoBack. Then the drive is whole or closed, an
// import does not begin, and the next call finishes, even if the last request
// arrives late.
func TestGoBackCrash(t *testing.T) {
	drive0 := store.NewMemory()
	smallDrive(t, drive0)
	before := all(t, drive0)
	files, folders := oldDriveOf(t, drive0)
	lock(t, drive0)
	must[*Report](t)(Import(context.Background(), serial(t, drive0)))
	for _, f := range []fate{lost, stored, delayed} {
		writes := 0
		for nth := 1; ; nth++ {
			mem := copyOf(t, drive0)
			d := &dying{Backend: mem, nth: nth, fate: f}
			_, err := GoBack(context.Background(), backOptions(t, d), GoBackOptions{})
			if err == nil {
				break
			}
			wantErr(t, err, errDead)
			writes++
			open := allOrNothing(t, mem, files, folders)
			if open != (nth == 1 && f != stored) {
				t.Errorf("fate %d, write %d: open %v", f, nth, open)
			}
			// A computer that starts an import now.
			_, err = Import(context.Background(), options(t, mem))
			switch {
			case open:
				wantErr(t, err, ErrFinished)
			case errors.Is(err, ErrGoingBack):
			case err == nil && len(before)+1 >= len(snapshot(t, mem)): // all gone but the fence
				replicaOf(t, mem).want(files, folders)
			default:
				t.Fatalf("fate %d, write %d: import: %v", f, nth, err)
			}
			if d.late != nil {
				m := copyOf(t, mem)
				goBackNow(t, m)
				wantSame(t, before, all(t, m))
				_, _ = d.late.to(m) // even later
				if objs := all(t, m); len(objs) != len(before) {
					goBackNow(t, m)
				}
				wantSame(t, before, all(t, m))
				_, _ = d.late.to(mem)
			}
			goBackNow(t, mem)
			wantSame(t, before, all(t, mem))
			must[*Report](t)(Import(context.Background(), options(t, mem)))
			replicaOf(t, mem).want(files, folders)
		}
		if writes < 8 { // stopper, tombstone, segments, stopper, ROOT, fence
			t.Errorf("only %d writes", writes)
		}
	}
}

// Computers that opened the new drive before, or open it at any moment, never see a
// part of it as the whole.
func TestGoBackReaders(t *testing.T) {
	mem := store.NewMemory()
	smallDrive(t, mem)
	files, folders := oldDriveOf(t, mem)
	must[*Report](t)(Import(context.Background(), serial(t, mem)))
	var early []*replica
	var logs []*metalog.Log
	for range 40 {
		r := &replica{metalog.NewMemState(), t, mem}
		logs = append(logs, must[*metalog.Log](t)(metalog.Open(context.Background(), metalog.Config{Backend: mem, Space: space, State: r})))
		early = append(early, r)
	}
	steps := 0
	d := &dying{Backend: mem, nth: math.MaxInt, wrote: func(n int) {
		steps = n
		if allOrNothing(t, mem, files, folders) {
			t.Errorf("write %d: the drive is still open", n)
		}
		// Only an empty drive is left at the end, which nobody may mount.
		if logs[n].CatchUp(context.Background()) == nil && !errors.Is(early[n].ready(), ErrNotImported) {
			t.Errorf("write %d: a computer that opened the drive before reads it: %v", n, early[n].status())
		}
	}}
	must[*GoBackReport](t)(GoBack(context.Background(), backOptions(t, d), GoBackOptions{}))
	if steps < 8 {
		t.Errorf("%d steps", steps)
	}
}

func (r *replica) ready() (err error) {
	r.view(func(v metalog.View) error { err = Ready(context.Background(), r.b, space, v); return nil })
	return err
}

// requests calls fn before each request of any kind.
type requests struct {
	store.Backend
	fn func(n int)
	mu sync.Mutex
	n  int
}

func (r *requests) at() {
	r.mu.Lock()
	r.n++
	n := r.n
	r.mu.Unlock()
	r.fn(n)
}

func (r *requests) ListAfter(ctx context.Context, p, a string, n int) ([]store.ObjectInfo, error) {
	r.at()
	return r.Backend.ListAfter(ctx, p, a, n)
}

func (r *requests) PutIfAbsent(ctx context.Context, k string, b []byte) (string, error) {
	r.at()
	return r.Backend.PutIfAbsent(ctx, k, b)
}

func (r *requests) PutIfMatch(ctx context.Context, k string, b []byte, e string) (string, error) {
	r.at()
	return r.Backend.PutIfMatch(ctx, k, b, e)
}

func (r *requests) Delete(ctx context.Context, k string) error {
	r.at()
	return r.Backend.Delete(ctx, k)
}

// A computer mounts the new drive and writes to it before any request of GoBack.
// Either its write is refused, or GoBack is, and the file is there and stays usable.
func TestGoBackForeignWrite(t *testing.T) {
	refused, kept := 0, 0
	for nth := 1; ; nth++ {
		mem := store.NewMemory()
		smallDrive(t, mem)
		must[*Report](t)(Import(context.Background(), options(t, mem)))
		fired, confirmed := false, false
		b := &requests{Backend: mem, fn: func(n int) {
			if n != nth {
				return
			}
			fired = true
			l, err := metalog.Open(context.Background(), metalog.Config{Backend: mem, Space: space, State: metalog.NewMemState()})
			if err != nil {
				return
			}
			defer l.Close(context.Background())
			ctx, cancel := context.WithTimeout(context.Background(), time.Second)
			defer cancel()
			_, err = l.Commit(ctx, metalog.Request{ID: metalog.TxnID{Stream: metalog.NewID()}, Ops: []metalog.Op{userFile("user file")}})
			confirmed = err == nil
		}}
		rep, err := GoBack(context.Background(), backOptions(t, b), GoBackOptions{})
		if !fired {
			break
		}
		if !confirmed {
			refused++
			if err != nil || !rep.Done {
				t.Errorf("request %d: %v", nth, err)
			}
			continue
		}
		kept++
		wantErr(t, err, ErrInUse)
		commitForeign(t, mem, userFile("another")) // it still works
		if n, _ := replicaOf(t, mem).lookup("user file"); n == nil {
			t.Fatalf("request %d: the file is gone", nth)
		}
		check(t, ready(t, mem))
	}
	if refused < 4 || kept < 4 {
		t.Errorf("%d writes were refused, %d kept", refused, kept)
	}
}

// ROOT changes, which only a drive in use does, before any request of GoBack. The
// stopper must not stay then.
func TestGoBackRootChanges(t *testing.T) {
	stoppers := 0
	for nth := 1; ; nth++ {
		mem := store.NewMemory()
		smallDrive(t, mem)
		must[*Report](t)(Import(context.Background(), options(t, mem)))
		fired, changed := false, false
		b := &requests{Backend: mem, fn: func(n int) {
			if n != nth {
				return
			}
			fired = true
			root, err := metalog.LoadRoot(context.Background(), mem, space)
			if err != nil {
				return
			}
			back := must[bool](t)(IsGoingBack(context.Background(), mem, space))
			_, err = metalog.UpdateRoot(context.Background(), mem, space, root, func(*metalog.Root) error { return nil })
			if changed = err == nil; changed && back {
				stoppers++
			}
		}}
		_, err := GoBack(context.Background(), backOptions(t, b), GoBackOptions{})
		if !fired {
			break
		}
		if !changed {
			check(t, err)
			continue
		}
		wantErr(t, err, ErrInUse)
		commitForeign(t, mem, userFile("user file"))
		check(t, ready(t, mem))
	}
	if stoppers == 0 {
		t.Error("never between the stopper and the tombstone")
	}
}

// Data appears between the stopper and the next look, when ROOT is as before.
func TestGoBackReleases(t *testing.T) {
	mem := store.NewMemory()
	smallDrive(t, mem)
	must[*Report](t)(Import(context.Background(), options(t, mem)))
	// stopper, then death
	_, err := GoBack(context.Background(), backOptions(t, &dying{Backend: mem, nth: 2}), GoBackOptions{})
	wantErr(t, err, errDead)
	if !must[bool](t)(IsGoingBack(context.Background(), mem, space)) {
		t.Error("not going back")
	}
	uploadData(t, mem)
	closed := all(t, mem)
	_, err = GoBack(context.Background(), options(t, mem), GoBackOptions{CheckOnly: true})
	wantErr(t, err, ErrInUse)
	wantSame(t, closed, all(t, mem))

	// It dies while it releases the drive.
	_, err = GoBack(context.Background(), backOptions(t, &dying{Backend: mem, nth: 2}), GoBackOptions{})
	wantErr(t, err, ErrInUse)
	wantErr(t, err, errDead)
	_, err = GoBack(context.Background(), backOptions(t, mem), GoBackOptions{})
	wantErr(t, err, ErrInUse)
	commitForeign(t, mem, userFile("user file"))
	check(t, ready(t, mem))
	_, err = GoBack(context.Background(), backOptions(t, mem), GoBackOptions{})
	wantErr(t, err, ErrInUse)
}

func uploadData(t testing.TB, mem store.Backend) {
	t.Helper()
	b := must[*pack.Builder](t)(pack.NewBuilder(pack.KindData))
	must[pack.Ref](t)(b.Add([]byte("not yet in the log")))
	put(t, mem, pack.Key(space, b.ID()), must[[]byte](t)(b.Seal()))
}

// What GoBack must not remove. It changes nothing then.
func TestGoBackRefuses(t *testing.T) {
	v3 := metalog.Prefix(space)
	finished := func(t *testing.T, mem *store.Memory) {
		smallDrive(t, mem)
		must[*Report](t)(Import(context.Background(), options(t, mem)))
	}
	for name, c := range map[string]struct {
		prepare func(t *testing.T, mem *store.Memory)
		want    error
	}{
		"used after the import": {func(t *testing.T, mem *store.Memory) { finished(t, mem); use(t, mem) }, ErrInUse},
		"never imported": {func(t *testing.T, mem *store.Memory) {
			must[*metalog.StoredRoot](t)(metalog.CreateRoot(context.Background(), mem, space))
			commitForeign(t, mem, userFile("years of work"))
			putFile(t, mem, "x", "one old file", []byte("a"), 1)
		}, ErrInUse},
		"used before the import": {func(t *testing.T, mem *store.Memory) {
			smallDrive(t, mem)
			must[*metalog.StoredRoot](t)(metalog.CreateRoot(context.Background(), mem, space))
			commitForeign(t, mem, userFile("work"))
			l, _ := userLog(t, mem)
			must[metalog.Result](t)(l.Commit(context.Background(), metalog.Request{ID: startTxn, Ops: []metalog.Op{userFile("x")}}))
			check(t, l.Close(context.Background()))
		}, ErrInUse},
		"empty and not from an import": {func(t *testing.T, mem *store.Memory) {
			must[*metalog.StoredRoot](t)(metalog.CreateRoot(context.Background(), mem, space))
		}, ErrInUse},
		"ROOT changed": {func(t *testing.T, mem *store.Memory) {
			finished(t, mem)
			root := must[*metalog.StoredRoot](t)(metalog.LoadRoot(context.Background(), mem, space))
			must[*metalog.StoredRoot](t)(metalog.UpdateRoot(context.Background(), mem, space, root, func(*metalog.Root) error { return nil }))
		}, ErrInUse},
		"unknown object": {func(t *testing.T, mem *store.Memory) { finished(t, mem); put(t, mem, v3+"gc/x", []byte("x")) }, ErrInUse},
		"odd name":       {func(t *testing.T, mem *store.Memory) { finished(t, mem); put(t, mem, v3+"log/12", []byte("x")) }, ErrInUse},
		"unreadable change": {func(t *testing.T, mem *store.Memory) {
			finished(t, mem)
			put(t, mem, metalog.SegmentKey(space, 99), []byte("x"))
		}, ErrInUse},
		"unsent data": {func(t *testing.T, mem *store.Memory) { finished(t, mem); uploadData(t, mem) }, ErrInUse},
		"unreadable pack": {func(t *testing.T, mem *store.Memory) {
			finished(t, mem)
			put(t, mem, pack.Key(space, pack.NewID()), []byte("x"))
		}, ErrInUse},
		"change without ROOT": {func(t *testing.T, mem *store.Memory) {
			finished(t, mem)
			use(t, mem)
			check(t, mem.Delete(context.Background(), metalog.RootKey(space)))
		}, ErrInUse},
		"old drive empty": {func(t *testing.T, mem *store.Memory) { finished(t, mem); empty(t, mem) }, ErrOldEmpty},
		"written while unfinished": {func(t *testing.T, mem *store.Memory) {
			smallDrive(t, mem)
			deadImport(t, mem, 4)
			commitForeign(t, mem, userFile("user file"))
		}, ErrForeign},
		"old drive lost a file": {func(t *testing.T, mem *store.Memory) {
			finished(t, mem)
			set("version", 0)(t, mem, "id0")
		}, ErrOnlyCopy},
	} {
		t.Run(name, func(t *testing.T) {
			mem := store.NewMemory()
			lock(t, mem)
			c.prepare(t, mem)
			before := all(t, mem)
			for _, g := range []GoBackOptions{{CheckOnly: true}, {}, {Discard: "wrong"}} {
				rep, err := GoBack(context.Background(), options(t, mem), g)
				wantErr(t, err, c.want)
				if rep.Done || (rep.LostID != "") != (c.want == ErrForeign || c.want == ErrOnlyCopy) {
					t.Errorf("report %+v", rep)
				}
				if rep.LostID != "" && len(rep.Lost) != 1 {
					t.Errorf("lost: %q", rep.Lost)
				}
			}
			wantSame(t, before, all(t, mem))
		})
	}
}

// The files that would be lost can be copied out. Then exactly those are given up.
func TestCopyOutAndDiscard(t *testing.T) {
	mem := store.NewMemory()
	smallDrive(t, mem)
	set("version", 0)(t, mem, "id7")
	_, err := Import(context.Background(), serial(t, mem))
	wantErr(t, err, ErrProblems)
	set("version", 0)(t, mem, "id0") // d0/e/f0 is now only in the new drive
	f, _ := replicaOf(t, mem).lookup("d1/e/f1")
	commitForeign(t, mem, userFile("user file"),
		&metalog.Rename{Ino: f.Ino, Seen: f.Ver, SeenInLog: true, Parent: metalog.RootIno, Name: "renamed"})
	_, err = Import(context.Background(), serial(t, mem))
	wantErr(t, err, ErrForeign)
	wantErr(t, ready(t, mem), ErrUnfinished)
	r := replicaOf(t, mem)

	dir := t.TempDir()
	want := []string{"d0/e/f0", "renamed", "user file"}
	got := must[[]string](t)(CopyOut(context.Background(), options(t, mem), dir))
	if !slices.Equal(got, want) {
		t.Fatalf("copied %q", got)
	}
	for _, name := range want {
		_, c := r.lookup(name)
		data := must[[]byte](t)(os.ReadFile(filepath.Join(dir, name)))
		if int64(len(data)) != c.Size || pack.Sum(data) != c.Chunks[0].Hash {
			t.Errorf("%s: %q", name, data)
		}
	}
	// Nothing local is overwritten or deleted.
	check(t, os.WriteFile(filepath.Join(dir, "renamed"), []byte("local"), 0o600))
	if got, err := CopyOut(context.Background(), options(t, mem), dir); err == nil || len(got) != 0 {
		t.Errorf("copied %q, %v", got, err)
	}
	if string(must[[]byte](t)(os.ReadFile(filepath.Join(dir, "renamed")))) != "local" {
		t.Error("a local file was changed")
	}

	rep, err := GoBack(context.Background(), options(t, mem), GoBackOptions{})
	wantErr(t, err, ErrForeign)
	if len(rep.Lost) != 4 || rep.LostID == "" { // the segment and the files
		t.Errorf("lost: %q", rep.Lost)
	}
	commitForeign(t, mem, userFile("one more"))
	_, err = GoBack(context.Background(), options(t, mem), GoBackOptions{Discard: rep.LostID})
	wantErr(t, err, ErrForeign)
	rep, _ = GoBack(context.Background(), options(t, mem), GoBackOptions{})
	rep = must[*GoBackReport](t)(GoBack(context.Background(), backOptions(t, mem), GoBackOptions{Discard: rep.LostID}))
	if !rep.Done || len(must[[]store.ObjectInfo](t)(mem.List(context.Background(), metalog.Prefix(space)))) > 0 {
		t.Errorf("%+v", rep)
	}
}

// Without damaged manifests only what others wrote is copied.
func TestCopyOutForeign(t *testing.T) {
	mem := store.NewMemory()
	smallDrive(t, mem)
	must[*Report](t)(Import(context.Background(), options(t, mem)))
	r, mode := replicaOf(t, mem), uint32(0o600)
	f1, _ := r.lookup("d1/e/f1")
	f2, _ := r.lookup("d2/e/f2")
	f3, _ := r.lookup("d0/e/f3")
	commitForeign(t, mem, userFile("user file"),
		&metalog.Rename{Ino: f1.Ino, Seen: f1.Ver, SeenInLog: true, Parent: metalog.RootIno, Name: "renamed"},
		&metalog.Write{Ino: f2.Ino, Base: f2.Ver, Ver: metalog.NewVersion(), Mtime: f2.Mtime, Mode: f2.Mode, Parent: f2.Parent, Name: f2.Name,
			Content: metalog.NewContent(metalog.InlineChunk([]byte("edited")))},
		&metalog.SetAttr{Ino: f3.Ino, Seen: f3.Ver, SeenInLog: true, Mode: &mode})
	dir := t.TempDir()
	got := must[[]string](t)(CopyOut(context.Background(), options(t, mem), dir))
	if !slices.Equal(got, []string{"d0/e/f3", "d2/e/f2", "renamed", "user file"}) {
		t.Errorf("copied %q", got)
	}
	if string(must[[]byte](t)(os.ReadFile(filepath.Join(dir, "d2/e/f2")))) != "edited" {
		t.Error("not the new content")
	}
}

// A block that cannot be read keeps only its own file from being copied.
func TestCopyOutDamaged(t *testing.T) {
	mem := store.NewMemory()
	smallDrive(t, mem)
	must[*Report](t)(Import(context.Background(), options(t, mem)))
	put(t, mem, firstBlock(t, mem, "id0"), []byte{77}) // the right size
	set("version", 0)(t, mem, "id0")
	set("version", 0)(t, mem, "id1")
	dir := t.TempDir()
	got, err := CopyOut(context.Background(), options(t, mem), dir)
	if err == nil || !slices.Equal(got, []string{"d1/e/f1"}) {
		t.Errorf("copied %q, %v", got, err)
	}
	if _, err := os.Stat(filepath.Join(dir, "d0/e/f0")); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("a broken copy stays: %v", err)
	}
}

// One call sleeps at any moment while another goes back and the owner moves again.
// It must not touch the new import, whichever of its clocks shows the sleep.
func TestGoBackSleeper(t *testing.T) {
	for _, wall := range []bool{true, false} {
		for nth := 1; ; nth++ {
			mem := store.NewMemory()
			smallDrive(t, mem)
			must[*Report](t)(Import(context.Background(), serial(t, mem)))
			o, n, fired := backOptions(t, mem), 0, false
			now, mono := time.Now(), time.Duration(0)
			o.now = func() time.Time { return now }
			o.mono = func() time.Duration { return mono }
			var after map[string]string
			o.step = func(what string) {
				if n++; n == nth {
					fired = true
					if wall {
						now = now.Add(time.Hour)
					} else {
						mono += time.Hour
					}
					goBackNow(t, mem)
					must[*Report](t)(Import(context.Background(), serial(t, mem)))
					use(t, mem)
					after = all(t, mem)
				}
			}
			rep, err := GoBack(context.Background(), o, GoBackOptions{})
			if !fired {
				check(t, err)
				break
			}
			if err == nil || rep.Done {
				t.Errorf("step %d: %+v", nth, rep)
			}
			wantSame(t, after, all(t, mem))
		}
	}
}

// A call that takes over waits for the last requests of the other one. Only looking
// changes nothing, and nobody waits without need.
func TestGoBackTakeover(t *testing.T) {
	mem := store.NewMemory()
	smallDrive(t, mem)
	must[*Report](t)(Import(context.Background(), serial(t, mem)))
	fresh := copyOf(t, mem)
	_, err := GoBack(context.Background(), backOptions(t, &dying{Backend: mem, nth: 4}), GoBackOptions{})
	wantErr(t, err, errDead)
	before := all(t, mem)
	if rep := must[*GoBackReport](t)(GoBack(context.Background(), options(t, mem), GoBackOptions{CheckOnly: true})); rep.Done {
		t.Errorf("%+v", rep)
	}
	wantSame(t, before, all(t, mem))

	const grace = 100 * time.Millisecond
	first := time.Duration(0) // time until the first DELETE
	timed := func(b store.Backend) {
		o := backOptions(t, b)
		o.grace = grace
		start := time.Now()
		first = 0
		o.step = func(what string) {
			if what == "deleted" && first == 0 {
				first = time.Since(start)
			}
		}
		must[*GoBackReport](t)(GoBack(context.Background(), o, GoBackOptions{}))
	}
	if timed(mem); first < grace {
		t.Errorf("deletes after %v", first)
	}
	waits := false
	for range 5 { // the machine may be busy
		timed(copyOf(t, fresh))
		waits = first >= grace
		if !waits {
			break
		}
	}
	if waits {
		t.Error("waits without need")
	}
}

// While an import writes its last segment, the drive is removed and another import
// begins. Its ROOT is not the one of the first.
func TestFinishInAnotherDrive(t *testing.T) {
	mem := store.NewMemory()
	smallDrive(t, mem)
	var finishing atomic.Bool
	once := false
	b := &beforePut{Backend: mem, fn: func(int) {
		if finishing.Load() && !once {
			once = true
			goBackNow(t, mem)
			deadImport(t, mem, 2)
		}
	}}
	o := serial(t, b)
	o.step = func(what string) { finishing.Store(what == "finishing") }
	rep, err := Import(context.Background(), o)
	wantErr(t, err, ErrGoingBack)
	if rep.Finished || !once {
		t.Errorf("%+v", rep)
	}
}

// An import died after it had stored a long block list and before the log said so.
func TestGoBackBlockListDebris(t *testing.T) {
	mem := store.NewMemory()
	smallDrive(t, mem)
	before := all(t, mem)
	deadImport(t, mem, 4)
	b := must[*pack.Builder](t)(pack.NewBuilder(pack.KindMeta))
	must[pack.Ref](t)(b.Add([]byte("a block list")))
	put(t, mem, pack.Key(space, b.ID()), must[[]byte](t)(b.Seal()))
	goBackNow(t, mem)
	wantSame(t, before, all(t, mem))
}

// Writes of a dead import arrive while GoBack deletes.
func TestGoBackLateArrival(t *testing.T) {
	mem := store.NewMemory()
	smallDrive(t, mem)
	before := all(t, mem)
	must[*Report](t)(Import(context.Background(), serial(t, mem)))
	late := get(t, mem, metalog.SegmentKey(space, 2))
	o, once := backOptions(t, mem), false
	o.step = func(what string) {
		if what == "deleted" && !once {
			once = true
			put(t, mem, metalog.SegmentKey(space, 77), late)
		}
	}
	if rep := must[*GoBackReport](t)(GoBack(context.Background(), o, GoBackOptions{})); !rep.Done || !once {
		t.Errorf("%+v", rep)
	}
	wantSame(t, before, all(t, mem))
}

// Two computers go back at once.
func TestGoBackTwice(t *testing.T) {
	for range some(40, 4) {
		mem := store.NewMemory()
		smallDrive(t, mem)
		before := all(t, mem)
		lock(t, mem)
		must[*Report](t)(Import(context.Background(), serial(t, mem)))
		var wg sync.WaitGroup
		for range 3 {
			wg.Go(func() {
				o := backOptions(t, mem)
				o.Backend.(*deleting).others = true
				_, err := GoBack(context.Background(), o, GoBackOptions{})
				if err != nil && !errors.Is(err, ErrSuperseded) {
					t.Error(err)
				}
			})
		}
		wg.Wait()
		goBackNow(t, mem)
		wantSame(t, before, all(t, mem))
	}
}

// An import that is still running while GoBack removes the drive never says that it
// finished, and what it leaves behind is removed too.
func TestGoBackDuringImport(t *testing.T) {
	for at := 1; ; at++ {
		mem := store.NewMemory()
		smallDrive(t, mem)
		before := all(t, mem)
		n, fired := 0, false
		b := &beforePut{Backend: mem, fn: func(int) {
			if n++; n == at {
				fired = true
				goBackNow(t, mem)
			}
		}}
		rep, err := Import(context.Background(), serial(t, b))
		if !fired {
			break
		}
		if err == nil { // GoBack came before its first write
			if at > 2 {
				t.Errorf("write %d: finished: %+v", at, rep)
			}
			check(t, ready(t, mem))
			continue
		}
		if rep != nil && rep.Finished {
			t.Errorf("write %d: finished", at)
		}
		goBackNow(t, mem)
		wantSame(t, before, all(t, mem))
		finishAnywhere(t, mem)
	}
}

// A late write of an old import, after going back, never becomes part of a drive.
func TestGoBackLateWrite(t *testing.T) {
	outcomes := map[string]int{}
	for nth := 1; ; nth++ {
		mem := store.NewMemory()
		smallDrive(t, mem)
		files, folders := oldDriveOf(t, mem)
		d := &dying{Backend: mem, nth: nth, fate: delayed}
		if _, err := Import(context.Background(), serial(t, d)); err == nil {
			break
		}
		goBackNow(t, mem)
		for when := range some(6, 2) {
			m := copyOf(t, mem)
			land := func(n int) {
				if n == when {
					_, _ = d.late.to(m)
				}
			}
			land(0)
			_, err := Import(context.Background(), serial(t, &dying{Backend: m, nth: math.MaxInt, wrote: land}))
			outcomes[fmt.Sprint(err)]++
			if err != nil { // a clear way out
				goBackNow(t, m)
				must[*Report](t)(Import(context.Background(), serial(t, m)))
			}
			replicaOf(t, m).want(files, folders)
			check(t, ready(t, m))
		}
	}
	t.Log(outcomes)
}

// The formats of the stopper and the tombstone are those of metalog, so that every
// client takes them for something newer, and not for damage.
func TestTombstones(t *testing.T) {
	_, err := metalog.DecodeRoot(encodeStone("x"))
	wantErr(t, err, metalog.ErrUnsupported)
	_, err = metalog.DecodeSegment(must[[]byte](t)(newStopper(7)), 7)
	wantErr(t, err, metalog.ErrUnsupported)
	if decodeStone(encodeStone("x")) != "x" || !isStopper(must[[]byte](t)(newStopper(7))) {
		t.Error("not recognized")
	}
	mem := store.NewMemory()
	root := must[*metalog.StoredRoot](t)(metalog.CreateRoot(context.Background(), mem, space))
	if r := must[storedRoot](t)(readRoot(context.Background(), mem, space)); r.stone != "" || r.used || r.etag != root.ETag {
		t.Errorf("a new ROOT: %+v", r)
	}
}

// Files that are kept, but whose data is gone.
func TestLeftoverWithoutData(t *testing.T) {
	for _, emptied := range []bool{false, true} {
		for _, long := range []bool{false, true} {
			t.Run(fmt.Sprintf("emptied=%v,long=%v", emptied, long), func(t *testing.T) {
				smallPages(t)
				mem := store.NewMemory()
				putFile(t, mem, "ok", "photos/kept.jpg", []byte("still there"), 1)
				putFile(t, mem, "bad", "bad", []byte("b"), 2)
				set("version", 0)(t, mem, "bad")
				name, id := "photos/wedding.jpg", "1"
				if long {
					longFile(t, mem, 100)
					name, id = "dir/long", "long"
				} else {
					putFile(t, mem, id, name, []byte("pixels"), 1)
				}
				o := options(t, mem)
				_, err := Import(context.Background(), o)
				wantErr(t, err, ErrProblems)
				block, blockData := firstBlock(t, mem, id), []byte(nil)
				blockData = get(t, mem, block)
				check(t, mem.Delete(context.Background(), proto.ManifestKey(space, id)))
				check(t, mem.Delete(context.Background(), proto.ManifestKey(space, "ok")))
				if emptied {
					check(t, mem.Delete(context.Background(), proto.ManifestKey(space, "bad")))
				}
				dry := func() *Report { return must[*Report](t)(DryRun(context.Background(), o)) }
				with := dry()
				if !slices.Contains(kinds(with.Problems), Leftover) || slices.Contains(kinds(with.Problems), LeftoverNoData) {
					t.Fatalf("problems %v", with.Problems)
				}
				check(t, mem.Delete(context.Background(), block))
				without := dry()
				if with.ProblemsID() == without.ProblemsID() {
					t.Error("the same ID with and without data")
				}
				i := slices.IndexFunc(without.Problems, func(p Problem) bool { return p.Kind == LeftoverNoData })
				if i < 0 || without.Problems[i].Path != name {
					t.Fatalf("problems %v", without.Problems)
				}
				put(t, mem, block, append(blockData, 'x')) // a wrong size is no better
				if dry().ProblemsID() != without.ProblemsID() {
					t.Error("another size is not noticed")
				}
				check(t, mem.Delete(context.Background(), block))

				o.Accept = with.ProblemsID()
				_, err = Import(context.Background(), o)
				wantErr(t, err, ErrProblems)
				o.Accept = without.ProblemsID()
				must[*Report](t)(Import(context.Background(), o))
				v := must[*VerifyReport](t)(Verify(context.Background(), o, VerifyOptions{SampleFiles: 1000}))
				if !v.OK() || v.SampledFiles != 1 {
					t.Errorf("exactly this was accepted: %+v", v)
				}
				for _, accept := range []string{"", with.ProblemsID(), "x"} {
					o.Accept = accept
					if v := must[*VerifyReport](t)(Verify(context.Background(), o, VerifyOptions{})); v.OK() {
						t.Errorf("OK with %q", accept)
					}
				}
				// The data of a kept file is damaged.
				put(t, mem, proto.BlockKey(space, pack.Sum([]byte("still there")).String()), []byte("STILL THERE"))
				o.Accept = without.ProblemsID()
				if v := must[*VerifyReport](t)(Verify(context.Background(), o, VerifyOptions{SampleFiles: 1000})); v.OK() || len(v.Differences) != 1 {
					t.Errorf("differences %q", v.Differences)
				}
			})
		}
	}
}

// The block of a kept file disappears during the last look.
func TestLeftoverBlockDeletedDuringImport(t *testing.T) {
	mem := store.NewMemory()
	putFile(t, mem, "1", "photo", []byte("pixels"), 1)
	putFile(t, mem, "bad", "bad", []byte("b"), 2)
	set("version", 0)(t, mem, "bad")
	o := options(t, mem)
	_, err := Import(context.Background(), o)
	wantErr(t, err, ErrProblems)
	block := firstBlock(t, mem, "1")
	check(t, mem.Delete(context.Background(), proto.ManifestKey(space, "1")))
	o.Accept = must[*Report](t)(DryRun(context.Background(), o)).ProblemsID()
	o.step = func(what string) {
		if what == "written" {
			_ = mem.Delete(context.Background(), block)
		}
	}
	rep, err := Import(context.Background(), o)
	wantErr(t, err, ErrProblems)
	if !slices.Contains(kinds(rep.Problems), LeftoverNoData) {
		t.Errorf("problems %v", rep.Problems)
	}
}

// A late write breaks the log of an unfinished import. Whether the drive has the only
// copy of something then depends on the old one.
func TestGoBackBrokenLog(t *testing.T) {
	for _, damaged := range []bool{false, true} {
		mem := store.NewMemory()
		smallDrive(t, mem)
		deadImport(t, mem, 6)
		check(t, mem.Delete(context.Background(), metalog.SegmentKey(space, 2)))
		if damaged {
			set("version", 0)(t, mem, "id0")
			rep, err := GoBack(context.Background(), options(t, mem), GoBackOptions{})
			wantErr(t, err, ErrOnlyCopy)
			wantErr(t, err, metalog.ErrGap)
			_, err = GoBack(context.Background(), backOptions(t, mem), GoBackOptions{Discard: rep.LostID})
			check(t, err)
			continue
		}
		goBackNow(t, mem)
	}
}
