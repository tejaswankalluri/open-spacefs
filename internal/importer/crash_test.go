package importer

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"github.com/tejaswankalluri/open-spacefs/internal/fscore"
	"github.com/tejaswankalluri/open-spacefs/internal/meta"
	"github.com/tejaswankalluri/open-spacefs/internal/metalog"
	"github.com/tejaswankalluri/open-spacefs/internal/pipeline"
	"github.com/tejaswankalluri/open-spacefs/internal/scaletest"
	"github.com/tejaswankalluri/open-spacefs/internal/store"
	"github.com/tejaswankalluri/open-spacefs/proto"
)

var errDead = errors.New("the machine is dead")

type fate int

const (
	lost    fate = iota // the last write did not happen
	stored              // it did, but nobody was told
	delayed             // it is on its way and arrives when land is called
)

// dying is the store as a machine sees it that dies at its nth write.
type dying struct {
	store.Backend
	nth  int
	fate fate
	// wrote is called after each write that succeeded.
	wrote func(n int)

	mu   sync.Mutex
	n    int
	dead bool
	late *write // the one that is under way
}

type write struct {
	key  string
	body []byte
	how  string // "put", "create", "delete", or the ETag to replace
}

func (w *write) to(b store.Backend) (string, error) {
	switch w.how {
	case "create":
		return b.PutIfAbsent(context.Background(), w.key, w.body)
	case "delete":
		return "", b.Delete(context.Background(), w.key)
	case "put":
	default:
		return b.PutIfMatch(context.Background(), w.key, w.body, w.how)
	}
	return "", b.Put(context.Background(), w.key, bytes.NewReader(w.body), int64(len(w.body)))
}

func (d *dying) write(w *write) (string, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.dead {
		return "", errDead
	}
	d.n++
	if d.n == d.nth {
		d.dead = true
		switch d.fate {
		case stored:
			_, _ = w.to(d.Backend)
		case delayed:
			d.late = w
		}
		return "", errDead
	}
	etag, err := w.to(d.Backend)
	if err == nil && d.wrote != nil {
		d.wrote(d.n)
	}
	return etag, err
}

func (d *dying) alive() error {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.dead {
		return errDead
	}
	return nil
}

func (d *dying) Put(_ context.Context, key string, r io.Reader, _ int64) error {
	body, err := io.ReadAll(r)
	if err == nil {
		_, err = d.write(&write{key, body, "put"})
	}
	return err
}

func (d *dying) PutIfAbsent(_ context.Context, key string, body []byte) (string, error) {
	return d.write(&write{key, body, "create"})
}

func (d *dying) PutIfMatch(_ context.Context, key string, body []byte, etag string) (string, error) {
	return d.write(&write{key, body, etag})
}

func (d *dying) Delete(_ context.Context, key string) error {
	_, err := d.write(&write{key, nil, "delete"})
	return err
}

func (d *dying) GetWithInfo(ctx context.Context, key string, off, n int64) (io.ReadCloser, store.ObjectInfo, error) {
	if err := d.alive(); err != nil {
		return nil, store.ObjectInfo{}, err
	}
	return d.Backend.GetWithInfo(ctx, key, off, n)
}

func (d *dying) ListAfter(ctx context.Context, prefix, after string, limit int) ([]store.ObjectInfo, error) {
	if err := d.alive(); err != nil {
		return nil, err
	}
	return d.Backend.ListAfter(ctx, prefix, after, limit)
}

func copyOf(t testing.TB, b store.Backend) *store.Memory {
	t.Helper()
	c := store.NewMemory()
	for _, o := range must[[]store.ObjectInfo](t)(b.List(context.Background(), "")) {
		put(t, c, o.Key, get(t, b, o.Key))
	}
	return c
}

// smallDrive has enough files for several segments.
func smallDrive(t testing.TB, b store.Backend) {
	for i := range 8 {
		putFile(t, b, fmt.Sprintf("id%d", i), fmt.Sprintf("d%d/e/f%d", i%3, i), []byte{byte(i)}, int64(100+i))
	}
}

// serial makes every transaction a segment of its own.
func serial(t testing.TB, b store.Backend) Options {
	o := options(t, b)
	o.txnOps, o.queueBytes = 4, 1
	return o
}

// finishAnywhere completes the import from another machine and checks the drive.
func finishAnywhere(t *testing.T, mem store.Backend) {
	t.Helper()
	if _, err := Import(context.Background(), serial(t, mem)); err != nil && !errors.Is(err, ErrFinished) {
		t.Fatal(err)
	}
	files, folders := oldDriveOf(t, mem)
	r := replicaOf(t, mem)
	r.want(files, folders)
	if r.status() != Finished {
		t.Fatalf("status %v", r.status())
	}
}

// ready is what a machine that wants to use the drive would find.
// Most tests have no fence, and say here that there is one.
func ready(t testing.TB, b store.Backend) error {
	t.Helper()
	if _, err := metalog.LoadRoot(context.Background(), b, space); errors.Is(err, metalog.ErrNoLog) {
		return ErrNotImported
	}
	var err error
	replicaOf(t, b).view(func(v metalog.View) error { err = Ready(context.Background(), withFence{b}, space, v); return nil })
	return err
}

func TestCrashAtEveryWrite(t *testing.T) {
	t.Parallel()
	stride := 4 / some(4, 2)
	for _, fate := range []fate{lost, stored, delayed} {
		for nth := 1; ; nth++ {
			mem := store.NewMemory()
			smallDrive(t, mem)
			before := snapshot(t, mem)
			d := &dying{Backend: mem, nth: nth, fate: fate}
			_, err := Import(context.Background(), serial(t, d))
			if err == nil {
				if nth < 6 {
					t.Fatalf("only %d writes", nth-1)
				}
				break
			}
			// Nobody takes what is there for a drive, unless it is complete.
			if err := ready(t, mem); err == nil {
				if fate != stored {
					t.Fatalf("write %d: ready after a crash", nth)
				}
				files, folders := oldDriveOf(t, mem)
				replicaOf(t, mem).want(files, folders)
			} else if !errors.Is(err, ErrUnfinished) && !errors.Is(err, ErrNotImported) {
				t.Fatal(err)
			}
			if d.late != nil {
				// The write arrives after any of the writes of the next run.
				for at, last := 1, 1; at <= last; at += stride {
					mem := copyOf(t, mem)
					next := &dying{Backend: mem, wrote: func(n int) {
						if last = n; n == at {
							_, _ = d.late.to(mem)
						}
					}}
					if _, err := Import(context.Background(), serial(t, next)); err != nil {
						t.Fatalf("write %d arrives after write %d of the next run: %v", nth, at, err)
					}
					finishAnywhere(t, mem)
				}
				_, _ = d.late.to(mem) // or before the next run
			}
			finishAnywhere(t, mem)
			wantSame(t, before, snapshot(t, mem))
			if t.Failed() {
				t.Fatalf("fate %d, write %d", fate, nth)
			}
		}
	}
}

// An answer that is lost is no reason to stop: the write is found or repeated.
func TestLostAnswers(t *testing.T) {
	t.Parallel()
	for nth := int64(1); ; nth++ {
		mem := store.NewMemory()
		smallDrive(t, mem)
		b := scaletest.Wrap(mem)
		f := b.Inject(&scaletest.Fault{Op: scaletest.OpPut, Nth: nth, When: scaletest.After})
		rep, err := Import(context.Background(), serial(t, b))
		check(t, err)
		if f.Fired() == 0 {
			if nth < 6 {
				t.Fatalf("only %d writes", nth-1)
			}
			return
		}
		files, folders := oldDriveOf(t, mem)
		r := replicaOf(t, mem)
		r.want(files, folders)
		if !rep.Finished || r.status() != Finished {
			t.Fatalf("report %+v, status %v", rep, r.status())
		}
	}
}

// userLog is the log of a machine that uses the new drive.
func userLog(t testing.TB, b store.Backend) (*metalog.Log, *replica) {
	t.Helper()
	r := &replica{metalog.NewMemState(), t, b}
	l := must[*metalog.Log](t)(metalog.Open(context.Background(), metalog.Config{Backend: b, Space: space, State: r}))
	check(t, l.CatchUp(context.Background()))
	return l, r
}

// use changes a finished drive: one file of the import is deleted, one renamed,
// and new ones are made, one of them with the name of the guard.
func use(t testing.TB, b store.Backend) *replica {
	t.Helper()
	l, r := userLog(t, b)
	f0, _ := r.lookup("d0/e/f0")
	f1, _ := r.lookup("d1/e/f1")
	create := func(name string) metalog.Op {
		return &metalog.Create{Inode: metalog.Inode{
			Ino: metalog.NewIno(), Parent: metalog.RootIno, Name: name, Type: metalog.TypeFile, Mode: 0o600, Ver: metalog.NewVersion(),
			Content: metalog.NewContent(metalog.InlineChunk([]byte("mine"))),
		}}
	}
	must[metalog.Result](t)(l.Commit(context.Background(), metalog.Request{ID: metalog.TxnID{Stream: metalog.NewID()}, Ops: []metalog.Op{
		&metalog.Remove{Ino: f0.Ino, Seen: f0.Ver},
		&metalog.Rename{Ino: f1.Ino, Seen: f1.Ver, SeenInLog: true, Parent: metalog.RootIno, Name: "renamed"},
		create("new"), create(GuardName),
	}}))
	check(t, l.Close(context.Background()))
	return r
}

// An import sleeps at any moment. Meanwhile another one finishes, and the drive is
// used. When the first wakes up it must not change anything.
func TestSleeperCannotTouchFinishedDrive(t *testing.T) {
	for stop := 1; ; stop++ {
		mem := store.NewMemory()
		smallDrive(t, mem)
		var used *replica
		o := serial(t, mem)
		e := events{fn: func(n int, _ string) {
			if n == stop {
				finishAnywhere(t, mem)
				used = use(t, mem)
			}
		}}
		e.hook(&o)
		rep, err := Import(context.Background(), o)
		if used == nil {
			check(t, err)
			if stop < 15 {
				t.Fatalf("only %d events", stop-1)
			}
			return
		}
		if !errors.Is(err, ErrSuperseded) && !errors.Is(err, ErrFinished) {
			t.Fatalf("event %d: err %v, report %+v", stop, err, rep)
		}
		if replicaOf(t, mem).Digest() != used.Digest() {
			t.Fatalf("event %d: the sleeper changed the drive", stop)
		}
	}
}

// The same with another import that dies half-way. The first one stops, and a
// third one completes the work.
func TestTakeover(t *testing.T) {
	t.Parallel()
	for stop := 1; ; stop += 5 / some(5, 5) {
		for _, nth := range []int{2, 3, 4} {
			mem := store.NewMemory()
			smallDrive(t, mem)
			fired := false
			o := serial(t, mem)
			e := events{fn: func(n int, _ string) {
				if n == stop {
					fired = true
					// Near the end there may be so little left that it finishes.
					_, _ = Import(context.Background(), serial(t, &dying{Backend: mem, nth: nth, fate: stored}))
				}
			}}
			e.hook(&o)
			_, err := Import(context.Background(), o)
			if !fired {
				check(t, err)
				return
			}
			if err != nil && !errors.Is(err, ErrSuperseded) && !errors.Is(err, ErrFinished) {
				t.Fatalf("event %d: %v", stop, err)
			}
			finishAnywhere(t, mem)
			if t.Failed() {
				t.Fatalf("event %d, write %d", stop, nth)
			}
		}
	}
}

func TestImportsAtOnce(t *testing.T) {
	t.Parallel()
	rounds := some(40, 4)
	for round := range rounds {
		mem := store.NewMemory()
		smallDrive(t, mem)
		var wg sync.WaitGroup
		errs := make([]error, 2+round%3)
		for i := range errs {
			wg.Go(func() { _, errs[i] = Import(context.Background(), serial(t, mem)) })
		}
		wg.Wait()
		won := 0
		for _, err := range errs {
			switch {
			case err == nil:
				won++
			case !errors.Is(err, ErrSuperseded) && !errors.Is(err, ErrFinished):
				t.Fatal(err)
			}
		}
		if won != 1 {
			t.Errorf("%d imports finished: %v", won, errs)
		}
		files, folders := oldDriveOf(t, mem)
		r := replicaOf(t, mem)
		r.want(files, folders)
		if r.status() != Finished || t.Failed() {
			t.Fatalf("status %v", r.status())
		}
	}
}

// If something else than an import wrote to the drive, nothing is deleted.
func TestForeignChanges(t *testing.T) {
	write := func(t *testing.T, mem store.Backend) {
		l, _ := userLog(t, mem)
		must[metalog.Result](t)(l.Commit(context.Background(), metalog.Request{ID: metalog.TxnID{Stream: metalog.NewID()}, Ops: []metalog.Op{
			&metalog.Create{Inode: metalog.Inode{Ino: metalog.NewIno(), Parent: metalog.RootIno, Name: "empty folder", Type: metalog.TypeDir, Mode: 0o755}},
		}}))
		check(t, l.Close(context.Background()))
	}
	t.Run("before", func(t *testing.T) {
		mem := store.NewMemory()
		smallDrive(t, mem)
		must[*metalog.StoredRoot](t)(metalog.CreateRoot(context.Background(), mem, space))
		write(t, mem)
		wantErr(t, ready(t, mem), ErrOldFiles)
		before := replicaOf(t, mem).Digest()
		_, err := Import(context.Background(), serial(t, mem))
		wantErr(t, err, ErrInUse)
		_, err = DryRun(context.Background(), serial(t, mem))
		wantErr(t, err, ErrInUse)
		if replicaOf(t, mem).Digest() != before {
			t.Error("the drive was changed")
		}
	})
	t.Run("guard deleted by a person", func(t *testing.T) {
		mem := store.NewMemory()
		smallDrive(t, mem)
		_, err := Import(context.Background(), serial(t, &dying{Backend: mem, nth: 4}))
		wantErr(t, err, errDead)
		l, r := userLog(t, mem)
		n, _ := r.lookup(GuardName)
		now := int64(1)
		must[metalog.Result](t)(l.Commit(context.Background(), metalog.Request{ID: metalog.TxnID{Stream: metalog.NewID()}, Ops: []metalog.Op{
			&metalog.SetAttr{Ino: n.Ino, Mtime: &now}, &metalog.Remove{Ino: n.Ino},
		}}))
		check(t, l.Close(context.Background()))
		wantErr(t, ready(t, mem), ErrUnfinished)
		_, err = Import(context.Background(), serial(t, mem))
		wantErr(t, err, ErrForeign)
	})
	t.Run("between", func(t *testing.T) {
		mem := store.NewMemory()
		smallDrive(t, mem)
		_, err := Import(context.Background(), serial(t, &dying{Backend: mem, nth: 4}))
		wantErr(t, err, errDead)
		write(t, mem)
		_, err = Import(context.Background(), serial(t, mem))
		wantErr(t, err, ErrForeign)
		if n, _ := replicaOf(t, mem).lookup("empty folder"); n == nil {
			t.Error("it is gone")
		}
	})
}

func TestReady(t *testing.T) {
	mem := store.NewMemory()
	must[*metalog.StoredRoot](t)(metalog.CreateRoot(context.Background(), mem, space))
	check(t, ready(t, mem)) // a new space
	put(t, mem, FenceKey(space), []byte(FenceBody))
	check(t, ready(t, mem))
	for i := range 12 {
		put(t, mem, fmt.Sprintf("%s0stray%d", filesPrefix(space), i), nil)
	}
	check(t, ready(t, mem))
	putFile(t, mem, "z", "z", nil, 1)
	wantErr(t, ready(t, mem), ErrNotImported)
	must[*Report](t)(Import(context.Background(), options(t, mem)))
	check(t, ready(t, mem))
}

// Old clients write while the import runs, at any moment before its last look.
// The new drive is what the old one is in the end.
func TestOldWriterDuringImport(t *testing.T) {
	small := []byte("small")
	for name, change := range map[string]func(*oldClient){
		"edit":     func(o *oldClient) { o.write("d0/e/f0", []byte("edited"), false) },
		"add":      func(o *oldClient) { o.write("added/file", small, false) },
		"delete":   func(o *oldClient) { o.remove("d1/e/f1") },
		"rename":   func(o *oldClient) { o.rename("d2/e/f2", "d2/moved") },
		"to file":  func(o *oldClient) { o.remove("d2/e/f2"); o.remove("d2/e/f5"); o.write("d2/e", small, false) },
		"to dir":   func(o *oldClient) { o.rename("d0/e/f0", "x"); o.write("d0/e/f0/y", small, false) },
		"replace":  func(o *oldClient) { o.remove("d0/e/f0"); o.rename("d0/e/f3", "d0/e/f0") },
		"new time": func(o *oldClient) { o.change(o.ids["d0/e/f0"], func(m *proto.Manifest) { m.MtimeUnix = 9 }) },
	} {
		t.Run(name, func(t *testing.T) {
			for at := 1; ; at += 8 / some(4, 4) {
				mem := store.NewMemory()
				old := newOldClient(t, mem)
				smallDrive(t, mem)
				for i := range 8 {
					old.ids[fmt.Sprintf("d%d/e/f%d", i%3, i)] = fmt.Sprintf("id%d", i)
				}
				o := serial(t, mem)
				covered, done := true, false
				e := events{fn: func(n int, what string) {
					if n == at {
						done, covered = true, what != "finishing"
						if covered {
							change(old)
						}
					}
				}}
				e.hook(&o)
				rep, err := Import(context.Background(), o)
				check(t, err)
				old.gc.Close()
				files, folders := oldDriveOf(t, mem)
				replicaOf(t, mem).want(files, folders)
				if v := must[*VerifyReport](t)(Verify(context.Background(), options(t, mem), VerifyOptions{SampleFiles: 100})); !v.OK() {
					t.Errorf("verify: %q", v.Differences)
				}
				if rep.Rounds > 1 && len(rep.Notices) == 0 {
					t.Error("the change is not in the report")
				}
				if t.Failed() {
					t.Fatalf("change at event %d", at)
				}
				if !done || !covered {
					break
				}
			}
		})
	}
}

func TestOldDriveNeverQuiet(t *testing.T) {
	mem := store.NewMemory()
	smallDrive(t, mem)
	o := serial(t, mem)
	i := 0
	o.step = func(what string) {
		if what == "written" {
			i++
			putFile(t, mem, "busy", "busy", []byte{byte(i)}, int64(i))
		}
	}
	rep, err := Import(context.Background(), o)
	wantErr(t, err, ErrChanging)
	if rep.Finished || rep.Rounds != 5 || replicaOf(t, mem).status() != Unfinished {
		t.Errorf("report %+v", rep)
	}
	finishAnywhere(t, mem)
}

// A block that disappears while the import runs is noticed.
func TestBlockDeletedDuringImport(t *testing.T) {
	mem := store.NewMemory()
	smallDrive(t, mem)
	o := serial(t, mem)
	o.step = func(what string) {
		if what == "written" {
			check(t, mem.Delete(context.Background(), firstBlock(t, mem, "id3")))
		}
	}
	rep, err := Import(context.Background(), o)
	wantErr(t, err, ErrProblems)
	if len(rep.Problems) != 1 || rep.Problems[0].Kind != MissingBlock || rep.Rounds != 2 {
		t.Errorf("report %+v", rep)
	}
}

func blocksOf(t testing.TB, b store.Backend) int {
	t.Helper()
	return len(must[[]store.ObjectInfo](t)(b.List(context.Background(), blocksPrefix(space))))
}

// What the old garbage collection does to an imported drive.
func TestOldGarbageCollection(t *testing.T) {
	recover := func(t *testing.T, mem store.Backend) error {
		db := must[*meta.DB](t)(meta.Open(filepath.Join(t.TempDir(), "meta.db")))
		defer db.Close()
		_, err := pipeline.Recover(context.Background(), mem, db, space, t.TempDir(), pipeline.RecoverOpts{})
		return err
	}
	setup := func(t *testing.T) (*store.Memory, *oldClient) {
		mem := store.NewMemory()
		old := newOldClient(t, mem)
		smallDrive(t, mem)
		old.ids["d0/e/f0"] = "id0"
		must[*Report](t)(Import(context.Background(), options(t, mem)))
		return mem, old
	}
	verify := func(t *testing.T, mem store.Backend) *VerifyReport {
		return must[*VerifyReport](t)(Verify(context.Background(), options(t, mem), VerifyOptions{SampleFiles: 100}))
	}
	t.Run("all manifests are there", func(t *testing.T) {
		mem, _ := setup(t)
		check(t, recover(t, mem))
		if v := verify(t, mem); !v.OK() || blocksOf(t, mem) != 8 {
			t.Errorf("%+v", v)
		}
	})
	t.Run("an old client deletes a file", func(t *testing.T) { // the danger
		mem, old := setup(t)
		old.remove("d0/e/f0")
		old.gc.Close()
		if blocksOf(t, mem) != 7 {
			t.Fatal("the old client did not delete the block; the fence is not needed any more")
		}
		if v := verify(t, mem); v.OK() {
			t.Error("Verify did not notice")
		}
	})
	t.Run("the manifests are deleted", func(t *testing.T) { // the greater danger
		mem, _ := setup(t)
		for i := range 8 {
			check(t, mem.Delete(context.Background(), proto.ManifestKey(space, fmt.Sprintf("id%d", i))))
		}
		check(t, recover(t, mem))
		if blocksOf(t, mem) != 0 {
			t.Fatal("the old client did not delete the blocks")
		}
	})
	t.Run("with the fence", func(t *testing.T) {
		mem, old := setup(t)
		must[string](t)(mem.PutIfAbsent(context.Background(), FenceKey(space), []byte(FenceBody)))
		// A client that is still running deletes and overwrites files.
		old.remove("d0/e/f0")
		old.ids["d1/e/f1"] = "id1"
		old.write("d1/e/f1", []byte("late edit"), false)
		old.gc.Close()
		// Another one starts, after all manifests were deleted by hand.
		for i := range 8 {
			check(t, mem.Delete(context.Background(), proto.ManifestKey(space, fmt.Sprintf("id%d", i))))
		}
		if err := recover(t, mem); err == nil {
			t.Error("the sweep of an old client ran")
		}
		if n := blocksOf(t, mem); n != 9 {
			t.Errorf("%d blocks are left of 9", n)
		}
		db := must[*meta.DB](t)(meta.Open(filepath.Join(t.TempDir(), "meta.db")))
		defer db.Close()
		if _, err := fscore.LoadSpace(context.Background(), mem, db, space); err == nil || !strings.Contains(err.Error(), "UPDATE-OSPACEFS") {
			t.Errorf("an old client mounts the drive: %v", err)
		}
	})
	t.Run("import of a fenced drive", func(t *testing.T) {
		mem := store.NewMemory()
		smallDrive(t, mem)
		files, folders := oldDriveOf(t, mem)
		put(t, mem, FenceKey(space), []byte(FenceBody))
		rep := must[*Report](t)(Import(context.Background(), options(t, mem)))
		if !rep.Fenced || !rep.Finished || len(rep.Problems)+len(rep.Notices) > 0 {
			t.Errorf("report %+v", rep)
		}
		replicaOf(t, mem).want(files, folders)
	})
}
