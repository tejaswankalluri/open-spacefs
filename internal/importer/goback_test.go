package importer

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/tejaswankalluri/open-spacefs/internal/config"
	"github.com/tejaswankalluri/open-spacefs/internal/metalog"
	"github.com/tejaswankalluri/open-spacefs/internal/pack"
	"github.com/tejaswankalluri/open-spacefs/internal/store"
	"github.com/tejaswankalluri/open-spacefs/proto"
)

// withFence is a store that says that there is a fence.
type withFence struct{ store.Backend }

func (w withFence) Stat(ctx context.Context, key string) (store.ObjectInfo, error) {
	if key == FenceKey(space) {
		return store.ObjectInfo{Key: key}, nil
	}
	return w.Backend.Stat(ctx, key)
}

// deleter lets GoBack delete what it may at each step, and nothing else.
type deleter struct{ fenced }

func (d *deleter) state() string {
	return must[storedRoot](d.t)(readRoot(context.Background(), d.Backend, space)).state
}

func (d *deleter) Delete(ctx context.Context, key string) error {
	_, err := d.Backend.Stat(ctx, metalog.RootKey(space))
	switch state := d.state(); {
	case key != FenceKey(space):
		d.check("DELETE", key)
		if state != deleting {
			d.t.Errorf("DELETE of %s in state %q", key, state)
		}
	case state != closed && !(state == "" && store.IsNotFound(err)):
		d.t.Errorf("the fence is deleted in state %q", state)
	}
	return d.Backend.Delete(ctx, key)
}

func (d *deleter) PutIfMatch(ctx context.Context, key string, body []byte, etag string) (string, error) {
	if key == metalog.RootKey(space) && bytes.Contains(body, []byte(deleting)) && d.state() == reopened {
		root := must[storedRoot](d.t)(readRoot(ctx, d.Backend, space))
		if root.at.Sub(root.written) < removalWait {
			d.t.Errorf("the removal begins after %v", root.at.Sub(root.written))
		}
	}
	return d.fenced.PutIfMatch(ctx, key, body, etag)
}

func backOptions(t testing.TB, b store.Backend) Options {
	o := options(t, b)
	o.Backend = &deleter{fenced{b, t}}
	return o
}

// hoursLater calls fn when the tombstone is old enough, by all clocks.
func hoursLater(mem *store.Memory, fn func(now func() time.Time)) {
	now := func() time.Time { return time.Now().Add(3 * time.Hour).Round(0) }
	mem.SetClock(now)
	defer mem.SetClock(time.Now)
	fn(now)
}

// goAllTheWay goes back and cleans up. b is how GoBack sees mem.
func goAllTheWay(t testing.TB, mem *store.Memory, b store.Backend, g GoBackOptions) (rep *GoBackReport, err error) {
	t.Helper()
	rep, err = GoBack(context.Background(), backOptions(t, b), g)
	if err != nil || rep.Done {
		return rep, err
	}
	if wait := time.Until(rep.CleanUp); !rep.Reopened || wait < 119*time.Minute || wait > 2*time.Hour {
		t.Errorf("after the first step: %+v", rep)
	}
	hoursLater(mem, func(now func() time.Time) {
		o := backOptions(t, b)
		o.now = now
		rep, err = GoBack(context.Background(), o, GoBackOptions{})
	})
	if err == nil && (!rep.Reopened || !rep.Done || !rep.CleanUp.IsZero()) {
		t.Errorf("after the second step: %+v", rep)
	}
	return rep, err
}

func goBackNow(t testing.TB, mem *store.Memory) *GoBackReport {
	t.Helper()
	return must[*GoBackReport](t)(goAllTheWay(t, mem, mem, GoBackOptions{}))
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

func isLocked(b store.Backend) bool {
	_, err := b.Stat(context.Background(), FenceKey(space))
	return err == nil
}

func deadImport(t testing.TB, mem store.Backend, nth int) {
	t.Helper()
	_, err := Import(context.Background(), serial(t, &dying{Backend: mem, nth: nth}))
	wantErr(t, err, errDead)
}

// stoppedDrive is a finished drive on which GoBack died right after the stopper.
func stoppedDrive(t testing.TB) *store.Memory {
	t.Helper()
	mem := store.NewMemory()
	smallDrive(t, mem)
	lock(t, mem)
	must[*Report](t)(Import(context.Background(), serial(t, mem)))
	stopAt(t, mem)
	return mem
}

func stopAt(t testing.TB, mem store.Backend) {
	t.Helper()
	_, err := GoBack(context.Background(), backOptions(t, &dying{Backend: mem, nth: 2}), GoBackOptions{})
	wantErr(t, err, errDead)
	wantErr(t, Removed(context.Background(), mem, space), ErrGoingBack)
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
			lock(t, mem)
			prepare(t, mem)
			locked := all(t, mem)
			only := GoBackOptions{CheckOnly: true}
			rep := must[*GoBackReport](t)(GoBack(context.Background(), options(t, mem), only))
			if rep.Done || rep.Reopened || rep.Deleted != 0 || rep.LostID != "" {
				t.Errorf("only checking: %+v", rep)
			}
			wantSame(t, locked, all(t, mem))

			// The old client can be used at once.
			rep = must[*GoBackReport](t)(GoBack(context.Background(), backOptions(t, mem), GoBackOptions{}))
			if !rep.Reopened || rep.Done != (name == "not started") || rep.Done != rep.CleanUp.IsZero() || rep.Deleted != 0 || isLocked(mem) {
				t.Fatalf("%+v", rep)
			}
			old.write("letter", []byte("second, after weeks"), false)
			old.write("new", []byte("n"), false)
			old.remove("new")
			old.gc.Close()
			files, folders := oldDriveOf(t, mem)
			if string(files["letter"].data) != "second, after weeks" {
				t.Error("the old drive is not usable")
			}
			if !rep.Done {
				// Too early for anything else, even with a fence.
				lock(t, mem)
				now := all(t, mem)
				_, err := Import(context.Background(), options(t, mem))
				wantErr(t, err, ErrReopened)
				for _, g := range []GoBackOptions{only, {}} {
					r := must[*GoBackReport](t)(GoBack(context.Background(), backOptions(t, mem), g))
					if !r.Reopened || r.Done || !r.CleanUp.Equal(rep.CleanUp) {
						t.Errorf("too early: %+v", r)
					}
				}
				wantSame(t, now, all(t, mem))
				hoursLater(mem, func(clock func() time.Time) {
					o := backOptions(t, mem)
					o.now = clock
					if r := must[*GoBackReport](t)(GoBack(context.Background(), o, only)); r.Done || !r.CleanUp.IsZero() {
						t.Errorf("only checking: %+v", r)
					}
					wantSame(t, now, all(t, mem))
					if r := must[*GoBackReport](t)(GoBack(context.Background(), o, GoBackOptions{})); !r.Done || r.Deleted == 0 {
						t.Errorf("%+v", r)
					}
				})
				if !isLocked(mem) {
					t.Error("the fence of the second move is gone")
				}
			}
			if n := len(must[[]store.ObjectInfo](t)(mem.List(context.Background(), metalog.Prefix(space)))); n > 0 {
				t.Errorf("%d objects are left", n)
			}
			wantErr(t, ready(t, mem), ErrNotImported)
			must[*Report](t)(Import(context.Background(), options(t, mem)))
			replicaOf(t, mem).want(files, folders)
			check(t, ready(t, mem))
		})
	}
}

// TestRemovalWait: by the time anything is deleted, every client has read ROOT
// again, also the builds that trust one for longer than those of today. What such a
// client left behind before that is so old that found.used cannot take it for work.
func TestRemovalWait(t *testing.T) {
	const oldest = time.Hour // builds before T6-D7, which are in use
	longest := max(oldest, metalog.RootMaxAge)
	if removalWait < 2*longest {
		t.Errorf("deletes after %v, but a ROOT is trusted for up to %v", removalWait, longest)
	}
	if left := removalWait - longest; left <= 2*metalog.MaxClockError {
		t.Errorf("only %v between a stray segment and the next import", left)
	}
}

// Nothing is deleted before the time has come by the clock of the server, nor if
// nobody can say what time it is.
func TestGoBackTime(t *testing.T) {
	fresh := stoppedDrive(t)
	for _, c := range []struct {
		server, local time.Duration
		done          bool
		want          error
	}{
		{removalWait + time.Second, removalWait + time.Second, true, nil},
		{removalWait - time.Second, removalWait + time.Minute, false, nil},
		{0, 0, false, nil},
		{5 * time.Hour, 0, false, metalog.ErrClock},
		{0, 5 * time.Hour, false, metalog.ErrClock},
		{-5 * time.Hour, -5 * time.Hour, false, metalog.ErrClock},
	} {
		mem := copyOf(t, fresh)
		start := time.Now()
		mem.SetClock(func() time.Time { return start })
		must[*GoBackReport](t)(GoBack(context.Background(), backOptions(t, mem), GoBackOptions{}))
		before := all(t, mem)
		mem.SetClock(func() time.Time { return start.Add(c.server) })
		o := backOptions(t, mem)
		o.now = func() time.Time { return start.Add(c.local).Round(0) }
		rep, err := GoBack(context.Background(), o, GoBackOptions{})
		if c.want != nil {
			wantErr(t, err, c.want)
		} else {
			check(t, err)
		}
		if rep.Done != c.done {
			t.Errorf("%+v: %+v", c, rep)
		}
		if c.want != nil { // the first step does not depend on the time
			m := copyOf(t, fresh)
			m.SetClock(func() time.Time { return start.Add(c.server) })
			r := must[*GoBackReport](t)(GoBack(context.Background(), backOptions(t, m), GoBackOptions{}))
			if !r.Reopened || r.CleanUp.Before(start.Add(removalWait)) {
				t.Errorf("%+v: %+v", c, r)
			}
		}
		if !c.done {
			wantSame(t, before, all(t, mem))
		}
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

// The machine dies at any write of the two calls. Then the drive is whole or closed,
// an import does not begin, the fence is there until nobody can use the drive any
// more, and the next call finishes, even if the last request arrives late.
func TestGoBackCrash(t *testing.T) {
	drive0 := store.NewMemory()
	smallDrive(t, drive0)
	before := all(t, drive0)
	files, folders := oldDriveOf(t, drive0)
	lock(t, drive0)
	must[*Report](t)(Import(context.Background(), serial(t, drive0)))
	for _, f := range []fate{lost, stored, delayed} {
		for nth := 1; ; nth++ {
			mem := copyOf(t, drive0)
			d := &dying{Backend: mem, nth: nth, fate: f}
			_, err := goAllTheWay(t, mem, d, GoBackOptions{})
			if err == nil {
				if nth < 10 { // stopper, closed, fence, reopened, deleting, segments, ROOT
					t.Errorf("only %d writes", nth-1)
				}
				break
			}
			wantErr(t, err, errDead)
			open := allOrNothing(t, mem, files, folders)
			if open != (nth == 1 && f != stored) {
				t.Errorf("fate %d, write %d: open %v", f, nth, open)
			}
			state := must[storedRoot](t)(readRoot(context.Background(), mem, space)).state
			if !isLocked(mem) && state == "" && len(all(t, mem)) != len(before) {
				t.Errorf("fate %d, write %d: no fence for a drive that is not closed", f, nth)
			}
			// A computer that starts an import now.
			_, err = Import(context.Background(), options(t, copyOf(t, mem)))
			switch {
			case open:
				wantErr(t, err, ErrFinished)
			case state == reopened:
				wantErr(t, err, ErrReopened)
			case state != "" || isLocked(mem):
				wantErr(t, err, ErrGoingBack)
			default:
				check(t, err) // all is gone
			}
			if d.late != nil {
				m := copyOf(t, mem)
				goBackNow(t, m)
				wantSame(t, before, all(t, m))
				_, _ = d.late.to(m) // even later
				if len(all(t, m)) != len(before) {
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
	}
}

// Computers that opened the new drive before, or open it at any moment, never see a
// part of it as the whole, and are never told that a change is saved.
func TestGoBackReaders(t *testing.T) {
	mem := store.NewMemory()
	smallDrive(t, mem)
	files, folders := oldDriveOf(t, mem)
	var logs []*metalog.Log // some of them are behind
	must[*Report](t)(Import(context.Background(), serial(t, &dying{Backend: mem, nth: math.MaxInt, wrote: func(int) {
		if _, err := metalog.LoadRoot(context.Background(), mem, space); err == nil {
			l, _ := userLog(t, mem)
			logs = append(logs, l)
		}
	}})))
	steps, last := 0, false
	d := &dying{Backend: mem, nth: math.MaxInt, wrote: func(n int) {
		steps = n
		if allOrNothing(t, mem, files, folders) {
			t.Errorf("write %d: the drive is still open", n)
		}
		if last { // by then all have read ROOT again
			return
		}
		for i, l := range logs {
			ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
			_, err := l.Commit(ctx, metalog.Request{ID: metalog.TxnID{Stream: metalog.NewID()}, Ops: []metalog.Op{userFile("precious")}})
			cancel()
			if err == nil {
				t.Errorf("write %d: a commit of computer %d is confirmed", n, i)
			}
			if err := l.CatchUp(context.Background()); err == nil {
				t.Errorf("write %d: computer %d reads the drive", n, i)
			}
		}
	}}
	rep := must[*GoBackReport](t)(GoBack(context.Background(), backOptions(t, d), GoBackOptions{}))
	if steps != 4 || !rep.Reopened || len(logs) < 5 {
		t.Errorf("%d steps, %+v", steps, rep)
	}
	last = true
	must[*GoBackReport](t)(goAllTheWay(t, mem, d, GoBackOptions{}))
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
		l, _ := userLog(t, mem) // has read ROOT
		fired, confirmed := false, false
		b := &requests{Backend: mem, fn: func(n int) {
			if n != nth {
				return
			}
			fired = true
			ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
			defer cancel()
			_, err := l.Commit(ctx, metalog.Request{ID: metalog.TxnID{Stream: metalog.NewID()}, Ops: []metalog.Op{userFile("user file")}})
			confirmed = err == nil
		}}
		rep, err := GoBack(context.Background(), backOptions(t, b), GoBackOptions{})
		if !fired {
			break
		}
		if !confirmed {
			refused++
			if err != nil || !rep.Reopened {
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
	if refused < 3 || kept < 4 {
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
			back := Removed(context.Background(), mem, space)
			_, err = metalog.UpdateRoot(context.Background(), mem, space, root, func(*metalog.Root) error { return nil })
			if changed = err == nil; changed && back != nil {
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

// A drive turns out to be in use after the stopper was set. It is given back, by
// one call or several, and no request of these can hurt it later.
func TestGoBackReleases(t *testing.T) {
	for name, c := range map[string]struct {
		cause func(t testing.TB, mem store.Backend)
		want  error
	}{
		"data":      {uploadData, ErrInUse},
		"old empty": {empty, ErrOldEmpty},
	} {
		t.Run(name, func(t *testing.T) {
			first := stoppedDrive(t)
			c.cause(t, first)
			closed := all(t, first)
			_, err := GoBack(context.Background(), options(t, first), GoBackOptions{CheckOnly: true})
			wantErr(t, err, c.want)
			wantSame(t, closed, all(t, first))
			for _, f := range []fate{lost, stored, delayed} {
				for nth := 1; nth <= 2; nth++ { // ROOT, stopper
					mem := copyOf(t, first)
					d := &dying{Backend: mem, nth: nth, fate: f}
					_, err := GoBack(context.Background(), backOptions(t, d), GoBackOptions{})
					wantErr(t, err, c.want)
					wantErr(t, err, errDead)
					_, err = GoBack(context.Background(), backOptions(t, mem), GoBackOptions{})
					if !errors.Is(err, ErrInUse) && !errors.Is(err, c.want) {
						t.Fatal(err)
					}
					l, r := userLog(t, mem)
					commitForeign(t, mem, userFile("user file"))
					if d.late != nil {
						_, _ = d.late.to(mem)
					}
					must[metalog.Result](t)(l.Commit(context.Background(), metalog.Request{ID: metalog.TxnID{Stream: metalog.NewID()}, Ops: []metalog.Op{userFile("another")}}))
					if n, _ := r.lookup("user file"); n == nil {
						t.Error("the file of the user is gone")
					}
					check(t, ready(t, mem))
					before := all(t, mem)
					_, err = GoBack(context.Background(), backOptions(t, mem), GoBackOptions{})
					wantErr(t, err, ErrInUse)
					wantSame(t, before, all(t, mem))
				}
			}
		})
	}
}

// No other error gives the drive back, which would close the way back for good.
func TestGoBackErrorsAfterStopper(t *testing.T) {
	for nth := 1; ; nth++ {
		mem := stoppedDrive(t)
		blockListDebris(t, mem)
		n, failed := 0, false
		o := options(t, mem)
		o.Backend = &failing{Backend: mem, fail: func(string) bool { n++; failed = failed || n == nth; return n == nth }}
		if _, err := GoBack(context.Background(), o, GoBackOptions{}); err == nil && !failed {
			break
		}
		goBackNow(t, mem)
	}
}

// failing lets reads fail.
type failing struct {
	store.Backend
	mu   sync.Mutex
	fail func(key string) bool // one at a time
}

func (f *failing) fails(key string) bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.fail(key)
}

var errNet = errors.New("no route to host")

func (f *failing) ListAfter(ctx context.Context, p, a string, n int) ([]store.ObjectInfo, error) {
	if f.fails(p) {
		return nil, errNet
	}
	return f.Backend.ListAfter(ctx, p, a, n)
}

func (f *failing) GetWithInfo(ctx context.Context, key string, off, n int64) (io.ReadCloser, store.ObjectInfo, error) {
	if f.fails(key) {
		return nil, store.ObjectInfo{}, errNet
	}
	return f.Backend.GetWithInfo(ctx, key, off, n)
}

func (f *failing) Get(ctx context.Context, key string, off, n int64) (io.ReadCloser, error) {
	if f.fails(key) {
		return nil, errNet
	}
	return f.Backend.Get(ctx, key, off, n)
}

func (f *failing) Stat(ctx context.Context, key string) (store.ObjectInfo, error) {
	if f.fails(key) {
		return store.ObjectInfo{}, errNet
	}
	return f.Backend.Stat(ctx, key)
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
		"copy of a segment": {func(t *testing.T, mem *store.Memory) {
			finished(t, mem)
			put(t, mem, v3+"log/2", get(t, mem, metalog.SegmentKey(space, 2)))
		}, ErrInUse},
		"data without a log": {func(t *testing.T, mem *store.Memory) {
			smallDrive(t, mem)
			must[*metalog.StoredRoot](t)(metalog.CreateRoot(context.Background(), mem, space))
			uploadData(t, mem)
		}, ErrInUse},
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
			before, want := all(t, mem), 1
			if c.want == ErrForeign { // the segment and the file
				want = 2
			}
			for _, g := range []GoBackOptions{{CheckOnly: true}, {}, {Discard: "wrong"}} {
				rep, err := GoBack(context.Background(), options(t, mem), g)
				wantErr(t, err, c.want)
				if rep.Done || (rep.LostID != "") != (c.want == ErrForeign || c.want == ErrOnlyCopy) {
					t.Errorf("report %+v", rep)
				}
				if rep.LostID != "" && len(rep.Lost) != want {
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
	// A crash after the stopper changes neither the list nor its ID.
	_, err = GoBack(context.Background(), backOptions(t, &dying{Backend: mem, nth: 2}), GoBackOptions{Discard: rep.LostID})
	wantErr(t, err, errDead)
	again, err := GoBack(context.Background(), backOptions(t, mem), GoBackOptions{CheckOnly: true})
	wantErr(t, err, ErrForeign)
	if again.LostID != rep.LostID || !slices.Equal(again.Lost, rep.Lost) {
		t.Errorf("lost %q, then %q", rep.Lost, again.Lost)
	}
	if got := must[[]string](t)(CopyOut(context.Background(), options(t, mem), t.TempDir())); len(got) != 4 {
		t.Errorf("copied %q", got)
	}
	rep = must[*GoBackReport](t)(goAllTheWay(t, mem, mem, GoBackOptions{Discard: rep.LostID}))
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
	if !slices.Equal(got, []string{"d2/e/f2", "renamed", "user file"}) { // f3 has the same content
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
	unused := store.NewMemory()
	smallDrive(t, unused)
	must[*Report](t)(Import(context.Background(), serial(t, unused)))
	for _, c := range [][3]bool{{false, true, true}, {false, true, false}, {false, false, true}, {false, false, false}, {true, true, false}, {true, false, true}} {
		second, wall, used := c[0], c[1], c[2] // which call sleeps; which clock shows it; the new drive
		{
			for nth := 1; ; nth++ {
				mem := copyOf(t, unused)
				o, n, fired := backOptions(t, mem), 0, false
				now, mono := time.Now(), time.Duration(0)
				if second {
					must[*GoBackReport](t)(GoBack(context.Background(), backOptions(t, mem), GoBackOptions{}))
					now = now.Add(3 * time.Hour)
				}
				o.now = func() time.Time { return now.Round(0) }
				o.mono = func() time.Duration { return mono }
				var after map[string]string
				o.step = func(string) {
					if n++; n == nth {
						fired = true
						if wall {
							now = now.Add(3 * time.Hour)
						} else {
							mono += 3 * time.Hour
						}
						goBackNow(t, mem)
						lock(t, mem)
						// Of the second log the number is free that the call has in mind.
						must[*Report](t)(Import(context.Background(), options(t, mem)))
						if used {
							use(t, mem)
						}
						after = all(t, mem)
					}
				}
				run := func() (*GoBackReport, error) { return GoBack(context.Background(), o, GoBackOptions{}) }
				var rep *GoBackReport
				var err error
				if second {
					clock := now
					mem.SetClock(func() time.Time { return clock })
				}
				rep, err = run()
				if !fired {
					check(t, err)
					break
				}
				if err == nil || rep.Done {
					t.Errorf("%v, step %d: %+v", c, nth, rep)
				}
				wantSame(t, after, all(t, mem))
			}
		}
	}
}

// A machine sleeps after GoBack has looked at ROOT, or before the S3 client repeats a
// DELETE that failed. No DELETE is sent after that.
func TestDeleteAfterSleep(t *testing.T) {
	for _, c := range []struct {
		root, first int // status of the answers
		sleepAt     string
		wall        bool
		want        int // DELETE requests
	}{
		{200, 204, "", true, 1},
		{200, 503, "", true, 2}, // still the same look at ROOT
		{200, 204, http.MethodGet, true, 0},
		{200, 204, http.MethodGet, false, 0},
		{200, 503, http.MethodDelete, true, 1},
		{200, 503, http.MethodDelete, false, 1},
	} {
		var mu sync.Mutex
		now, mono, deletes := time.Now(), time.Duration(0), 0
		stone := encodeStone(deleting, "me")
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			mu.Lock()
			defer mu.Unlock()
			status := http.StatusOK
			w.Header().Set("ETag", `"e"`)
			w.Header().Set("Last-Modified", time.Now().UTC().Format(http.TimeFormat))
			if r.Method == http.MethodDelete {
				if deletes++; deletes == 1 {
					status = c.first
				} else {
					status = http.StatusNoContent
				}
			}
			if r.Method == c.sleepAt && c.wall {
				now = now.Add(time.Hour)
			} else if r.Method == c.sleepAt {
				mono += time.Hour
			}
			w.WriteHeader(status)
			if r.Method == http.MethodGet {
				_, _ = w.Write(stone)
			}
		}))
		b := must[*store.S3](t)(store.OpenS3(config.Storage{
			Endpoint: srv.URL, Bucket: "bucket", Region: "auto", AccessKeyID: "test", SecretAccessKey: "test",
		}))
		o := Options{Space: space, Backend: b}
		o.now = func() time.Time { mu.Lock(); defer mu.Unlock(); return now.Round(0) }
		o.mono = func() time.Duration { mu.Lock(); defer mu.Unlock(); return mono }
		counted := must[*counted](t)(o.prepare())
		r := &goBack{o: o, b: counted, rep: &GoBackReport{}}
		err := r.delete(context.Background(), metalog.SegmentKey(space, 1), "e")
		srv.Close()
		if (err == nil) != (c.sleepAt == "") || deletes != c.want {
			t.Errorf("%+v: %d requests, %v", c, deletes, err)
		}
	}
}

// A call that takes over waits for the last requests of the other one. Only looking
// changes nothing, and nobody waits without need.
func TestGoBackTakeover(t *testing.T) {
	mem := store.NewMemory()
	smallDrive(t, mem)
	must[*Report](t)(Import(context.Background(), serial(t, mem)))
	must[*GoBackReport](t)(GoBack(context.Background(), backOptions(t, mem), GoBackOptions{}))
	fresh := copyOf(t, mem)
	hoursLater(mem, func(now func() time.Time) {
		o := backOptions(t, &dying{Backend: mem, nth: 3})
		o.now = now
		_, err := GoBack(context.Background(), o, GoBackOptions{})
		wantErr(t, err, errDead)
	})
	wantErr(t, Removed(context.Background(), mem, space), ErrGoingBack)
	before := all(t, mem)
	if rep := must[*GoBackReport](t)(GoBack(context.Background(), options(t, mem), GoBackOptions{CheckOnly: true})); rep.Done || !rep.Reopened {
		t.Errorf("%+v", rep)
	}
	wantSame(t, before, all(t, mem))

	const grace = 100 * time.Millisecond
	first := time.Duration(0) // time until the first DELETE
	timed := func(b *store.Memory) {
		hoursLater(b, func(now func() time.Time) {
			o := backOptions(t, b)
			o.grace, o.now = grace, now
			start := time.Now()
			first = 0
			o.step = func(what string) {
				if what == "deleted" && first == 0 {
					first = time.Since(start)
				}
			}
			if rep := must[*GoBackReport](t)(GoBack(context.Background(), o, GoBackOptions{})); !rep.Done {
				t.Errorf("%+v", rep)
			}
		})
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
	blockListDebris(t, mem)
	goBackNow(t, mem)
	wantSame(t, before, all(t, mem))
}

func blockListDebris(t testing.TB, mem store.Backend) {
	b := must[*pack.Builder](t)(pack.NewBuilder(pack.KindMeta))
	must[pack.Ref](t)(b.Add([]byte("a block list")))
	put(t, mem, pack.Key(space, b.ID()), must[[]byte](t)(b.Seal()))
}

// Writes of a dead import arrive while GoBack deletes.
func TestGoBackLateArrival(t *testing.T) {
	mem := store.NewMemory()
	smallDrive(t, mem)
	before := all(t, mem)
	must[*Report](t)(Import(context.Background(), serial(t, mem)))
	late := get(t, mem, metalog.SegmentKey(space, 2))
	must[*GoBackReport](t)(GoBack(context.Background(), backOptions(t, mem), GoBackOptions{}))
	hoursLater(mem, func(now func() time.Time) {
		o, once := backOptions(t, mem), false
		o.now = now
		o.step = func(what string) {
			if what == "deleted" && !once {
				once = true
				put(t, mem, metalog.SegmentKey(space, 77), late)
			}
		}
		if rep := must[*GoBackReport](t)(GoBack(context.Background(), o, GoBackOptions{})); !rep.Done || !once {
			t.Errorf("%+v", rep)
		}
	})
	wantSame(t, before, all(t, mem))
}

// Several computers go back at once.
func TestGoBackTwice(t *testing.T) {
	for range some(40, 4) {
		mem := store.NewMemory()
		smallDrive(t, mem)
		before := all(t, mem)
		lock(t, mem)
		must[*Report](t)(Import(context.Background(), serial(t, mem)))
		together := func(now func() time.Time) {
			var wg sync.WaitGroup
			for range 3 {
				wg.Go(func() {
					o := options(t, mem)
					o.Backend, o.now = mem, now
					_, err := GoBack(context.Background(), o, GoBackOptions{})
					if err != nil && !errors.Is(err, ErrSuperseded) {
						t.Error(err)
					}
				})
			}
			wg.Wait()
		}
		together(nil)
		if isLocked(mem) || !errors.Is(Removed(context.Background(), mem, space), ErrReopened) {
			t.Error("the first step was not finished")
		}
		hoursLater(mem, together)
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
		giveUpStrays(t, mem)
		wantSame(t, before, all(t, mem))
		finishAnywhere(t, mem)
	}
}

// giveUpStrays goes back. If a segment of an import was left alone, it is named and
// given up.
func giveUpStrays(t testing.TB, mem *store.Memory) {
	t.Helper()
	rep, err := GoBack(context.Background(), options(t, mem), GoBackOptions{CheckOnly: true})
	if err != nil {
		wantErr(t, err, ErrForeign)
		for _, what := range rep.Lost {
			if !strings.HasPrefix(what, "log segment") || !strings.Contains(what, "by an import") {
				t.Errorf("lost %q", what)
			}
		}
	}
	must[*GoBackReport](t)(goAllTheWay(t, mem, mem, GoBackOptions{Discard: rep.LostID}))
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
				giveUpStrays(t, m)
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
	_, err := metalog.DecodeRoot(encodeStone(closed, "x"))
	wantErr(t, err, metalog.ErrUnsupported)
	prev := metalog.NewID()
	stopper := must[[]byte](t)(newStopper(7, prev))
	if h := must[metalog.Header](t)(metalog.DecodeHeader(stopper)); h.Seq != 7 || h.Prev != prev || h.Nonce.IsZero() {
		t.Errorf("%+v", h)
	}
	_, err = metalog.DecodeSegment(stopper, 7)
	wantErr(t, err, metalog.ErrUnsupported)
	if !isStopper(stopper) {
		t.Error("not recognized")
	}
	mem := store.NewMemory()
	root := must[*metalog.StoredRoot](t)(metalog.CreateRoot(context.Background(), mem, space))
	if r := must[storedRoot](t)(readRoot(context.Background(), mem, space)); r.state != "" || r.used || r.etag != root.ETag || r.logID != root.LogID {
		t.Errorf("a new ROOT: %+v", r)
	}
	put(t, mem, metalog.RootKey(space), encodeStone(reopened, "x"))
	if r := must[storedRoot](t)(readRoot(context.Background(), mem, space)); r.state != reopened || r.id != "x" {
		t.Errorf("a tombstone: %+v", r)
	}
	put(t, mem, metalog.RootKey(space), encodeStone("new idea", "x"))
	if _, err := readRoot(context.Background(), mem, space); err == nil {
		t.Error("an unknown tombstone is accepted")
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

// A segment of an unfinished import is lost. What came after it is named.
func TestGoBackBrokenLog(t *testing.T) {
	mem := store.NewMemory()
	smallDrive(t, mem)
	before := all(t, mem)
	deadImport(t, mem, 6)
	check(t, mem.Delete(context.Background(), metalog.SegmentKey(space, 2)))
	wayOut(t, mem, ErrForeign, metalog.SegmentKey(space, 3), metalog.SegmentKey(space, 4))
	wantSame(t, before, all(t, mem))
}

// wayOut goes back although keys would be lost, which GoBack has to name.
func wayOut(t testing.TB, mem *store.Memory, want error, keys ...string) {
	t.Helper()
	rep, err := GoBack(context.Background(), options(t, mem), GoBackOptions{})
	wantErr(t, err, want)
	if rep.LostID == "" || len(rep.Lost) != len(keys) {
		t.Fatalf("lost %q", rep.Lost)
	}
	for _, k := range keys { // the ID is about exactly these versions
		m := copyOf(t, mem)
		put(t, m, k, append(get(t, m, k), 0))
		other, _ := GoBack(context.Background(), options(t, m), GoBackOptions{CheckOnly: true})
		check(t, m.Delete(context.Background(), k))
		less, _ := GoBack(context.Background(), options(t, m), GoBackOptions{CheckOnly: true})
		if other.LostID == rep.LostID || less.LostID == rep.LostID {
			t.Errorf("the ID does not cover %s", k)
		}
	}
	must[*GoBackReport](t)(goAllTheWay(t, mem, mem, GoBackOptions{Discard: rep.LostID}))
}

// userSegment is what a computer sends that had mounted an earlier new drive.
func userSegment(t testing.TB) []byte {
	mem := store.NewMemory()
	must[*metalog.StoredRoot](t)(metalog.CreateRoot(context.Background(), mem, space))
	commitForeign(t, mem, userFile("precious"))
	return get(t, mem, metalog.SegmentKey(space, 1))
}

func strayAt(t testing.TB, mem store.Backend, seq uint64) string {
	seg := must[*metalog.Segment](t)(metalog.DecodeSegment(userSegment(t), 1))
	seg.Seq = seq
	// It was made before its writer slept through the two hours of the removal.
	seg.Created = time.Now().Add(metalog.RootMaxAge - removalWait).UnixMilli()
	put(t, mem, metalog.SegmentKey(space, seq), must[[]byte](t)(seg.Encode()))
	return metalog.SegmentKey(space, seq)
}

// A computer slept through the removal of a new drive and sends a segment then. It
// must be noticed, and there is a way out.
func TestStraySegment(t *testing.T) {
	for _, gap := range []uint64{0, 1, 5} { // free numbers before it
		t.Run(fmt.Sprintf("nothing else, gap %d", gap), func(t *testing.T) {
			mem := store.NewMemory()
			smallDrive(t, mem)
			before := all(t, mem)
			key := strayAt(t, mem, 3+gap)
			_, err := Import(context.Background(), options(t, mem))
			wantErr(t, err, ErrDebris)
			wayOut(t, mem, ErrForeign, key)
			wantSame(t, before, all(t, mem))
			must[*Report](t)(Import(context.Background(), options(t, mem)))
		})
		for _, when := range []string{"written", "finishing", "finish", "after"} {
			t.Run(fmt.Sprintf("%s, gap %d", when, gap), func(t *testing.T) {
				mem := store.NewMemory()
				smallDrive(t, mem)
				before := all(t, mem)
				var key string
				stray := func() {
					if key == "" {
						key = strayAt(t, mem, lastSeq(t, mem)+1+gap)
					}
				}
				var finishing atomic.Bool
				o := serial(t, &dying{Backend: mem, nth: math.MaxInt, wrote: func(int) {
					if when == "finish" && finishing.Load() {
						stray()
					}
				}})
				o.step = func(what string) {
					if what == "finishing" {
						finishing.Store(true)
					}
					if what == when {
						stray()
					}
				}
				rep, err := Import(context.Background(), o)
				if when == "after" {
					check(t, err)
					stray()
				} else {
					wantErr(t, err, ErrStray)
					if rep.Finished {
						t.Error("the report says that it is finished")
					}
				}
				_, err = Import(context.Background(), options(t, mem))
				wantErr(t, err, ErrStray)
				_, err = Verify(context.Background(), options(t, mem), VerifyOptions{})
				wantErr(t, err, ErrStray)
				l := must[*metalog.Log](t)(metalog.Open(context.Background(), metalog.Config{Backend: mem, Space: space, State: metalog.NewMemState()}))
				if err := l.CatchUp(context.Background()); !errors.Is(err, metalog.ErrGap) && !errors.Is(err, metalog.ErrForked) {
					t.Errorf("a computer that mounts the drive: %v", err)
				}
				if got, err := CopyOut(context.Background(), options(t, mem), t.TempDir()); err == nil || len(got) > 0 {
					t.Errorf("copied %q, %v", got, err)
				}
				wayOut(t, mem, ErrForeign, key)
				wantSame(t, before, all(t, mem))
			})
		}
	}
}

func lastSeq(t testing.TB, mem store.Backend) uint64 {
	return uint64(len(must[[]store.ObjectInfo](t)(mem.List(context.Background(), metalog.LogPrefix(space)))))
}

// What GoBack may give up without ROOT and the first segment, and what not.
func TestGoBackRemains(t *testing.T) {
	mem := store.NewMemory()
	smallDrive(t, mem)
	before := all(t, mem)
	uploadData(t, mem)
	put(t, mem, metalog.Prefix(space)+"gc/x", []byte("x"))
	var keys []string
	for k := range all(t, mem) {
		if _, old := before[k]; !old {
			keys = append(keys, k)
		}
	}
	noOld := copyOf(t, mem)
	empty(t, noOld)
	_, err := GoBack(context.Background(), options(t, noOld), GoBackOptions{})
	wantErr(t, err, ErrInUse)
	wayOut(t, mem, ErrForeign, keys...)
	wantSame(t, before, all(t, mem))
}

// The old drive lacks files, or has other content. All are named, also after a
// crash and without ROOT, and all can be copied.
func TestGoBackNamesAll(t *testing.T) {
	for name, damage := range map[string]func(mem *store.Memory){
		"":             func(*store.Memory) {},
		"stopper":      func(mem *store.Memory) { stopAt(t, mem) },
		"without ROOT": func(mem *store.Memory) { check(t, mem.Delete(context.Background(), metalog.RootKey(space))) },
	} {
		t.Run(name, func(t *testing.T) {
			mem := store.NewMemory()
			smallDrive(t, mem)
			must[*Report](t)(Import(context.Background(), serial(t, mem)))
			damage(mem)
			check(t, mem.Delete(context.Background(), proto.ManifestKey(space, "id0")))
			set("version", 0)(t, mem, "id1")
			putFile(t, mem, "id2", "d2/e/f2", []byte("changed later"), 5000)
			putFile(t, mem, "more", "d2/e/new", []byte("not in the new drive"), 5000)
			want := []string{"d0/e/f0", "d1/e/f1", "d2/e/f2"}
			rep, err := GoBack(context.Background(), backOptions(t, mem), GoBackOptions{})
			wantErr(t, err, ErrOnlyCopy)
			if !slices.Equal(rep.Lost, []string{`file "d0/e/f0"`, `file "d1/e/f1"`, `file "d2/e/f2"`}) {
				t.Errorf("lost %q", rep.Lost)
			}
			dir := t.TempDir()
			if got := must[[]string](t)(CopyOut(context.Background(), options(t, mem), dir)); !slices.Equal(got, want) {
				t.Errorf("copied %q", got)
			}
			for i, name := range want {
				if data := must[[]byte](t)(os.ReadFile(filepath.Join(dir, name))); !bytes.Equal(data, []byte{byte(i)}) {
					t.Errorf("%s: %q", name, data)
				}
			}
			for range 5 { // the files come in any order
				if r, _ := GoBack(context.Background(), options(t, mem), GoBackOptions{CheckOnly: true}); r.LostID != rep.LostID {
					t.Fatal("the ID changes")
				}
			}
			set("version", 0)(t, mem, "id3")
			rep3, err := GoBack(context.Background(), backOptions(t, mem), GoBackOptions{Discard: rep.LostID})
			wantErr(t, err, ErrOnlyCopy)
			must[*GoBackReport](t)(goAllTheWay(t, mem, mem, GoBackOptions{Discard: rep3.LostID}))
		})
	}
}

// A DELETE that fails is not taken for one that worked.
func TestGoBackDeleteFails(t *testing.T) {
	mem := stoppedDrive(t)
	b := noDelete{mem, ""}
	rep, err := GoBack(context.Background(), backOptions(t, b), GoBackOptions{})
	wantErr(t, err, errNet)
	if rep.Reopened || !isLocked(mem) {
		t.Errorf("%+v", rep)
	}
	must[*GoBackReport](t)(GoBack(context.Background(), backOptions(t, mem), GoBackOptions{}))
	rep, err = goAllTheWay(t, mem, b, GoBackOptions{})
	wantErr(t, err, errNet)
	if rep.Done || rep.Deleted > 0 {
		t.Errorf("%+v", rep)
	}
	hoursLater(mem, func(now func() time.Time) {
		o := backOptions(t, noDelete{mem, metalog.RootKey(space)})
		o.now = now
		rep, err = GoBack(context.Background(), o, GoBackOptions{})
	})
	wantErr(t, err, errNet)
	if rep.Done || rep.Deleted == 0 {
		t.Errorf("%+v", rep)
	}
	goBackNow(t, mem)
}

type noDelete struct {
	store.Backend
	key string // "" for all
}

func (n noDelete) Delete(ctx context.Context, key string) error {
	if n.key == "" || n.key == key {
		return errNet
	}
	return n.Backend.Delete(ctx, key)
}

// The stopper continues the log, as metalog wants it, and stands where nothing can
// be written any more.
func TestStopperPlace(t *testing.T) {
	header := func(mem store.Backend, seq uint64) metalog.Header {
		data := get(t, mem, metalog.SegmentKey(space, seq))
		if !isStopper(data) {
			t.Fatalf("segment %d is not a stopper", seq)
		}
		return must[metalog.Header](t)(metalog.DecodeHeader(data))
	}
	mem := stoppedDrive(t)
	last := lastSeq(t, mem) - 1
	seg := must[*metalog.Segment](t)(metalog.DecodeSegment(get(t, mem, metalog.SegmentKey(space, last)), last))
	if h := header(mem, last+1); h.Prev != seg.Nonce {
		t.Errorf("%+v after %v", h, seg.Nonce)
	}
	// A segment before it is lost.
	check(t, mem.Delete(context.Background(), metalog.SegmentKey(space, 3)))
	rep, err := GoBack(context.Background(), options(t, mem), GoBackOptions{})
	wantErr(t, err, ErrForeign)
	must[*GoBackReport](t)(GoBack(context.Background(), backOptions(t, mem), GoBackOptions{Discard: rep.LostID}))
	header(mem, 3)

	mem = store.NewMemory()
	smallDrive(t, mem)
	deadImport(t, mem, 2)
	root := must[*metalog.StoredRoot](t)(metalog.LoadRoot(context.Background(), mem, space))
	stopAt(t, mem)
	if h := header(mem, 1); h.Prev != root.LogID {
		t.Errorf("%+v in log %v", h, root.LogID)
	}
}

// A segment that cannot be read, in an import that was not finished.
func TestGoBackUnreadableSegment(t *testing.T) {
	mem := store.NewMemory()
	smallDrive(t, mem)
	deadImport(t, mem, 5)
	key := metalog.SegmentKey(space, lastSeq(t, mem)+1)
	put(t, mem, key, []byte("noise"))
	wayOut(t, mem, ErrForeign, key)
}

// Another call has given the drive back just before.
func TestGoBackReleaseSecond(t *testing.T) {
	mem := stoppedDrive(t)
	uploadData(t, mem)
	once := false
	b := &beforeReplace{Backend: mem, fn: func(key string) {
		if key != metalog.RootKey(space) && !once {
			once = true
			_, err := GoBack(context.Background(), backOptions(t, mem), GoBackOptions{})
			wantErr(t, err, ErrInUse)
			commitForeign(t, mem, userFile("precious"))
		}
	}}
	_, err := GoBack(context.Background(), backOptions(t, b), GoBackOptions{})
	wantErr(t, err, ErrInUse)
	if !once || store.IsPreconditionFailed(err) {
		t.Error(once, err)
	}
	if n, _ := replicaOf(t, mem).lookup("precious"); n == nil {
		t.Error("the file of the user is gone")
	}
}

type beforeReplace struct {
	store.Backend
	fn func(key string)
}

func (b *beforeReplace) PutIfMatch(ctx context.Context, key string, body []byte, etag string) (string, error) {
	b.fn(key)
	return b.Backend.PutIfMatch(ctx, key, body, etag)
}

// Another call does the rest of the work, and the owner locks the old drive again.
// That fence stays.
func TestGoBackOvertaken(t *testing.T) {
	mem := stoppedDrive(t)
	must[*GoBackReport](t)(GoBack(context.Background(), backOptions(t, mem), GoBackOptions{}))
	hoursLater(mem, func(now func() time.Time) {
		run := func(b store.Backend) {
			o := backOptions(t, b)
			o.now = now
			if rep := must[*GoBackReport](t)(GoBack(context.Background(), o, GoBackOptions{})); !rep.Done || !rep.Reopened {
				t.Errorf("%+v", rep)
			}
		}
		once := false
		run(&beforeReplace{Backend: mem, fn: func(string) {
			if !once {
				once = true
				run(mem)
				lock(t, mem)
			}
		}})
	})
	if !isLocked(mem) {
		t.Error("the fence of the second move is gone")
	}
}

// A server that does not say when it stored an object.
func TestGoBackWithoutTimes(t *testing.T) {
	mem := stoppedDrive(t)
	must[*GoBackReport](t)(GoBack(context.Background(), backOptions(t, mem), GoBackOptions{}))
	before := all(t, mem)
	o := options(t, noTimes{mem})
	_, err := GoBack(context.Background(), o, GoBackOptions{})
	wantErr(t, err, metalog.ErrClock)
	wantSame(t, before, all(t, mem))
}

type noTimes struct{ store.Backend }

func (n noTimes) GetWithInfo(ctx context.Context, key string, off, size int64) (io.ReadCloser, store.ObjectInfo, error) {
	rc, info, err := n.Backend.GetWithInfo(ctx, key, off, size)
	info.ModTime = time.Time{}
	return rc, info, err
}

// A release that slept through a second move does not touch the ROOT of that drive.
func TestReleaseInAnotherDrive(t *testing.T) {
	mem := stoppedDrive(t)
	o := options(t, mem)
	b := must[*counted](t)(o.prepare())
	r := &goBack{o: o, b: b, rep: &GoBackReport{}}
	root := must[storedRoot](t)(r.root(context.Background()))
	s := must[*found](t)(scan(context.Background(), &o, b))
	goBackNow(t, mem)
	must[*Report](t)(Import(context.Background(), options(t, mem)))
	before := all(t, mem)
	wantErr(t, r.release(context.Background(), root, s), ErrSuperseded)
	wantSame(t, before, all(t, mem))
}

// Somebody writes after the caller has given something up. The new list has all of
// it, once.
func TestGoBackLostTwice(t *testing.T) {
	mem := store.NewMemory()
	smallDrive(t, mem)
	deadImport(t, mem, 6)
	commitForeign(t, mem, userFile("one"))
	rep, err := GoBack(context.Background(), options(t, mem), GoBackOptions{})
	wantErr(t, err, ErrForeign)
	o := backOptions(t, mem)
	o.step = func(what string) {
		if what == "stopping" {
			commitForeign(t, mem, userFile("two"))
		}
	}
	rep, err = GoBack(context.Background(), o, GoBackOptions{Discard: rep.LostID})
	wantErr(t, err, ErrForeign)
	if len(rep.Lost) != 4 {
		t.Errorf("lost %q", rep.Lost)
	}
}

// A space without anything, or only with a fence, or only with an old drive.
func TestGoBackWithoutNewDrive(t *testing.T) {
	mem := store.NewMemory()
	for _, g := range []GoBackOptions{{}, {CheckOnly: true}} {
		rep, err := GoBack(context.Background(), backOptions(t, mem), g)
		wantErr(t, err, ErrNothing)
		if rep.Done || rep.Reopened {
			t.Errorf("%+v", rep)
		}
	}
	lock(t, mem)
	if goBackNow(t, mem); len(all(t, mem)) > 0 {
		t.Error("the fence is still there")
	}
	smallDrive(t, mem)
	before := all(t, mem)
	goBackNow(t, mem)
	wantSame(t, before, all(t, mem))
}

// An import needs the fence from its start to its finish.
func TestImportNeedsFence(t *testing.T) {
	mem := store.NewMemory()
	smallDrive(t, mem)
	before := all(t, mem)
	o := options(t, mem)
	o.unfenced = false
	must[*Report](t)(DryRun(context.Background(), o))
	_, err := Import(context.Background(), o)
	wantErr(t, err, ErrNotLocked)
	wantSame(t, before, all(t, mem))

	lock(t, mem)
	o.step = func(what string) {
		if what == "written" {
			_ = mem.Delete(context.Background(), FenceKey(space))
		}
	}
	rep, err := Import(context.Background(), o)
	wantErr(t, err, ErrNotLocked)
	if rep.Finished {
		t.Error("finished")
	}
	lock(t, mem)
	o.step = nil
	must[*Report](t)(Import(context.Background(), o))
	_, err = Import(context.Background(), o)
	wantErr(t, err, ErrFinished)
}

// Without the fence an old client may have deleted blocks of the new drive.
func TestReadyNeedsFence(t *testing.T) {
	mem := store.NewMemory()
	smallDrive(t, mem)
	lock(t, mem)
	must[*Report](t)(Import(context.Background(), options(t, mem)))
	r := replicaOf(t, mem)
	is := func(b store.Backend) (err error) {
		r.view(func(v metalog.View) error { err = Ready(context.Background(), b, space, v); return nil })
		return err
	}
	check(t, is(mem))
	check(t, mem.Delete(context.Background(), FenceKey(space)))
	wantErr(t, is(mem), ErrNotLocked)
	for _, key := range []string{FenceKey(space), filesPrefix(space)} {
		err := is(&failing{Backend: mem, fail: func(k string) bool { return k == key }})
		wantErr(t, err, errNet)
		if errors.Is(err, ErrNotLocked) {
			t.Error("a failed check is not an answer")
		}
	}
	empty(t, mem) // after the old drive was removed on purpose
	check(t, is(mem))
}

// The start of an import counts only as the first transaction of a log.
func TestStartInLaterSegment(t *testing.T) {
	mem := store.NewMemory()
	smallDrive(t, mem)
	must[*metalog.StoredRoot](t)(metalog.CreateRoot(context.Background(), mem, space))
	l, _ := userLog(t, mem)
	for _, id := range []metalog.TxnID{{Stream: metalog.NewID()}, startTxn} {
		must[metalog.Result](t)(l.Commit(context.Background(), metalog.Request{ID: id, Ops: []metalog.Op{userFile(id.Stream.String())}}))
	}
	check(t, l.Close(context.Background()))
	_, err := Import(context.Background(), options(t, mem))
	wantErr(t, err, ErrInUse)
	_, err = GoBack(context.Background(), backOptions(t, mem), GoBackOptions{})
	wantErr(t, err, ErrInUse)
	wantErr(t, ready(t, mem), ErrOldFiles)
}

// The drive disappears while the import writes its last segment.
func TestFinishWithoutDrive(t *testing.T) {
	mem := store.NewMemory()
	smallDrive(t, mem)
	var finishing atomic.Bool
	o := serial(t, &dying{Backend: mem, nth: math.MaxInt, wrote: func(int) {
		if finishing.Swap(false) {
			for _, obj := range must[[]store.ObjectInfo](t)(mem.List(context.Background(), metalog.Prefix(space))) {
				if obj.Key != metalog.SegmentKey(space, lastSeq(t, mem)) {
					_ = mem.Delete(context.Background(), obj.Key)
				}
			}
		}
	}})
	o.step = func(what string) { finishing.Store(what == "finishing") }
	rep, err := Import(context.Background(), o)
	wantErr(t, err, ErrGoingBack)
	if rep.Finished {
		t.Errorf("%+v", rep)
	}
}

// The ID stands for the content of the files, too.
func TestLostIDCoversVersions(t *testing.T) {
	ids := map[string]bool{}
	for i := range 2 {
		mem := store.NewMemory()
		smallDrive(t, mem)
		putFile(t, mem, "x", "x", []byte{byte(i)}, 1)
		must[*Report](t)(Import(context.Background(), options(t, mem)))
		check(t, mem.Delete(context.Background(), proto.ManifestKey(space, "x")))
		rep, err := GoBack(context.Background(), options(t, mem), GoBackOptions{})
		wantErr(t, err, ErrOnlyCopy)
		ids[rep.LostID] = true
	}
	if len(ids) != 2 {
		t.Error("the same ID for another version")
	}
}

// A drive that people have used loses a segment, or one is damaged. It stays in use,
// also if a clock was wrong and only one change is left.
func TestUsedDriveWithLostSegment(t *testing.T) {
	const off = metalog.MaxClockError - time.Second
	for changes := 1; changes <= 3; changes++ {
		used := store.NewMemory()
		smallDrive(t, used)
		must[*Report](t)(Import(context.Background(), serial(t, used)))
		imported := lastSeq(t, used)
		for i := range changes {
			commitForeign(t, used, userFile(fmt.Sprint("work ", i)))
		}
		for _, skewed := range []bool{false, true} {
			for seq := uint64(1); seq < lastSeq(t, used); seq++ {
				for _, damaged := range []bool{false, true} {
					mem := copyOf(t, used)
					if skewed { // the clock of the import is fast, that of the users slow
						skew(t, mem, 1, imported, off)
						skew(t, mem, imported+1, lastSeq(t, used), -off)
					}
					if damaged {
						put(t, mem, metalog.SegmentKey(space, seq), []byte("x"))
					} else {
						check(t, mem.Delete(context.Background(), metalog.SegmentKey(space, seq)))
					}
					before := all(t, mem)
					rep, err := GoBack(context.Background(), backOptions(t, mem), GoBackOptions{})
					if !errors.Is(err, ErrInUse) || rep.LostID != "" {
						t.Errorf("%d changes, segment %d of %d, skewed %v, damaged %v: %v", changes, seq, imported, skewed, damaged, err)
					}
					wantSame(t, before, all(t, mem))
				}
			}
		}
		if changes == 1 {
			continue
		}
		// The start of its log was truncated, and ROOT is lost.
		for seq := uint64(1); seq <= imported; seq++ {
			check(t, used.Delete(context.Background(), metalog.SegmentKey(space, seq)))
		}
		check(t, used.Delete(context.Background(), metalog.RootKey(space)))
		_, err := GoBack(context.Background(), backOptions(t, used), GoBackOptions{})
		wantErr(t, err, ErrInUse)
	}
}

// skew changes when segments seem to have been made. Their nonces stay, so the log
// is whole.
func skew(t testing.TB, mem store.Backend, from, to uint64, d time.Duration) {
	t.Helper()
	for seq := from; seq <= to; seq++ {
		key := metalog.SegmentKey(space, seq)
		seg := must[*metalog.Segment](t)(metalog.DecodeSegment(get(t, mem, key), seq))
		seg.Created += d.Milliseconds()
		put(t, mem, key, must[[]byte](t)(seg.Encode()))
	}
}

// A stray segment is told from work even if both clocks are wrong, the import's slow
// and the other one fast.
func TestStraySegmentClocks(t *testing.T) {
	mem := store.NewMemory()
	smallDrive(t, mem)
	must[*Report](t)(Import(context.Background(), serial(t, mem)))
	last := lastSeq(t, mem)
	const off = metalog.MaxClockError - time.Second
	skew(t, mem, 1, last, -off)
	key := strayAt(t, mem, last+1)
	skew(t, mem, last+1, last+1, off)
	wayOut(t, mem, ErrForeign, key)
}

// cutShort ends each transfer from packs early, as a lost connection does.
type cutShort struct{ store.Backend }

type cutBody struct{ io.ReadCloser }

func (c cutBody) Read(p []byte) (int, error) {
	n, _ := c.ReadCloser.Read(p[:min(len(p), 3)])
	return n, io.ErrUnexpectedEOF
}

func (c cutShort) Get(ctx context.Context, key string, off, n int64) (io.ReadCloser, error) {
	rc, err := c.Backend.Get(ctx, key, off, n)
	if err == nil && strings.HasPrefix(key, pack.KeyPrefix(space)) {
		rc = cutBody{rc}
	}
	return rc, err
}

// A connection that breaks says nothing about the drive.
func TestCutTransfer(t *testing.T) {
	mem := stoppedDrive(t)
	blockListDebris(t, mem)
	before := all(t, mem)
	_, err := GoBack(context.Background(), backOptions(t, cutShort{mem}), GoBackOptions{})
	wantErr(t, err, io.ErrUnexpectedEOF)
	wantSame(t, before, all(t, mem))
	goBackNow(t, mem)

	smallPages(t)
	mem = store.NewMemory()
	longFile(t, mem, 100)
	must[*Report](t)(Import(context.Background(), options(t, mem)))
	rep, err := Verify(context.Background(), options(t, cutShort{mem}), VerifyOptions{})
	wantErr(t, err, io.ErrUnexpectedEOF)
	if len(rep.Differences) > 0 {
		t.Errorf("differences %q", rep.Differences)
	}
}

// The list of the old drive is empty once, by mistake, after a crash.
func TestGoBackEmptyListOnce(t *testing.T) {
	mem := stoppedDrive(t)
	rep := must[*GoBackReport](t)(GoBack(context.Background(), backOptions(t, &emptyList{Backend: mem}), GoBackOptions{}))
	if !rep.Reopened {
		t.Errorf("%+v", rep)
	}
}

type emptyList struct {
	store.Backend
	once sync.Once
}

func (e *emptyList) ListAfter(ctx context.Context, p, a string, n int) (objs []store.ObjectInfo, err error) {
	first := false
	if p == filesPrefix(space) {
		e.once.Do(func() { first = true })
	}
	if first {
		return nil, nil
	}
	return e.Backend.ListAfter(ctx, p, a, n)
}

// Only a drive in use has a log without its start. A move into it has to say that, and
// not only what the log says.
func TestLogWithoutStart(t *testing.T) {
	ctx, mem := context.Background(), store.NewMemory()
	smallDrive(t, mem)
	must[*Report](t)(Import(ctx, options(t, mem)))
	second := must[metalog.Header](t)(metalog.DecodeHeader(get(t, mem, metalog.SegmentKey(space, 2))))
	root := must[*metalog.StoredRoot](t)(metalog.LoadRoot(ctx, mem, space))
	must[*metalog.StoredRoot](t)(metalog.UpdateRoot(ctx, mem, space, root, func(r *metalog.Root) error {
		page := pack.Ref{Hash: pack.Sum([]byte("page")), Pack: pack.NewID(), Off: pack.HeaderSize, StoredLen: 100, Len: 100}
		r.Checkpoint = &metalog.Checkpoint{Seq: 2, Nonce: second.Nonce, Root: page}
		r.LogFloor, r.LogFloorAt = 2, root.At.UnixMilli()
		return nil
	}))
	check(t, mem.Delete(ctx, metalog.SegmentKey(space, 1)))
	_, err := Import(ctx, options(t, mem))
	wantErr(t, err, ErrInUse)
	wantErr(t, err, metalog.ErrNeedCheckpoint)
}
