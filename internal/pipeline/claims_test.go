package pipeline

import (
	"bytes"
	"context"
	"errors"
	"io"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/tejaswankalluri/open-spacefs/internal/store"
	"github.com/tejaswankalluri/open-spacefs/proto"
)

// hooked calls before and after for each request, as far as they are set. An error of
// before keeps the request away from the bucket, one of after hides its result.
type hooked struct {
	store.Backend
	mu            sync.Mutex
	before, after func(op, key string) error
	lists         int
}

func (h *hooked) set(before, after func(op, key string) error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.before, h.after = before, after
}

func (h *hooked) do(op, key string, request func() error) error {
	h.mu.Lock()
	before, after := h.before, h.after
	if op == "list" {
		h.lists++
	}
	h.mu.Unlock()
	if before != nil {
		if err := before(op, key); err != nil {
			return err
		}
	}
	err := request()
	if after != nil {
		if err := after(op, key); err != nil {
			return err
		}
	}
	return err
}

func (h *hooked) Put(ctx context.Context, key string, r io.Reader, n int64) error {
	return h.do("put", key, func() error { return h.Backend.Put(ctx, key, r, n) })
}

func (h *hooked) Delete(ctx context.Context, key string) error {
	return h.do("delete", key, func() error { return h.Backend.Delete(ctx, key) })
}

func (h *hooked) Stat(ctx context.Context, key string) (info store.ObjectInfo, err error) {
	err = h.do("stat", key, func() (err error) { info, err = h.Backend.Stat(ctx, key); return err })
	return info, err
}

func (h *hooked) Get(ctx context.Context, key string, off, n int64) (rc io.ReadCloser, err error) {
	err = h.do("get", key, func() (err error) { rc, err = h.Backend.Get(ctx, key, off, n); return err })
	return rc, err
}

func (h *hooked) List(ctx context.Context, prefix string) (objs []store.ObjectInfo, err error) {
	err = h.do("list", prefix, func() (err error) { objs, err = h.Backend.List(ctx, prefix); return err })
	return objs, err
}

// once returns a hook that calls f at the first request of this kind.
func once(op, part string, f func()) func(string, string) error {
	var o sync.Once
	return func(gotOp, key string) error {
		if gotOp == op && strings.Contains(key, part) {
			o.Do(f)
		}
		return nil
	}
}

// gcRig has a GC that does nothing by itself for an hour, so that the tests say when it
// works, with drain.
type gcRig struct {
	t   *testing.T
	b   *hooked
	st  *Staging
	f   *Flusher
	c   *Committer
	gc  *GC
	cdc bool
}

func newGCRig(t *testing.T, cdc bool) *gcRig {
	t.Helper()
	r := &gcRig{t: t, b: &hooked{Backend: store.NewMemory()}, st: newTestStaging(t, 1<<24), cdc: cdc}
	r.gc = NewGC(r.b, time.Hour, NewSpaceRefs(r.b, "sp", time.Hour, 0))
	var err error
	if r.f, err = NewFlusher(r.b, 2, nil); err != nil {
		t.Fatal(err)
	}
	if r.c, err = NewCommitter(r.b, r.f, r.gc); err != nil {
		t.Fatal(err)
	}
	if err := r.c.EnableCDC(testCDCOpts()); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { r.b.set(nil, nil); r.gc.Close(); r.f.Close() })
	return r
}

// forms runs a test with both forms of manifests.
func forms(t *testing.T, test func(t *testing.T, r *gcRig)) {
	t.Run("fixed blocks", func(t *testing.T) { test(t, newGCRig(t, false)) })
	t.Run("cdc", func(t *testing.T) { test(t, newGCRig(t, true)) })
}

// write puts data into a new session of a file.
func (r *gcRig) write(uuid string, data []byte) *Session {
	r.t.Helper()
	var s *Session
	var err error
	if r.cdc {
		s, err = r.st.OpenCDC("sp", uuid, uuid, testCDCOpts(), 0)
	} else {
		s, err = r.st.Open("sp", uuid, uuid, cbs, 0)
	}
	if err != nil {
		r.t.Fatal(err)
	}
	if _, err := s.WriteAt(data, 0); err != nil {
		r.t.Fatal(err)
	}
	return s
}

func (r *gcRig) commit(s *Session) error {
	if r.cdc {
		_, err := r.c.CommitCDC(r.t.Context(), s)
		return err
	}
	_, err := r.c.Commit(r.t.Context(), s)
	return err
}

func (r *gcRig) store(uuid string, data []byte) *Session {
	r.t.Helper()
	s := r.write(uuid, data)
	if err := r.commit(s); err != nil {
		r.t.Fatal(err)
	}
	return s
}

// remove deletes a file as the registry does.
func (r *gcRig) remove(uuid string, s *Session) {
	var keys []string
	for _, b := range fetchRemote(r.t, r.b.Backend, "sp", uuid).Blocks {
		keys = append(keys, b.Key)
	}
	if err := r.b.Backend.Delete(r.t.Context(), proto.ManifestKey("sp", uuid)); err != nil {
		r.t.Error(err)
	}
	_ = s.Release()
	r.gc.EnqueueUnlink("sp", keys)
}

// want checks that the bucket has the file whole.
func (r *gcRig) want(uuid string, data []byte) {
	r.t.Helper()
	if got := readAllBlocks(r.t, r.b.Backend, "sp", fetchRemote(r.t, r.b.Backend, "sp", uuid)); !bytes.Equal(got, data) {
		r.t.Errorf("%s has other bytes", uuid)
	}
}

// blocks returns how many blocks the bucket has.
func (r *gcRig) blocks() int {
	objs, err := r.b.Backend.List(r.t.Context(), "spaces/sp/blocks/")
	if err != nil {
		r.t.Fatal(err)
	}
	return len(objs)
}

// A file goes, and another one with the same content comes. Whenever the GC works, it must
// not delete the blocks of the new one.
func TestGCDuringCommit(t *testing.T) {
	data := cdcPatternBytes(2, map[int]int64{1: 5})
	moments := map[string]func(r *gcRig, old *Session) (before, after func(string, string) error){
		"before the block": func(r *gcRig, old *Session) (_, _ func(string, string) error) {
			return once("put", "/blocks/", func() { r.remove("old", old); r.gc.drain() }), nil
		},
		"after the look for the block": func(r *gcRig, old *Session) (_, _ func(string, string) error) {
			return nil, once("stat", "/blocks/", func() { r.remove("old", old); r.gc.drain() })
		},
		"before the manifest": func(r *gcRig, old *Session) (_, _ func(string, string) error) {
			return once("put", "/files/", func() { r.remove("old", old); r.gc.drain() }), nil
		},
		"after the manifest": func(r *gcRig, old *Session) (_, _ func(string, string) error) {
			return nil, once("put", "/files/", func() { r.remove("old", old); r.gc.drain() })
		},
		"with a list from before the manifest": func(r *gcRig, old *Session) (_, _ func(string, string) error) {
			return once("put", "/files/", func() { r.remove("old", old); r.gc.list.read(r.t.Context()) }), nil
		},
	}
	for name, moment := range moments {
		t.Run(name, func(t *testing.T) {
			forms(t, func(t *testing.T, r *gcRig) {
				old := r.store("old", data)
				r.b.set(moment(r, old))
				r.store("new", data)
				r.b.set(nil, nil)
				r.gc.drain()
				r.want("new", data)
			})
		})
	}
}

// The new file is stored while the GC reads what is in use: the names were listed before.
func TestStoredDuringTheList(t *testing.T) {
	forms(t, func(t *testing.T, r *gcRig) {
		data := cdcPatternBytes(1, nil)
		r.remove("old", r.store("old", data))
		r.b.set(nil, once("list", "/files/", func() { r.store("new", data) }))
		r.gc.drain()
		r.want("new", data)
	})
}

// A block was uploaded ahead of the commit, and then the file that had it goes.
func TestGCAfterEarlyUpload(t *testing.T) {
	r := newGCRig(t, false)
	data := blockPayload(t, 3, int(cbs))
	old, s := r.store("old", data), r.write("new", data)
	if err := r.f.FlushAll(t.Context(), s); err != nil {
		t.Fatal(err)
	}
	r.remove("old", old)
	r.gc.drain()
	if err := r.commit(s); err != nil {
		t.Fatal(err)
	}
	r.want("new", data)

	// The same once more, and the block changes during the commit. The version that is
	// being stored has the old bytes.
	r = newGCRig(t, false)
	s = r.write("new", append(bytes.Clone(data), "end"...))
	if err := r.f.FlushAll(t.Context(), s); err != nil {
		t.Fatal(err)
	}
	r.b.set(once("put", "/files/", func() {
		if _, err := s.WriteAt([]byte("other"), 0); err != nil {
			t.Error(err)
		}
		r.gc.drain()
	}), nil)
	if err := r.commit(s); err != nil {
		t.Fatal(err)
	}
	r.want("new", append(bytes.Clone(data), "end"...))
}

// A file is changed and changed back just before the old block is due.
func TestChangedBack(t *testing.T) {
	forms(t, func(t *testing.T, r *gcRig) {
		a, b := cdcPatternBytes(1, nil), cdcPatternBytes(1, map[int]int64{0: 9})
		s := r.store("f", a)
		for _, data := range [][]byte{b, a} {
			if _, err := s.WriteAt(data, 0); err != nil {
				t.Fatal(err)
			}
			if err := r.commit(s); err != nil {
				t.Fatal(err)
			}
			if &data[0] == &b[0] {
				r.gc.list.read(t.Context())
			}
		}
		r.gc.drain()
		r.want("f", a)
		if n, want := r.blocks(), len(fetchRemote(t, r.b, "sp", "f").Blocks); n != want {
			t.Errorf("%d blocks in the bucket, want %d", n, want)
		}
	})
}

// refsFunc is a RefChecker that lets a test act during the check.
type refsFunc func(string) bool

func (f refsFunc) Referenced(key string) bool { return f(key) }

// A commit begins and ends between the check and the delete.
func TestClaimedDuringTheCheck(t *testing.T) {
	r := newGCRig(t, false)
	data := blockPayload(t, 3, int(cbs))
	r.gc.Close()
	r.gc = NewGC(r.b, time.Hour, refsFunc(func(string) bool {
		_ = r.store("new", data).Release()
		return false
	}))
	r.c, _ = NewCommitter(r.b, r.f, r.gc)
	r.gc.Enqueue("sp", []string{payloadKey(data)})
	r.gc.drain()
	r.want("new", data)
}

// A block is being deleted when a commit wants it: the commit waits, and uploads it again.
func TestCommitWaitsForTheDelete(t *testing.T) {
	forms(t, func(t *testing.T, r *gcRig) {
		data := cdcPatternBytes(1, nil)
		r.remove("old", r.store("old", data))
		s, other := r.write("new", data), r.write("other", cdcPatternBytes(1, map[int]int64{0: 9}))
		done := make(chan error, 1)
		var o sync.Once
		r.b.set(func(op, key string) error {
			if op != "delete" {
				return nil
			}
			o.Do(func() {
				if err := r.commit(other); err != nil {
					t.Error(err)
				}
				short, cancel := context.WithTimeout(t.Context(), 20*time.Millisecond)
				defer cancel()
				if _, err := r.gc.claim(short, "sp", key[strings.LastIndex(key, "/")+1:]); !errors.Is(err, context.DeadlineExceeded) {
					t.Error("does not wait, or longer than it may:", err)
				}
				go func() { done <- r.commit(s) }()
				select {
				case err := <-done:
					t.Error("does not wait")
					done <- err
				case <-time.After(50 * time.Millisecond):
				}
			})
			return nil
		}, nil)
		r.gc.drain()
		if err := <-done; err != nil {
			t.Fatal(err)
		}
		r.want("new", data)
	})
}

// What a commit has uploaded for nothing goes again, unless the bucket has the manifest
// after all.
func TestFailedCommitLeavesNothing(t *testing.T) {
	away := errors.New("network away")
	forms(t, func(t *testing.T, r *gcRig) {
		data := cdcPatternBytes(1, nil)
		noManifest := func(op, key string) error {
			if op == "put" && strings.Contains(key, "/files/") {
				return away
			}
			return nil
		}
		s := r.write("f", data)
		r.b.set(noManifest, nil)
		if err := r.commit(s); !errors.Is(err, away) {
			t.Fatal(err)
		}
		if r.blocks() == 0 {
			t.Fatal("setup: no block was uploaded")
		}
		r.gc.drain()
		if n := r.blocks(); n != 0 {
			t.Errorf("%d blocks are left", n)
		}
		r.b.set(nil, nil)
		if err := r.commit(s); err != nil { // the drive still has it
			t.Fatal(err)
		}
		r.want("f", data)

		r.b.set(nil, noManifest) // it arrives, but the answer is lost
		if err := r.commit(r.write("g", append([]byte("g"), data...))); !errors.Is(err, away) {
			t.Fatal(err)
		}
		r.b.set(nil, nil)
		r.gc.drain()
		r.want("g", append([]byte("g"), data...))
	})
}

// Blocks that were uploaded early go if the file never comes to a commit with them.
func TestEarlyUploadForNothing(t *testing.T) {
	a, b := blockPayload(t, 1, int(cbs)), blockPayload(t, 2, int(cbs))
	for name, end := range map[string]func(s *Session) error{
		"written over": func(s *Session) error { _, err := s.WriteAt(b, 0); return err },
		"cut off":      func(s *Session) error { return s.Truncate(0) },
		"shortened":    func(s *Session) error { return s.Truncate(5) },
		"removed":      func(s *Session) error { return s.Release() },
	} {
		t.Run(name, func(t *testing.T) {
			r := newGCRig(t, false)
			s := r.write("f", a)
			if err := r.f.FlushAll(t.Context(), s); err != nil {
				t.Fatal(err)
			}
			r.gc.drain()
			if r.blocks() != 1 {
				t.Fatal("the session needs the block")
			}
			if err := end(s); err != nil {
				t.Fatal(err)
			}
			r.gc.drain()
			if n := r.blocks(); n != 0 {
				t.Errorf("%d blocks are left", n)
			}
		})
	}
}

// Two files have a block, one stored and one only uploaded so far. The first is removed, and
// the GC passes over the block because of the second. If that is given up, the block goes.
func TestPassedOverComesBack(t *testing.T) {
	r := newGCRig(t, false)
	data := blockPayload(t, 3, int(cbs))
	old, s := r.store("old", data), r.write("new", data)
	if err := r.f.FlushAll(t.Context(), s); err != nil {
		t.Fatal(err)
	}
	r.remove("old", old)
	r.gc.drain()
	if r.blocks() != 1 {
		t.Fatal("the session needs the block")
	}
	_ = s.Release()
	r.gc.drain()
	if n := r.blocks(); n != 0 {
		t.Errorf("%d blocks are left", n)
	}
}

// What this daemon has stored does not hide what another machine has done since, nor the
// other way round.
func TestOtherMachine(t *testing.T) {
	forms(t, func(t *testing.T, r *gcRig) {
		data := cdcPatternBytes(1, nil)
		s := r.store("f", data)
		_ = s.Release()
		var keys []string
		for _, b := range fetchRemote(t, r.b, "sp", "f").Blocks {
			keys = append(keys, b.Key)
		}
		// Its file with the same content is only in the list.
		man := fetchRemote(t, r.b, "sp", "f")
		man.FileUUID, man.Path = "theirs", "theirs"
		if err := (&Committer{b: r.b}).putManifest(t.Context(), man, nil); err != nil {
			t.Fatal(err)
		}
		r.remove("f", s)
		r.gc.drain()
		r.want("theirs", data)

		// It deletes that, and only the list knows. In doubt the blocks stay until the next.
		r.gc.list.add(man)
		if err := r.b.Delete(t.Context(), proto.ManifestKey("sp", "theirs")); err != nil {
			t.Fatal(err)
		}
		r.gc.Enqueue("sp", keys)
		r.gc.drain()
		if n := r.blocks(); n != 0 {
			t.Errorf("%d blocks are left", n)
		}
	})
}

// A claim that never ends holds up nobody.
func TestForgottenClaim(t *testing.T) {
	r := newGCRig(t, false)
	data := blockPayload(t, 3, int(cbs))
	if _, err := r.f.PutBlock(t.Context(), "sp", data); err != nil {
		t.Fatal(err)
	}
	s := r.store("f", data)
	r.want("f", data)
	r.remove("f", s)
	done := make(chan struct{})
	go func() { r.gc.Close(); close(done) }()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("the end waits for the claim")
	}
	if r.blocks() != 1 {
		t.Error("a claimed block is deleted")
	}
}

// At the end the list is read once more. Without it nothing is deleted.
func TestLastRound(t *testing.T) {
	for _, down := range []bool{false, true} {
		r := newGCRig(t, false)
		for i := range 5 {
			name := string(rune('a' + i))
			r.remove(name, r.store(name, blockPayload(t, byte(i), int(cbs))))
			if i == 2 {
				r.gc.list.read(t.Context()) // too old for the last two
			}
		}
		r.b.lists = 0
		if down {
			r.b.set(func(op, _ string) error {
				if op == "list" {
					return errors.New("network away")
				}
				return nil
			}, nil)
		}
		r.gc.Close()
		want := 0
		if down {
			want = 2 // the first three were on the last good list
		}
		if n := r.blocks(); n != want {
			t.Errorf("down %v: %d blocks are left, want %d", down, n, want)
		}
		if r.b.lists != 1 {
			t.Errorf("down %v: read %d times", down, r.b.lists)
		}
	}
}

// A commit that is under way when the daemon ends keeps its blocks.
func TestLastRoundDuringCommit(t *testing.T) {
	forms(t, func(t *testing.T, r *gcRig) {
		data := cdcPatternBytes(1, nil)
		old := r.store("old", data)
		r.b.set(once("put", "/files/", func() { r.remove("old", old); r.gc.Close() }), nil)
		r.store("new", data)
		r.want("new", data)
	})
}

// Keys wait for a list that was begun after they were queued, and the list is not read more
// often than said.
func TestKeysWaitForTheList(t *testing.T) {
	const every = 300 * time.Millisecond
	b := &hooked{Backend: store.NewMemory()}
	refs := NewSpaceRefs(b, "sp", every, 0)
	gc := NewGC(b, 0, refs)
	defer gc.Close()
	started := time.Now()
	for i := range 20 {
		data := blockPayload(t, byte(i), int(cbs))
		uuid := string(rune('a' + i))
		seedRemote(t, b, "sp", uuid, uuid, [][]byte{data})
		if err := b.Backend.Delete(t.Context(), proto.ManifestKey("sp", uuid)); err != nil {
			t.Fatal(err)
		}
		gc.Enqueue("sp", []string{payloadKey(data)})
		time.Sleep(20 * time.Millisecond)
	}
	for i := range 20 {
		waitGone(t, b.Backend, "sp", payloadKey(blockPayload(t, byte(i), int(cbs))))
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if most := int(time.Since(started)/every) + 1; b.lists > most {
		t.Errorf("read %d times in %v, want at most %d", b.lists, time.Since(started), most)
	}
}

// While the bucket cannot be read, a block waits once and not once per try, the GC tries
// less and less often, and it does not take more and more memory.
func TestListCannotBeRead(t *testing.T) {
	const every = 10 * time.Millisecond
	b := &hooked{Backend: store.NewMemory()}
	b.set(func(op, _ string) error {
		if op == "get" || op == "delete" {
			return nil
		}
		return errors.New("network away")
	}, nil)
	gc := NewGC(b, 0, NewSpaceRefs(b, "sp", every, 0))
	defer gc.Close()
	f, err := NewFlusher(b, 1, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	c, err := NewCommitter(b, f, gc)
	if err != nil {
		t.Fatal(err)
	}
	s, _ := newTestStaging(t, 1<<22).Open("sp", "f", "f", cbs, 0)
	if _, err := s.WriteAt(blockPayload(t, 1, int(cbs)), 0); err != nil {
		t.Fatal(err)
	}
	started := time.Now()
	for time.Since(started) < 40*every {
		if _, err := c.Commit(t.Context(), s); err == nil {
			t.Fatal("setup: stored")
		}
		time.Sleep(time.Millisecond)
	}
	gc.mu.Lock()
	if n := len(gc.pending); n > 1 {
		t.Errorf("one block is queued %d times", n)
	}
	gc.mu.Unlock()
	b.mu.Lock()
	if b.lists < 2 || b.lists > 6 { // after 0, 2, 6, 14, 30 and 62 intervals
		t.Errorf("tried %d times in %v", b.lists, time.Since(started))
	}
	b.mu.Unlock()

	idle := NewGC(b, time.Hour, nil)
	defer idle.Close()
	keys := make([]string, maxPending+10)
	for i := range keys {
		keys[i] = strconv.Itoa(i)
	}
	idle.Enqueue("sp", keys)
	if n := idle.Pending(); n != maxPending {
		t.Errorf("%d blocks wait, want at most %d", n, maxPending)
	}
	idle.takeDue(true)
}
