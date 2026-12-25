package nfs

// Changes that are not uploaded yet: none may be forgotten, and none may be stored
// half.

import (
	"bytes"
	"context"
	"io"
	"os"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/tejaswankalluri/open-spacefs/internal/scaletest"
	"github.com/tejaswankalluri/open-spacefs/internal/store"
	"github.com/tejaswankalluri/open-spacefs/proto"
)

func seedFaulty(t *testing.T, files map[string][]byte) (*fixture, *scaletest.Instrumented) {
	t.Helper()
	b := scaletest.Wrap(store.NewMemory())
	return seedWithStore(t, files, b), b
}

// stored returns what other computers see under a path.
func stored(t *testing.T, st store.Backend, path string) (data []byte, ok bool) {
	t.Helper()
	get := func(key string) []byte {
		rc, err := st.Get(t.Context(), key, 0, -1)
		if err != nil {
			t.Fatal(err)
		}
		defer rc.Close()
		out, err := io.ReadAll(rc)
		if err != nil {
			t.Fatal(err)
		}
		return out
	}
	objs, err := st.List(t.Context(), "spaces/s/files/")
	if err != nil {
		t.Fatal(err)
	}
	for _, o := range objs {
		man, err := proto.Decode(bytes.NewReader(get(o.Key)))
		if err != nil {
			t.Fatal(err)
		}
		if man.Path != path {
			continue
		}
		for _, bl := range man.Blocks {
			data = append(data, get(proto.BlockKey("s", bl.Key))...)
		}
		return data, true
	}
	return nil, false
}

func wantStored(t *testing.T, st store.Backend, path, want string) {
	t.Helper()
	var got []byte
	var ok bool
	for end := time.Now().Add(10 * time.Second); time.Now().Before(end); time.Sleep(20 * time.Millisecond) {
		if got, ok = stored(t, st, path); ok && string(got) == want {
			return
		}
	}
	t.Fatalf("%s in the bucket: %v, %.40q (%d bytes), want %.40q", path, ok, got, len(got), want)
}

func create(t *testing.T, fx *fixture, path string) {
	t.Helper()
	fh, err := fx.b.Create(path)
	if err != nil {
		t.Fatal(err)
	}
	fh.Close()
}

func isManifest(key string) bool { return strings.HasSuffix(key, ".manifest.json") }

func TestEmptyFileIsUploaded(t *testing.T) {
	fx, st := seedFaulty(t, nil)
	create(t, fx, "/a")
	wantStored(t, st, "a", "")
}

func TestWriteDuringUploadIsUploaded(t *testing.T) {
	fx, st := seedFaulty(t, nil)
	create(t, fx, "/a")
	wantStored(t, st, "a", "")
	st.SetLatency(scaletest.OpPut, 200*time.Millisecond)
	before := st.Snapshot().Of(scaletest.OpPut)
	rpcRound(t, fx, "/a", os.O_RDWR, 0, io.SeekStart, []byte("one"))
	for st.Snapshot().Of(scaletest.OpPut) == before {
		time.Sleep(5 * time.Millisecond)
	}
	rpcRound(t, fx, "/a", os.O_RDWR, 3, io.SeekStart, []byte("two"))
	wantStored(t, st, "a", "onetwo")
}

// The copy of a large file takes longer than the sweeper waits. What is there so far
// must not take the place of the former version.
func TestHalfAFileIsNotStored(t *testing.T) {
	fx, st := seedFaulty(t, map[string][]byte{"a": []byte("former")})
	fh, err := fx.b.OpenFile("/a", os.O_RDWR, 0)
	if err != nil {
		t.Fatal(err)
	}
	for start := time.Now(); time.Since(start) < time.Second; time.Sleep(20 * time.Millisecond) {
		if _, err := fh.Write([]byte("newer")); err != nil {
			t.Fatal(err)
		}
	}
	if got, _ := stored(t, st, "a"); string(got) != "former" {
		t.Errorf("%d bytes were stored during the copy", len(got))
	}
}

// A log is written all day. What is in the bucket is an older state of it.
func TestAppendedIsStoredWhileWritten(t *testing.T) {
	fx, st := seedFaulty(t, map[string][]byte{"log": []byte("0123456789")})
	st.SetLatency(scaletest.OpPut, 20*time.Millisecond) // so that writes come during an upload
	want := "0123456789"
	states := map[string]bool{want: true}
	seen := map[string]bool{}
	for start := time.Now(); time.Since(start) < time.Second; time.Sleep(20 * time.Millisecond) {
		// The kernel sends whole pages, so the last bytes come again.
		rpcRound(t, fx, "/log", os.O_RDWR, int64(len(want)-3), io.SeekStart, []byte(want[len(want)-3:]+"more"))
		want += "more"
		states[want] = true
		got, _ := stored(t, st, "log")
		if !states[string(got)] {
			t.Fatalf("stored: %q", got)
		}
		seen[string(got)] = true
	}
	if len(seen) < 3 || len(seen) > 8 {
		t.Errorf("%d states were stored in a second, with one every 150 ms", len(seen))
	}
	// One change of what is there already, and it is no log any more.
	rpcRound(t, fx, "/log", os.O_RDWR, int64(len(want)-3), io.SeekStart, []byte("xyz more"))
	changed := want[:len(want)-3] + "xyz more"
	for start := time.Now(); time.Since(start) < 500*time.Millisecond; time.Sleep(20 * time.Millisecond) {
		rpcRound(t, fx, "/log", os.O_RDWR, int64(len(changed)), io.SeekStart, []byte("y"))
		changed += "y"
		if got, _ := stored(t, st, "log"); strings.Contains(string(got), "xyz") {
			t.Fatal("stored in the middle of other changes")
		}
	}
	wantStored(t, st, "log", changed)
}

// slowFirst holds up the first manifest that matches.
type slowFirst struct {
	store.Backend
	on   atomic.Bool
	held chan struct{}
}

func (b *slowFirst) Put(ctx context.Context, key string, r io.Reader, n int64) error {
	if isManifest(key) && b.on.CompareAndSwap(true, false) {
		close(b.held)
		time.Sleep(500 * time.Millisecond)
	}
	return b.Backend.Put(ctx, key, r, n)
}

// A program saves while the sweeper still uploads an older state.
func TestOlderBytesDoNotWin(t *testing.T) {
	st := &slowFirst{Backend: store.NewMemory(), held: make(chan struct{})}
	fx := seedWithStore(t, map[string][]byte{"a": []byte("zero")}, st)
	st.on.Store(true)
	rpcRound(t, fx, "/a", os.O_RDWR, 0, io.SeekStart, []byte("one"))
	<-st.held
	rpcRound(t, fx, "/a", os.O_RDWR, 0, io.SeekStart, []byte("two and more"))
	if err := fx.b.w.Flush(t.Context(), fx.b.w.EntryFor("/a")); err != nil {
		t.Fatal(err)
	}
	time.Sleep(700 * time.Millisecond) // until the first one is there
	wantStored(t, st, "a", "two and more")
}

func TestFailedOverwriteIsTriedAgain(t *testing.T) {
	fx, st := seedFaulty(t, map[string][]byte{"a": []byte("former")})
	f := &scaletest.Fault{Op: scaletest.OpPut}
	st.Inject(f)
	fh, err := fx.b.OpenFile("/a", os.O_RDWR|os.O_TRUNC, 0)
	if err != nil {
		t.Fatal(err)
	}
	fh.Close()
	if f.Fired() == 0 {
		t.Fatal("no fault")
	}
	st.ClearFaults()
	wantStored(t, st, "a", "")
}

func TestFailedRenameChangesNothing(t *testing.T) {
	for _, op := range []scaletest.Op{scaletest.OpGet, scaletest.OpPut} {
		fx, st := seedFaulty(t, map[string][]byte{"a": []byte("new"), "b": []byte("former")})
		st.Inject(&scaletest.Fault{Op: op, Match: isManifest})
		if err := fx.b.Rename("/a", "/b"); err == nil {
			t.Errorf("%v: a rename that was not stored reports success", op)
		}
		st.ClearFaults()
		for path, want := range map[string]string{"a": "new", "b": "former"} {
			wantStored(t, st, path, want)
			fh, err := fx.b.Open("/" + path)
			if err != nil {
				t.Fatal(err)
			}
			got := make([]byte, 20)
			if n, err := fh.ReadAt(got, 0); err != nil || string(got[:n]) != want {
				t.Errorf("%v: %s in the drive: %q, %v", op, path, got[:n], err)
			}
			fh.Close()
		}
		if err := fx.b.Rename("/a", "/b"); err != nil {
			t.Fatal(err)
		}
		wantStored(t, st, "b", "new")
	}
}

// A file gets a new name while its upload runs.
func TestRenameDuringUpload(t *testing.T) {
	st := &slowFirst{Backend: store.NewMemory(), held: make(chan struct{})}
	fx := seedWithStore(t, map[string][]byte{"a": []byte("zero")}, st)
	st.on.Store(true)
	rpcRound(t, fx, "/a", os.O_RDWR, 0, io.SeekStart, []byte("changed"))
	<-st.held
	if err := fx.b.Rename("/a", "/b"); err != nil {
		t.Fatal(err)
	}
	wantStored(t, st, "b", "changed")
	time.Sleep(300 * time.Millisecond)
	if _, err := fx.b.Stat("/a"); err == nil {
		t.Error("the old name is back")
	}
	if _, ok := stored(t, st, "a"); ok {
		t.Error("the old name is still in the bucket")
	}
}

// Without the stored version nobody knows what is around a change.
func TestNoZerosAroundAChange(t *testing.T) {
	fx, st := seedFaulty(t, map[string][]byte{"a": []byte("0123456789")})
	st.Inject(&scaletest.Fault{Op: scaletest.OpGet})
	fh, err := fx.b.OpenFile("/a", os.O_RDWR, 0)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := fh.Seek(5, io.SeekStart); err != nil {
		t.Fatal(err)
	}
	if _, err := fh.Write([]byte("x")); err == nil {
		t.Error("the write reports success")
	}
	if n, err := fh.ReadAt(make([]byte, 10), 0); err == nil || err == io.EOF {
		t.Errorf("a read got %d bytes, %v", n, err)
	}
	st.ClearFaults()
	rpcRound(t, fx, "/a", os.O_RDWR, 5, io.SeekStart, []byte("x"))
	wantStored(t, st, "a", "01234x6789")
}

func TestTruncateNow(t *testing.T) {
	fx, st := seedFaulty(t, map[string][]byte{"a": []byte("0123456789")})
	w := fx.b.w
	f := &scaletest.Fault{Op: scaletest.OpPut}
	st.Inject(f)
	if _, err := w.TruncateNow(t.Context(), "/a", 3); err == nil {
		t.Error("a truncate that was not stored reports success")
	}
	fired := f.Fired()
	time.Sleep(300 * time.Millisecond)
	if f.Fired() != fired {
		t.Error("it is tried again")
	}
	got := make([]byte, 20)
	ent := w.EntryFor("/a")
	if n, err := w.ReadAt(ent, got, 0); err != io.EOF || string(got[:n]) != "0123456789" {
		t.Errorf("in the drive: %q, %v", got[:n], err)
	}
	st.ClearFaults()
	rpcRound(t, fx, "/a", os.O_RDWR, 5, io.SeekStart, []byte("x"))
	wantStored(t, st, "a", "01234x6789")
	if _, err := w.TruncateNow(t.Context(), "/a", 3); err != nil {
		t.Fatal(err)
	}
	if got, _ := stored(t, st, "a"); string(got) != "012" {
		t.Errorf("not stored at once: %q", got)
	}
}
