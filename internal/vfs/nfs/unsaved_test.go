package nfs

// Changes that are not uploaded yet: none may be forgotten, and none may be stored
// half.

import (
	"bytes"
	"context"
	"errors"
	"io"
	"os"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/tejaswankalluri/open-spacefs/internal/scaletest"
	"github.com/tejaswankalluri/open-spacefs/internal/store"
	"github.com/tejaswankalluri/open-spacefs/internal/vfs/writes"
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
			if n, err := fh.ReadAt(got, 0); err != nil && err != io.EOF || string(got[:n]) != want {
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

// A program reads and changes a file that mv uploads under the name of another file. If mv
// fails, no bytes of the other one may be in it.
func TestReadDuringFailedRename(t *testing.T) {
	size := int(testBS) + 10
	fx, st := seedFaulty(t, map[string][]byte{"a": bytes.Repeat([]byte("A"), size+5), "b": bytes.Repeat([]byte("B"), size+5)})
	w := fx.b.w
	ent, err := w.OpenWrite("/a", os.O_RDWR)
	if err != nil {
		t.Fatal(err)
	}
	if err := w.Truncate(ent, int64(size)); err != nil {
		t.Fatal(err)
	}
	st.SetLatency(scaletest.OpPut, 200*time.Millisecond)
	st.Inject(&scaletest.Fault{Op: scaletest.OpPut})
	done := make(chan error, 1)
	go func() { done <- fx.b.Rename("/a", "/b") }()
	for ent.Path() != "/b" {
		time.Sleep(time.Millisecond)
	}
	want := bytes.Repeat([]byte("A"), size)
	read := func() {
		t.Helper()
		got := make([]byte, size)
		if n, err := w.ReadAt(ent, got, 0); err != nil && err != io.EOF || !bytes.Equal(got[:n], want) {
			t.Errorf("a reads %d bytes, %.10q, %v", n, got, err)
		}
	}
	read()
	if err := <-done; err == nil {
		t.Fatal("mv reports success")
	}
	read()
	if _, err := w.WriteAt(ent, []byte("x"), 5); err != nil {
		t.Fatal(err)
	}
	want[5] = 'x'
	read()
	st.ClearFaults()
	st.SetLatency(scaletest.OpPut, 0)
	flush(t, fx, ent)
	wantStored(t, st, "a", string(want))
	wantStored(t, st, "b", strings.Repeat("B", size+5))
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

func write(t *testing.T, fx *fixture, path, data string) *writes.Entry {
	t.Helper()
	ent, err := fx.b.w.OpenWrite(path, os.O_RDWR)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := fx.b.w.WriteAt(ent, []byte(data), 0); err != nil {
		t.Fatal(err)
	}
	return ent
}

func flush(t *testing.T, fx *fixture, ent *writes.Entry) {
	t.Helper()
	if err := fx.b.w.Flush(t.Context(), ent); err != nil {
		t.Fatal(err)
	}
}

// rm fails. The file is still there, and so are the changes of another program.
func TestFailedRemoveChangesNothing(t *testing.T) {
	fx, st := seedFaulty(t, map[string][]byte{"a": []byte("former")})
	st.Inject(&scaletest.Fault{Op: scaletest.OpDelete, Match: isManifest})
	ent := write(t, fx, "/a", "NEWER!")
	if err := fx.b.Remove("/a"); err == nil {
		t.Fatal("reports success")
	}
	flush(t, fx, ent)
	wantStored(t, st, "a", "NEWER!")
	st.ClearFaults()
	if err := fx.b.Remove("/a"); err != nil {
		t.Fatal(err)
	}
	if err := fx.b.w.Flush(t.Context(), ent); !errors.Is(err, writes.ErrRemoved) {
		t.Errorf("a removed file is stored: %v", err)
	}
	if _, ok := stored(t, st, "a"); ok {
		t.Error("still in the bucket")
	}
}

// The same while an upload of the file runs.
func TestFailedRemoveDuringUpload(t *testing.T) {
	in := scaletest.Wrap(store.NewMemory())
	st := &slowFirst{Backend: in, held: make(chan struct{})}
	fx := seedWithStore(t, map[string][]byte{"a": []byte("former")}, st)
	in.Inject(&scaletest.Fault{Op: scaletest.OpDelete, Match: isManifest})
	st.on.Store(true)
	write(t, fx, "/a", "NEWER!")
	<-st.held
	if err := fx.b.Remove("/a"); err == nil {
		t.Fatal("reports success")
	}
	time.Sleep(300 * time.Millisecond)
	wantStored(t, st, "a", "NEWER!")
}

// rm does not wait for an upload, and ls waits for neither. If the bucket refuses the
// removal, the changes go up after all.
func TestRemoveDuringLongUpload(t *testing.T) {
	const blocks, each = 10, 300 * time.Millisecond
	for _, fail := range []bool{false, true} {
		fx, st := seedFaulty(t, map[string][]byte{"a": []byte("former")})
		var data []byte
		for i := range blocks { // no two are the same
			data = append(data, bytes.Repeat([]byte{byte('0' + i)}, int(testBS))...)
		}
		if fail {
			st.Inject(&scaletest.Fault{Op: scaletest.OpDelete, Match: isManifest})
		}
		st.SetLatency(scaletest.OpPut, each)
		ent := write(t, fx, "/a", string(data))
		time.Sleep(200 * time.Millisecond) // the sweeper has begun
		closed := make(chan error, 1)
		go func() { closed <- fx.b.w.Flush(context.Background(), ent) }()
		removed := make(chan error, 1)
		start := time.Now()
		go func() { removed <- fx.b.Remove("/a") }()
		if _, err := fx.b.ReadDir("/"); err != nil {
			t.Error(err)
		}
		if took := time.Since(start); took > each {
			t.Errorf("ls took %v", took)
		}
		if err := <-removed; (err != nil) != fail {
			t.Errorf("rm: %v", err)
		}
		if took := time.Since(start); took > 4*each {
			t.Errorf("rm took %v", took)
		}
		st.SetLatency(scaletest.OpPut, 0)
		err := <-closed
		if !fail {
			if !errors.Is(err, writes.ErrRemoved) {
				t.Errorf("close after rm: %v", err)
			}
			if _, ok := stored(t, st, "a"); ok {
				t.Error("the file is still in the bucket")
			}
			continue
		}
		if err != nil {
			t.Errorf("close after a failed rm: %v", err)
		}
		wantStored(t, st, "a", string(data))
	}
}

// The new file has changes that are not uploaded, and so has the one it replaces.
func TestRenameWithChanges(t *testing.T) {
	fx, st := seedFaulty(t, map[string][]byte{"doc": []byte("former")})
	create(t, fx, "/tmp")
	st.Inject(&scaletest.Fault{Op: scaletest.OpPut})
	tmp, doc := write(t, fx, "/tmp", "new"), write(t, fx, "/doc", "NEWER!")
	if err := fx.b.Rename("/tmp", "/doc"); err == nil {
		t.Fatal("reports success")
	}
	if got, _ := stored(t, st, "doc"); string(got) != "former" {
		t.Errorf("the bucket has lost the former version: %q", got)
	}
	st.ClearFaults()
	flush(t, fx, doc)
	flush(t, fx, tmp)
	wantStored(t, st, "doc", "NEWER!")
	wantStored(t, st, "tmp", "new")

	write(t, fx, "/tmp", "NEW")
	if err := fx.b.Rename("/tmp", "/doc"); err != nil {
		t.Fatal(err)
	}
	if got, _ := stored(t, st, "doc"); string(got) != "NEW" {
		t.Errorf("not stored at once: %q", got)
	}
	if _, ok := stored(t, st, "tmp"); ok {
		t.Error("the old name is still in the bucket")
	}
	if err := fx.b.w.Flush(t.Context(), doc); !errors.Is(err, writes.ErrRemoved) {
		t.Errorf("the replaced file is stored: %v", err)
	}
	if err := fx.b.Rename("/doc", "/doc"); err != nil {
		t.Error(err)
	}
	wantStored(t, st, "doc", "NEW")
}

// A replaced file that could not be deleted does not come back when the new one goes.
func TestReplacedDoesNotComeBack(t *testing.T) {
	for _, move := range []bool{false, true} {
		fx, st := seedFaulty(t, map[string][]byte{"tmp": []byte("new"), "doc": []byte("former")})
		st.Inject(&scaletest.Fault{Op: scaletest.OpDelete, Match: isManifest})
		if err := fx.b.Rename("/tmp", "/doc"); err != nil {
			t.Fatal(err)
		}
		gone := func() error { return fx.b.Remove("/doc") }
		if move {
			gone = func() error { return fx.b.Rename("/doc", "/x") }
		}
		if err := gone(); err == nil {
			t.Error("reports success, but the replaced file is still there")
		}
		st.ClearFaults()
		if err := gone(); err != nil {
			t.Fatal(err)
		}
		if got, ok := stored(t, st, "doc"); ok {
			t.Errorf("in the bucket: %q", got)
		}
	}
}

// slowDelete holds the first delete of a manifest.
type slowDelete struct {
	store.Backend
	on   atomic.Bool
	held chan struct{}
}

func (b *slowDelete) Delete(ctx context.Context, key string) error {
	if isManifest(key) && b.on.CompareAndSwap(true, false) {
		close(b.held)
		time.Sleep(300 * time.Millisecond)
	}
	return b.Backend.Delete(ctx, key)
}

// A program writes and syncs while its file gets another name.
func TestWriteDuringRename(t *testing.T) {
	st := &slowDelete{Backend: store.NewMemory(), held: make(chan struct{})}
	fx := seedWithStore(t, map[string][]byte{"tmp": []byte("one"), "doc": []byte("former")}, st)
	st.on.Store(true)
	done := make(chan error, 1)
	go func() { done <- fx.b.Rename("/tmp", "/doc") }()
	<-st.held
	flush(t, fx, write(t, fx, "/tmp", "two"))
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	wantStored(t, st, "doc", "two")
	if _, ok := stored(t, st, "tmp"); ok {
		t.Error("the old name is in the bucket")
	}
}

// Another program writes while a truncate fails.
func TestFailedTruncateKeepsOtherChanges(t *testing.T) {
	fx, st := seedFaulty(t, map[string][]byte{"log": []byte("line 1\n")})
	ent, err := fx.b.w.OpenWrite("/log", os.O_RDWR)
	if err != nil {
		t.Fatal(err)
	}
	st.Inject(&scaletest.Fault{Op: scaletest.OpPut})
	st.SetLatency(scaletest.OpGet, 200*time.Millisecond)
	done := make(chan error, 1)
	go func() { _, err := fx.b.w.TruncateNow(t.Context(), "/log", 0); done <- err }()
	for ent.Size() != 0 {
		time.Sleep(time.Millisecond)
	}
	if _, err := fx.b.w.WriteAt(ent, []byte("line 2\n"), 0); err != nil {
		t.Fatal(err)
	}
	if err := <-done; err == nil {
		t.Error("truncate reports success")
	}
	st.ClearFaults()
	flush(t, fx, ent)
	if got, _ := stored(t, st, "log"); string(got) != "line 2\n" {
		t.Errorf("stored: %q", got)
	}
}

// The last block of the stored version is short. When the file grows behind it, that
// block has to be sent again with its zeros.
func TestHoleBehindAStoredEnd(t *testing.T) {
	fx, st := seedFaulty(t, nil)
	create(t, fx, "/a")
	ent := write(t, fx, "/a", "four")
	flush(t, fx, ent)
	want := make([]byte, testBS*2+1)
	copy(want, "four")
	want[testBS*2] = 'x'
	if _, err := fx.b.w.WriteAt(ent, []byte("x"), testBS*2); err != nil {
		t.Fatal(err)
	}
	flush(t, fx, ent)
	if got, _ := stored(t, st, "a"); !bytes.Equal(got, want) {
		t.Errorf("%d bytes, want %d", len(got), len(want))
	}
	if err := fx.b.w.Truncate(ent, testBS*3); err != nil {
		t.Fatal(err)
	}
	flush(t, fx, ent)
	if got, _ := stored(t, st, "a"); !bytes.Equal(got, append(want, make([]byte, testBS-1)...)) {
		t.Errorf("after truncate: %d bytes, want %d", len(got), testBS*3)
	}
}

// Each read gives all that was asked for, with the changes in it, wherever it begins.
func TestReadWithChanges(t *testing.T) {
	old := bytes.Repeat([]byte("o"), int(testBS)*2+100)
	fx, _ := seedFaulty(t, map[string][]byte{"a": old})
	ent, err := fx.b.w.OpenWrite("/a", os.O_RDWR)
	if err != nil {
		t.Fatal(err)
	}
	want := make([]byte, testBS*4+3)
	copy(want, old)
	for off, data := range map[int64]string{testBS + 100: "changed", testBS * 4: "end"} {
		if _, err := fx.b.w.WriteAt(ent, []byte(data), off); err != nil {
			t.Fatal(err)
		}
		copy(want[off:], data)
	}
	size := int64(len(want))
	for _, off := range []int64{0, 1, testBS - 1, testBS, testBS + 103, testBS*2 + 50, testBS*2 + 100, testBS * 3, testBS * 4} {
		for _, n := range []int64{1, testBS, testBS * 2, size, size + 10} {
			got := make([]byte, n)
			n, err := fx.b.w.ReadAt(ent, got, off)
			end := min(off+int64(len(got)), size)
			if err != nil && err != io.EOF || !bytes.Equal(got[:n], want[off:end]) {
				t.Errorf("%d bytes from %d: %d right bytes wanted, got %d, %v", len(got), off, end-off, n, err)
			}
		}
	}
}

// What was cut off does not come back when the file grows again.
func TestCutOffBytesAreGone(t *testing.T) {
	fx, st := seedFaulty(t, nil)
	create(t, fx, "/a")
	ent := write(t, fx, "/a", strings.Repeat("o", 1000))
	flush(t, fx, ent)
	if err := fx.b.w.Truncate(ent, 100); err != nil {
		t.Fatal(err)
	}
	flush(t, fx, ent)
	want := strings.Repeat("o", 100)
	for _, end := range []int{500, 5000} { // within the buffer, and with a new one
		if _, err := fx.b.w.WriteAt(ent, []byte("x"), int64(end)); err != nil {
			t.Fatal(err)
		}
		flush(t, fx, ent)
		want += strings.Repeat("\x00", end-len(want)) + "x"
		wantStored(t, st, "a", want)
	}
}

// Both ways to ask for the size of a file with changes give the same answer.
func TestSizeInFolder(t *testing.T) {
	fx, _ := seedFaulty(t, map[string][]byte{"a": []byte("four")})
	write(t, fx, "/a", "longer")
	infos, err := fx.b.ReadDir("/")
	if err != nil || len(infos) != 1 || infos[0].Size() != 6 {
		t.Errorf("%v, %v", infos, err)
	}
}
