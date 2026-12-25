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

func isManifest(key string) bool { return strings.HasSuffix(key, ".manifest.json") }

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
