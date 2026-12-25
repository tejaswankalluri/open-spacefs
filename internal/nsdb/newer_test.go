package nsdb

import (
	"context"
	"crypto/sha256"
	"fmt"
	"io"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/tejaswankalluri/open-spacefs/internal/metalog"
	"github.com/tejaswankalluri/open-spacefs/internal/store"
)

// TestNewerRoot: a later build raises the format of ROOT while a machine works. The
// error is no reason to give the database up. It keeps all that it has, over
// restarts too, and what was not uploaded lands once if the old ROOT comes back.
func TestNewerRoot(t *testing.T) {
	const space = "sp"
	b := store.NewMemory()
	var off atomic.Int64
	b.SetClock(func() time.Time { return time.Now().Add(time.Duration(off.Load())) })
	must[*metalog.StoredRoot](t)(metalog.CreateRoot(ctx, b, space))
	put := func(body string) {
		t.Helper()
		check(t, b.Put(ctx, metalog.RootKey(space), strings.NewReader(body), int64(len(body))))
	}
	rc, err := b.Get(ctx, metalog.RootKey(space), 0, 0)
	check(t, err)
	var old strings.Builder
	must[int64](t)(io.Copy(&old, rc))

	dir := t.TempDir()
	d := openDB(t, dir)
	open := func() (*metalog.Log, error) {
		return metalog.Open(ctx, metalog.Config{Backend: b, Space: space, Host: "h", State: d})
	}
	l := must[*metalog.Log](t)(open())
	stream, landed := metalog.NewID(), map[uint64]uint64{}
	req := func(n uint64) metalog.Request {
		return metalog.Request{ID: metalog.TxnID{Stream: stream, N: n}, Ops: []metalog.Op{&metalog.Create{Inode: metalog.Inode{
			Ino: 100 + n, Parent: metalog.RootIno, Name: fmt.Sprint("d", n), Type: metalog.TypeDir, Mode: 0o755, Mtime: 1,
		}}}}
	}
	for n := uint64(1); n <= 3; n++ {
		landed[n] = must[metalog.Result](t)(l.Commit(ctx, req(n))).Seq
	}

	const body = `{"freeze":{}}`
	put(fmt.Sprintf(`{"magic":"open-spacefs root","format":2,"sha256":"%x","body":%s}`, sha256.Sum256([]byte("2\n"+body)), body))
	off.Add(int64(metalog.RootMaxAge)) // which the clock of this machine does not notice
	before := digest(t, d)
	_, err = l.Commit(ctx, req(4)) // was sent, so it will be found there
	wantErr(t, err, metalog.ErrUnsupported)
	wantErr(t, err, metalog.ErrOutcomeUnknown)
	wantErr(t, l.CatchUp(ctx), metalog.ErrUnsupported)
	for range 2 {
		done, cancel := context.WithCancel(ctx)
		cancel()
		if l != nil {
			_ = l.Close(done)
			l = nil
		}
		check(t, d.Close())
		d = openDB(t, dir)
		if d.MovedAside() != nil {
			t.Fatalf("the database was given up: %+v", d.MovedAside())
		}
		check(t, d.Check(ctx))
		if digest(t, d) != before {
			t.Fatal("the database was changed")
		}
		_, err = open()
		wantErr(t, err, metalog.ErrUnsupported)
	}

	put(old.String())
	l = must[*metalog.Log](t)(open())
	defer l.Close(ctx)
	for n := uint64(1); n <= 5; n++ {
		r := req(n)
		r.Resubmit = n <= 4
		res := must[metalog.Result](t)(l.Commit(ctx, r))
		if want, ok := landed[n]; ok && (!res.Duplicate || res.Seq != want) || !ok && res.Seq != n {
			t.Errorf("transaction %d: %+v, the first time it was at %d", n, res, want)
		}
	}
	if objs := must[[]store.ObjectInfo](t)(b.List(ctx, metalog.LogPrefix(space))); len(objs) != 5 {
		t.Errorf("%d segments, want 5", len(objs))
	}
	check(t, d.Check(ctx))
}
