package store

import (
	"bytes"
	"fmt"
	"io"
	"strings"
	"sync"
	"testing"
)

func mustGet(t *testing.T, b Backend, key string, off, length int64) string {
	t.Helper()
	rc, err := b.Get(t.Context(), key, off, length)
	if err != nil {
		t.Fatalf("get %s(%d,%d): %v", key, off, length, err)
	}
	defer rc.Close()
	data, err := io.ReadAll(rc)
	if err != nil {
		t.Fatalf("read %s: %v", key, err)
	}
	return string(data)
}

func TestMemoryRoundTripAndRanges(t *testing.T) {
	ctx := t.Context()
	b := NewMemory()
	defer b.Close()

	body := "0123456789" // 10 bytes
	if err := b.Put(ctx, "a/one", strings.NewReader(body), int64(len(body))); err != nil {
		t.Fatal(err)
	}

	if got := mustGet(t, b, "a/one", 0, -1); got != body {
		t.Errorf("full = %q", got)
	}
	if got := mustGet(t, b, "a/one", 2, 3); got != "234" {
		t.Errorf("mid = %q", got)
	}
	if got := mustGet(t, b, "a/one", 7, 100); got != "789" { // clamp past EOF
		t.Errorf("tail-clamped = %q", got)
	}
	if got := mustGet(t, b, "a/one", 10, 5); got != "" { // at EOF
		t.Errorf("at-eof = %q", got)
	}

	if _, err := b.Get(ctx, "a/one", 11, 1); !IsNotFound(err) && !strings.Contains(err.Error(), ErrOutOfRange.Error()) {
		t.Errorf("offset past EOF: got %v", err)
	}
	if _, err := b.Get(ctx, "missing", 0, -1); !IsNotFound(err) {
		t.Errorf("missing key: got %v, want ErrNotFound chain", err)
	}
}

func TestMemoryOverwriteStatListDelete(t *testing.T) {
	ctx := t.Context()
	b := NewMemory()
	defer b.Close()

	for _, k := range []string{"p/b", "p/a", "q/c"} {
		if err := b.Put(ctx, k, strings.NewReader(k), int64(len(k))); err != nil {
			t.Fatal(err)
		}
	}
	if err := b.Put(ctx, "p/a", strings.NewReader("longer-value"), -1); err != nil {
		t.Fatal(err)
	}

	info, err := b.Stat(ctx, "p/a")
	if err != nil {
		t.Fatal(err)
	}
	if info.Size != int64(len("longer-value")) || info.Key != "p/a" || info.ETag == "" {
		t.Errorf("stat = %+v", info)
	}
	if _, err := b.Stat(ctx, "nope"); !IsNotFound(err) {
		t.Errorf("stat missing: %v", err)
	}

	objs, err := b.List(ctx, "p/")
	if err != nil {
		t.Fatal(err)
	}
	want := []string{"p/a", "p/b"}
	if len(objs) != len(want) {
		t.Fatalf("list len = %d", len(objs))
	}
	for i, o := range objs {
		if o.Key != want[i] {
			t.Errorf("list[%d] = %s, want %s", i, o.Key, want[i])
		}
	}

	if err := b.Delete(ctx, "p/b"); err != nil {
		t.Fatal(err)
	}
	if err := b.Delete(ctx, "p/b"); err != nil { // idempotent
		t.Errorf("second delete: %v", err)
	}
	objs, _ = b.List(ctx, "p/")
	if len(objs) != 1 {
		t.Errorf("after delete list len = %d", len(objs))
	}
}

func TestMemoryConcurrentReadWrite(t *testing.T) {
	ctx := t.Context()
	b := NewMemory()
	defer b.Close()

	payload := bytes.Repeat([]byte{0xAB}, 1<<20)
	key := "big/blob"
	if err := b.Put(ctx, key, bytes.NewReader(payload), int64(len(payload))); err != nil {
		t.Fatal(err)
	}

	var wg sync.WaitGroup
	errCh := make(chan error, 8)
	for i := 0; i < 4; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			rc, err := b.Get(ctx, key, 4096, 1024)
			if err != nil {
				errCh <- err
				return
			}
			defer rc.Close()
			got, err := io.ReadAll(rc)
			if err != nil {
				errCh <- err
				return
			}
			if len(got) != 1024 || got[0] != 0xAB {
				errCh <- fmt.Errorf("bad read len=%d", len(got))
			}
		}()
	}
	wg.Add(1)
	go func() {
		defer wg.Done()
		if err := b.Put(ctx, key, bytes.NewReader(payload), int64(len(payload))); err != nil {
			errCh <- err
		}
	}()
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Error(err)
	}
}

func TestClampRangeUnit(t *testing.T) {
	cases := []struct {
		off, length, size int64
		wantOff, wantEnd  int64
		wantErr           bool
	}{
		{0, -1, 10, 0, 10, false},
		{4, 3, 10, 4, 7, false},
		{8, 99, 10, 8, 10, false},
		{10, 5, 10, 10, 10, false},
		{11, 0, 10, 0, 0, true},
		{-1, 0, 10, 0, 0, true},
	}
	for _, c := range cases {
		off, end, err := clampRange("k", c.off, c.length, c.size)
		if c.wantErr {
			if err == nil {
				t.Errorf("(%d,%d,%d): want error", c.off, c.length, c.size)
			}
			continue
		}
		if err != nil || off != c.wantOff || end != c.wantEnd {
			t.Errorf("(%d,%d,%d): got (%d,%d,%v)", c.off, c.length, c.size, off, end, err)
		}
	}
}
