//go:build integration

package store

// Integration tests against a real S3-compatible endpoint (Cloudflare R2 in
// development, ADR-011). Skipped unless SPACEFS_ENDPOINT and SPACEFS_BUCKET
// are set. Run: make test-integration

import (
	"bytes"
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"io"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/tejaswankalluri/open-spacefs/internal/config"
)

func openTestBackend(t *testing.T) *S3 {
	t.Helper()
	cfg := config.Defaults().Storage
	for _, p := range []string{".env", "../../.env"} {
		if _, err := config.LoadDotEnv(p); err != nil {
			t.Fatalf("load %s: %v", p, err)
		}
	}
	cfg.ApplyEnv(os.LookupEnv)
	if cfg.Endpoint == "" || cfg.Bucket == "" {
		t.Skip("SPACEFS_ENDPOINT / SPACEFS_BUCKET not set; skipping integration test")
	}
	b, err := OpenS3(cfg)
	if err != nil {
		t.Fatalf("open s3: %v", err)
	}
	return b
}

func itestPrefix(t *testing.T) string {
	t.Helper()
	var rnd [8]byte
	if _, err := rand.Read(rnd[:]); err != nil {
		t.Fatal(err)
	}
	return fmt.Sprintf("itest/%x-%d", rnd, time.Now().Unix())
}

func TestS3Integration(t *testing.T) {
	ctx := t.Context()
	b := openTestBackend(t)
	defer b.Close()

	prefix := itestPrefix(t)
	t.Cleanup(func() {
		objs, _ := b.List(context.Background(), prefix+"/")
		var wg sync.WaitGroup
		for _, o := range objs {
			wg.Add(1)
			go func(k string) { defer wg.Done(); _ = b.Delete(context.Background(), k) }(o.Key)
		}
		wg.Wait()
	})

	if err := b.Probe(ctx); err != nil {
		t.Fatalf("probe: %v", err)
	}

	key := prefix + "/blob"
	payload := make([]byte, 5<<20) // 5 MiB, exercises multipart-free path
	if _, err := rand.Read(payload); err != nil {
		t.Fatal(err)
	}
	if err := b.Put(ctx, key, bytes.NewReader(payload), int64(len(payload))); err != nil {
		t.Fatalf("put: %v", err)
	}

	readAt := func(off, length int64) []byte {
		t.Helper()
		rc, err := b.Get(ctx, key, off, length)
		if err != nil {
			t.Fatalf("get(%d,%d): %v", off, length, err)
		}
		defer rc.Close()
		got, err := io.ReadAll(rc)
		if err != nil {
			t.Fatalf("read(%d,%d): %v", off, length, err)
		}
		return got
	}

	size := int64(len(payload))
	if got := readAt(0, -1); !bytes.Equal(got, payload) {
		t.Fatal("full object mismatch")
	}
	mid := size/2 - 3
	if got := readAt(mid, 6); !bytes.Equal(got, payload[mid:mid+6]) {
		t.Fatal("mid-range mismatch")
	}
	tail := size - 100
	if got := readAt(tail, -1); !bytes.Equal(got, payload[tail:]) {
		t.Fatal("tail mismatch")
	}
	if got := readAt(size, 10); len(got) != 0 {
		t.Fatalf("at-eof got %d bytes", len(got))
	}
	if _, err := b.Get(ctx, key, size+1, 5); err == nil {
		t.Fatal("expected error for offset past EOF")
	}

	empty := prefix + "-empty"
	t.Cleanup(func() { _ = b.Delete(context.Background(), empty) })
	if err := b.Put(ctx, empty, bytes.NewReader(nil), 0); err != nil {
		t.Fatalf("put empty: %v", err)
	}
	for _, length := range []int64{0, 10} { // full read, ranged read
		rc, info, err := b.GetWithInfo(ctx, empty, 0, length)
		if err != nil {
			t.Fatalf("get empty (0,%d): %v", length, err)
		}
		got, err := io.ReadAll(rc)
		rc.Close()
		if err != nil || len(got) != 0 || info.Size != 0 {
			t.Fatalf("get empty (0,%d) = %d bytes, %+v, %v", length, len(got), info, err)
		}
	}
	if _, err := b.Get(ctx, empty, 1, 5); !errors.Is(err, ErrOutOfRange) {
		t.Fatalf("empty object past EOF = %v, want ErrOutOfRange", err)
	}

	info, err := b.Stat(ctx, key)
	if err != nil || info.Size != size {
		t.Fatalf("stat = %+v err=%v", info, err)
	}

	objs, err := b.List(ctx, prefix+"/")
	if err != nil || len(objs) != 1 || objs[0].Key != key {
		t.Fatalf("list = %+v err=%v", objs, err)
	}

	if err := b.Delete(ctx, key); err != nil {
		t.Fatalf("delete: %v", err)
	}
	if _, err := b.Stat(ctx, key); !IsNotFound(err) {
		t.Fatalf("post-delete stat = %v, want ErrNotFound", err)
	}
	if err := b.Delete(ctx, key); err != nil {
		t.Fatalf("idempotent delete: %v", err)
	}
}

// TestS3IntegrationConditional checks what the v3 metadata log relies on.
func TestS3IntegrationConditional(t *testing.T) {
	ctx := t.Context()
	b := openTestBackend(t)
	defer b.Close()

	prefix := itestPrefix(t) + "/cond"
	t.Cleanup(func() {
		objs, _ := b.List(context.Background(), prefix+"/")
		for _, o := range objs {
			_ = b.Delete(context.Background(), o.Key)
		}
	})

	if err := CheckConditionalWrites(ctx, b, prefix); err != nil {
		t.Fatal(err)
	}

	key := prefix + "/a"
	etag, err := b.PutIfAbsent(ctx, key, []byte("one"))
	if err != nil {
		t.Fatalf("create: %v", err)
	}
	for _, name := range []string{"create", "create 412", "get", "get 404", "stat", "stat 404"} {
		at, err := timed(ctx, func(ctx context.Context) error {
			switch name {
			case "create":
				_, err := b.PutIfAbsent(ctx, prefix+"/timed", []byte("x"))
				return err
			case "create 412":
				_, err := b.PutIfAbsent(ctx, key, []byte("x"))
				return err
			case "stat":
				_, err := b.Stat(ctx, key)
				return err
			case "stat 404":
				_, err := b.Stat(ctx, prefix+"/none")
				return err
			}
			k := key
			if name == "get 404" {
				k = prefix + "/none"
			}
			rc, info, err := b.GetWithInfo(ctx, k, 0, 0)
			if err == nil {
				rc.Close()
				if info.ModTime.IsZero() {
					t.Error("GET without Last-Modified")
				}
			}
			return err
		})
		if at.IsZero() {
			t.Errorf("%s: no server time (%v)", name, err)
		}
		t.Logf("%s: server time minus ours %v", name, at.Sub(time.Now().Round(0)).Round(time.Second))
	}
	if _, err := b.PutIfAbsent(ctx, key, []byte("two")); !IsPreconditionFailed(err) {
		t.Fatalf("second create = %v, want ErrPreconditionFailed", err)
	}
	next, err := b.PutIfMatch(ctx, key, []byte("three"), etag)
	if err != nil {
		t.Fatalf("cas: %v", err)
	}
	if _, err := b.PutIfMatch(ctx, key, []byte("four"), etag); !IsPreconditionFailed(err) {
		t.Fatalf("stale cas = %v, want ErrPreconditionFailed", err)
	}
	if _, err := b.PutIfMatch(ctx, prefix+"/missing", []byte("x"), etag); !IsPreconditionFailed(err) {
		t.Fatalf("cas on missing key = %v, want ErrPreconditionFailed", err)
	}

	for _, r := range []struct {
		off, length int64
		want        string
	}{{0, 0, "three"}, {0, 5, "three"}, {0, 100, "three"}, {2, 2, "re"}, {2, 100, "ree"}, {5, 1, ""}, {5, 0, ""}} {
		rc, info, err := b.GetWithInfo(ctx, key, r.off, r.length)
		if err != nil {
			t.Fatalf("get(%d,%d): %v", r.off, r.length, err)
		}
		got, err := io.ReadAll(rc)
		rc.Close()
		if err != nil || string(got) != r.want || info.ETag != next || info.Size != 5 {
			t.Fatalf("get(%d,%d) = %q %+v %v, want %q etag %s", r.off, r.length, got, info, err, r.want, next)
		}
	}

	for _, k := range []string{"/b", "/c"} {
		if _, err := b.PutIfAbsent(ctx, prefix+k, []byte(k)); err != nil {
			t.Fatal(err)
		}
	}
	objs, err := b.ListAfter(ctx, prefix+"/", key, 1)
	if err != nil || len(objs) != 1 || objs[0].Key != prefix+"/b" {
		t.Fatalf("list after = %+v err=%v", objs, err)
	}
}
