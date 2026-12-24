package store

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/minio/minio-go/v7"
)

func TestS3GetRequestCount(t *testing.T) {
	f := newFakeS3(t)
	b := f.open("p")
	f.store("p/k", []byte("0123456789"))
	f.store("p/empty", nil)

	for _, c := range []struct {
		key         string
		off, length int64
		want        []string
	}{
		{"k", 0, 0, []string{"GET p/k"}},
		{"k", 0, 10, []string{"GET p/k"}},
		{"k", 0, 99, []string{"GET p/k"}},
		{"k", 3, 4, []string{"GET p/k"}},
		{"k", 3, 0, []string{"GET p/k"}},
		{"empty", 0, 0, []string{"GET p/empty"}},
		{"none", 0, 0, []string{"GET p/none"}},
		{"none", 2, 2, []string{"GET p/none"}},
		// Only the 416 cases need the size.
		{"k", 10, 0, []string{"GET p/k", "HEAD p/k"}},
		{"k", 11, 0, []string{"GET p/k", "HEAD p/k"}},
	} {
		f.take()
		if rc, err := b.Get(t.Context(), c.key, c.off, c.length); err == nil {
			_, _ = io.Copy(io.Discard, rc)
			rc.Close()
		}
		if got := f.take(); !slices.Equal(got, c.want) {
			t.Errorf("Get(%s,%d,%d) sent %q, want %q", c.key, c.off, c.length, got, c.want)
		}
	}
}

func TestS3GetOddRangeServers(t *testing.T) {
	check := func(t *testing.T, b *S3) {
		t.Helper()
		for _, c := range []struct {
			off, length int64
			want        string
		}{{0, 0, "0123456789"}, {0, 99, "0123456789"}, {0, 4, "0123"}, {7, 99, "789"}, {7, 0, "789"}, {3, 2, "34"}, {10, 3, ""}} {
			rc, info, err := b.GetWithInfo(t.Context(), "k", c.off, c.length)
			if err != nil {
				t.Errorf("(%d,%d): %v", c.off, c.length, err)
				continue
			}
			got, err := io.ReadAll(rc)
			rc.Close()
			if err != nil || string(got) != c.want || info.Size != 10 {
				t.Errorf("(%d,%d) = %q, size %d, %v; want %q", c.off, c.length, got, info.Size, err, c.want)
			}
		}
		if _, err := b.Get(t.Context(), "k", 11, 1); !errors.Is(err, ErrOutOfRange) {
			t.Errorf("past EOF: %v", err)
		}
	}
	t.Run("rejects ranges past EOF", func(t *testing.T) {
		f := newFakeS3(t)
		f.strictRange = true
		f.store("k", []byte("0123456789"))
		check(t, f.open(""))
	})
	t.Run("ignores Range", func(t *testing.T) {
		f := newFakeS3(t)
		f.ignoreRange = true
		f.store("k", []byte("0123456789"))
		check(t, f.open(""))
	})
	t.Run("wrong range", func(t *testing.T) {
		f := newFakeS3(t)
		f.hook = func(w http.ResponseWriter, _ *http.Request, _ string) bool {
			w.Header().Set("Content-Range", "bytes 0-1/10")
			w.Header().Set("Last-Modified", time.Now().UTC().Format(http.TimeFormat))
			w.WriteHeader(http.StatusPartialContent)
			_, _ = w.Write([]byte("01"))
			return true
		}
		if _, err := f.open("").Get(t.Context(), "k", 4, 2); err == nil {
			t.Fatal("accepted bytes from the wrong offset")
		}
	})
}

func TestS3GetTruncatedBodyIsAnError(t *testing.T) {
	f := newFakeS3(t)
	f.hook = func(w http.ResponseWriter, _ *http.Request, _ string) bool {
		w.Header().Set("Content-Length", "100")
		w.Header().Set("Last-Modified", time.Now().UTC().Format(http.TimeFormat))
		_, _ = w.Write([]byte("short"))
		return true
	}
	rc, err := f.open("").Get(t.Context(), "k", 0, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer rc.Close()
	if _, err := io.ReadAll(rc); err == nil {
		t.Fatal("truncated body read without error")
	}
}

func TestS3ConditionalPutIsOneRequest(t *testing.T) {
	f := newFakeS3(t)
	b := f.open("p")
	big := bytes.Repeat([]byte("0123456789abcdef"), 20<<20/16) // above minio's 16 MiB part size
	etag, err := b.PutIfAbsent(t.Context(), "big", big)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := b.PutIfMatch(t.Context(), "big", big[1:], etag); err != nil {
		t.Fatal(err)
	}
	if got, want := f.take(), []string{"PUT p/big", "PUT p/big"}; !slices.Equal(got, want) {
		t.Fatalf("requests = %q, want %q", got, want)
	}
	if !bytes.Equal(f.objects["p/big"].data, big[1:]) {
		t.Fatal("stored body differs")
	}
}

// The PUT is stored but the answer never arrives. The caller must see exactly
// that, not a lost race caused by a hidden second attempt.
func TestS3ConditionalPutLostResponse(t *testing.T) {
	lost := map[string]func(w http.ResponseWriter, key string) bool{
		"connection dropped": func(w http.ResponseWriter, _ string) bool { dropConn(w); return true },
		"503":                func(w http.ResponseWriter, _ string) bool { fakeError(w, 503, "SlowDown"); return true },
		"500":                func(w http.ResponseWriter, _ string) bool { fakeError(w, 500, "InternalError"); return true },
		"504 no body":        func(w http.ResponseWriter, _ string) bool { w.WriteHeader(504); return true },
		"no etag":            func(w http.ResponseWriter, _ string) bool { w.WriteHeader(200); return true },
	}
	for name, afterPut := range lost {
		t.Run(name, func(t *testing.T) {
			f := newFakeS3(t)
			b := f.open("")
			// Warm up a keep-alive connection: net/http has its own replay rules
			// for reused ones.
			put(t, b, "ROOT", "v0")
			st, err := b.Stat(t.Context(), "ROOT")
			if err != nil {
				t.Fatal(err)
			}
			f.take()
			f.mu.Lock()
			f.afterPut = afterPut
			f.mu.Unlock()

			for key, call := range map[string]func() error{
				"seg":       func() error { _, err := b.PutIfAbsent(t.Context(), "seg", []byte("nonce-1")); return err },
				"seg-empty": func() error { _, err := b.PutIfAbsent(t.Context(), "seg-empty", nil); return err },
				"ROOT":      func() error { _, err := b.PutIfMatch(t.Context(), "ROOT", []byte("nonce-1"), st.ETag); return err },
			} {
				err := call()
				if !errors.Is(err, ErrAmbiguousWrite) || IsPreconditionFailed(err) || IsTransient(err) {
					t.Errorf("%s: err = %v, want only ErrAmbiguousWrite", key, err)
				}
				if got := f.take(); !slices.Equal(got, []string{"PUT " + key}) {
					t.Errorf("%s: requests = %q, want a single PUT", key, got)
				}
				if key != "seg-empty" {
					if got := mustGet(t, b, key, 0, 0); got != "nonce-1" {
						t.Errorf("%s: read back %q", key, got)
					}
				}
				f.take()
			}
		})
	}
}

func TestS3ConditionalPutTimeoutIsAmbiguous(t *testing.T) {
	f := newFakeS3(t)
	release := make(chan struct{})
	defer close(release)
	f.afterPut = func(http.ResponseWriter, string) bool { <-release; return true }
	ctx, cancel := context.WithTimeout(t.Context(), 100*time.Millisecond)
	defer cancel()
	b := f.open("")
	_, err := b.PutIfAbsent(ctx, "seg", []byte("x"))
	if !errors.Is(err, ErrAmbiguousWrite) || !errors.Is(err, context.DeadlineExceeded) || IsTransient(err) {
		t.Fatalf("err = %v", err)
	}
	f.take()
	// Already cancelled: nothing is sent, so nothing is ambiguous.
	_, err = b.PutIfAbsent(ctx, "seg", []byte("x"))
	if err == nil || errors.Is(err, ErrAmbiguousWrite) || len(f.take()) != 0 {
		t.Fatalf("cancelled before sending: %v", err)
	}
}

func TestS3ConditionalPutRejections(t *testing.T) {
	for _, c := range []struct {
		status    int
		code      string // "" sends no body
		want      error  // nil: none of the sentinels
		transient bool
	}{
		{412, "PreconditionFailed", ErrPreconditionFailed, false},
		{412, "", ErrPreconditionFailed, false},
		{409, "ConditionalRequestConflict", ErrConditionalConflict, true},
		{409, "", ErrConditionalConflict, true},
		{409, "ObjectLockedByBucketPolicy", nil, false},
		{403, "AccessDenied", nil, false},
		{404, "NoSuchBucket", nil, false},
		{429, "TooManyRequests", nil, true},
		{400, "RequestTimeout", nil, true},
	} {
		t.Run(fmt.Sprint(c.status, c.code), func(t *testing.T) {
			f := newFakeS3(t)
			f.hook = func(w http.ResponseWriter, r *http.Request, _ string) bool {
				_, _ = io.Copy(io.Discard, r.Body)
				if c.code == "" {
					w.WriteHeader(c.status)
				} else {
					fakeError(w, c.status, c.code)
				}
				return true
			}
			_, err := f.open("").PutIfMatch(t.Context(), "k", []byte("x"), "abc")
			if err == nil {
				t.Fatal("no error")
			}
			for _, s := range []error{ErrPreconditionFailed, ErrConditionalConflict, ErrAmbiguousWrite} {
				if errors.Is(err, s) != (s == c.want) {
					t.Errorf("errors.Is(%v, %v) = %v", err, s, s != c.want)
				}
			}
			if IsTransient(err) != c.transient {
				t.Errorf("IsTransient(%v) = %v", err, !c.transient)
			}
			if n := len(f.take()); n != 1 {
				t.Errorf("%d requests, want 1", n)
			}
		})
	}
}

func TestS3ListPaging(t *testing.T) {
	f := newFakeS3(t)
	b := f.open("p")
	for i := range 2500 {
		f.store(fmt.Sprintf("p/%04d", i), nil)
	}
	for _, c := range []struct{ limit, want, requests int }{
		{0, 2500, 3}, {1, 1, 1}, {1000, 1000, 1}, {1500, 1500, 2}, {5000, 2500, 3},
	} {
		f.take()
		objs, err := b.ListAfter(t.Context(), "", "", c.limit)
		if err != nil || len(objs) != c.want {
			t.Fatalf("limit %d: %d objects, %v", c.limit, len(objs), err)
		}
		if n := len(f.take()); n != c.requests {
			t.Errorf("limit %d: %d requests, want %d", c.limit, n, c.requests)
		}
	}
	f.mu.Lock()
	f.pageSize = 7 // server returns fewer keys than asked
	f.mu.Unlock()
	objs, err := b.ListAfter(t.Context(), "", "0099", 20)
	if err != nil || len(objs) != 20 || objs[0].Key != "0100" || objs[19].Key != "0119" {
		t.Fatalf("short pages: %q, %v", keysOf(objs), err)
	}
}

// A listing cut short by cancellation must not look complete: GC would treat
// the missing objects as gone.
func TestS3ListCancelledBetweenPages(t *testing.T) {
	f := newFakeS3(t)
	f.pageSize = 1
	b := f.open("")
	for _, k := range []string{"a", "b", "c"} {
		f.store(k, nil)
	}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	var pages atomic.Int64
	f.hook = func(http.ResponseWriter, *http.Request, string) bool {
		if pages.Add(1) == 2 {
			cancel()
		}
		return false
	}
	if objs, err := b.List(ctx, ""); !errors.Is(err, context.Canceled) {
		t.Fatalf("list = %q, %v; want context.Canceled", keysOf(objs), err)
	}
	if _, err := b.List(ctx, ""); !errors.Is(err, context.Canceled) {
		t.Fatalf("already cancelled: %v", err)
	}
}

func TestS3ListAfterRejectsServerIgnoringStartAfter(t *testing.T) {
	f := newFakeS3(t)
	f.store("a", nil)
	f.store("b", nil)
	b := f.open("")
	f.srv.Config.Handler = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		r.URL.RawQuery = strings.ReplaceAll(r.URL.RawQuery, "start-after=", "x-ignored=")
		f.ServeHTTP(w, r)
	})
	if objs, err := b.ListAfter(t.Context(), "", "a", 1); err == nil {
		t.Fatalf("accepted %q", keysOf(objs))
	}
}

func TestIsTransientClassification(t *testing.T) {
	for _, c := range []struct {
		err  error
		want bool
	}{
		{mapErr(minio.ErrorResponse{Code: "SlowDown", StatusCode: 503}, "x"), true},
		{mapErr(minio.ErrorResponse{Code: "502 Bad Gateway", StatusCode: 502}, "x"), true},
		{mapErr(minio.ErrorResponse{Code: "AccessDenied", StatusCode: 403}, "x"), false},
		{mapErr(minio.ErrorResponse{Code: "NoSuchKey", StatusCode: 404}, "x"), false},
		{ErrPreconditionFailed, false},
		{ErrConditionalConflict, true},
		{mapConditionalErr(minio.ErrorResponse{Code: "SlowDown", StatusCode: 503}, "x", false), false},
		{mapConditionalErr(context.DeadlineExceeded, "x", false), false},
		{fmt.Errorf("wrapped: %w", context.DeadlineExceeded), true},
		{context.Canceled, false},
		{errors.New("other"), false},
	} {
		if got := IsTransient(c.err); got != c.want {
			t.Errorf("IsTransient(%v) = %v, want %v", c.err, got, c.want)
		}
	}
}
