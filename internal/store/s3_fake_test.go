package store

import (
	"bytes"
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/minio/minio-go/v7"

	"github.com/tejaswankalluri/open-spacefs/internal/store/s3test"
)

func TestS3GetRequestCount(t *testing.T) {
	f := newFakeS3(t)
	b := f.open("p")
	f.Put("p/k", []byte("0123456789"))
	f.Put("p/empty", nil)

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
		f.Take()
		if rc, err := b.Get(t.Context(), c.key, c.off, c.length); err == nil {
			_, _ = io.Copy(io.Discard, rc)
			rc.Close()
		}
		if got := f.Take(); !slices.Equal(got, c.want) {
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
		f.StrictRange = true
		f.Put("k", []byte("0123456789"))
		check(t, f.open(""))
	})
	t.Run("ignores Range", func(t *testing.T) {
		f := newFakeS3(t)
		f.IgnoreRange = true
		f.Put("k", []byte("0123456789"))
		check(t, f.open(""))
	})
	t.Run("no Content-Length", func(t *testing.T) {
		f := newFakeS3(t)
		f.NoLength = true
		f.Put("k", []byte("0123456789"))
		check(t, f.open(""))
	})
	t.Run("no Content-Length and ignores Range", func(t *testing.T) {
		f := newFakeS3(t)
		f.NoLength, f.IgnoreRange = true, true
		f.Put("k", []byte("0123456789"))
		check(t, f.open(""))
	})
	t.Run("no length anywhere", func(t *testing.T) {
		f := newFakeS3(t)
		f.Before = func(w http.ResponseWriter, _ *http.Request, _ string) bool {
			w.Header().Set("Last-Modified", time.Now().UTC().Format(http.TimeFormat))
			w.WriteHeader(http.StatusOK)
			w.(http.Flusher).Flush()
			return true
		}
		for _, off := range []int64{0, 3} {
			if _, info, err := f.open("").GetWithInfo(t.Context(), "k", off, 0); err == nil || errors.Is(err, ErrOutOfRange) {
				t.Errorf("offset %d: info %+v, err %v; want a plain error", off, info, err)
			}
		}
	})
	t.Run("wrong range", func(t *testing.T) {
		f := newFakeS3(t)
		f.Before = func(w http.ResponseWriter, _ *http.Request, _ string) bool {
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

// A 206 that does not cover the request must fail, and must not leak the
// connection: closing the body is what lets the blocked handler finish.
func TestS3GetRejectsWrong206AndClosesBody(t *testing.T) {
	for name, h := range map[string][2]string{ // Content-Range, Content-Length; asked for 4-7
		"wrong start":    {"bytes 0-3/1000000", "4"},
		"too long":       {"bytes 4-9/1000000", "6"},
		"ends early":     {"bytes 4-5/1000000", "2"},
		"garbage":        {"nonsense", "4"},
		"length differs": {"bytes 4-7/1000000", "3"},
	} {
		t.Run(name, func(t *testing.T) {
			f := newFakeS3(t)
			closed := make(chan struct{})
			f.Before = func(w http.ResponseWriter, r *http.Request, _ string) bool {
				w.Header().Set("Content-Range", h[0])
				w.Header().Set("Content-Length", h[1])
				w.Header().Set("Last-Modified", time.Now().UTC().Format(http.TimeFormat))
				w.WriteHeader(http.StatusPartialContent)
				w.(http.Flusher).Flush()
				select {
				case <-r.Context().Done():
					close(closed)
				case <-time.After(5 * time.Second):
				}
				return true
			}
			if _, err := f.open("").Get(t.Context(), "k", 4, 4); err == nil {
				t.Fatal("accepted")
			}
			select {
			case <-closed:
			case <-time.After(3 * time.Second):
				t.Fatal("response body was not closed")
			}
		})
	}
}

// The clamped answer of the fallback is dropped when the object turns out to
// have grown; its connection must be released.
func TestS3GetGrownObjectClosesFirstBody(t *testing.T) {
	f := newFakeS3(t)
	closed := make(chan struct{})
	var n atomic.Int64
	partial := func(w http.ResponseWriter, contentRange, length string) {
		w.Header().Set("Content-Range", contentRange)
		w.Header().Set("Content-Length", length)
		w.WriteHeader(http.StatusPartialContent)
		w.(http.Flusher).Flush()
	}
	f.Before = func(w http.ResponseWriter, r *http.Request, _ string) bool {
		w.Header().Set("Last-Modified", time.Now().UTC().Format(http.TimeFormat))
		switch n.Add(1) {
		case 1:
			s3test.Error(w, http.StatusRequestedRangeNotSatisfiable, "InvalidRange")
		case 2: // HEAD
			w.Header().Set("Content-Length", "8")
		case 3:
			partial(w, "bytes 5-7/1000", "3")
			select {
			case <-r.Context().Done():
				close(closed)
			case <-time.After(5 * time.Second):
			}
		case 4:
			partial(w, "bytes 5-13/1000", "9")
			_, _ = w.Write([]byte("56789abcd"))
		}
		return true
	}
	if got := mustGet(t, f.open(""), "k", 5, 9); got != "56789abcd" {
		t.Fatalf("got %q", got)
	}
	select {
	case <-closed:
	case <-time.After(3 * time.Second):
		t.Fatal("dropped response body was not closed")
	}
}

func TestS3GetUnknownTotalSize(t *testing.T) {
	f := newFakeS3(t)
	f.Put("k", []byte("0123456789"))
	stored, _, _ := f.Get("k")
	etag := stored.ETag
	f.Before = func(w http.ResponseWriter, r *http.Request, _ string) bool {
		if r.Method == http.MethodHead {
			return false
		}
		w.Header().Set("Content-Range", "bytes 4-7/*")
		w.Header().Set("Content-Length", "4")
		w.Header().Set("ETag", etag)
		w.Header().Set("Last-Modified", time.Now().UTC().Format(http.TimeFormat))
		w.WriteHeader(http.StatusPartialContent)
		_, _ = w.Write([]byte("4567"))
		return true
	}
	b := f.open("")
	rc, info, err := b.GetWithInfo(t.Context(), "k", 4, 4)
	if err != nil {
		t.Fatal(err)
	}
	got, err := io.ReadAll(rc)
	rc.Close()
	if err != nil || string(got) != "4567" || info.Size != 10 {
		t.Fatalf("got %q, info %+v, %v", got, info, err)
	}
	// The HEAD's size still validates the range: 4-7 is short of what was asked.
	if _, err := b.Get(t.Context(), "k", 4, 6); err == nil {
		t.Error("accepted a short range")
	}
	etag = `"another-version"`
	if _, err := b.Get(t.Context(), "k", 4, 4); err == nil {
		t.Error("took the size of another version")
	}
	etag = ""
	stored.ETag = ""
	f.PutObject("k", stored) // HEAD has none either
	if _, err := b.Get(t.Context(), "k", 4, 4); err == nil {
		t.Error("took a size without an ETag to compare")
	}
}

func TestS3GetChunkedObjectChangedBeforeHead(t *testing.T) {
	f := newFakeS3(t)
	f.NoLength = true
	f.Put("k", []byte("0123456789"))
	f.Before = func(_ http.ResponseWriter, r *http.Request, _ string) bool {
		if r.Method == http.MethodHead {
			f.Put("k", []byte("other"))
		}
		return false
	}
	if _, info, err := f.open("").GetWithInfo(t.Context(), "k", 0, 0); err == nil {
		t.Fatalf("mixed two versions: %+v", info)
	}
}

// The object changes between the 416, the HEAD and the second GET.
func TestS3GetObjectChangesDuringFallback(t *testing.T) {
	const small, big = "01234", "0123456789abcdef"
	for _, c := range []struct {
		name        string
		off, length int64
		versions    []string // object content at request 1, 2, ...; last one stays
		strict      bool
		want        string
		err         error
	}{
		{"grows twice, to end", 5, 0, []string{small, big[:8], big}, false, big[5:], nil},
		{"grows twice, bounded", 5, 9, []string{small, big[:8], big}, true, big[5:14], nil},
		{"shrinks after HEAD, past EOF", 7, 0, []string{small, big, small}, false, "", ErrOutOfRange},
		{"shrinks after HEAD, at EOF", 5, 3, []string{small, big, small}, false, "", nil},
		{"deleted after 416", 7, 0, []string{small, ""}, false, "", ErrNotFound},
	} {
		t.Run(c.name, func(t *testing.T) {
			f := newFakeS3(t)
			f.StrictRange = c.strict
			n := 0
			f.Before = func(http.ResponseWriter, *http.Request, string) bool {
				if v := c.versions[min(n, len(c.versions)-1)]; v != "" {
					f.Put("k", []byte(v))
				} else {
					f.Delete("k")
				}
				n++
				return false
			}
			rc, err := f.open("").Get(t.Context(), "k", c.off, c.length)
			if c.err != nil {
				if !errors.Is(err, c.err) {
					t.Fatalf("err = %v, want %v", err, c.err)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			defer rc.Close()
			if got, err := io.ReadAll(rc); err != nil || string(got) != c.want {
				t.Fatalf("got %q, %v; want %q", got, err, c.want)
			}
			// A read to the end is repeated open-ended, so growth costs nothing.
			if got := f.Take(); c.length == 0 && !slices.Equal(got, []string{"GET k", "HEAD k", "GET k"}) {
				t.Errorf("requests = %q", got)
			}
		})
	}
}

// The adapter is the only retry layer for these calls, whether the server
// answers 503 or drops the connection.
func TestS3UnconditionalAttempts(t *testing.T) {
	failures := map[string]func(http.ResponseWriter){
		"503":     func(w http.ResponseWriter) { w.WriteHeader(http.StatusServiceUnavailable) },
		"dropped": s3test.Drop,
	}
	calls := map[string]func(context.Context, *S3) error{
		"put":    func(ctx context.Context, b *S3) error { return b.Put(ctx, "k", strings.NewReader("x"), 1) },
		"get":    func(ctx context.Context, b *S3) error { _, err := b.Get(ctx, "k", 0, 0); return err },
		"stat":   func(ctx context.Context, b *S3) error { _, err := b.Stat(ctx, "k"); return err },
		"list":   func(ctx context.Context, b *S3) error { _, err := b.List(ctx, ""); return err },
		"delete": func(ctx context.Context, b *S3) error { return b.Delete(ctx, "k") },
	}
	for failure, fail := range failures {
		for name, call := range calls {
			t.Run(failure+"/"+name, func(t *testing.T) {
				t.Parallel()
				f := newFakeS3(t)
				var n atomic.Int64
				f.Before = func(w http.ResponseWriter, r *http.Request, _ string) bool {
					_, _ = io.Copy(io.Discard, r.Body)
					n.Add(1)
					fail(w)
					return true
				}
				if err := call(t.Context(), f.open("")); !IsTransient(err) {
					t.Errorf("err = %v, want a transient error", err)
				}
				if n.Load() != 10 {
					t.Errorf("%d attempts, want 10", n.Load())
				}
			})
		}
	}
}

// Cancelling must interrupt the adapter's backoff, not wait it out.
func TestS3CancelInterruptsBackoff(t *testing.T) {
	unit, limit := minio.DefaultRetryUnit, minio.DefaultRetryCap
	minio.DefaultRetryUnit, minio.DefaultRetryCap = 200*time.Millisecond, time.Second
	defer func() { minio.DefaultRetryUnit, minio.DefaultRetryCap = unit, limit }()

	f := newFakeS3(t)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	var n atomic.Int64
	var cancelled atomic.Int64
	f.Before = func(w http.ResponseWriter, r *http.Request, _ string) bool {
		_, _ = io.Copy(io.Discard, r.Body)
		w.WriteHeader(http.StatusServiceUnavailable)
		if n.Add(1) == 4 { // backoff is up to 1 s from here on
			time.AfterFunc(20*time.Millisecond, func() {
				cancelled.Store(time.Now().UnixNano())
				cancel()
			})
		}
		return true
	}
	err := f.open("").Put(ctx, "k", strings.NewReader("x"), 1)
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("err = %v, want context.Canceled", err)
	}
	if d := time.Since(time.Unix(0, cancelled.Load())); d > 500*time.Millisecond {
		t.Errorf("returned %v after cancellation", d)
	}
}

func TestCheckConditionalWritesDetectsBadServers(t *testing.T) {
	for _, ignored := range [][]string{{"If-None-Match"}, {"If-Match"}, {"If-None-Match", "If-Match"}} {
		t.Run(strings.Join(ignored, "+"), func(t *testing.T) {
			f := newFakeS3(t)
			f.IgnoreHeaders = ignored
			if err := CheckConditionalWrites(t.Context(), f.open("p"), "x"); !errors.Is(err, ErrConditionalWritesUnsupported) {
				t.Fatalf("err = %v", err)
			}
			if left := f.Keys(""); len(left) != 0 {
				t.Errorf("left %q behind", left)
			}
		})
	}
	t.Run("If-Match always fails", func(t *testing.T) {
		f := newFakeS3(t)
		f.Before = func(w http.ResponseWriter, r *http.Request, _ string) bool {
			if r.Header.Get("If-Match") == "" {
				return false
			}
			_, _ = io.Copy(io.Discard, r.Body)
			s3test.Error(w, 412, "PreconditionFailed")
			return true
		}
		if err := CheckConditionalWrites(t.Context(), f.open(""), ""); !errors.Is(err, ErrConditionalWritesUnsupported) || !strings.Contains(err.Error(), "was rejected") {
			t.Fatalf("err = %v", err)
		}
	})
	t.Run("If-None-Match always fails", func(t *testing.T) {
		f := newFakeS3(t)
		f.Before = func(w http.ResponseWriter, r *http.Request, _ string) bool {
			if r.Method != http.MethodPut {
				return false
			}
			_, _ = io.Copy(io.Discard, r.Body)
			s3test.Error(w, 412, "PreconditionFailed")
			return true
		}
		if err := CheckConditionalWrites(t.Context(), f.open(""), ""); !errors.Is(err, ErrConditionalWritesUnsupported) || !strings.Contains(err.Error(), "was rejected") {
			t.Fatalf("err = %v", err)
		}
	})
	t.Run("stale If-Match stored but answered 412", func(t *testing.T) {
		f := newFakeS3(t)
		f.IgnoreHeaders = []string{"If-Match"}
		var swaps atomic.Int64
		f.Before = func(_ http.ResponseWriter, r *http.Request, _ string) bool {
			if r.Header.Get("If-Match") != "" {
				swaps.Add(1)
			}
			return false
		}
		f.After = afterPut(func(w http.ResponseWriter, _ string) bool {
			if swaps.Load() != 2 {
				return false
			}
			s3test.Error(w, 412, "PreconditionFailed")
			return true
		})
		if err := CheckConditionalWrites(t.Context(), f.open(""), ""); !errors.Is(err, ErrConditionalWritesUnsupported) {
			t.Fatalf("err = %v", err)
		}
	})
	t.Run("checks and writes in two steps", func(t *testing.T) {
		f := newFakeS3(t)
		f.CheckThenWrite = 50 * time.Millisecond
		if err := CheckConditionalWrites(t.Context(), f.open(""), ""); !errors.Is(err, ErrConditionalWritesUnsupported) {
			t.Fatalf("err = %v", err)
		}
		if n := len(f.Keys("")); n != 0 {
			t.Errorf("left %d objects behind", n)
		}
	})
	t.Run("throttled, then fine", func(t *testing.T) {
		f := newFakeS3(t)
		var n atomic.Int64
		f.Before = func(w http.ResponseWriter, r *http.Request, _ string) bool {
			if r.Method != http.MethodPut || n.Add(1)%2 == 0 {
				return false
			}
			_, _ = io.Copy(io.Discard, r.Body)
			s3test.Error(w, 429, "TooManyRequests")
			return true
		}
		if err := CheckConditionalWrites(t.Context(), f.open(""), ""); err != nil {
			t.Fatal(err)
		}
	})
	t.Run("no access is not a verdict", func(t *testing.T) {
		f := newFakeS3(t)
		f.Before = func(w http.ResponseWriter, r *http.Request, _ string) bool {
			_, _ = io.Copy(io.Discard, r.Body)
			s3test.Error(w, 403, "AccessDenied")
			return true
		}
		if err := CheckConditionalWrites(t.Context(), f.open(""), ""); err == nil || errors.Is(err, ErrConditionalWritesUnsupported) {
			t.Fatalf("err = %v", err)
		}
	})
}

// A proxy or the service may repeat a PUT that was already stored; the answer
// is then a 412 caused by our own write. That server is fine.
func TestCheckConditionalWritesOwn412(t *testing.T) {
	for _, nth := range []int64{1, 2} { // stored PUTs: create, swap
		t.Run(fmt.Sprint("stored put ", nth), func(t *testing.T) {
			f := newFakeS3(t)
			var stored atomic.Int64
			f.After = afterPut(func(w http.ResponseWriter, key string) bool {
				// The race runs at the same time, and cannot do without the answer to its one PUT.
				if strings.HasSuffix(key, "-race") || stored.Add(1) != nth {
					return false
				}
				s3test.Error(w, 412, "PreconditionFailed")
				return true
			})
			if err := CheckConditionalWrites(t.Context(), f.open("p"), ""); err != nil {
				t.Fatal(err)
			}
			if n := len(f.Take()); n > 20 {
				t.Errorf("%d requests for one check", n)
			}
		})
	}
}

// Opening connections takes far longer than the server's window between check
// and write. The racers must still arrive together.
func TestCheckConditionalWritesRaceWithSlowConnects(t *testing.T) {
	for i := range 5 {
		f := newFakeS3(t)
		f.connectCost = 300 * time.Millisecond
		f.CheckThenWrite = 100 * time.Millisecond // enough for a busy machine
		if err := CheckConditionalWrites(t.Context(), f.open(""), ""); !errors.Is(err, ErrConditionalWritesUnsupported) {
			t.Errorf("round %d: err = %v", i, err)
		}
	}
}

func TestCheckConditionalWritesRaceOverwritesWinner(t *testing.T) {
	f := newFakeS3(t)
	f.Before = func(_ http.ResponseWriter, r *http.Request, key string) bool {
		if strings.HasSuffix(key, "-race") {
			r.Header.Del("If-None-Match")
		}
		return false
	}
	var raced atomic.Int64
	f.After = afterPut(func(w http.ResponseWriter, key string) bool {
		if !strings.HasSuffix(key, "-race") || raced.Add(1) == 1 {
			return false
		}
		s3test.Error(w, 412, "PreconditionFailed") // claims to have refused
		return true
	})
	err := CheckConditionalWrites(t.Context(), f.open(""), "")
	if !errors.Is(err, ErrConditionalWritesUnsupported) || !strings.Contains(err.Error(), "overwrote the winner") {
		t.Fatalf("err = %v", err)
	}
}

func TestCheckConditionalWritesRaceWithoutWinnerIsReported(t *testing.T) {
	f := newFakeS3(t)
	f.Before = func(w http.ResponseWriter, r *http.Request, key string) bool {
		if r.Method != http.MethodPut || !strings.HasSuffix(key, "-race") {
			return false
		}
		_, _ = io.Copy(io.Discard, r.Body)
		s3test.Error(w, 429, "TooManyRequests")
		return true
	}
	err := CheckConditionalWrites(t.Context(), f.open(""), "")
	if err == nil || errors.Is(err, ErrConditionalWritesUnsupported) || !strings.Contains(err.Error(), "inconclusive") {
		t.Fatalf("err = %v, want inconclusive", err)
	}
}

func TestCheckConditionalWritesStaleReads(t *testing.T) {
	for _, always := range []bool{false, true} {
		t.Run(fmt.Sprint("always ", always), func(t *testing.T) {
			f := newFakeS3(t)
			var gets sync.Map // of each key, as two are read at the same time
			f.Before = func(w http.ResponseWriter, r *http.Request, key string) bool {
				if r.Method != http.MethodGet {
					return false
				}
				n, _ := gets.LoadOrStore(key, new(atomic.Int64))
				if n.(*atomic.Int64).Add(1)%2 == 0 && !always {
					return false
				}
				s3test.Error(w, http.StatusNotFound, "NoSuchKey") // from before the write
				return true
			}
			err := CheckConditionalWrites(t.Context(), f.open(""), "")
			if !always && err != nil {
				t.Fatalf("one stale read decided the check: %v", err)
			}
			if always && (!errors.Is(err, ErrConditionalWritesUnsupported) || !strings.Contains(err.Error(), "stale")) {
				t.Fatalf("err = %v, want a verdict naming stale reads", err)
			}
		})
	}
}

func TestCheckConditionalWritesRefusesSpaceData(t *testing.T) {
	f := newFakeS3(t)
	for _, prefix := range []string{"spaces", "spaces/", "/spaces/x", "spaces/x/v3/log", "spaces/x/v3/packs/"} {
		if err := CheckConditionalWrites(t.Context(), f.open(""), prefix); err == nil || errors.Is(err, ErrConditionalWritesUnsupported) {
			t.Errorf("prefix %q: err = %v", prefix, err)
		}
	}
	if got := f.Take(); len(got) != 0 {
		t.Errorf("sent %q", got)
	}
}

// No PUT may land after the DELETE of its key: a real bucket could not prevent that either.
// So the check is cancelled when both keys are there and every PUT that the server has begun
// is done. One that comes later has not arrived.
func TestCheckConditionalWritesCleansUpAfterCancel(t *testing.T) {
	f := newFakeS3(t)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	var mu sync.Mutex
	idle := sync.NewCond(&mu)
	begun, over := 0, false
	f.Before = func(w http.ResponseWriter, r *http.Request, _ string) bool {
		if r.Method != http.MethodPut {
			return false
		}
		mu.Lock()
		late := over
		if !late {
			begun++
		}
		mu.Unlock()
		if late {
			<-ctx.Done()
			s3test.Drop(w)
		}
		return false
	}
	f.After = func(_ http.ResponseWriter, r *http.Request, _ string) bool {
		if r.Method != http.MethodPut {
			return false
		}
		mu.Lock()
		defer mu.Unlock()
		begun--
		idle.Broadcast()
		if !over && len(f.Keys("")) == 2 {
			over = true
			for begun > 0 {
				idle.Wait()
			}
			cancel()
		}
		return false
	}
	err := CheckConditionalWrites(ctx, f.open(""), "")
	if !errors.Is(err, context.Canceled) || errors.Is(err, ErrConditionalWritesUnsupported) {
		t.Fatalf("err = %v, want context.Canceled and no verdict", err)
	}
	if keys := f.Keys(""); len(keys) != 0 {
		t.Fatalf("left behind: %v", keys)
	}
}

func TestS3ListAfterSkipsPrefixPlaceholder(t *testing.T) {
	f := newFakeS3(t)
	f.Put("p/", nil) // "folder" object some S3 tools create
	f.Put("p/a", nil)
	f.Put("p/b", nil)
	objs, err := f.open("p").ListAfter(t.Context(), "", "", 1)
	if err != nil || !slices.Equal(keysOf(objs), []string{"a"}) {
		t.Fatalf("got %q, %v; want [a]", keysOf(objs), err)
	}
}

func TestS3GetTruncatedBodyIsAnError(t *testing.T) {
	f := newFakeS3(t)
	f.Before = func(w http.ResponseWriter, _ *http.Request, _ string) bool {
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
	if got, want := f.Take(), []string{"PUT p/big", "PUT p/big"}; !slices.Equal(got, want) {
		t.Fatalf("requests = %q, want %q", got, want)
	}
	if _, got, _ := f.Get("p/big"); !bytes.Equal(got, big[1:]) {
		t.Fatal("stored body differs")
	}
}

// The PUT is stored but the answer never arrives. The caller must see exactly
// that, not a lost race caused by a hidden second attempt.
func TestS3ConditionalPutLostResponse(t *testing.T) {
	lost := map[string]func(w http.ResponseWriter, key string) bool{
		"connection dropped": func(w http.ResponseWriter, _ string) bool { s3test.Drop(w); return true },
		"503":                func(w http.ResponseWriter, _ string) bool { s3test.Error(w, 503, "SlowDown"); return true },
		"500":                func(w http.ResponseWriter, _ string) bool { s3test.Error(w, 500, "InternalError"); return true },
		"504 no body":        func(w http.ResponseWriter, _ string) bool { w.WriteHeader(504); return true },
		"408":                func(w http.ResponseWriter, _ string) bool { s3test.Error(w, 408, "RequestTimeout"); return true },
		"499":                func(w http.ResponseWriter, _ string) bool { w.WriteHeader(499); return true },
		"no etag":            func(w http.ResponseWriter, _ string) bool { w.WriteHeader(200); return true },
	}
	for name, answer := range lost {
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
			f.Take()
			f.Set(func(s *s3test.Server) { s.After = afterPut(answer) })

			for key, call := range map[string]func() error{
				"seg":       func() error { _, err := b.PutIfAbsent(t.Context(), "seg", []byte("nonce-1")); return err },
				"seg-empty": func() error { _, err := b.PutIfAbsent(t.Context(), "seg-empty", nil); return err },
				"ROOT":      func() error { _, err := b.PutIfMatch(t.Context(), "ROOT", []byte("nonce-1"), st.ETag); return err },
			} {
				err := call()
				if !errors.Is(err, ErrAmbiguousWrite) || IsPreconditionFailed(err) || IsTransient(err) {
					t.Errorf("%s: err = %v, want only ErrAmbiguousWrite", key, err)
				}
				if got := f.Take(); !slices.Equal(got, []string{"PUT " + key}) {
					t.Errorf("%s: requests = %q, want a single PUT", key, got)
				}
				if key != "seg-empty" {
					if got := mustGet(t, b, key, 0, 0); got != "nonce-1" {
						t.Errorf("%s: read back %q", key, got)
					}
				}
				f.Take()
			}
		})
	}
}

func TestS3ConditionalPutTimeoutIsAmbiguous(t *testing.T) {
	f := newFakeS3(t)
	release := make(chan struct{})
	defer close(release)
	f.After = afterPut(func(http.ResponseWriter, string) bool { <-release; return true })
	ctx, cancel := context.WithTimeout(t.Context(), 100*time.Millisecond)
	defer cancel()
	b := f.open("")
	_, err := b.PutIfAbsent(ctx, "seg", []byte("x"))
	if !errors.Is(err, ErrAmbiguousWrite) || !errors.Is(err, context.DeadlineExceeded) || IsTransient(err) {
		t.Fatalf("err = %v", err)
	}
	f.Take()
	// Already cancelled: nothing is sent, so nothing is ambiguous.
	_, err = b.PutIfAbsent(ctx, "seg", []byte("x"))
	if err == nil || errors.Is(err, ErrAmbiguousWrite) || len(f.Take()) != 0 {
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
		{409, "OperationAborted", ErrConditionalConflict, true},
		{409, "", ErrConditionalConflict, true},
		{409, "ObjectLockedByBucketPolicy", nil, false},
		{403, "AccessDenied", nil, false},
		{404, "NoSuchBucket", nil, false},
		{429, "TooManyRequests", nil, true},
		{400, "RequestTimeout", nil, true},
	} {
		t.Run(fmt.Sprint(c.status, c.code), func(t *testing.T) {
			f := newFakeS3(t)
			f.Before = func(w http.ResponseWriter, r *http.Request, _ string) bool {
				_, _ = io.Copy(io.Discard, r.Body)
				if c.code == "" {
					w.WriteHeader(c.status)
				} else {
					s3test.Error(w, c.status, c.code)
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
			if n := len(f.Take()); n != 1 {
				t.Errorf("%d requests, want 1", n)
			}
		})
	}
}

func TestS3ListPaging(t *testing.T) {
	f := newFakeS3(t)
	b := f.open("p")
	for i := range 2500 {
		f.Put(fmt.Sprintf("p/%04d", i), nil)
	}
	for _, c := range []struct{ limit, want, requests int }{
		{0, 2500, 3}, {1, 1, 1}, {1000, 1000, 1}, {1500, 1500, 2}, {5000, 2500, 3},
	} {
		f.Take()
		objs, err := b.ListAfter(t.Context(), "", "", c.limit)
		if err != nil || len(objs) != c.want {
			t.Fatalf("limit %d: %d objects, %v", c.limit, len(objs), err)
		}
		if n := len(f.Take()); n != c.requests {
			t.Errorf("limit %d: %d requests, want %d", c.limit, n, c.requests)
		}
	}
	f.Set(func(s *s3test.Server) { s.PageSize = 7 }) // fewer keys than asked
	objs, err := b.ListAfter(t.Context(), "", "0099", 20)
	if err != nil || len(objs) != 20 || objs[0].Key != "0100" || objs[19].Key != "0119" {
		t.Fatalf("short pages: %q, %v", keysOf(objs), err)
	}
}

// A listing cut short by cancellation must not look complete: GC would treat
// the missing objects as gone.
func TestS3ListCancelledBetweenPages(t *testing.T) {
	f := newFakeS3(t)
	f.PageSize = 1
	b := f.open("")
	for _, k := range []string{"a", "b", "c"} {
		f.Put(k, nil)
	}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	var pages atomic.Int64
	f.Before = func(http.ResponseWriter, *http.Request, string) bool {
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
	f.Put("a", nil)
	f.Put("b", nil)
	b := f.open("")
	f.HTTP.Config.Handler = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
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
		{mapErr(&url.Error{Op: "Put", Err: errors.New("connection reset")}, "x"), true},
		{mapErr(&url.Error{Op: "Put", Err: context.Canceled}, "x"), false},
		{mapErr(&url.Error{Op: "Put", Err: &tls.CertificateVerificationError{Err: errors.New("bad")}}, "x"), false},
	} {
		if got := IsTransient(c.err); got != c.want {
			t.Errorf("IsTransient(%v) = %v, want %v", c.err, got, c.want)
		}
	}
}
