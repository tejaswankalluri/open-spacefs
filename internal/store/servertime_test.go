package store

import (
	"context"
	"net/http"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/tejaswankalluri/open-spacefs/internal/store/s3test"
)

// timed calls do and returns the server's time of the answer.
func timed(ctx context.Context, do func(context.Context) error) (time.Time, error) {
	var at ServerTime
	err := do(WithServerTime(ctx, &at))
	return at.Time(), err
}

// answers are requests to a Backend that holds "k", by the outcome they have.
func answers(b Backend, etag string) map[string]func(context.Context) error {
	get := func(ctx context.Context, key string, off int64) error {
		rc, _, err := b.GetWithInfo(ctx, key, off, 0)
		if err == nil {
			rc.Close()
		}
		return err
	}
	return map[string]func(context.Context) error{
		"put":         func(ctx context.Context) error { return b.Put(ctx, "p", strings.NewReader("x"), 1) },
		"create":      func(ctx context.Context) error { _, err := b.PutIfAbsent(ctx, "new", []byte("x")); return err },
		"create 412":  func(ctx context.Context) error { _, err := b.PutIfAbsent(ctx, "k", []byte("x")); return err },
		"replace":     func(ctx context.Context) error { _, err := b.PutIfMatch(ctx, "k", []byte("v"), etag); return err },
		"replace 412": func(ctx context.Context) error { _, err := b.PutIfMatch(ctx, "k", []byte("x"), "other"); return err },
		"get":         func(ctx context.Context) error { return get(ctx, "k", 0) },
		"get 404":     func(ctx context.Context) error { return get(ctx, "none", 0) },
		"get 416":     func(ctx context.Context) error { return get(ctx, "k", 9) },
		"stat":        func(ctx context.Context) error { _, err := b.Stat(ctx, "k"); return err },
		"stat 404":    func(ctx context.Context) error { _, err := b.Stat(ctx, "none"); return err },
		"list":        func(ctx context.Context) error { _, err := b.ListAfter(ctx, "", "", 1); return err },
		"delete":      func(ctx context.Context) error { return b.Delete(ctx, "gone") },
	}
}

func TestConformanceServerTime(t *testing.T) {
	forEachBackend(t, func(t *testing.T, b Backend) {
		etag, err := b.PutIfAbsent(t.Context(), "k", []byte("v"))
		if err != nil {
			t.Fatal(err)
		}
		for name, do := range answers(b, etag) {
			before := time.Now().Truncate(time.Second)
			at, err := timed(t.Context(), do)
			if strings.HasSuffix(name, "4") != IsNotFound(err) || strings.HasSuffix(name, "412") != IsPreconditionFailed(err) {
				t.Errorf("%s: %v", name, err)
			}
			if at.Before(before) || at.After(time.Now()) {
				t.Errorf("%s: server time %v", name, at)
			}
		}
		// No answer, no time.
		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		for _, name := range []string{"create", "get"} {
			if at, err := timed(ctx, answers(b, etag)[name]); err == nil || !at.IsZero() {
				t.Errorf("%s without an answer: %v, %v", name, at, err)
			}
		}
	})
}

// TestS3ServerTimeFromDate: the time is the server's and not ours, also if it is
// wrong. Asking for it costs no request.
func TestS3ServerTimeFromDate(t *testing.T) {
	const date = "Tue, 01 Jan 2019 10:20:30 GMT"
	want := time.Date(2019, 1, 1, 10, 20, 30, 0, time.UTC)
	for _, c := range []struct {
		name string
		date []string // the header, nil for none
		want time.Time
	}{
		{"wrong clock", []string{date}, want},
		{"no date", nil, time.Time{}},
		{"empty", []string{""}, time.Time{}},
		{"nonsense", []string{"yesterday"}, time.Time{}},
		{"number", []string{"1546338030"}, time.Time{}},
	} {
		t.Run(c.name, func(t *testing.T) {
			f := newFakeS3(t)
			b := f.open("")
			etag, err := b.PutIfAbsent(t.Context(), "k", []byte("v"))
			if err != nil {
				t.Fatal(err)
			}
			f.Before = func(w http.ResponseWriter, _ *http.Request, _ string) bool {
				w.Header()["Date"] = c.date
				return false
			}
			f.Take()
			all := answers(b, etag)
			for _, name := range []string{"create", "create 412", "replace", "get", "get 404", "stat", "stat 404"} {
				if at, _ := timed(t.Context(), all[name]); !at.Equal(c.want) {
					t.Errorf("%s: %v, want %v", name, at, c.want)
				}
			}
			if n := len(f.Take()); n != 7 {
				t.Errorf("%d requests for 7 calls", n)
			}
		})
	}
}

// TestS3ServerTimeIsOfLastRequest: a request that is repeated reports the time of
// the answer that counts, and none if the last attempt got no answer.
func TestS3ServerTimeIsOfLastRequest(t *testing.T) {
	f := newFakeS3(t)
	b := f.open("")
	put(t, b, "k", "v")
	f.Take()
	old := time.Now().Add(-time.Hour).UTC().Format(http.TimeFormat)
	n := 0
	f.Before = func(w http.ResponseWriter, _ *http.Request, _ string) bool {
		if n++; n == 1 {
			w.Header().Set("Date", old)
			s3test.Error(w, http.StatusServiceUnavailable, "SlowDown")
			return true
		}
		return false
	}
	get := answers(b, "")["get"]
	at, err := timed(t.Context(), get)
	if err != nil || time.Since(at) > time.Minute {
		t.Errorf("after a repeat: %v, %v", at, err)
	}
	if got := f.Take(); !slices.Equal(got, []string{"GET k", "GET k"}) {
		t.Errorf("requests %q", got)
	}

	// An unconditional request that is cut off after an answer to an earlier attempt.
	ctx, cancel := context.WithCancel(t.Context())
	n = 0
	f.Before = func(w http.ResponseWriter, _ *http.Request, _ string) bool {
		if n++; n == 1 {
			w.Header().Set("Date", old)
			s3test.Error(w, http.StatusServiceUnavailable, "SlowDown")
		} else {
			cancel()
			s3test.Drop(w)
		}
		return true
	}
	if at, err := timed(ctx, get); err == nil || !at.IsZero() {
		t.Errorf("without a last answer: %v, %v", at, err)
	}

	// The conditional PUT is stored, but its answer is lost.
	f.Before = nil
	f.After = afterPut(func(w http.ResponseWriter, _ string) bool { s3test.Drop(w); return true })
	if at, err := timed(t.Context(), answers(b, "")["create"]); err == nil || !at.IsZero() {
		t.Errorf("lost answer: %v, %v", at, err)
	}
}

func TestMemoryClock(t *testing.T) {
	b := NewMemory()
	want := time.Date(2031, 5, 6, 7, 8, 9, 500, time.UTC)
	b.SetClock(func() time.Time { return want })
	put(t, b, "k", "v")
	var info ObjectInfo
	at, err := timed(t.Context(), func(ctx context.Context) (err error) { info, err = b.Stat(ctx, "k"); return err })
	if err != nil || !at.Equal(want.Truncate(time.Second)) || !info.ModTime.Equal(want) {
		t.Errorf("%v %v %v", at, info.ModTime, err)
	}
}
